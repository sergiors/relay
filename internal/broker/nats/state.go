package nats

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/invocation"
)

const (
	// maxStateCASAttempts bounds compare-and-set retries under contention. A
	// sustained conflict is reported as an unknown outcome, never guessed.
	maxStateCASAttempts = 16
	// stateTokenBytes is the entropy of one opaque claim token.
	stateTokenBytes = 16
)

var errNoScheduleRejection = errors.New("nats: schedule rejection requires a kind")

// Option configures an invocation state handle. Options are test hooks;
// production passes none.
type Option func(*invocationState)

// WithClock overrides the clock used for deadline arithmetic and eligibility.
// It lets deterministic tests advance time without sleeping; production uses
// time.Now.
func WithClock(next func() time.Time) Option {
	return func(state *invocationState) {
		if next != nil {
			state.now = next
		}
	}
}

// NewInvocationState returns the durable per-delivery state for one acquired
// NATS message. The key is derived from identity (stream, consumer, resource
// generation, sequence); repeated calls for the same identity observe the same
// record, and distinct deliveries — including a sequence reused by a recreated
// resource — are isolated. The backend provisions or binds the bucket before
// passing it here; this constructor never administers broker resources.
func NewInvocationState(
	ctx context.Context,
	kv jetstream.KeyValue,
	identity MessageIdentity,
	logger *slog.Logger,
	opts ...Option,
) State {
	if logger == nil {
		panic("nats: invocation state logger is required")
	}
	return newInvocationStateForIdentity(
		ctx, jetStreamStateStore{kv: kv}, identity, logger, opts...)
}

func newInvocationStateForIdentity(
	ctx context.Context,
	store stateStore,
	identity MessageIdentity,
	logger *slog.Logger,
	opts ...Option,
) *invocationState {
	state := newInvocationState(
		ctx, store, invocationStateKey(identity), logger, opts...)
	state.identity = identity
	return state
}

func newInvocationState(
	ctx context.Context,
	store stateStore,
	key string,
	logger *slog.Logger,
	opts ...Option,
) *invocationState {
	if logger == nil {
		panic("nats: invocation state logger is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	locks := stateMutationLocksFrom(store)
	if locks == nil {
		locks = &stateMutationLocks{}
	}
	state := &invocationState{
		ctx:   ctx,
		store: store,
		key:   key,
		log:   logger,
		now:   time.Now,
		locks: locks,
	}
	for _, opt := range opts {
		opt(state)
	}
	return state
}

// invocationState is the NATS key-value adapter for invocation.State. Every
// lifecycle transition is a read-modify-write against one delivery record's
// revision; the bounded CAS loop makes racing replicas observe exactly one
// winner.
type invocationState struct {
	ctx      context.Context
	store    stateStore
	key      string
	identity MessageIdentity
	log      *slog.Logger
	now      func() time.Time
	locks    *stateMutationLocks
}

func (s *invocationState) IsComplete(invocationID string) bool {
	record, _, exists, err := s.readRecord(s.ctx)
	if err != nil {
		s.log.Debug("Invocation state: read failed; treating as not completed",
			"invocation", invocationID, "error", err)
		return false
	}
	if !exists {
		return false
	}
	entry, ok := record.Invocations[invocationID]
	return ok && s.markerGenerationReadable(entry) && entry.Phase == phaseComplete
}

func (s *invocationState) IsTerminal(invocationID string) bool {
	record, _, exists, err := s.readRecord(s.ctx)
	if err != nil {
		s.log.Debug("Invocation state: read failed; treating as not terminal",
			"invocation", invocationID, "error", err)
		return false
	}
	if !exists {
		return false
	}
	entry, ok := record.Invocations[invocationID]
	return ok && s.markerGenerationReadable(entry) &&
		(entry.Phase == phaseComplete || entry.Phase == phaseExhausted)
}

func (s *invocationState) matchingGeneration() int64 {
	if snapshot, ok := invocation.MatchingEligibilityFrom(s.ctx); ok {
		return snapshot.DeploymentGeneration
	}
	return 0
}

func (s *invocationState) markerGenerationReadable(entry stateInvocation) bool {
	snapshot, recorded := invocation.MatchingEligibilityFrom(s.ctx)
	if recorded && snapshot.DeploymentEnabled && snapshot.DeploymentGeneration <= 0 {
		return false
	}
	generation := s.matchingGeneration()
	if generation == 0 {
		return entry.DeploymentGeneration == 0
	}
	return entry.DeploymentGeneration > 0 && entry.DeploymentGeneration <= generation
}

func (s *invocationState) TryStart(
	invocationID string, protectionHorizon time.Duration,
) (started bool, claim invocation.Claim, wait time.Duration, err error) {
	token, err := newStateToken()
	if err != nil {
		return false, invocation.Claim{}, 0, err
	}
	nowMillis := s.now().UnixMilli()
	deadlineMillis := addDeadline(nowMillis, protectionHorizon)
	if snapshot, recorded := invocation.MatchingEligibilityFrom(s.ctx); recorded &&
		snapshot.DeploymentEnabled && snapshot.DeploymentGeneration <= 0 {
		return false, invocation.Claim{}, 0,
			errors.New("nats: coordinated invocation claim has no deployment generation")
	}
	claimGeneration := s.matchingGeneration()

	err = s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
		started = false
		claim = invocation.Claim{}
		wait = 0
		if record.SettlementAuthorized {
			if entry, exists := record.Invocations[invocationID]; exists &&
				entry.Phase == phaseExhausted {
				claim = invocation.Claim{Attempt: entry.Attempt}
			}
			return false, nil
		}
		entry, exists := record.Invocations[invocationID]
		if exists {
			if !s.markerGenerationReadable(entry) {
				return false, fmt.Errorf("nats: invocation %q has an unproven or newer deployment generation", invocationID)
			}
			switch markerOf(entry, nowMillis) {
			case markerProtected:
				claim = invocation.Claim{Attempt: entry.Attempt}
				wait = waitMillis(entry.DeadlineMillis, nowMillis)
				return false, nil
			case markerComplete:
				claim = invocation.Claim{}
				return false, nil
			case markerExhausted:
				claim = invocation.Claim{Attempt: entry.Attempt}
				return false, nil
			case markerEligible:
				started = true
				claim = invocation.Claim{Attempt: entry.Attempt + 1, Token: token}
				record.Invocations[invocationID] = stateInvocation{
					Attempt:              claim.Attempt,
					Token:                token,
					Phase:                phaseRunning,
					DeadlineMillis:       deadlineMillis,
					DeploymentGeneration: claimGeneration,
				}
				return true, nil
			}
		}
		started = true
		claim = invocation.Claim{Attempt: 1, Token: token}
		record.Invocations[invocationID] = stateInvocation{
			Attempt:              1,
			Token:                token,
			Phase:                phaseRunning,
			DeadlineMillis:       deadlineMillis,
			DeploymentGeneration: claimGeneration,
		}
		return true, nil
	})
	if err != nil {
		s.log.Debug("Invocation state: try-start failed; claim not confirmed; leaving pending",
			"invocation", invocationID, "error", err)
		return false, invocation.Claim{}, 0, err
	}
	return started, claim, wait, nil
}

func (s *invocationState) MarkComplete(invocationID string, claim invocation.Claim) bool {
	if !claim.Valid() {
		return false
	}
	completed := false
	err := s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
		completed = false
		entry, exists := record.Invocations[invocationID]
		if !exists {
			return false, nil
		}
		switch entry.Phase {
		case phaseComplete:
			completed = true
			return false, nil
		case phaseExhausted:
			return false, nil
		case phaseRunning, phaseFailed:
			if entry.Attempt != claim.Attempt || entry.Token != claim.Token {
				return false, nil
			}
			record.Invocations[invocationID] = stateInvocation{
				Phase:                phaseComplete,
				DeploymentGeneration: entry.DeploymentGeneration,
			}
			completed = true
			return true, nil
		default:
			return false, errStateCorrupt(entry.Phase)
		}
	})
	if err != nil {
		s.log.Warn("Invocation state: mark failed; message will be re-run later",
			"invocation", invocationID, "error", err)
		return false
	}
	return completed
}

func (s *invocationState) RecordFailure(
	invocationID string, claim invocation.Claim, backoff time.Duration,
) bool {
	if !claim.Valid() {
		return false
	}
	nowMillis := s.now().UnixMilli()
	deadlineMillis := addDeadline(nowMillis, backoff)
	recorded := false
	err := s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
		recorded = false
		entry, exists := record.Invocations[invocationID]
		if !exists {
			return false, nil
		}
		switch entry.Phase {
		case phaseRunning, phaseFailed:
			if entry.Attempt != claim.Attempt || entry.Token != claim.Token {
				return false, nil
			}
			entry.Phase = phaseFailed
			entry.DeadlineMillis = deadlineMillis
			record.Invocations[invocationID] = entry
			recorded = true
			return true, nil
		case phaseComplete, phaseExhausted:
			return false, nil
		default:
			return false, errStateCorrupt(entry.Phase)
		}
	})
	if err != nil {
		s.log.Warn(
			"Invocation state: record failure failed; leaving field as-is (eligible immediately)",
			"invocation", invocationID, "error", err)
		return false
	}
	return recorded
}

func (s *invocationState) MarkExhausted(invocationID string, claim invocation.Claim) bool {
	if !claim.Valid() {
		return false
	}
	exhausted := false
	err := s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
		exhausted = false
		entry, exists := record.Invocations[invocationID]
		if !exists {
			return false, nil
		}
		switch entry.Phase {
		case phaseRunning, phaseFailed:
			if entry.Attempt != claim.Attempt || entry.Token != claim.Token {
				return false, nil
			}
			entry.Phase = phaseExhausted
			entry.DeadlineMillis = 0
			record.Invocations[invocationID] = entry
			exhausted = true
			return true, nil
		case phaseComplete, phaseExhausted:
			return false, nil
		default:
			return false, errStateCorrupt(entry.Phase)
		}
	})
	if err != nil {
		s.log.Warn("Invocation state: mark exhausted failed",
			"invocation", invocationID, "error", err)
		return false
	}
	return exhausted
}

func (s *invocationState) ClaimClassification() (bool, error) {
	claimed := false
	err := s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
		claimed = false
		if record.Classified || record.SettlementAuthorized {
			return false, nil
		}
		record.Classified = true
		claimed = true
		return true, nil
	})
	if err != nil {
		s.log.Debug("Invocation state: classification claim failed; not counting event",
			"error", err)
		return false, err
	}
	return claimed, nil
}

func (s *invocationState) TraceReference(invocationID string) string {
	record, _, exists, err := s.readRecord(s.ctx)
	if err != nil {
		s.log.Debug("Invocation state: trace reference read failed; no link",
			"invocation", invocationID, "error", err)
		return ""
	}
	if !exists {
		return ""
	}
	return record.Traces[invocationID]
}

func (s *invocationState) RecordTrace(invocationID, lineage string) {
	if lineage == "" {
		return
	}
	err := s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
		if record.SettlementAuthorized || record.Traces[invocationID] == lineage {
			return false, nil
		}
		record.Traces[invocationID] = lineage
		return true, nil
	})
	if err != nil {
		s.log.Debug("Invocation state: trace record failed; retry will not link",
			"invocation", invocationID, "error", err)
	}
}

func (s *invocationState) ScheduleDescriptor() (invocation.ScheduleDescriptor, bool) {
	record, _, exists, err := s.readRecord(s.ctx)
	if err != nil {
		s.log.Debug(
			"Invocation state: schedule descriptor read failed; resolving current template",
			"error", err)
		return invocation.ScheduleDescriptor{}, false
	}
	if !exists || record.Descriptor == nil {
		return invocation.ScheduleDescriptor{}, false
	}
	return descriptorFromState(record.Descriptor), true
}

// ScheduleRejection reads the persisted terminal schedule rejection kind
// without claiming or writing anything. A missing record or zero rejection is
// ScheduleRejectionNone; a read or decode error is returned so the caller leaves
// the message pending.
func (s *invocationState) ScheduleRejection() (invocation.ScheduleRejection, error) {
	record, _, exists, err := s.readRecord(s.ctx)
	if err != nil {
		s.log.Debug(
			"Invocation state: schedule rejection read failed; leaving pending",
			"error", err)
		return invocation.ScheduleRejectionNone, err
	}
	if !exists {
		return invocation.ScheduleRejectionNone, nil
	}
	if record.Rejection < invocation.ScheduleRejectionNone ||
		record.Rejection > invocation.ScheduleRejectionInvalid {
		return invocation.ScheduleRejectionNone, fmt.Errorf(
			"nats: invocation state has unknown schedule rejection %d", record.Rejection)
	}
	return record.Rejection, nil
}

func (s *invocationState) TryStartScheduled(
	desc invocation.ScheduleDescriptor,
	protectionMargin time.Duration,
	rejection invocation.ScheduleRejection,
	invocationFor func(invocation.ScheduleDescriptor) string,
) (invocation.ScheduleAdmission, error) {
	if invocationFor == nil {
		return invocation.ScheduleAdmission{}, errors.New(
			"nats: schedule admission requires an invocation mapping")
	}
	if rejection < invocation.ScheduleRejectionNone ||
		rejection > invocation.ScheduleRejectionInvalid {
		return invocation.ScheduleAdmission{}, fmt.Errorf(
			"nats: unknown schedule rejection %d", rejection)
	}
	if snapshot, recorded := invocation.MatchingEligibilityFrom(s.ctx); recorded &&
		snapshot.DeploymentEnabled && snapshot.DeploymentGeneration <= 0 {
		return invocation.ScheduleAdmission{}, errors.New(
			"nats: coordinated schedule claim has no deployment generation")
	}
	token, err := newStateToken()
	if err != nil {
		return invocation.ScheduleAdmission{}, err
	}
	nowMillis := s.now().UnixMilli()
	proposed := desc
	var admission invocation.ScheduleAdmission

	err = s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
		admission = invocation.ScheduleAdmission{}
		if record.SettlementAuthorized {
			candidate, err := authorizedScheduleAdmission(*record, invocationFor)
			if err != nil {
				return false, err
			}
			admission = candidate
			return false, nil
		}
		if rejection != invocation.ScheduleRejectionNone {
			if record.Rejection != invocation.ScheduleRejectionNone {
				admission = rejectedAdmission(record.Rejection)
				return false, nil
			}
			if record.Descriptor == nil {
				if candidate, ok := markerAdmission(record); ok {
					admission = candidate
					return false, nil
				}
				record.Rejection = rejection
				admission = rejectedAdmission(rejection)
				return true, nil
			}
			proposed = descriptorFromState(record.Descriptor)
			rejection = invocation.ScheduleRejectionNone
		}
		if record.Rejection != invocation.ScheduleRejectionNone {
			admission = rejectedAdmission(record.Rejection)
			return false, nil
		}
		if record.Descriptor != nil {
			proposed = descriptorFromState(record.Descriptor)
		}
		invocationID := invocationFor(proposed)
		if invocationID == "" {
			return false, errors.New("nats: schedule admission produced an empty invocation")
		}
		entry, exists := record.Invocations[invocationID]
		if exists {
			if !s.markerGenerationReadable(entry) {
				return false, fmt.Errorf(
					"nats: invocation %q has an unproven or newer deployment generation",
					invocationID)
			}
			switch markerOf(entry, nowMillis) {
			case markerProtected:
				admission = invocation.ScheduleAdmission{
					Claim:      invocation.Claim{Attempt: entry.Attempt},
					Wait:       waitMillis(entry.DeadlineMillis, nowMillis),
					Descriptor: proposed,
				}
				return false, nil
			case markerComplete:
				admission = invocation.ScheduleAdmission{Descriptor: proposed}
				return false, nil
			case markerExhausted:
				admission = invocation.ScheduleAdmission{
					Claim:      invocation.Claim{Attempt: entry.Attempt},
					Descriptor: proposed,
				}
				return false, nil
			case markerEligible:
				attempt := entry.Attempt + 1
				if record.Descriptor == nil {
					record.Descriptor = stateDescriptorFromInvocation(proposed)
				}
				record.Invocations[invocationID] = stateInvocation{
					Attempt:              attempt,
					Token:                token,
					Phase:                phaseRunning,
					DeadlineMillis:       addDeadline(nowMillis, saturatingAdd(proposed.Timeout, protectionMargin)),
					DeploymentGeneration: s.matchingGeneration(),
				}
				admission = invocation.ScheduleAdmission{
					Started:    true,
					Claim:      invocation.Claim{Attempt: attempt, Token: token},
					Descriptor: proposed,
				}
				return true, nil
			}
		}
		if record.Descriptor == nil {
			record.Descriptor = stateDescriptorFromInvocation(proposed)
		}
		record.Invocations[invocationID] = stateInvocation{
			Attempt:              1,
			Token:                token,
			Phase:                phaseRunning,
			DeadlineMillis:       addDeadline(nowMillis, saturatingAdd(proposed.Timeout, protectionMargin)),
			DeploymentGeneration: s.matchingGeneration(),
		}
		admission = invocation.ScheduleAdmission{
			Started:    true,
			Claim:      invocation.Claim{Attempt: 1, Token: token},
			Descriptor: proposed,
		}
		return true, nil
	})
	if err != nil {
		s.log.Debug(
			"Invocation state: scheduled try-start failed; claim not confirmed; leaving pending",
			"error", err)
		return invocation.ScheduleAdmission{}, err
	}
	return admission, nil
}

func (s *invocationState) ReserveScheduleRejection(
	kind invocation.ScheduleRejection,
) (invocation.ScheduleAdmission, error) {
	if kind != invocation.ScheduleRejectionObsolete &&
		kind != invocation.ScheduleRejectionInvalid {
		return invocation.ScheduleAdmission{}, errNoScheduleRejection
	}
	var admission invocation.ScheduleAdmission
	err := s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
		admission = invocation.ScheduleAdmission{}
		if record.Rejection != invocation.ScheduleRejectionNone {
			admission = rejectedAdmission(record.Rejection)
			return false, nil
		}
		if candidate, ok := markerAdmission(record); ok {
			admission = candidate
			return false, nil
		}
		if record.SettlementAuthorized {
			return false, nil
		}
		record.Rejection = kind
		admission = rejectedAdmission(kind)
		return true, nil
	})
	if err != nil {
		s.log.Debug(
			"Invocation state: schedule rejection reservation failed; leaving pending",
			"error", err)
		return invocation.ScheduleAdmission{}, err
	}
	return admission, nil
}

// readRecord loads the latest record and its revision. A missing key is not an
// error: it means the delivery has no state yet.
func (s *invocationState) readRecord(
	ctx context.Context,
) (stateRecord, uint64, bool, error) {
	data, revision, err := s.store.get(ctx, s.key)
	if errors.Is(err, errStateKeyNotFound) {
		return emptyStateRecord(), 0, false, nil
	}
	if err != nil {
		return stateRecord{}, 0, false, err
	}
	record, err := decodeStateRecord(data)
	if err != nil {
		return stateRecord{}, 0, false, err
	}
	return record, revision, true, nil
}

// mutate applies one transition and writes it with a revision CAS. On a
// conflict it re-reads and re-applies, bounded; cancellation stops the loop.
// A false change result skips the write, so read-only decisions never bump the
// record revision.
func (s *invocationState) mutate(
	ctx context.Context, apply func(*stateRecord) (bool, error),
) error {
	release, err := s.locks.acquire(ctx, s.key)
	if err != nil {
		return err
	}
	defer release()
	for range maxStateCASAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		record, revision, exists, err := s.readRecord(ctx)
		if err != nil {
			return err
		}
		changed, err := apply(&record)
		if err != nil {
			return err
		}
		if !changed {
			return nil
		}
		data, err := encodeStateRecord(record)
		if err != nil {
			return err
		}
		if exists {
			_, err = s.store.update(ctx, s.key, data, revision)
		} else {
			_, err = s.store.create(ctx, s.key, data)
		}
		if err == nil {
			return nil
		}
		if errors.Is(err, errStateConflict) {
			continue
		}
		return err
	}
	return fmt.Errorf(
		"nats: invocation state %q: revision compare-and-set did not converge after %d attempts",
		s.key, maxStateCASAttempts)
}

type markerKind int

const (
	markerEligible markerKind = iota
	markerProtected
	markerComplete
	markerExhausted
)

func markerOf(entry stateInvocation, nowMillis int64) markerKind {
	switch entry.Phase {
	case phaseComplete:
		return markerComplete
	case phaseExhausted:
		return markerExhausted
	case phaseRunning, phaseFailed:
		if nowMillis < entry.DeadlineMillis {
			return markerProtected
		}
		return markerEligible
	default:
		return markerProtected
	}
}

// markerAdmission resolves an occurrence whose admission is not owned by the
// caller: active → pending, exhausted → the still-owed invocations, complete →
// the success tail. The second result is false when the caller may reserve.
func markerAdmission(record *stateRecord) (invocation.ScheduleAdmission, bool) {
	var active, complete bool
	for _, entry := range record.Invocations {
		switch entry.Phase {
		case phaseRunning, phaseFailed:
			active = true
		case phaseComplete:
			complete = true
		}
	}
	if active {
		return invocation.ScheduleAdmission{InFlight: true}, true
	}
	if exhausted := exhaustedInvocations(record); len(exhausted) > 0 {
		return invocation.ScheduleAdmission{ExhaustedInvocations: exhausted}, true
	}
	for _, entry := range record.Invocations {
		if entry.Phase == phaseExhausted {
			return invocation.ScheduleAdmission{InFlight: true}, true
		}
	}
	if complete {
		return invocation.ScheduleAdmission{}, true
	}
	if record.Descriptor != nil {
		return invocation.ScheduleAdmission{InFlight: true}, true
	}
	return invocation.ScheduleAdmission{}, false
}

func rejectedAdmission(kind invocation.ScheduleRejection) invocation.ScheduleAdmission {
	return invocation.ScheduleAdmission{Rejected: true, Rejection: kind}
}

// authorizedScheduleAdmission reports the terminal outcome of an already
// settlement-authorized schedule record without pinning, reserving, or
// claiming anything. Non-terminal phases and a descriptor whose mapped
// invocation is missing fail closed instead of looking like an ordinary
// terminal admission.
func authorizedScheduleAdmission(
	record stateRecord,
	invocationFor func(invocation.ScheduleDescriptor) string,
) (invocation.ScheduleAdmission, error) {
	for name, entry := range record.Invocations {
		if entry.Phase != phaseComplete && entry.Phase != phaseExhausted {
			return invocation.ScheduleAdmission{}, fmt.Errorf(
				"nats: settlement-authorized invocation %q has non-terminal phase %q",
				name, entry.Phase)
		}
	}
	if record.Rejection != invocation.ScheduleRejectionNone {
		return rejectedAdmission(record.Rejection), nil
	}
	if record.Descriptor == nil {
		if candidate, ok := markerAdmission(&record); ok {
			return candidate, nil
		}
		return invocation.ScheduleAdmission{}, errors.New(
			"nats: settlement-authorized schedule state has no descriptor or invocation marker")
	}
	proposed := descriptorFromState(record.Descriptor)
	invocationID := invocationFor(proposed)
	if invocationID == "" {
		return invocation.ScheduleAdmission{},
			errors.New("nats: schedule admission produced an empty invocation")
	}
	entry, exists := record.Invocations[invocationID]
	if !exists {
		return invocation.ScheduleAdmission{}, fmt.Errorf(
			"nats: settlement-authorized descriptor is missing invocation %q",
			invocationID)
	}
	switch entry.Phase {
	case phaseComplete:
		return invocation.ScheduleAdmission{Descriptor: proposed}, nil
	case phaseExhausted:
		return invocation.ScheduleAdmission{
			Claim:      invocation.Claim{Attempt: entry.Attempt},
			Descriptor: proposed,
		}, nil
	default:
		return invocation.ScheduleAdmission{}, fmt.Errorf(
			"nats: settlement-authorized invocation %q has non-terminal phase %q",
			invocationID, entry.Phase)
	}
}

func waitMillis(deadlineMillis, nowMillis int64) time.Duration {
	if deadlineMillis <= nowMillis {
		return 0
	}
	delta := deadlineMillis - nowMillis
	if delta > int64(math.MaxInt64/time.Millisecond) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(delta) * time.Millisecond
}

func addDeadline(nowMillis int64, duration time.Duration) int64 {
	if duration < 0 {
		duration = 0
	}
	delta := duration.Milliseconds()
	if delta > math.MaxInt64-nowMillis {
		return math.MaxInt64
	}
	return nowMillis + delta
}

func saturatingAdd(a, b time.Duration) time.Duration {
	if a < 0 {
		a = 0
	}
	if b < 0 {
		b = 0
	}
	if a > time.Duration(math.MaxInt64)-b {
		return time.Duration(math.MaxInt64)
	}
	return a + b
}

func newStateToken() (string, error) {
	var raw [stateTokenBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("nats: generate invocation claim token: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

func errStateCorrupt(phase statePhase) error {
	return fmt.Errorf("nats: invocation state has unknown phase %q", phase)
}

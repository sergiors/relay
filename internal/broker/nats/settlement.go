package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	broker "relay/internal/broker"
	"relay/internal/dlq"
	"relay/internal/invocation"
)

type settlementFenceKey struct{}

func withSettlementFence(
	ctx context.Context, fence broker.DeploymentSettlementFence,
) context.Context {
	if fence == nil {
		return ctx
	}
	return context.WithValue(ctx, settlementFenceKey{}, fence)
}

func settlementFenceFrom(ctx context.Context) broker.DeploymentSettlementFence {
	fence, _ := ctx.Value(settlementFenceKey{}).(broker.DeploymentSettlementFence)
	return fence
}

// maxUncoveredExhaustions bounds the uncovered obligations one settlement
// refusal may surface to shared processing.
const maxUncoveredExhaustions = 1024

// uncoveredExhaustionsError reports that settlement authorization refused
// before persisting rows or committing authorization because canonical
// exhausted markers lacked required dead-letter rows. It carries the bounded
// uncovered obligations so shared processing can recover them and reauthorize.
type uncoveredExhaustionsError struct {
	Invocations []invocation.ExhaustedInvocation
}

func (e *uncoveredExhaustionsError) Error() string {
	return fmt.Sprintf(
		"nats: settlement authorization refused: %d exhausted invocation(s) are missing required dead-letter rows",
		len(e.Invocations))
}

func asUncoveredExhaustions(err error) ([]invocation.ExhaustedInvocation, bool) {
	var uncovered *uncoveredExhaustionsError
	if !errors.As(err, &uncovered) {
		return nil, false
	}
	return append([]invocation.ExhaustedInvocation(nil), uncovered.Invocations...), true
}

// State is the durable per-delivery handle returned by NewInvocationState and
// Backend.InvocationState. It embeds the broker-neutral invocation lifecycle
// contract and adds the NATS-specific transition that durably authorizes one
// delivery for settlement.
type State interface {
	invocation.State

	// AuthorizeSettlement validates that every recorded invocation is
	// terminal, persists the delivery's required dead-letter rows through
	// store, and then atomically records monotonic settlement authorization on
	// the delivery's single record. It reports whether authorization is now
	// durably in effect (including when an earlier call already recorded it). It
	// never acknowledges the source delivery: authorization only proves the
	// delivery is ready to be settled, while broker settlement remains separate.
	// A complete matching snapshot on the state context retires complete and
	// elapsed unprotected markers for unmatched invocations in the same CAS;
	// incomplete snapshots retire nothing and exhausted obligations remain.
	AuthorizeSettlement(store dlq.Store, entries []dlq.Entry) (bool, error)

	// SettlementAuthorized reports whether the delivery has already recorded
	// durable settlement authorization. A read failure or missing record fails
	// closed to false.
	SettlementAuthorized() bool
}

var _ State = (*invocationState)(nil)

// AuthorizeSettlement records durable, monotonic settlement authorization for
// this delivery. All recorded invocations must be terminal (complete or
// exhausted); an active running or retry-backoff marker, or a pinned schedule
// descriptor with no terminal invocation, refuses authorization because
// recoverable state remains. Every exhausted invocation must have a matching
// supplied dead-letter row with the same app/handler identity and handler
// attempt count, and every supplied real-invocation row must match an exhausted
// marker. A placeholder row with no invocation attribution is accepted only for
// a delivery that never reached a handler and must carry zero handler attempts;
// an invalid schedule rejection requires such a row, while an obsolete
// rejection accepts no rows. Every supplied row must belong to this delivery's
// stream/consumer/message identity and carry the stable delivery entry ID for
// its invocation (or empty placeholder invocation).
//
// An empty invocation record must carry either the event classification claim
// or a reserved schedule rejection: an untouched record has no evidence that
// any handler or rejection path ran, and malformed/pre-handler deliveries never
// claim classification.
//
// The supplied rows are persisted with SaveDLQEntry BEFORE the authorization
// flag is committed. A persistence failure returns an error and leaves the
// terminal handler state untouched so a later attempt can retry the same
// stable-ID rows idempotently. After authorization commits, no new claim can
// start and the flag is never cleared. When validation finds terminal exhausted
// markers without their required rows, it returns bounded uncovered obligations
// before persisting rows or committing authorization, so shared processing can
// recover them and reauthorize; this validation and the latest CAS remain
// authoritative for every supplied row.
//
// A complete, attested matching snapshot on the state context retires complete
// entries and elapsed (unprotected) running/failed entries for invocations
// absent from the matched set in the same CAS that records authorization, but
// only when the entry's admitting deployment generation is no newer than the
// snapshot's. Incomplete, absent, or unattested snapshots retire nothing;
// exhausted entries remain obligations, and matching, still-protected, or
// newer-generation claims keep refusing authorization. A configured settlement
// fence holds the shared-mode deployment desired lock across the authorization CAS
// and applies it only while the snapshot generation still equals the shared
// desired generation; otherwise authorization returns false and the delivery
// stays pending. Authorization is the settlement linearization point: once the
// CAS commits under the matching desired generation, later evidence/ack
// handling remains idempotent if the desired revision advances afterward.
func (s *invocationState) AuthorizeSettlement(
	store dlq.Store, entries []dlq.Entry,
) (bool, error) {
	delivery, err := deadLetterIdentityFor(s.identity)
	if err != nil {
		return false, err
	}
	entries = append([]dlq.Entry(nil), entries...)

	if len(entries) > 0 && store == nil {
		return false, errors.New("nats: settlement authorization requires a dead-letter store")
	}
	eligibility, hasEligibility := invocation.MatchingEligibilityFrom(s.ctx)
	fence := settlementFenceFrom(s.ctx)
	fenceRequired := fence != nil && hasEligibility &&
		(eligibility.DeploymentEnabled || eligibility.DeploymentGeneration > 0)
	runCommit := func(commit func() error) (bool, error) {
		if !fenceRequired {
			return true, commit()
		}
		return fence(s.ctx, eligibility.DeploymentGeneration, commit)
	}

	if len(entries) == 0 {
		record, _, exists, err := s.readRecord(s.ctx)
		if err != nil {
			return false, err
		}
		if exists && record.SettlementAuthorized {
			return true, nil
		}
		authorized := false
		applied, err := runCommit(func() error {
			return s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
				authorized = record.SettlementAuthorized
				if authorized {
					return false, nil
				}
				retired, err := validateSettlementAuthorizationWithEligibility(
					*record, delivery, entries, eligibility, s.now().UnixMilli())
				if err != nil {
					return false, err
				}
				for _, name := range retired {
					delete(record.Invocations, name)
				}
				record.SettlementAuthorized = true
				record.DLQPersistence = stateDLQNone
				authorized = true
				return true, nil
			})
		})
		if err != nil {
			return false, err
		}
		if !applied {
			return false, nil
		}
		return authorized, nil
	}

	record, _, exists, err := s.readRecord(s.ctx)
	if err != nil {
		return false, err
	}
	if !exists {
		record = emptyStateRecord()
	}
	if record.SettlementAuthorized {
		return true, nil
	}
	if _, err := validateSettlementAuthorizationWithEligibility(
		record, delivery, entries, eligibility, s.now().UnixMilli()); err != nil {
		return false, err
	}
	for _, entry := range entries {
		if _, err := store.SaveDLQEntry(s.ctx, entry); err != nil {
			return false, fmt.Errorf(
				"nats: persist settlement dead letter %q: %w", entry.ID, err)
		}
	}

	authorized := false
	applied, err := runCommit(func() error {
		return s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
			authorized = false
			if record.SettlementAuthorized {
				authorized = true
				return false, nil
			}
			retired, err := validateSettlementAuthorizationWithEligibility(
				*record, delivery, entries, eligibility, s.now().UnixMilli())
			if err != nil {
				return false, err
			}
			for _, name := range retired {
				delete(record.Invocations, name)
			}
			record.SettlementAuthorized = true
			if len(entries) > 0 {
				record.DLQPersistence = stateDLQRows
			} else {
				record.DLQPersistence = stateDLQNone
			}
			authorized = true
			return true, nil
		})
	})
	if err != nil {
		return false, err
	}
	if !applied {
		return false, nil
	}
	return authorized, nil
}

// SettlementAuthorized reads the durable authorization marker. State read
// errors and missing records are conservatively reported as not authorized.
func (s *invocationState) SettlementAuthorized() bool {
	record, _, exists, err := s.readRecord(s.ctx)
	if err != nil {
		s.log.Debug("Invocation state: settlement authorization read failed; treating as not authorized",
			"error", err)
		return false
	}
	return exists && record.SettlementAuthorized
}

// deadLetterIdentity is the canonical DLQ provenance expected for one NATS
// delivery, derived from the same transport identity used by DeliveryMessage.
type deadLetterIdentity struct {
	source     string
	group      string
	messageID  string
	deliveryID string
}

func deadLetterIdentityFor(identity MessageIdentity) (deadLetterIdentity, error) {
	if !identity.valid() {
		return deadLetterIdentity{}, fmt.Errorf(
			"nats: settlement authorization requires a scoped delivery identity with a resource generation, got %s",
			identity.String(),
		)
	}
	messageID := identity.String()
	return deadLetterIdentity{
		source:     identity.Stream,
		group:      identity.Consumer,
		messageID:  messageID,
		deliveryID: dlq.NewDeliveryID(identity.Stream, identity.Consumer, messageID),
	}, nil
}

// validateSettlementAuthorization enforces the terminality and dead-letter
// evidence requirements against one record with no matching eligibility, so no
// marker is retired. It is retained for callers that do not supply a matching
// snapshot.
func validateSettlementAuthorization(
	record stateRecord, delivery deadLetterIdentity, entries []dlq.Entry,
) error {
	_, err := validateSettlementAuthorizationWithEligibility(
		record, delivery, entries, invocation.MatchingEligibility{}, 0)
	return err
}

// validateSettlementAuthorizationWithEligibility enforces the terminality and
// dead-letter evidence requirements against one record. It is pure so both the
// preflight read and the CAS revalidation apply the exact same rules.
//
// When eligibility is complete, a complete marker or elapsed (unprotected)
// running/retry marker for an invocation absent from the matched set is
// returned in retired so the caller deletes it in the same CAS that records
// authorization. Exhausted markers always remain obligations, and a matching or
// still-protected claim refuses authorization. An incomplete or absent snapshot
// retires nothing.
func validateSettlementAuthorizationWithEligibility(
	record stateRecord,
	delivery deadLetterIdentity,
	entries []dlq.Entry,
	eligibility invocation.MatchingEligibility,
	nowMillis int64,
) ([]string, error) {
	if record.Descriptor != nil && len(record.Invocations) == 0 {
		return nil, fmt.Errorf(
			"nats: settlement authorization refused: pinned schedule descriptor has no terminal invocation")
	}
	if len(record.Invocations) == 0 && !record.Classified &&
		record.Rejection == invocation.ScheduleRejectionNone {
		return nil, fmt.Errorf(
			"nats: settlement authorization refused: unclassified empty invocation state has no schedule rejection evidence")
	}

	hasInvocations := len(record.Invocations) > 0
	covered := make(map[string]struct{}, len(entries))
	placeholderRows := 0
	for _, entry := range entries {
		invocationID, real, err := deadLetterInvocation(entry)
		if err != nil {
			return nil, err
		}
		if err := validateDeadLetterIdentity(delivery, entry, invocationID); err != nil {
			return nil, err
		}
		if !real {
			if hasInvocations {
				return nil, fmt.Errorf(
					"nats: settlement authorization refused: placeholder dead-letter entry %q targets an invoked delivery",
					entry.ID)
			}
			if entry.HandlerAttempts != 0 {
				return nil, fmt.Errorf(
					"nats: settlement authorization refused: placeholder dead-letter entry %q has %d handler attempts, want 0",
					entry.ID, entry.HandlerAttempts)
			}
			placeholderRows++
			continue
		}
		marker, ok := record.Invocations[invocationID]
		if !ok {
			return nil, fmt.Errorf(
				"nats: settlement authorization refused: dead-letter entry %q has no invocation marker %q",
				entry.ID, invocationID)
		}
		if marker.Phase != phaseExhausted {
			return nil, fmt.Errorf(
				"nats: settlement authorization refused: dead-letter entry %q targets %s invocation %q",
				entry.ID, marker.Phase, invocationID)
		}
		if marker.Attempt != entry.HandlerAttempts {
			return nil, fmt.Errorf(
				"nats: settlement authorization refused: dead-letter entry %q attempt %d does not match exhausted attempt %d for %q",
				entry.ID, entry.HandlerAttempts, marker.Attempt, invocationID)
		}
		covered[invocationID] = struct{}{}
	}

	switch record.Rejection {
	case invocation.ScheduleRejectionNone:
	case invocation.ScheduleRejectionInvalid:
		if placeholderRows == 0 {
			return nil, fmt.Errorf(
				"nats: settlement authorization refused: invalid schedule rejection is missing its dead-letter row")
		}
	case invocation.ScheduleRejectionObsolete:
		if len(entries) > 0 {
			return nil, fmt.Errorf(
				"nats: settlement authorization refused: obsolete schedule rejection has no dead-letter row")
		}
	default:
		return nil, fmt.Errorf(
			"nats: settlement authorization refused: unknown schedule rejection %d",
			record.Rejection,
		)
	}

	var uncovered []invocation.ExhaustedInvocation
	var retired []string
	retireEligible := eligibility.RetirementAuthorized()
	for name, marker := range record.Invocations {
		if !eligibility.AllowsMarkerGeneration(marker.DeploymentGeneration) {
			return nil, fmt.Errorf(
				"nats: settlement authorization refused: invocation %q has invalid deployment generation %d",
				name, marker.DeploymentGeneration)
		}
		canRetire := retireEligible && !eligibility.Contains(name) &&
			canonicalInvocationName(name)
		switch marker.Phase {
		case phaseComplete:
			if canRetire {
				if err := validateRetirementGeneration(
					name, marker.DeploymentGeneration, eligibility); err != nil {
					return nil, err
				}
				retired = append(retired, name)
			}
			continue
		case phaseExhausted:
			if _, ok := covered[name]; ok {
				continue
			}
			app, handler, ok := strings.Cut(name, "/")
			if !ok || app == "" || handler == "" || strings.HasPrefix(name, "__") {
				return nil, fmt.Errorf(
					"nats: settlement authorization refused: exhausted invocation %q is not a canonical identity",
					name)
			}
			uncovered = append(uncovered, invocation.ExhaustedInvocation{
				App:      app,
				Handler:  handler,
				Attempts: marker.Attempt,
			})
		case phaseRunning, phaseFailed:
			if canRetire && nowMillis >= marker.DeadlineMillis {
				if err := validateRetirementGeneration(
					name, marker.DeploymentGeneration, eligibility); err != nil {
					return nil, err
				}
				retired = append(retired, name)
				continue
			}
			return nil, fmt.Errorf(
				"nats: settlement authorization refused: invocation %q still has recoverable %s state",
				name, marker.Phase)
		default:
			return nil, errStateCorrupt(marker.Phase)
		}
	}
	if len(uncovered) > 0 {
		if len(uncovered) > maxUncoveredExhaustions {
			return nil, fmt.Errorf(
				"nats: settlement authorization refused: %d uncovered exhausted invocations exceed bound %d",
				len(uncovered), maxUncoveredExhaustions)
		}
		slices.SortFunc(uncovered, func(a, b invocation.ExhaustedInvocation) int {
			return strings.Compare(a.Invocation(), b.Invocation())
		})
		return nil, &uncoveredExhaustionsError{Invocations: uncovered}
	}
	remaining := len(record.Invocations) - len(retired)
	if record.Descriptor != nil && remaining == 0 {
		return nil, fmt.Errorf(
			"nats: settlement authorization refused: pinned schedule descriptor has no terminal invocation")
	}
	if remaining == 0 && !record.Classified &&
		record.Rejection == invocation.ScheduleRejectionNone {
		return nil, fmt.Errorf(
			"nats: settlement authorization refused: unclassified empty invocation state has no schedule rejection evidence")
	}
	slices.Sort(retired)
	return retired, nil
}

// validateRetirementGeneration refuses retiring a marker whose admitting
// deployment generation is newer than the attested matching snapshot.
func validateRetirementGeneration(
	name string, markerGeneration int64, eligibility invocation.MatchingEligibility,
) error {
	if eligibility.AllowsMarkerGeneration(markerGeneration) {
		return nil
	}
	if eligibility.DeploymentGeneration <= 0 {
		return fmt.Errorf(
			"nats: settlement authorization refused: invocation %q was admitted by deployment generation %d but the matching snapshot is local",
			name, markerGeneration)
	}
	if markerGeneration <= 0 {
		return fmt.Errorf(
			"nats: settlement authorization refused: invocation %q has local generation but matching generation is %d",
			name, eligibility.DeploymentGeneration)
	}
	return fmt.Errorf(
		"nats: settlement authorization refused: invocation %q was admitted by newer deployment generation %d than matching generation %d",
		name, markerGeneration, eligibility.DeploymentGeneration)
}

// canonicalInvocationName reports whether name is a well-formed
// "<app>/<handler>" invocation identity that settlement may converge.
func canonicalInvocationName(name string) bool {
	if name == "" || strings.HasPrefix(name, "__") {
		return false
	}
	app, handler, ok := strings.Cut(name, "/")
	return ok && app != "" && handler != ""
}

// validateDeadLetterIdentity binds one row to this delivery and requires its
// stable entry ID to match the row's invocation (empty for a placeholder).
func validateDeadLetterIdentity(
	delivery deadLetterIdentity, entry dlq.Entry, invocationID string,
) error {
	if entry.Source != delivery.source ||
		entry.SourceGroup != delivery.group ||
		entry.SourceMessageID != delivery.messageID ||
		entry.DeliveryID != delivery.deliveryID {
		return fmt.Errorf(
			"nats: settlement authorization refused: dead-letter entry %q does not belong to delivery %s",
			entry.ID, delivery.messageID,
		)
	}
	expectedID := dlq.NewIDForDelivery(delivery.deliveryID, invocationID)
	if entry.ID != expectedID {
		label := invocationID
		if label == "" {
			label = "<placeholder>"
		}
		return fmt.Errorf(
			"nats: settlement authorization refused: dead-letter entry %q is not the stable entry for invocation %s",
			entry.ID, label,
		)
	}
	return nil
}

// deadLetterInvocation resolves one row's invocation attribution. A row with no
// attribution is a placeholder for a delivery that never reached a handler.
func deadLetterInvocation(entry dlq.Entry) (string, bool, error) {
	placeholderApp := entry.App == "" || entry.App == dlq.NoHandler
	placeholderHandler := entry.Handler == "" || entry.Handler == dlq.NoHandler
	if placeholderApp && placeholderHandler {
		return "", false, nil
	}
	if placeholderApp || placeholderHandler {
		return "", false, fmt.Errorf(
			"nats: settlement authorization refused: dead-letter entry %q has incomplete invocation attribution",
			entry.ID)
	}
	return entry.App + "/" + entry.Handler, true, nil
}

// AuthorizeSettlement binds the message identity to its durable record and
// authorizes settlement, persisting any required dead-letter rows first. The
// identity must belong to the resource generation this backend bound, so a stale
// handle from a replaced resource cannot authorize anything.
func (b *Backend) AuthorizeSettlement(
	ctx context.Context,
	message TransportMessage,
	logger *slog.Logger,
	store dlq.Store,
	entries []dlq.Entry,
) (bool, error) {
	if err := b.validateDeliveryIdentity(message.Identity); err != nil {
		return false, err
	}
	kv, err := b.ensureKV(ctx)
	if err != nil {
		return false, err
	}
	state := newInvocationStateForIdentity(
		ctx, jetStreamStateStore{kv: kv}, message.Identity, logger)
	return state.AuthorizeSettlement(store, entries)
}

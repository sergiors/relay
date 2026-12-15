package nats

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// maxCleanupKeysPerPass bounds the KV keys one terminal-state compaction pass
// examines. Keys arrive from a streamed iterator, so the pass never materializes
// the bucket and foreign keys cannot make it scan without bound.
const maxCleanupKeysPerPass = 1000

// StateCleanup summarizes one explicit terminal invocation-state compaction
// pass. It reports only Relay-owned delivery keys; keys without Relay's prefix
// are never read or rewritten because the bucket is operator-owned.
type StateCleanup struct {
	// Disabled reports that retention resolves to zero or negative, so no scan
	// happened and no record is eligible.
	Disabled bool
	// Scanned is the number of Relay-owned record keys examined.
	Scanned int
	// Compacted is the number of settled records reduced to a durable
	// settlement receipt.
	Compacted int
	// Retained is the number of settled records still inside the retention
	// window, plus existing receipts that need no rewrite.
	Retained int
	// Preserved is the number of records kept unchanged because they are not
	// provably terminal, settlement-authorized, evidenced, or readable.
	// Preserving is always the conservative outcome.
	Preserved int
}

// cleanupKeyLister streams bucket keys without materializing them. The caller
// must stop it once its budget is reached.
type cleanupKeyLister interface {
	Keys() <-chan string
	Stop() error
}

// cleanupStore is the narrow streaming and state surface terminal compaction
// needs. It deliberately has no delete operation: a record is never removed.
type cleanupStore interface {
	stateStore
	list(ctx context.Context, filter string) (cleanupKeyLister, error)
}

// stateKeyFilter is the server-side key filter for Relay-owned delivery records.
// JetStream applies it to the bucket's backing subjects, so operator keys never
// enter the cleanup stream or consume its bounded scan budget.
const stateKeyFilter = stateKeyPrefix + ".>"

// CleanupInvocationState compacts settled delivery records whose confirmed
// settlement evidence is at least Config.InvocationRetention old. It is an
// explicit component operation: nothing in this package schedules it, and it
// never acknowledges, publishes, dispatches, or deletes workload.
//
// A record is compacted only when its key belongs to this package's delivery
// prefix and round-trips to the identity carried by its evidence, it decodes as
// a valid record, settlement is authorized, and confirmed acknowledgment
// evidence is older than the retention window. The key and the evidence must
// name the same resource generation, so compaction never rewards state that
// crosses a replacement boundary, and a key without a known generation — such as
// one written by an earlier version of this key grammar — is preserved untouched.
// Compaction drops trace lineages
// and terminal claim tokens/deadlines and marks a SettledReceipt, while keeping
// settlement authorization, acknowledgment intent and evidence, the pinned
// schedule descriptor, and terminal invocation markers. Every other record is
// preserved: unsettled, unauthorized, intent-only, malformed, foreign, or
// unreadable records stay authoritative for native JetStream redelivery and
// dead-letter reconciliation.
//
// Relay never deletes these keys. A stale handle for an already settled
// delivery can outlive its ACK; if the record were removed, the next claim would
// start at attempt one, resurrecting terminal state and dropping the evidence
// reconciliation depends on. The receipt keeps authorization and evidence
// authoritative, so every stale-handle transition fails closed and settlement
// stays idempotent. Reclaiming keys is therefore an operator bucket-lifecycle
// decision that must recreate the bucket with its source, never a per-record
// deletion.
//
// Compaction is a revision compare-and-set: a record changed by another writer
// is re-evaluated instead of being overwritten, and a record that is no longer
// eligible is preserved. Retention resolves to Config.InvocationRetention
// (DefaultInvocationRetention when nil). Zero or negative disables compaction
// explicitly and reports StateCleanup.Disabled. A failed listing is returned;
// per-record read or decode anomalies preserve the record and are logged, so one
// bad key never blocks the rest of the pass.
func (b *Backend) CleanupInvocationState(ctx context.Context) (StateCleanup, error) {
	retention := b.config.invocationRetention()
	if retention <= 0 {
		return StateCleanup{Disabled: true}, nil
	}
	store, err := b.cleanupStore(ctx)
	if err != nil {
		return StateCleanup{}, err
	}
	cleanup := stateCleanup{
		store:     store,
		retention: retention,
		now:       time.Now,
		log:       b.log,
	}
	return cleanup.run(ctx)
}

// cleanupStore binds the invocation-state bucket and returns the compacting
// adapter. The bucket is looked up lazily and cached by ensureKV; cleanup never
// creates or deletes it.
func (b *Backend) cleanupStore(ctx context.Context) (cleanupStore, error) {
	kv, err := b.ensureKV(ctx)
	if err != nil {
		return nil, err
	}
	return jetStreamStateStore{kv: kv}, nil
}

// stateCleanup performs one bounded terminal-state compaction pass.
type stateCleanup struct {
	store     cleanupStore
	retention time.Duration
	now       func() time.Time
	log       *slog.Logger
}

func (c stateCleanup) run(ctx context.Context) (StateCleanup, error) {
	var result StateCleanup
	lister, err := c.store.list(ctx, stateKeyFilter)
	if err != nil {
		return result, fmt.Errorf("nats: list invocation state: %w", err)
	}
	defer func() { _ = lister.Stop() }()

	seen := make(map[string]struct{}, maxCleanupKeysPerPass)
	visited := 0
	for key := range lister.Keys() {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if visited >= maxCleanupKeysPerPass {
			_ = lister.Stop()
			break
		}
		visited++
		if !strings.HasPrefix(key, stateKeyPrefix+".") {
			continue
		}
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		result.Scanned++
		if err := c.compactOne(ctx, key, &result); err != nil {
			return result, err
		}
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	return result, nil
}

func (c stateCleanup) compactOne(
	ctx context.Context, key string, result *StateCleanup,
) error {
	identity, err := parseInvocationStateKey(key)
	if err != nil {
		result.Preserved++
		c.log.Debug("NATS state cleanup: record preserved",
			"key", key, "reason", err)
		return nil
	}
	state := newInvocationState(
		ctx, c.store, key, c.log, WithClock(c.now))
	outcome := cleanupPreserve
	reason := ""
	err = state.mutate(ctx, func(record *stateRecord) (bool, error) {
		outcome, reason = c.eligibility(record, identity)
		if outcome != cleanupCompact {
			return false, nil
		}
		compactSettledRecord(record)
		return true, nil
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		result.Preserved++
		c.log.Warn("NATS state cleanup: record read or write failed; preserving it",
			"key", key, "error", err)
		return nil
	}
	switch outcome {
	case cleanupCompact:
		result.Compacted++
	case cleanupRetain:
		result.Retained++
	default:
		result.Preserved++
		if reason != "" {
			c.log.Debug("NATS state cleanup: record preserved",
				"key", key, "reason", reason)
		}
	}
	return nil
}

// cleanupDecision is the conservative outcome for one record: compact only a
// provably settled and expired record, retain a settled record still inside its
// window (or an existing receipt), and preserve anything else.
type cleanupDecision int

const (
	cleanupPreserve cleanupDecision = iota
	cleanupRetain
	cleanupCompact
)

// eligibility decides whether one record may be compacted into its settlement
// receipt. Anything not provably eligible is preserved; the reason is diagnostic
// only. The check runs inside the compare-and-set, so eligibility is evaluated
// against the latest committed record after every conflict.
func (c stateCleanup) eligibility(
	record *stateRecord, identity MessageIdentity,
) (cleanupDecision, string) {
	if record.SettledReceipt {
		return cleanupRetain, ""
	}
	if !record.SettlementAuthorized || record.AckEvidence == nil {
		return cleanupPreserve, "delivery is not durably settled"
	}
	if !record.AckEvidence.matchesDelivery(identity) {
		return cleanupPreserve, "evidence does not belong to the record key"
	}
	ackedAt := record.AckEvidence.AckedAtMillis
	nowMillis := c.now().UnixMilli()
	if ackedAt <= 0 || ackedAt > nowMillis {
		return cleanupPreserve, "evidence time is not usable"
	}
	if nowMillis-ackedAt < c.retention.Milliseconds() {
		return cleanupRetain, ""
	}
	return cleanupCompact, ""
}

// compactSettledRecord reduces an already settled record to its durable
// settlement receipt. It keeps every field a later decision depends on:
// authorization, acknowledgment intent and evidence, the pinned schedule
// descriptor, any schedule rejection, and terminal invocation markers. Only
// retry-time detail is dropped: trace lineages, plus complete markers' claim
// tokens and deadlines (exhausted markers keep their token because their
// canonical form requires one).
func compactSettledRecord(record *stateRecord) {
	record.SettledReceipt = true
	record.Traces = nil
	for name, entry := range record.Invocations {
		if entry.Phase != phaseComplete {
			continue
		}
		entry.Token = ""
		entry.DeadlineMillis = 0
		record.Invocations[name] = entry
	}
}

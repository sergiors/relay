package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// maxCleanupKeysPerPass bounds the Relay-owned KV entries (live revisions and
// deletion markers) one terminal-state expiry pass examines. The backing-stream
// subject filter skips operator keys, and the per-backend cursor lets later
// passes continue instead of restarting at the oldest record.
const maxCleanupKeysPerPass = 1000

// StateCleanup summarizes one explicit terminal invocation-state expiry pass.
// It reports only Relay-owned delivery keys; keys without Relay's prefix are
// never read or rewritten because the bucket is operator-owned.
type StateCleanup struct {
	// Disabled reports that retention resolves to zero or negative, so no scan
	// happened and no record is eligible.
	Disabled bool
	// Scanned is the number of Relay-owned record keys examined.
	Scanned int
	// Deleted is the number of settled records removed after their confirmed
	// settlement evidence exceeded the retention window.
	Deleted int
	// Retained is the number of settled records still inside the retention
	// window.
	Retained int
	// Preserved is the number of records kept unchanged because they are not
	// provably terminal, settlement-authorized, evidenced, or readable.
	// Preserving is always the conservative outcome.
	Preserved int
	// Purged is the number of Relay-owned deletion markers purged from the
	// backing stream. Each purge removes only that exact key's marker and
	// older revisions, never a newer revision or another key.
	Purged int
	// EnumerationDuration is the cumulative time spent enumerating backing-
	// stream revisions (lastRevision and nextRevision) during this pass.
	EnumerationDuration time.Duration
	// RecordReadDuration is the cumulative time spent reading invocation-state
	// records (cleanupStore.get), including CAS conflict retries.
	RecordReadDuration time.Duration
	// RecordDeleteDuration is the cumulative time spent on conditional record
	// deletes (cleanupStore.delete), including conflict attempts.
	RecordDeleteDuration time.Duration
	// MarkerPurgeDuration is the cumulative time spent on exact-subject marker
	// purges (cleanupStore.purgeMarker).
	MarkerPurgeDuration time.Duration
}

// cleanupRevision is one Relay-owned backing-stream revision observed by the
// marker sweep. DeleteMarker reports a KV delete or purge tombstone.
type cleanupRevision struct {
	Key          string
	Revision     uint64
	DeleteMarker bool
}

// cleanupStore is the narrow revision-sweep, state, conditional-delete, and
// exact-subject purge surface terminal expiry needs.
type cleanupStore interface {
	get(ctx context.Context, key string) (value []byte, revision uint64, err error)
	delete(ctx context.Context, key string, revision uint64) error
	lastRevision(ctx context.Context) (uint64, error)
	nextRevision(ctx context.Context, after uint64) (cleanupRevision, bool, error)
	purgeMarker(ctx context.Context, key string, revision uint64) error
}

// stateKeyFilter is the server-side key filter for Relay-owned delivery records.
// JetStream applies it to the bucket's backing subjects, so operator keys and
// earlier key grammars never enter the cleanup sweep or consume its budget.
const stateKeyFilter = stateKeyPrefix + ".>"

// CleanupInvocationState removes settled delivery records whose confirmed
// settlement evidence is at least Config.InvocationRetention old, and reclaims
// their deletion markers from the backing stream. It is an explicit component
// operation: nothing in this package schedules it, and it never acknowledges,
// publishes, dispatches, changes stream or bucket configuration, or deletes
// workload.
//
// A record is eligible only when its key belongs to this package's delivery
// prefix and round-trips to the identity carried by its evidence, it decodes as
// a valid record, settlement is authorized, and confirmed acknowledgment
// evidence is older than the retention window. The key and the evidence must
// name the same resource generation, so cleanup never removes or rewards state
// that crosses a replacement boundary. Noncanonical or malformed keys are
// preserved untouched. Every other record is preserved: unresolved, unsettled,
// unauthorized, intent-only, malformed, foreign, or unreadable records stay
// authoritative for native JetStream redelivery and dead-letter reconciliation.
// Pending state therefore remains durable indefinitely; only confirmed terminal
// state is subject to expiry.
//
// Expiry is a revision compare-and-set delete: the record is read with its
// revision and deleted with that revision as a precondition, so a record
// changed by another writer is re-evaluated instead of being removed. This
// matches the Redis backend's terminal TTL window. Within the window, terminal
// markers and settlement authorization make stale same-generation transitions
// fail closed. After the record is gone, a stale same-generation handle observes
// no record and behaves like an untouched delivery, exactly as a Redis handle
// whose terminal hash expired does; generation fencing cannot distinguish that
// handle. Dead-letter reconciliation can prove settlement from the record only
// while it exists; after expiry inspection reports Unknown and preserves rows,
// which is the same conservative outcome as an expired Redis ACK receipt for a
// bodyless delivery.
//
// Each pass inspects at most maxCleanupKeysPerPass Relay-owned backing
// stream revisions, continuing from a per-backend revision cursor stored across
// passes and wrapping for the next cycle when it reaches the end of the stream.
// Passes are serialized on the backend, while records changed by another node's
// pass or writer still conflict and re-evaluate. Delete and purge tombstones for
// valid Relay-owned delivery keys are reclaimed with a stream purge filtered to
// that exact key subject and bounded by the exclusive sequence immediately after
// the marker; newer revisions of the key, other keys, operator keys, and
// malformed keys are left untouched. The bucket stream is
// used as-is and never recreated or reconfigured.
//
// Retention resolves to Config.InvocationRetention (DefaultInvocationRetention
// when nil). Zero or negative disables expiry explicitly and reports
// StateCleanup.Disabled. A failed stream read is returned; per-record read,
// decode, delete, or marker-purge anomalies preserve the record or marker and
// are logged, so one bad entry never blocks the rest of the pass.
func (b *Backend) CleanupInvocationState(ctx context.Context) (StateCleanup, error) {
	retention := b.config.invocationRetention()
	if retention <= 0 {
		return StateCleanup{Disabled: true}, nil
	}
	store, err := b.cleanupStore(ctx)
	if err != nil {
		return StateCleanup{}, err
	}
	return b.cleanupPass(ctx, store, retention)
}

// cleanupPass serializes one terminal-state expiry pass against this backend so
// cursor advancement and marker purges do not race another local pass.
func (b *Backend) cleanupPass(
	ctx context.Context, store cleanupStore, retention time.Duration,
) (StateCleanup, error) {
	b.cleanupMu.Lock()
	defer b.cleanupMu.Unlock()
	cleanup := stateCleanup{
		store:     store,
		retention: retention,
		now:       time.Now,
		log:       b.log,
		cursor:    &b.cleanupCursor,
		locks:     &b.stateLocks,
	}
	return cleanup.run(ctx)
}

// cleanupStore binds the invocation-state bucket and its backing stream. Both
// are looked up lazily and never created, recreated, or reconfigured.
func (b *Backend) cleanupStore(ctx context.Context) (cleanupStore, error) {
	kv, err := b.ensureKV(ctx)
	if err != nil {
		return nil, err
	}
	binding, err := b.lookupKV(ctx)
	if err != nil {
		return nil, err
	}
	stream, err := b.js.Stream(ctx, binding.streamCfg.Name)
	if err != nil {
		return nil, fmt.Errorf(
			"nats: invocation state stream %q: %w",
			binding.streamCfg.Name, redactedError(err))
	}
	bucket := binding.status.Bucket()
	return jetStreamCleanupStore{
		jetStreamStateStore: jetStreamStateStore{
			kv: kv, locks: &b.stateLocks,
		},
		stream:        stream,
		subjectPrefix: "$KV." + bucket + ".",
		subjectFilter: "$KV." + bucket + "." + stateKeyFilter,
	}, nil
}

// stateCleanup performs one bounded terminal-state expiry pass.
type stateCleanup struct {
	store     cleanupStore
	retention time.Duration
	now       func() time.Time
	log       *slog.Logger
	cursor    *uint64
	locks     *stateMutationLocks
}

func (c stateCleanup) run(ctx context.Context) (StateCleanup, error) {
	var result StateCleanup
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if c.locks == nil {
		c.locks = stateMutationLocksFrom(c.store)
	}
	if c.locks == nil {
		c.locks = &stateMutationLocks{}
	}
	enumerationStart := time.Now()
	last, err := c.store.lastRevision(ctx)
	result.EnumerationDuration += time.Since(enumerationStart)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return result, ctxErr
		}
		return result, fmt.Errorf("nats: list invocation state: %w", err)
	}
	if last == 0 {
		c.setCursor(0)
		return result, nil
	}
	cursor := c.currentCursor()
	if cursor >= last {
		cursor = 0
		c.setCursor(0)
	}

	seen := make(map[string]struct{}, maxCleanupKeysPerPass)
	for range maxCleanupKeysPerPass {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		enumerationStart := time.Now()
		entry, found, err := c.store.nextRevision(ctx, cursor)
		result.EnumerationDuration += time.Since(enumerationStart)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return result, ctxErr
			}
			return result, fmt.Errorf("nats: list invocation state: %w", err)
		}
		if !found || entry.Revision > last {
			c.setCursor(0)
			return result, nil
		}
		if entry.Revision <= cursor {
			return result, fmt.Errorf(
				"nats: state cleanup: revision scan did not advance past %d",
				cursor)
		}
		cursor = entry.Revision
		if entry.DeleteMarker {
			if err := c.purgeMarker(ctx, entry, &result); err != nil {
				return result, err
			}
			c.setCursor(cursor)
			continue
		}
		if !strings.HasPrefix(entry.Key, stateKeyPrefix+".") {
			c.setCursor(cursor)
			continue
		}
		if _, duplicate := seen[entry.Key]; duplicate {
			c.setCursor(cursor)
			continue
		}
		seen[entry.Key] = struct{}{}
		result.Scanned++
		if err := c.expireOne(ctx, entry.Key, &result); err != nil {
			return result, err
		}
		c.setCursor(cursor)
	}
	if cursor >= last {
		c.setCursor(0)
	}
	return result, nil
}

func (c stateCleanup) currentCursor() uint64 {
	if c.cursor == nil {
		return 0
	}
	return *c.cursor
}

func (c stateCleanup) setCursor(revision uint64) {
	if c.cursor != nil {
		*c.cursor = revision
	}
}

func (c stateCleanup) purgeMarker(
	ctx context.Context, entry cleanupRevision, result *StateCleanup,
) error {
	if !strings.HasPrefix(entry.Key, stateKeyPrefix+".") {
		return nil
	}
	if _, err := parseInvocationStateKey(entry.Key); err != nil {
		c.log.Debug("NATS state cleanup: deletion marker preserved",
			"key", entry.Key, "reason", err)
		return nil
	}
	purgeStart := time.Now()
	err := c.store.purgeMarker(ctx, entry.Key, entry.Revision)
	result.MarkerPurgeDuration += time.Since(purgeStart)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		c.log.Warn("NATS state cleanup: deletion marker purge failed; preserving it",
			"key", entry.Key, "error", err)
		return nil
	}
	result.Purged++
	return nil
}

func (c stateCleanup) expireOne(
	ctx context.Context, key string, result *StateCleanup,
) error {
	identity, err := parseInvocationStateKey(key)
	if err != nil {
		result.Preserved++
		c.log.Debug("NATS state cleanup: record preserved",
			"key", key, "reason", err)
		return nil
	}
	release, err := c.locks.acquire(ctx, key)
	if err != nil {
		return err
	}
	defer release()
	for range maxStateCASAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		readStart := time.Now()
		data, revision, err := c.store.get(ctx, key)
		result.RecordReadDuration += time.Since(readStart)
		if errors.Is(err, errStateKeyNotFound) {
			result.Preserved++
			return nil
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			result.Preserved++
			c.log.Warn("NATS state cleanup: record read failed; preserving it",
				"key", key, "error", err)
			return nil
		}
		record, err := decodeStateRecord(data)
		if err != nil {
			result.Preserved++
			c.log.Debug("NATS state cleanup: record preserved",
				"key", key, "reason", err)
			return nil
		}
		decision, reason := c.eligibility(record, identity)
		switch decision {
		case cleanupRetain:
			result.Retained++
			return nil
		case cleanupPreserve:
			result.Preserved++
			if reason != "" {
				c.log.Debug("NATS state cleanup: record preserved",
					"key", key, "reason", reason)
			}
			return nil
		case cleanupDelete:
			deleteStart := time.Now()
			err := c.store.delete(ctx, key, revision)
			result.RecordDeleteDuration += time.Since(deleteStart)
			if err == nil {
				result.Deleted++
				return nil
			}
			if errors.Is(err, errStateConflict) {
				continue
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			result.Preserved++
			c.log.Warn("NATS state cleanup: record delete failed; preserving it",
				"key", key, "error", err)
			return nil
		default:
			return fmt.Errorf("nats: state cleanup: unexpected decision %d", decision)
		}
	}
	result.Preserved++
	c.log.Warn("NATS state cleanup: record retained after revision conflicts",
		"key", key)
	return nil
}

// cleanupDecision is the conservative outcome for one record: delete only a
// provably settled and expired record, retain a settled record still inside its
// window, and preserve anything else.
type cleanupDecision int

const (
	cleanupPreserve cleanupDecision = iota
	cleanupRetain
	cleanupDelete
)

// eligibility decides whether one record may be removed after expiry. Anything
// not provably eligible is preserved; the reason is diagnostic only. The check
// runs before every conditional delete attempt, so eligibility is re-evaluated
// against the latest committed record after every conflict.
func (c stateCleanup) eligibility(
	record stateRecord, identity MessageIdentity,
) (cleanupDecision, string) {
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
	return cleanupDelete, ""
}

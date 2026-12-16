package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// maxCleanupKeysPerPass bounds the KV keys one terminal-state expiry pass
// examines. Keys arrive from a streamed iterator, so the pass never materializes
// the bucket and foreign keys cannot make it scan without bound.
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
}

// cleanupKeyLister streams bucket keys without materializing them. The caller
// must stop it once its budget is reached.
type cleanupKeyLister interface {
	Keys() <-chan string
	Stop() error
}

// cleanupStore is the narrow streaming, state, and conditional-delete surface
// terminal expiry needs.
type cleanupStore interface {
	stateStore
	list(ctx context.Context, filter string) (cleanupKeyLister, error)
	delete(ctx context.Context, key string, revision uint64) error
}

// stateKeyFilter is the server-side key filter for Relay-owned delivery records.
// JetStream applies it to the bucket's backing subjects, so operator keys never
// enter the cleanup stream or consume its bounded scan budget.
const stateKeyFilter = stateKeyPrefix + ".>"

// CleanupInvocationState removes settled delivery records whose confirmed
// settlement evidence is at least Config.InvocationRetention old. It is an
// explicit component operation: nothing in this package schedules it, and it
// never acknowledges, publishes, dispatches, or deletes workload.
//
// A record is eligible only when its key belongs to this package's delivery
// prefix and round-trips to the identity carried by its evidence, it decodes as
// a valid record, settlement is authorized, and confirmed acknowledgment
// evidence is older than the retention window. The key and the evidence must
// name the same resource generation, so cleanup never removes or rewards state
// that crosses a replacement boundary, and a key without a known generation —
// such as one written by an earlier version of this key grammar — is preserved
// untouched. Every other record is preserved: unresolved, unsettled,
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
// bodyless delivery. Retention resolves to Config.InvocationRetention
// (DefaultInvocationRetention when nil). Zero or negative disables expiry
// explicitly and reports StateCleanup.Disabled. A failed listing is returned;
// per-record read, decode, or delete anomalies preserve the record and are
// logged, so one bad key never blocks the rest of the pass.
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

// cleanupStore binds the invocation-state bucket and returns the expiring
// adapter. The bucket is looked up lazily and cached by ensureKV; cleanup never
// creates or deletes it.
func (b *Backend) cleanupStore(ctx context.Context) (cleanupStore, error) {
	kv, err := b.ensureKV(ctx)
	if err != nil {
		return nil, err
	}
	return jetStreamStateStore{kv: kv}, nil
}

// stateCleanup performs one bounded terminal-state expiry pass.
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
		if err := c.expireOne(ctx, key, &result); err != nil {
			return result, err
		}
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	return result, nil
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
	for range maxStateCASAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, revision, err := c.store.get(ctx, key)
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
			err := c.store.delete(ctx, key, revision)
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

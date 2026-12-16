package nats

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
)

// stateStore is the narrow compare-and-set surface the invocation state needs.
// It keeps the lifecycle logic independent of the JetStream client so the
// contract is unit-testable without a server, while the production adapter
// wraps one key-value bucket already bound by the backend.
type stateStore interface {
	get(ctx context.Context, key string) (value []byte, revision uint64, err error)
	create(ctx context.Context, key string, value []byte) (revision uint64, err error)
	update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error)
}

var (
	// errStateKeyNotFound means the delivery has no durable state yet.
	errStateKeyNotFound = errors.New("nats: invocation state key not found")
	// errStateConflict means another writer advanced the record revision. Every
	// caller re-reads and re-evaluates instead of overwriting it.
	errStateConflict = errors.New("nats: invocation state revision conflict")
)

// jetStreamStateStore adapts a bound key-value bucket to stateStore. Reads and
// writes use the bucket's revision compare-and-set, so each delivery record has
// exactly one authoritative version.
type jetStreamStateStore struct {
	kv jetstream.KeyValue
}

func (s jetStreamStateStore) get(ctx context.Context, key string) ([]byte, uint64, error) {
	entry, err := s.kv.Get(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, 0, errStateKeyNotFound
		}
		return nil, 0, fmt.Errorf("nats: invocation state read %q: %w", key, redactedError(err))
	}
	if entry.Operation() != jetstream.KeyValuePut {
		return nil, 0, fmt.Errorf(
			"nats: invocation state %q holds a %s marker; expected a value",
			key, entry.Operation(),
		)
	}
	return append([]byte(nil), entry.Value()...), entry.Revision(), nil
}

func (s jetStreamStateStore) create(ctx context.Context, key string, value []byte) (uint64, error) {
	revision, err := s.kv.Create(ctx, key, value)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyExists) {
			return 0, errStateConflict
		}
		return 0, fmt.Errorf("nats: invocation state create %q: %w", key, redactedError(err))
	}
	return revision, nil
}

func (s jetStreamStateStore) update(
	ctx context.Context, key string, value []byte, revision uint64,
) (uint64, error) {
	next, err := s.kv.Update(ctx, key, value, revision)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyRevisionMismatch) {
			return 0, errStateConflict
		}
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return 0, errStateConflict
		}
		return 0, fmt.Errorf("nats: invocation state update %q: %w", key, redactedError(err))
	}
	return next, nil
}

// delete removes a record only when its latest revision is still revision. The
// server's expected-last-subject-sequence check makes the delete conditional,
// so a concurrent write or another cleanup pass is reported as a conflict and
// re-evaluated rather than deleting state that changed since it was read.
func (s jetStreamStateStore) delete(
	ctx context.Context, key string, revision uint64,
) error {
	if revision == 0 {
		return errStateConflict
	}
	if err := s.kv.Delete(ctx, key, jetstream.LastRevision(revision)); err != nil {
		if errors.Is(err, jetstream.ErrKeyRevisionMismatch) ||
			errors.Is(err, jetstream.ErrKeyNotFound) {
			return errStateConflict
		}
		return fmt.Errorf("nats: invocation state delete %q: %w", key, redactedError(err))
	}
	return nil
}

// list opens a bounded key iterator over only Relay-owned records. The filter
// is evaluated by the server, so a bucket with many operator keys never streams
// them here and cannot consume the pass budget. Keys are streamed instead of
// materialized, and the caller still stops the lister at its own budget.
func (s jetStreamStateStore) list(
	ctx context.Context, filter string,
) (cleanupKeyLister, error) {
	lister, err := s.kv.ListKeysFiltered(ctx, filter)
	if errors.Is(err, jetstream.ErrNoKeysFound) {
		return emptyKeyLister{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("nats: invocation state keys: %w", redactedError(err))
	}
	return lister, nil
}

type emptyKeyLister struct{}

func (emptyKeyLister) Keys() <-chan string {
	closed := make(chan string)
	close(closed)
	return closed
}

func (emptyKeyLister) Stop() error { return nil }

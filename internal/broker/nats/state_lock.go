package nats

import (
	"context"
	"sync"
)

// stateMutationLocks coordinates local read-modify-write transitions for the
// same delivery record on one backend. The registry is owned by the Backend so
// sibling State handles created for consume, settlement authorization,
// settlement, and inspection share it; independent backends and processes
// still coordinate only through JetStream revision compare-and-set. Entries are
// reference counted and removed when their last holder or waiter releases them.
// Standalone NewInvocationState handles intentionally use private registries.
type stateMutationLocks struct {
	mu      sync.Mutex
	entries map[string]*stateMutationLock
}

type stateMutationLock struct {
	token chan struct{}
	refs  int
}

// acquire takes the local lock for one delivery key. Waiting observes ctx
// cancellation so a blocked local transition cannot outlive its context.
func (r *stateMutationLocks) acquire(
	ctx context.Context, key string,
) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	if r.entries == nil {
		r.entries = make(map[string]*stateMutationLock)
	}
	entry := r.entries[key]
	if entry == nil {
		entry = &stateMutationLock{token: make(chan struct{}, 1)}
		r.entries[key] = entry
	}
	entry.refs++
	r.mu.Unlock()

	select {
	case entry.token <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-entry.token
			r.release(key, entry)
			return nil, err
		}
		return func() {
			<-entry.token
			r.release(key, entry)
		}, nil
	case <-ctx.Done():
		r.release(key, entry)
		return nil, ctx.Err()
	}
}

func (r *stateMutationLocks) release(key string, entry *stateMutationLock) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry.refs--
	if entry.refs == 0 && r.entries[key] == entry {
		delete(r.entries, key)
	}
}

type stateMutationLockSource interface {
	stateMutationLocks() *stateMutationLocks
}

func stateMutationLocksFrom(store any) *stateMutationLocks {
	source, ok := store.(stateMutationLockSource)
	if !ok {
		return nil
	}
	return source.stateMutationLocks()
}

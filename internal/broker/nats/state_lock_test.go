package nats

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/testutil"
)

type coordinatedStateStore struct {
	stateStore
	locks *stateMutationLocks
}

func (s coordinatedStateStore) stateMutationLocks() *stateMutationLocks {
	return s.locks
}

type coordinatedCleanupStore struct {
	cleanupStore
	locks *stateMutationLocks
}

func (s coordinatedCleanupStore) stateMutationLocks() *stateMutationLocks {
	return s.locks
}

type gatedStateStore struct {
	*fakeStateStore
	key       string
	entered   chan struct{}
	release   chan struct{}
	enterOnce sync.Once
	gets      atomic.Int64
}

func (s *gatedStateStore) get(
	ctx context.Context, key string,
) ([]byte, uint64, error) {
	if key == s.key {
		s.gets.Add(1)
		s.enterOnce.Do(func() { close(s.entered) })
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	return s.fakeStateStore.get(ctx, key)
}

func lockRefs(locks *stateMutationLocks, key string) int {
	locks.mu.Lock()
	defer locks.mu.Unlock()
	entry := locks.entries[key]
	if entry == nil {
		return 0
	}
	return entry.refs
}

func lockEntryCount(locks *stateMutationLocks) int {
	locks.mu.Lock()
	defer locks.mu.Unlock()
	return len(locks.entries)
}

func waitForLockRefs(
	t *testing.T, locks *stateMutationLocks, key string, want int,
) {
	t.Helper()
	testutil.WaitFor(t, time.Second, "local mutation lock references", func() bool {
		return lockRefs(locks, key) == want
	})
}

func waitForLockEntries(t *testing.T, locks *stateMutationLocks, want int) {
	t.Helper()
	testutil.WaitFor(t, time.Second, "local mutation lock entries", func() bool {
		return lockEntryCount(locks) == want
	})
}

func TestStateMutationLocksCoordinateSiblingHandlesPerDelivery(t *testing.T) {
	keyA := invocationStateKey(MessageIdentity{
		Stream: "events", Consumer: "relay", Sequence: 1,
	})
	keyB := invocationStateKey(MessageIdentity{
		Stream: "events", Consumer: "relay", Sequence: 2,
	})
	gated := &gatedStateStore{
		fakeStateStore: newFakeStateStore(),
		key:            keyA,
		entered:        make(chan struct{}),
		release:        make(chan struct{}),
	}
	locks := &stateMutationLocks{}
	store := coordinatedStateStore{stateStore: gated, locks: locks}
	clock := func() time.Time { return time.Unix(1700000000, 0) }
	logger := testutil.DiscardLogger()

	holder := newInvocationState(
		context.Background(), store, keyA, logger, WithClock(clock))
	otherDelivery := newInvocationState(
		context.Background(), store, keyB, logger, WithClock(clock))

	type outcome struct {
		started bool
		err     error
	}
	firstDone := make(chan outcome, 1)
	go func() {
		started, _, _, err := holder.TryStart("app/run", time.Hour)
		firstDone <- outcome{started: started, err: err}
	}()
	select {
	case <-gated.entered:
	case <-time.After(time.Second):
		t.Fatal("holder never entered the state store")
	}

	started, _, _, err := otherDelivery.TryStart("app/run", time.Hour)
	if err != nil || !started {
		t.Fatalf("independent delivery TryStart = (%v, %v), want a claim "+
			"while another delivery is serialized", started, err)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	canceledSibling := newInvocationState(
		canceledCtx, store, keyA, logger, WithClock(clock))
	if _, _, _, err := canceledSibling.TryStart("app/run", time.Hour); !errors.Is(
		err, context.Canceled,
	) {
		t.Fatalf("sibling TryStart with canceled context = %v, want context.Canceled", err)
	}
	if gets := gated.gets.Load(); gets != 1 {
		t.Fatalf("state reads while sibling was blocked = %d, want 1", gets)
	}

	waitCtx, cancelWait := context.WithCancel(context.Background())
	defer cancelWait()
	waitingSibling := newInvocationState(
		waitCtx, store, keyA, logger, WithClock(clock))
	waiterDone := make(chan error, 1)
	go func() {
		_, _, _, err := waitingSibling.TryStart("app/run", time.Hour)
		waiterDone <- err
	}()
	waitForLockRefs(t, locks, keyA, 2)
	cancelWait()
	select {
	case err := <-waiterDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiting sibling TryStart = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled waiting sibling did not return")
	}
	if gets := gated.gets.Load(); gets != 1 {
		t.Fatalf("canceled waiter entered the store: reads = %d, want 1", gets)
	}

	close(gated.release)
	select {
	case got := <-firstDone:
		if got.err != nil || !got.started {
			t.Fatalf("holder TryStart = (%v, %v), want a claim", got.started, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("holder did not finish after release")
	}
	waitForLockEntries(t, locks, 0)
}

func TestStateMutationLocksCancellationAwareAndLifecycleBounded(t *testing.T) {
	locks := &stateMutationLocks{}
	ctx := context.Background()
	release, err := locks.acquire(ctx, "delivery")
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	waitCtx, cancel := context.WithCancel(ctx)
	waitDone := make(chan error, 1)
	go func() {
		waiterRelease, err := locks.acquire(waitCtx, "delivery")
		if err == nil {
			waiterRelease()
		}
		waitDone <- err
	}()
	waitForLockRefs(t, locks, "delivery", 2)
	cancel()
	select {
	case err := <-waitDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiting acquire = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("waiting acquire did not observe cancellation")
	}
	waitForLockRefs(t, locks, "delivery", 1)

	release()
	waitForLockEntries(t, locks, 0)

	preCanceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := locks.acquire(preCanceled, "other"); !errors.Is(
		err, context.Canceled,
	) {
		t.Fatalf("pre-canceled acquire = %v, want context.Canceled", err)
	}
	waitForLockEntries(t, locks, 0)
}

type conflictingCreateStore struct {
	*fakeStateStore
	creates atomic.Int64
}

func (s *conflictingCreateStore) create(
	context.Context, string, []byte,
) (uint64, error) {
	s.creates.Add(1)
	return 0, errStateConflict
}

func TestStateMutationLocalLockPreservesBoundedCASRetries(t *testing.T) {
	store := &conflictingCreateStore{fakeStateStore: newFakeStateStore()}
	locks := &stateMutationLocks{}
	state := newInvocationState(
		context.Background(),
		coordinatedStateStore{stateStore: store, locks: locks},
		invocationStateKey(MessageIdentity{
			Stream: "events", Consumer: "relay", Sequence: 9,
		}),
		testutil.DiscardLogger(),
	)
	started, _, _, err := state.TryStart("app/run", time.Hour)
	if err == nil || !strings.Contains(err.Error(), "did not converge after 16 attempts") {
		t.Fatalf("TryStart error = %v, want bounded CAS non-convergence", err)
	}
	if started {
		t.Fatal("bounded CAS failure reported a claim")
	}
	if creates := store.creates.Load(); creates != maxStateCASAttempts {
		t.Fatalf("CAS attempts = %d, want %d", creates, maxStateCASAttempts)
	}
	waitForLockEntries(t, locks, 0)
}

func TestCleanupExpireUsesLocalMutationLocks(t *testing.T) {
	base := newFakeCleanupStore()
	identity := cleanupIdentity(201)
	key := invocationStateKey(identity)
	base.put(t, key, settledRecord(t, identity, cleanupRetention+time.Hour))
	locks := &stateMutationLocks{}
	store := coordinatedCleanupStore{cleanupStore: base, locks: locks}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	release, err := locks.acquire(ctx, key)
	if err != nil {
		t.Fatalf("hold delivery lock: %v", err)
	}

	cleanupDone := make(chan error, 1)
	go func() {
		var cursor uint64
		cleanup := stateCleanup{
			store:     store,
			retention: cleanupRetention,
			now:       cleanupNow,
			log:       testutil.DiscardLogger(),
			cursor:    &cursor,
		}
		_, err := cleanup.run(ctx)
		cleanupDone <- err
	}()
	waitForLockRefs(t, locks, key, 2)
	cancel()
	select {
	case err := <-cleanupDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("blocked cleanup = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked cleanup did not observe cancellation")
	}
	if !base.has(key) {
		t.Fatal("blocked cleanup deleted the record")
	}
	release()
	waitForLockEntries(t, locks, 0)

	var cursor uint64
	result, err := stateCleanup{
		store:     store,
		retention: cleanupRetention,
		now:       cleanupNow,
		log:       testutil.DiscardLogger(),
		cursor:    &cursor,
	}.run(context.Background())
	if err != nil {
		t.Fatalf("cleanup after release = %v", err)
	}
	if result.Deleted != 1 || base.has(key) {
		t.Fatalf("cleanup after release = %+v, want the expired record deleted", result)
	}
	waitForLockEntries(t, locks, 0)
}

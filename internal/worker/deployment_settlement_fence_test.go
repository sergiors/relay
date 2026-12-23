//go:build !integration && !e2e

package worker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"relay/internal/state"
)

// fakeDeploymentDesiredLocker models state.WithDeploymentDesiredSharedLock with
// a one-slot lock channel, so tests can deterministically observe publication
// waiting behind an in-progress settlement commit. Concurrency between
// independent shared holders is covered against real PostgreSQL.
type fakeDeploymentDesiredLocker struct {
	lock      chan struct{}
	mu        sync.Mutex
	desired   state.DeploymentDesired
	found     bool
	lockCalls int
	events    []string
}

func newFakeDeploymentDesiredLocker(generation int64, found bool) *fakeDeploymentDesiredLocker {
	l := &fakeDeploymentDesiredLocker{lock: make(chan struct{}, 1)}
	l.lock <- struct{}{}
	l.desired = state.DeploymentDesired{Generation: generation}
	l.found = found
	return l
}

func (l *fakeDeploymentDesiredLocker) WithDeploymentDesiredSharedLock(
	ctx context.Context,
	fn func(desired state.DeploymentDesired, found bool) error,
) error {
	select {
	case <-l.lock:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { l.lock <- struct{}{} }()
	l.mu.Lock()
	l.lockCalls++
	desired, found := l.desired, l.found
	l.mu.Unlock()
	return fn(desired, found)
}

func (l *fakeDeploymentDesiredLocker) publish(
	generation int64, started, done chan<- struct{},
) {
	close(started)
	select {
	case <-l.lock:
	case <-time.After(time.Second):
		close(done)
		return
	}
	l.mu.Lock()
	l.desired.Generation = generation
	l.events = append(l.events, "publication")
	l.mu.Unlock()
	l.lock <- struct{}{}
	close(done)
}

func TestDeploymentSettlementFenceOrdersPublicationAfterCommit(t *testing.T) {
	locker := newFakeDeploymentDesiredLocker(2, true)
	fence := newDeploymentSettlementFence(locker, true)
	if fence == nil {
		t.Fatal("fence = nil, want coordinated fence")
	}

	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	fenceResult := make(chan bool, 1)
	fenceErr := make(chan error, 1)
	go func() {
		applied, err := fence(t.Context(), 2, func() error {
			close(commitStarted)
			<-releaseCommit
			locker.mu.Lock()
			locker.events = append(locker.events, "settlement-commit")
			locker.mu.Unlock()
			return nil
		})
		fenceResult <- applied
		fenceErr <- err
	}()
	<-commitStarted

	publishStarted := make(chan struct{})
	publishDone := make(chan struct{})
	go locker.publish(3, publishStarted, publishDone)
	<-publishStarted
	select {
	case <-publishDone:
		t.Fatal("publication completed while settlement commit held the desired lock")
	default:
	}

	close(releaseCommit)
	if !<-fenceResult || <-fenceErr != nil {
		t.Fatal("fence did not apply matching-generation commit")
	}
	<-publishDone

	locker.mu.Lock()
	events := append([]string(nil), locker.events...)
	locker.mu.Unlock()
	if len(events) != 2 ||
		events[0] != "settlement-commit" || events[1] != "publication" {
		t.Fatalf("ordering = %v, want [settlement-commit publication]", events)
	}
}

func TestDeploymentSettlementFenceRefusesAdvancedDesiredGeneration(t *testing.T) {
	locker := newFakeDeploymentDesiredLocker(3, true)
	fence := newDeploymentSettlementFence(locker, true)

	commits := 0
	applied, err := fence(t.Context(), 2, func() error {
		commits++
		return nil
	})
	if err != nil || applied {
		t.Fatalf("fence = (%v, %v), want (false, nil) for advanced desired generation", applied, err)
	}
	if commits != 0 {
		t.Fatalf("commit calls = %d, want 0", commits)
	}

	notFound := newFakeDeploymentDesiredLocker(0, false)
	applied, err = newDeploymentSettlementFence(notFound, true)(t.Context(), 2, func() error {
		commits++
		return nil
	})
	if err != nil || applied || commits != 0 {
		t.Fatalf("missing desired row = (%v, %v, commits %d), want refusal",
			applied, err, commits)
	}
}

// A local/standalone generation (0) or a malformed negative generation must be
// refused without consulting the shared desired row: the fence answers
// (false, nil) and never acquires the desired lock, so a broker settlement
// cannot spend a PostgreSQL round trip on a generation that can never match.
func TestDeploymentSettlementFenceRefusesNonPositiveGeneration(t *testing.T) {
	locker := newFakeDeploymentDesiredLocker(1, true)
	fence := newDeploymentSettlementFence(locker, true)

	for _, generation := range []int64{0, -1} {
		commits := 0
		applied, err := fence(t.Context(), generation, func() error {
			commits++
			return nil
		})
		if err != nil || applied || commits != 0 {
			t.Fatalf("generation %d = (%v, %v, commits %d), want (false, nil, 0)",
				generation, applied, err, commits)
		}
	}

	locker.mu.Lock()
	lockCalls := locker.lockCalls
	locker.mu.Unlock()
	if lockCalls != 0 {
		t.Fatalf("desired lock acquisitions = %d, want 0: a non-positive "+
			"generation must never consult the shared row", lockCalls)
	}
}

func TestDeploymentSettlementFencePropagatesCommitError(t *testing.T) {
	locker := newFakeDeploymentDesiredLocker(2, true)
	fence := newDeploymentSettlementFence(locker, true)
	commitErr := errors.New("broker commit failed")
	applied, err := fence(t.Context(), 2, func() error { return commitErr })
	if applied || !errors.Is(err, commitErr) {
		t.Fatalf("fence = (%v, %v), want applied false and commit error", applied, err)
	}
	if newDeploymentSettlementFence(locker, false) != nil {
		t.Fatal("standalone fence = non-nil, want nil")
	}
}

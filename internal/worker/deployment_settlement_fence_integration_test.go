//go:build integration

// Real-PostgreSQL serialization contract for the shared desired-generation
// settlement fence. It REQUIRES PostgreSQL at TEST_DATABASE_URI (the isolated
// per-test schema from testutil.NewState) and FAILS rather than skips when the
// database is unreachable, matching the repository integration convention.
package worker

import (
	"context"
	"sync"
	"testing"
	"time"

	"relay/internal/state"
	"relay/internal/testutil"
)

const settlementFenceRepo = "git@github.com:acme/r.git"

func settlementFenceRequest(commit string) state.DeploymentPublishRequest {
	return state.DeploymentPublishRequest{
		Desired: state.DeploymentDesired{
			Commit:     commit,
			Repository: settlementFenceRepo,
			Ref:        "main",
			Publisher:  "cli",
		},
		ExpectedGeneration: -1,
		AllowPinned:        true,
	}
}

// A desired publisher must serialize behind an in-progress settlement fence
// commit: the fence holds the shared-mode transaction-scoped advisory lock
// across its broker commit, and PublishDeploymentDesired takes the same lock
// exclusively, so the publication cannot commit until the fence commit
// finishes — and then advances the shared generation normally.
func TestIntegrationDesiredPublisherSerializesBehindSettlementFenceCommit(
	t *testing.T,
) {
	st := testutil.NewState(t)
	ctx := context.Background()

	seed, err := st.PublishDeploymentDesired(ctx,
		settlementFenceRequest("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"))
	if err != nil {
		t.Fatalf("seed publication: %v", err)
	}
	if !seed.Published || seed.Desired.Generation != 1 {
		t.Fatalf("seed = (%+v, published %v), want generation 1",
			seed.Desired, seed.Published)
	}

	fence := newDeploymentSettlementFence(st, true)
	if fence == nil {
		t.Fatal("fence = nil, want coordinated fence")
	}

	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseCommit:
		default:
			close(releaseCommit)
		}
	})
	fenceResult := make(chan bool, 1)
	fenceErr := make(chan error, 1)
	go func() {
		applied, err := fence(ctx, 1, func() error {
			close(commitStarted)
			<-releaseCommit
			return nil
		})
		fenceResult <- applied
		fenceErr <- err
	}()
	<-commitStarted

	type publishOutcome struct {
		result state.DeploymentPublishResult
		err    error
	}
	publishDone := make(chan publishOutcome, 1)
	go func() {
		result, err := st.PublishDeploymentDesired(ctx,
			settlementFenceRequest("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"))
		publishDone <- publishOutcome{result, err}
	}()

	select {
	case out := <-publishDone:
		t.Fatalf("publication completed while the fence held the desired lock: "+
			"(%+v, %v)", out.result, out.err)
	case <-time.After(300 * time.Millisecond):
	}

	close(releaseCommit)
	if applied := <-fenceResult; !applied {
		t.Fatal("fence = false, want the matching-generation commit applied")
	}
	if err := <-fenceErr; err != nil {
		t.Fatalf("fence: %v", err)
	}

	out := <-publishDone
	if out.err != nil {
		t.Fatalf("publication after fence release: %v", out.err)
	}
	if !out.result.Published || out.result.Desired.Generation != 2 {
		t.Fatalf("publication = (%+v, published %v), want generation 2",
			out.result.Desired, out.result.Published)
	}
}

// Independent settlements for the same generation must hold the fence
// concurrently: the fence takes shared-mode advisory locks, so one settlement's
// broker commit cannot serialize another settlement.
func TestIntegrationIndependentSettlementFencesRunConcurrently(t *testing.T) {
	st := testutil.NewState(t)
	ctx := context.Background()

	seed, err := st.PublishDeploymentDesired(ctx,
		settlementFenceRequest("cccccccccccccccccccccccccccccccccccccccc"))
	if err != nil {
		t.Fatalf("seed publication: %v", err)
	}
	if !seed.Published || seed.Desired.Generation != 1 {
		t.Fatalf("seed = (%+v, published %v), want generation 1",
			seed.Desired, seed.Published)
	}
	fence := newDeploymentSettlementFence(st, true)
	if fence == nil {
		t.Fatal("fence = nil, want coordinated fence")
	}

	const settlements = 2
	entered := make(chan int, settlements)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)

	type settlementOutcome struct {
		index   int
		applied bool
		err     error
	}
	results := make(chan settlementOutcome, settlements)
	for i := range settlements {
		go func(index int) {
			applied, err := fence(ctx, 1, func() error {
				entered <- index
				<-release
				return nil
			})
			results <- settlementOutcome{index: index, applied: applied, err: err}
		}(i)
	}
	for count := 0; count < settlements; count++ {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of %d settlement fences entered concurrently: "+
				"shared locks serialized", count, settlements)
		}
	}
	releaseAll()
	for range settlements {
		out := <-results
		if out.err != nil {
			t.Fatalf("settlement %d: %v", out.index, out.err)
		}
		if !out.applied {
			t.Fatalf("settlement %d was not applied, want applied", out.index)
		}
	}

	result, err := st.PublishDeploymentDesired(ctx,
		settlementFenceRequest("dddddddddddddddddddddddddddddddddddddddd"))
	if err != nil {
		t.Fatalf("publication after settlements: %v", err)
	}
	if !result.Published || result.Desired.Generation != 2 {
		t.Fatalf("publication = (%+v, published %v), want generation 2",
			result.Desired, result.Published)
	}
}

// Publish-before-settle: once a publication commits, a fence for the old
// generation refuses without running its commit, while the current generation
// applies normally.
func TestIntegrationSettlementFenceRefusesAfterPublication(t *testing.T) {
	st := testutil.NewState(t)
	ctx := context.Background()
	if seed, err := st.PublishDeploymentDesired(ctx,
		settlementFenceRequest("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")); err != nil || !seed.Published {
		t.Fatalf("seed publication = (%+v, %v), want published", seed, err)
	}
	next, err := st.PublishDeploymentDesired(ctx,
		settlementFenceRequest("ffffffffffffffffffffffffffffffffffffffff"))
	if err != nil {
		t.Fatalf("next publication: %v", err)
	}
	if !next.Published || next.Desired.Generation != 2 {
		t.Fatalf("next publication = (%+v, published %v), want generation 2",
			next.Desired, next.Published)
	}

	fence := newDeploymentSettlementFence(st, true)
	commits := 0
	applied, err := fence(ctx, 1, func() error {
		commits++
		return nil
	})
	if err != nil || applied || commits != 0 {
		t.Fatalf("stale fence = (%v, %v, commits %d), want (false, nil, 0)",
			applied, err, commits)
	}

	applied, err = fence(ctx, 2, func() error {
		commits++
		return nil
	})
	if err != nil || !applied || commits != 1 {
		t.Fatalf("current fence = (%v, %v, commits %d), want (true, nil, 1)",
			applied, err, commits)
	}
}

//go:build integration

// Real-PostgreSQL serialization contract for the shared desired-generation
// settlement fence. It REQUIRES PostgreSQL at TEST_DATABASE_URI (the isolated
// per-test schema from testutil.NewState) and FAILS rather than skips when the
// database is unreachable, matching the repository integration convention.
package worker

import (
	"context"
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
// commit: the fence holds the shared transaction-scoped advisory lock across
// its broker commit, and PublishDeploymentDesired takes the same lock, so the
// publication cannot commit until the fence commit finishes — and then
// advances the shared generation normally.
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

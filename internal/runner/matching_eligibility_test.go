//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/invocation"
	"relay/internal/testutil"
)

// TestHandleRecordsDeploymentGenerationAttestation pins that matching snapshots
// carry the registry's deployment generation and that convergence attestation
// is withheld until the reconciler attests that exact generation.
func TestHandleRecordsDeploymentGenerationAttestation(t *testing.T) {
	r := NewWithMetrics([]*PreparedApp{
		alwaysMatchFn(t, "alpha", &countingExecutor{}),
	}, testutil.DiscardLogger(), nil)
	r.Registry().SetDeploymentAuthorizationGeneration(2)

	ctx := invocation.WithMatchingScope(context.Background())
	if err := r.Handle(ctx, "m", map[string]any{"status": "ok"}); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	snapshot, ok := invocation.MatchingEligibilityFrom(ctx)
	if !ok {
		t.Fatal("Handle did not record a matching snapshot")
	}
	if snapshot.DeploymentGeneration != 2 || snapshot.DeploymentAttested {
		t.Fatalf("snapshot generation = (%d, attested %v), want (2, false) before attestation",
			snapshot.DeploymentGeneration, snapshot.DeploymentAttested)
	}
	if snapshot.RetirementAuthorized() {
		t.Fatal("unattested deployment snapshot must not authorize retirement")
	}

	r.Registry().AttestDeploymentGeneration(2)
	ctx = invocation.WithMatchingScope(context.Background())
	if err := r.Handle(ctx, "m", map[string]any{"status": "ok"}); err != nil {
		t.Fatalf("Handle after attestation = %v, want nil", err)
	}
	snapshot, _ = invocation.MatchingEligibilityFrom(ctx)
	if snapshot.DeploymentGeneration != 2 || !snapshot.DeploymentAttested ||
		!snapshot.RetirementAuthorized() {
		t.Fatalf("snapshot after attestation = %+v, want attested generation 2", snapshot)
	}

	// Installing a new authorization clears attestation and ignores a stale
	// attestation for the superseded generation.
	r.Registry().SetDeploymentAuthorizationGeneration(3)
	r.Registry().AttestDeploymentGeneration(2)
	ctx = invocation.WithMatchingScope(context.Background())
	if err := r.Handle(ctx, "m", map[string]any{"status": "ok"}); err != nil {
		t.Fatalf("Handle after new authorization = %v, want nil", err)
	}
	snapshot, _ = invocation.MatchingEligibilityFrom(ctx)
	if snapshot.DeploymentGeneration != 3 || snapshot.DeploymentAttested {
		t.Fatalf("snapshot after new authorization = %+v, want unattested generation 3", snapshot)
	}
}

// TestHandleRecordsMatchingEligibilityIncludingUnavailableAndPendingRules pins
// that the settlement eligibility snapshot is the full current matching view:
// active, unavailable, and pending-desired matches are all present, so an
// invocation that matched but could not execute is never mistaken for removed.
func TestHandleRecordsMatchingEligibilityIncludingUnavailableAndPendingRules(t *testing.T) {
	alpha := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		unavailableMatchFn(t, "beta"),
	}, testutil.DiscardLogger(), nil)
	r.Registry().SetPending("gamma", pendingApp("gamma", pendingTmplV1, t))

	prog := newFakeInvocationState()
	ctx := invocation.WithMatchingScope(
		brokerredis.WithInvocationState(context.Background(), prog))

	err := r.Handle(ctx, "m", map[string]any{"event_name": "created"})
	if !errors.Is(err, ErrAppUnavailable) {
		t.Fatalf("Handle = %v, want ErrAppUnavailable (unavailable/pending matches stay pending)", err)
	}
	snapshot, ok := invocation.MatchingEligibilityFrom(ctx)
	if !ok {
		t.Fatal("Handle did not record a matching snapshot")
	}
	if !snapshot.Complete {
		t.Fatal("matching snapshot Complete = false, want true for a full registry snapshot")
	}
	want := []string{
		"alpha/index.run",
		"beta/index.run",
		"gamma/handler.created",
	}
	if !slices.Equal(snapshot.Matched, want) {
		t.Fatalf("matched eligibility = %v, want %v", snapshot.Matched, want)
	}
	if betaExec := r.Registry().GetByName("beta"); betaExec == nil || betaExec.Prepared() != nil {
		t.Fatal("beta must remain unavailable in the registry")
	}
}

// TestHandleMarksNilTemplateSnapshotIncomplete pins the incomplete-snapshot
// guard: when a registered entry has no evaluable rules, absence from the
// matched set cannot prove removal, so the snapshot must not authorize
// retirement.
func TestHandleMarksNilTemplateSnapshotIncomplete(t *testing.T) {
	r := NewWithMetrics([]*PreparedApp{
		NewUnavailable(app.App{Name: "unknown"}),
	}, testutil.DiscardLogger(), nil)
	ctx := invocation.WithMatchingScope(context.Background())

	if err := r.Handle(ctx, "m", map[string]any{"event_name": "created"}); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	snapshot, ok := invocation.MatchingEligibilityFrom(ctx)
	if !ok {
		t.Fatal("Handle did not record a matching snapshot")
	}
	if snapshot.Complete {
		t.Fatal("matching snapshot Complete = true for a nil-template entry; absence cannot prove removal")
	}
	if len(snapshot.Matched) != 0 {
		t.Fatalf("matched eligibility = %v, want none", snapshot.Matched)
	}
}

// TestHandleRecordsCompleteEmptySnapshotWhenNothingMatches pins that a full
// matching evaluation with no matches records a COMPLETE empty snapshot, not
// an absent one: absence from the matched set is then authoritative proof at
// settlement that every prior marker belongs to a removed invocation.
func TestHandleRecordsCompleteEmptySnapshotWhenNothingMatches(t *testing.T) {
	rule := alwaysMatchRule(time.Second)
	rule.Pattern = app.Pattern{"event_name": {Alternatives: []app.Alternative{
		{Literal: &app.Literal{Value: "never"}},
	}}}
	r := NewWithMetrics([]*PreparedApp{
		buildFn(fnSpec{name: "alpha", rules: []app.EventRule{rule}}, &countingExecutor{}),
	}, testutil.DiscardLogger(), nil)
	ctx := invocation.WithMatchingScope(
		brokerredis.WithInvocationState(context.Background(), newFakeInvocationState()))

	if err := r.Handle(ctx, "m", map[string]any{"event_name": "created"}); err != nil {
		t.Fatalf("Handle = %v, want nil for an event that matches nothing", err)
	}
	snapshot, ok := invocation.MatchingEligibilityFrom(ctx)
	if !ok {
		t.Fatal("Handle did not record a matching snapshot")
	}
	if !snapshot.Complete || len(snapshot.Matched) != 0 {
		t.Fatalf("snapshot = (%+v, %v), want a complete empty snapshot",
			snapshot, ok)
	}
}

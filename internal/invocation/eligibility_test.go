package invocation

import (
	"context"
	"slices"
	"sync"
	"testing"
)

func TestMatchingEligibilityNormalized(t *testing.T) {
	snapshot := MatchingEligibility{
		Complete: true,
		Matched:  []string{"beta/index.run", "alpha/index.run", "beta/index.run"},
	}.Normalized()
	if !snapshot.Complete {
		t.Fatal("Complete = false, want true")
	}
	want := []string{"alpha/index.run", "beta/index.run"}
	if !slices.Equal(snapshot.Matched, want) {
		t.Fatalf("Matched = %v, want %v", snapshot.Matched, want)
	}
	if !snapshot.Contains("alpha/index.run") || snapshot.Contains("gamma/index.run") {
		t.Fatalf("Contains mismatch for %v", snapshot.Matched)
	}

	invalid := MatchingEligibility{
		Complete: true,
		Matched:  []string{"alpha/index.run", "not-an-invocation"},
	}.Normalized()
	if invalid.Complete {
		t.Fatal("Complete = true with a malformed matched identity; want false")
	}
	reserved := MatchingEligibility{Complete: true, Matched: []string{"__terminal"}}.Normalized()
	if reserved.Complete {
		t.Fatal("Complete = true with a reserved matched identity; want false")
	}

	negative := MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: -1,
	}.Normalized()
	if negative.Complete || negative.DeploymentGeneration != 0 {
		t.Fatalf("negative generation normalized to %+v, want cleared complete and generation 0", negative)
	}
}

func TestMatchingEligibilityDeploymentGenerationRules(t *testing.T) {
	local := MatchingEligibility{Complete: true}
	if !local.RetirementAuthorized() {
		t.Fatal("complete local snapshot must authorize retirement")
	}
	if !local.AllowsMarkerGeneration(0) || local.AllowsMarkerGeneration(1) {
		t.Fatal("local snapshot generation rules: want only generation-0 markers")
	}

	unattested := MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 2,
	}
	if unattested.RetirementAuthorized() {
		t.Fatal("unattested deployment snapshot must not authorize retirement")
	}
	deployedZero := MatchingEligibility{
		Complete:          true,
		DeploymentEnabled: true,
	}
	if deployedZero.RetirementAuthorized() {
		t.Fatal("coordinated deployment without an attested generation must not authorize retirement")
	}
	deployed := MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 2,
		DeploymentAttested:   true,
	}
	if !deployed.RetirementAuthorized() {
		t.Fatal("attested deployment snapshot must authorize retirement")
	}
	if !deployed.AllowsMarkerGeneration(1) || !deployed.AllowsMarkerGeneration(2) {
		t.Fatal("deployment snapshot must retire same-or-older generation markers")
	}
	if deployed.AllowsMarkerGeneration(3) {
		t.Fatal("deployment snapshot must not retire a newer generation marker")
	}
	if deployed.AllowsMarkerGeneration(0) {
		t.Fatal("deployment snapshot must fail closed on an unknown generation marker")
	}
}

func TestMatchingEligibilityScope(t *testing.T) {
	if _, ok := MatchingEligibilityFrom(context.Background()); ok {
		t.Fatal("MatchingEligibilityFrom(background) reported a snapshot")
	}
	// Recording without an installed scope must be a safe no-op.
	RecordMatchingEligibility(context.Background(), MatchingEligibility{Complete: true})

	scopeCtx := WithMatchingScope(context.Background())
	if _, ok := MatchingEligibilityFrom(scopeCtx); ok {
		t.Fatal("a fresh scope reported a recorded snapshot")
	}
	RecordMatchingEligibility(scopeCtx, MatchingEligibility{
		Complete: true,
		Matched:  []string{"beta/index.run", "alpha/index.run", "beta/index.run"},
	})
	got, ok := MatchingEligibilityFrom(scopeCtx)
	if !ok || !got.Complete || !slices.Equal(got.Matched, []string{"alpha/index.run", "beta/index.run"}) {
		t.Fatalf("recorded snapshot = (%+v, %v), want normalized complete snapshot", got, ok)
	}
	got.Matched[0] = "mutated"
	again, _ := MatchingEligibilityFrom(scopeCtx)
	if again.Matched[0] != "alpha/index.run" {
		t.Fatal("MatchingEligibilityFrom exposed mutable scope state")
	}

	preset := WithMatchingEligibility(context.Background(), MatchingEligibility{
		Complete: true,
		Matched:  []string{"alpha/index.run"},
	})
	if snap, ok := MatchingEligibilityFrom(preset); !ok || !snap.Complete ||
		!slices.Equal(snap.Matched, []string{"alpha/index.run"}) {
		t.Fatalf("preset snapshot = (%+v, %v), want complete {alpha/index.run}", snap, ok)
	}

	// Child scopes isolate their recorded snapshot from the parent.
	child := WithMatchingScope(scopeCtx)
	RecordMatchingEligibility(child, MatchingEligibility{Complete: true, Matched: []string{"child/index.run"}})
	if parent, _ := MatchingEligibilityFrom(scopeCtx); !parent.Contains("alpha/index.run") {
		t.Fatalf("child recording mutated parent scope: %+v", parent)
	}
}

// TestMatchingEligibilityScopeConcurrentRecordAndRead pins the scope's
// synchronization contract: settlement may read the delivery's snapshot while
// another goroutine records it, and every observed snapshot stays a
// normalized, isolated value. Run under the race detector this also proves the
// scope carries no data races.
func TestMatchingEligibilityScopeConcurrentRecordAndRead(t *testing.T) {
	ctx := WithMatchingScope(context.Background())
	writes := []MatchingEligibility{
		{Complete: true, Matched: []string{"alpha/index.run"}},
		{Complete: true},
		{Complete: false, Matched: []string{"beta/handler.run"}},
	}
	const iterations = 500

	var wg sync.WaitGroup
	for w := 0; w < len(writes); w++ {
		wg.Add(1)
		go func(snapshot MatchingEligibility) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				RecordMatchingEligibility(ctx, snapshot)
			}
		}(writes[w])
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				snapshot, ok := MatchingEligibilityFrom(ctx)
				if !ok {
					continue
				}
				if !slices.IsSorted(snapshot.Matched) {
					t.Errorf("observed unsorted snapshot: %v", snapshot.Matched)
					return
				}
				deduped := append([]string(nil), snapshot.Matched...)
				if deduped = slices.Compact(deduped); !slices.Equal(deduped, snapshot.Matched) {
					t.Errorf("observed duplicated snapshot: %v", snapshot.Matched)
					return
				}
				if snapshot.Complete {
					for _, id := range snapshot.Matched {
						if !validInvocationIdentity(id) {
							t.Errorf("complete snapshot carried invalid identity %q", id)
							return
						}
					}
				}
			}
		}()
	}
	wg.Wait()

	if _, ok := MatchingEligibilityFrom(ctx); !ok {
		t.Fatal("scope lost its recorded snapshot after concurrent writes")
	}
}

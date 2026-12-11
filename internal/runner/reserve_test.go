//go:build !integration && !e2e

package runner

import (
	"context"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/observability/metrics"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// permitAdmitterExecutor is a countingExecutor whose warm-budget admission
// always issues the given non-nil permit (a cache-less zero-value permit in
// these tests), so Reserve's permit propagation and its pre-execution release
// closure are exercisable without a Docker daemon. A cache-less permit's own
// Release is internally a no-op: returning a COUNTED warm-budget slot is
// internal/runtime's accounting and needs its Docker-backed manager.
type permitAdmitterExecutor struct {
	countingExecutor
	permit *runtime.WarmPermit
	admits int
}

func (e *permitAdmitterExecutor) AcquireWarmPermit(context.Context) (*runtime.WarmPermit, error) {
	e.admits++
	return e.permit, nil
}

// TestReserveRejectsOnCapacityAndLaterReleasesStayHealthy pins Reserve's
// capacity-rejection branch: with a held existing reservation filling the
// PER-APP slot (the global cap being non-binding), a second Reserve on a live
// context must wait only the package-private slotWait, then return nil and
// unadmitted without keeping the global slot it acquired while waiting —
// otherwise every timed-out reservation would leak global capacity. The
// mirrored case saturates the GLOBAL cap with one held reservation so a second
// app is rejected before any per-app capacity is touched. In both halves the
// held reservation's later Release must leave the runner fully healthy: no
// stranded slot, no stuck gauge, and the next Reserve admitted immediately.
// The rejection is deterministic (the semaphores are already full), so the
// only waiting is slotWait itself — no sleeps, no goroutine races.
func TestReserveRejectsOnCapacityAndLaterReleasesStayHealthy(t *testing.T) {
	t.Run("per-app slot held rejects without leaking the global slot", func(t *testing.T) {
		pf := buildFn(fnSpec{
			name: "fn", concurrency: 1,
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, &countingExecutor{})
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), metrics.New())
		// The global cap is deliberately non-binding: only the per-app slot can
		// reject, so the acquired global slot must be given back.
		r.SetMaxConcurrentInvocations(8)
		r.slotWait = 30 * time.Millisecond

		held, ok, _ := r.Reserve(context.Background(), pf)
		if !ok || held == nil {
			t.Fatal("first Reserve failed; the per-app slot was not held")
		}

		start := time.Now()
		admission, admitted, waited := r.Reserve(context.Background(), pf)
		elapsed := time.Since(start)

		if admission != nil || admitted {
			t.Fatal("Reserve admitted a second invocation past the per-app concurrency limit")
		}
		if !waited {
			t.Fatal("Reserve reported no wait although the per-app slot was held")
		}
		if elapsed > 2*time.Second {
			t.Fatalf("capacity rejection took %v, want ~slotWait (30ms)", elapsed)
		}
		if g := r.globalSem.Load(); g == nil || len(g.slots) != 1 {
			occupancy := -1
			if g != nil {
				occupancy = len(g.slots)
			}
			t.Fatalf("global semaphore occupancy = %d, want 1 (only the held reservation; the rejected one must release the global slot it acquired)", occupancy)
		}
		if got := r.inFlight.Load(); got != 1 {
			t.Fatalf("in_flight = %d, want 1 (the rejected reservation never went in-flight)", got)
		}

		// The held reservation's release drains everything the rejection left
		// untouched, and the next Reserve is admitted immediately: no slot
		// leaked by the timed-out path.
		held.Release()
		assertNoRunnerLeak(t, r)
		next, ok, _ := r.Reserve(context.Background(), pf)
		if !ok || next == nil {
			t.Fatal("Reserve after the held release failed; the rejected path leaked capacity")
		}
		next.Release()
		assertNoRunnerLeak(t, r)
	})

	t.Run("global slot held rejects without touching per-app capacity", func(t *testing.T) {
		heldPF := buildFn(fnSpec{
			name: "a", concurrency: 1,
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, &countingExecutor{})
		otherPF := buildFn(fnSpec{
			name: "b", concurrency: 2,
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, &countingExecutor{})
		r := NewWithMetrics([]*PreparedApp{heldPF, otherPF}, testutil.DiscardLogger(), metrics.New())
		r.SetMaxConcurrentInvocations(1)
		r.slotWait = 30 * time.Millisecond

		held, ok, _ := r.Reserve(context.Background(), heldPF)
		if !ok || held == nil {
			t.Fatal("first Reserve failed; the global slot was not held")
		}

		start := time.Now()
		admission, admitted, waited := r.Reserve(context.Background(), otherPF)
		elapsed := time.Since(start)

		if admission != nil || admitted {
			t.Fatal("Reserve admitted a second app past the global cap")
		}
		if !waited {
			t.Fatal("Reserve reported no wait although the global slot was held")
		}
		if elapsed > 2*time.Second {
			t.Fatalf("capacity rejection took %v, want ~slotWait (30ms)", elapsed)
		}
		if g := r.globalSem.Load(); g == nil || len(g.slots) != 1 {
			occupancy := -1
			if g != nil {
				occupancy = len(g.slots)
			}
			t.Fatalf("global semaphore occupancy = %d, want 1 (only the held reservation)", occupancy)
		}
		r.fnSemsMu.Lock()
		otherSem := r.fnSems["b"]
		r.fnSemsMu.Unlock()
		if otherSem == nil || len(otherSem.slots) != 0 {
			occupancy := -1
			if otherSem != nil {
				occupancy = len(otherSem.slots)
			}
			t.Fatalf("app %q semaphore occupancy = %d, want 0 (global-first rejection never reaches per-app capacity)", "b", occupancy)
		}
		if got := r.inFlight.Load(); got != 1 {
			t.Fatalf("in_flight = %d, want 1 (the rejected reservation never went in-flight)", got)
		}

		held.Release()
		assertNoRunnerLeak(t, r)
		next, ok, _ := r.Reserve(context.Background(), otherPF)
		if !ok || next == nil {
			t.Fatal("Reserve after releasing the global holder failed; global capacity leaked")
		}
		next.Release()
		assertNoRunnerLeak(t, r)
	})
}

// TestReserveAdmissionCarriesNonNilWarmPermitAndReleaseReturnsSlotsOnce pins
// only what the runner itself observably owns when an admitted attempt is
// abandoned before execution: a successful Reserve propagates the NON-NIL warm
// permit its WarmAdmitter issued onto the admission context (so the release
// closure takes its permit != nil branch), Admission.Release runs the release
// closure exactly once — returning every concurrency slot and zeroing the
// in-flight gauge — and a second Release is a prompt no-op rather than a re-run
// that would pull a second slot from the now-empty per-app semaphore and block
// forever. The released admission is then spent (execution refused before
// dispatch) while later reservations remain healthy.
//
// Scope limitation: the fake permit is cache-less (&runtime.WarmPermit{}), so
// WarmPermit.Release is internally a no-op here — this test does NOT observe
// the return of a counted warm-budget slot. That accounting is pinned by
// internal/runtime's warm-budget tests, whose counted permits require a
// Docker-backed runtime.NewManager and are therefore not constructible from
// this package's unit tests.
func TestReserveAdmissionCarriesNonNilWarmPermitAndReleaseReturnsSlotsOnce(t *testing.T) {
	permit := &runtime.WarmPermit{}
	exec := &permitAdmitterExecutor{permit: permit}
	pf := buildFn(fnSpec{
		name: "fn", concurrency: 1,
		rules: []app.EventRule{alwaysMatchRule(time.Second)},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), metrics.New())
	r.SetMaxConcurrentInvocations(2)

	admission, ok, _ := r.Reserve(context.Background(), pf)
	if !ok || admission == nil {
		t.Fatal("Reserve failed under an admitting warm budget")
	}
	if exec.admits != 1 {
		t.Fatalf("warm admits = %d, want 1", exec.admits)
	}
	got := runtime.WarmPermitFrom(admission.Context())
	if got == nil {
		t.Fatal("admission context carries no warm permit; Reserve failed to propagate the admitter's non-nil permit")
	}
	if got != permit {
		t.Fatal("admission context carries a different permit than the admitter issued")
	}
	if inflight := r.inFlight.Load(); inflight != 1 {
		t.Fatalf("in_flight = %d, want 1 while the admission is held", inflight)
	}

	// Release BEFORE execution: the release closure (whose non-nil permit
	// branch was proven above) must run exactly once, returning the runner's
	// concurrency capacity. The permit's own internal release is a no-op for a
	// cache-less permit and is not observable here.
	admission.Release()
	assertNoRunnerLeak(t, r)

	done := make(chan struct{})
	go func() {
		admission.Release()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("second Admission.Release did not return promptly; release is not idempotent")
	}
	assertNoRunnerLeak(t, r)

	res := r.ExecuteAttempt(admission.Context(), AttemptRequest{App: pf, Handler: "index.run"})
	if res.Err == nil || !strings.Contains(res.Err.Error(), "live, unused admission") {
		t.Fatalf("ExecuteAttempt after Release = %+v, want the live-unused-admission rejection", res)
	}
	if calls := exec.count(); calls != 0 {
		t.Fatalf("executor calls = %d, want 0 (released before execution)", calls)
	}

	next, ok, _ := r.Reserve(context.Background(), pf)
	if !ok || next == nil {
		t.Fatal("Reserve after admission release failed; capacity leaked")
	}
	next.Release()
	assertNoRunnerLeak(t, r)
}

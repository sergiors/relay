//go:build !integration && !e2e

package reconciler

import (
	"testing"
	"time"

	"relay/internal/runner"
	"relay/internal/runtime"
)

const imageHintApp = "image-app"

// seededImageReconciler builds a reconciler whose one app is seeded as
// unchanged and already published, so an execution-time image-loss hint can be
// told apart from a normal content change. Optional hooks run after the
// default Config wiring. It returns the reconciler, the registry, the
// recording builder, and the initial prepared entry whose Prepared() handle is
// the exact published generation.
func seededImageReconciler(t *testing.T, debounce time.Duration, hooks ...func(*Config)) (
	*Reconciler, *runner.Registry, *fakeBuilder, *runner.PreparedApp,
) {
	t.Helper()
	root := t.TempDir()
	dir := writeFnDir(t, root, imageHintApp)
	pf := initialFn(imageHintApp, dir)
	b := &fakeBuilder{}
	r, reg := newTestReconciler(t, root, b, []*runner.PreparedApp{pf},
		func(cfg *Config) {
			if debounce > 0 {
				cfg.Debounce = debounce
			}
			for _, hook := range hooks {
				hook(cfg)
			}
		})
	return r, reg, b, pf
}

// TestImageNotFoundHintRecoversPublishedGeneration pins the recovery seam: an
// unchanged reconcile skips preparation, but a hint naming the exact still-
// published generation bypasses that skip, reruns the normal Prepare path, and
// republishes a fresh available handle with no lingering pending entry.
func TestImageNotFoundHintRecoversPublishedGeneration(t *testing.T) {
	// Given an unchanged seeded app: the normal reconcile skips Prepare.
	var recovered <-chan string
	r, reg, b, pf := seededImageReconciler(t, 0, func(cfg *Config) {
		recovered = captureScheduleConvergence(cfg)
	})
	published := pf.Prepared()
	r.reconcileApp(imageHintApp)
	if got := b.prepares(); got != 0 {
		t.Fatalf("prepare calls = %d for an unchanged app, want 0", got)
	}

	// And the serialized pump is running.
	launchSkeletonPump(t, r)

	// When execution reports the exact published generation's image missing.
	r.HintImageNotFound(imageHintApp, published)

	// Then the normal Prepare path reruns and republishes the app.
	waitForPrepare(t, b, 1)
	// waitForPrepare observes the counter at Prepare entry, but the registry
	// swap that publishes the fresh handle and clears the pending rules runs
	// strictly after Prepare returns. Schedule convergence fires after that
	// swap, so waiting on it pins the assertions below to post-publication
	// state instead of racing the pump.
	select {
	case name := <-recovered:
		if name != imageHintApp {
			t.Fatalf("schedule convergence = %q, want %q", name, imageHintApp)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the recovered generation never converged schedules after publication")
	}
	cur := reg.GetByName(imageHintApp)
	if cur == nil || cur.Prepared() == nil {
		t.Fatal("the recovered app must be published available")
	}
	if cur.Prepared() == published {
		t.Fatal("recovery must publish a fresh generation handle")
	}
	if reg.HasPending(imageHintApp) {
		t.Fatal("a successful recovery must clear the pending entry")
	}
}

// TestStaleImageNotFoundHintDoesNotReprepare pins the generation fence: a hint
// for a superseded generation (any handle other than the registry's current
// published one) is dropped without a build, and the registry entry is
// untouched.
func TestStaleImageNotFoundHintDoesNotReprepare(t *testing.T) {
	// Given a live pump and a hint naming a superseded generation handle.
	r, reg, b, pf := seededImageReconciler(t, 0)
	launchSkeletonPump(t, r)
	stale := &runtime.Prepared{Name: imageHintApp, Image: "img-" + imageHintApp}
	r.HintImageNotFound(imageHintApp, stale)

	// When the pump consumes the hint.
	deadline := time.Now().Add(3 * time.Second)
	for {
		r.mu.Lock()
		drained := len(r.imageHints) == 0
		r.mu.Unlock()
		if drained {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the pump did not consume the image-loss hint")
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Then no preparation ran and the registry entry is untouched.
	if got := b.prepares(); got != 0 {
		t.Fatalf("prepare calls = %d for a stale-generation hint, want 0", got)
	}
	if reg.GetByName(imageHintApp) != pf {
		t.Fatal("a stale-generation hint must not touch the registry entry")
	}
}

// TestImageNotFoundHintsCoalesceWithoutDebounceTimer pins the coalescing and
// non-starvation shape on the producer side: repeated failures for one
// generation collapse into one pending hint and one wake token, and — unlike
// Enqueue — the hint path never arms a debounce timer that later failures
// could keep resetting.
func TestImageNotFoundHintsCoalesceWithoutDebounceTimer(t *testing.T) {
	// Given a reconciler with a long debounce and no pump consuming yet.
	r, _, b, pf := seededImageReconciler(t, time.Hour)
	published := pf.Prepared()

	// When the same generation fails repeatedly.
	for i := 0; i < 5; i++ {
		r.HintImageNotFound(imageHintApp, published)
	}

	// Then the hints coalesce by app+generation, exactly one wake token is
	// pending, no debounce timer was armed, and nothing built on its own.
	r.mu.Lock()
	hints := r.imageHints[imageHintApp]
	_, timerArmed := r.timers[imageHintApp]
	r.mu.Unlock()
	if len(hints) != 1 {
		t.Fatalf("pending hints = %d, want 1 (coalesced per generation)", len(hints))
	}
	if timerArmed {
		t.Fatal("the hint path must never arm a debounce timer (starvation)")
	}
	if got := b.prepares(); got != 0 {
		t.Fatalf("prepare calls = %d without a pump, want 0", got)
	}
	select {
	case <-r.imageHintWake:
	default:
		t.Fatal("expected one pending coalesced wake token")
	}
	select {
	case <-r.imageHintWake:
		t.Fatal("expected no duplicate wake tokens")
	default:
	}
}

// TestImageNotFoundHintRecoversWithoutWaitingForDebounce pins non-starvation
// end to end: even while an event storm holds an armed debounce timer (an hour
// here), a hint for the published generation recovers promptly through the
// coalesced wake instead of queueing behind the timer.
func TestImageNotFoundHintRecoversWithoutWaitingForDebounce(t *testing.T) {
	// Given a running pump whose debounce is an hour and an armed timer.
	r, _, b, pf := seededImageReconciler(t, time.Hour)
	launchSkeletonPump(t, r)
	r.Enqueue(imageHintApp)

	// When the published generation's image is reported missing.
	r.HintImageNotFound(imageHintApp, pf.Prepared())

	// Then recovery runs promptly, long before the debounce could fire.
	waitForPrepare(t, b, 1)
}

// TestImageNotFoundHintRetriesAfterFailedRecovery pins durable recovery intent:
// when the hinted generation's recovery prepare fails, the pending hint is
// preserved and the pump retries it on its own once the transient failure
// clears, without another runner hint, debounce timer, or periodic tick.
func TestImageNotFoundHintRetriesAfterFailedRecovery(t *testing.T) {
	// Given a live pump and a seeded app whose recovery build fails.
	r, reg, b, pf := seededImageReconciler(t, 0)
	published := pf.Prepared()
	b.mu.Lock()
	b.fail = true
	b.mu.Unlock()
	launchSkeletonPump(t, r)

	// When execution reports the published generation's image missing.
	r.HintImageNotFound(imageHintApp, published)

	// Then the failed recovery leaves the exact-generation intent pending.
	waitForPrepare(t, b, 1)
	deadline := time.Now().Add(time.Second)
	for {
		r.mu.Lock()
		pending := len(r.imageHints[imageHintApp])
		r.mu.Unlock()
		if pending > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("a failed recovery must preserve the pending image-loss intent")
		}
		time.Sleep(2 * time.Millisecond)
	}
	if cur := reg.GetByName(imageHintApp); cur == nil || cur.Prepared() != published {
		t.Fatal("a failed recovery must retain the published generation")
	}

	// And once the transient failure clears, the pump retries on its own and
	// publishes a fresh generation, clearing the pending intent.
	b.mu.Lock()
	b.fail = false
	b.mu.Unlock()
	waitForPrepare(t, b, 2)
	deadline = time.Now().Add(2 * time.Second)
	for {
		cur := reg.GetByName(imageHintApp)
		if cur != nil && cur.Prepared() != nil && cur.Prepared() != published {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the pump did not re-drive the pending recovery after the failure cleared")
		}
		time.Sleep(2 * time.Millisecond)
	}
	deadline = time.Now().Add(time.Second)
	for {
		r.mu.Lock()
		pending := len(r.imageHints[imageHintApp])
		r.mu.Unlock()
		if pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("successful recovery must clear the pending image-loss intent")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestImageNotFoundHintRetriesArePacedAndCoalesced pins bounded re-drive: a
// persistent recovery failure coalesces repeated hints without changing the
// scheduled retry deadline.
func TestImageNotFoundHintRetriesArePacedAndCoalesced(t *testing.T) {
	// Given a reconciler whose recovery build keeps failing and whose pump is
	// not running, so no scheduled retry can fire during the assertions.
	r, _, b, pf := seededImageReconciler(t, 0)
	published := pf.Prepared()
	b.mu.Lock()
	b.fail = true
	b.mu.Unlock()
	r.HintImageNotFound(imageHintApp, published)
	r.reconcileImageHints()
	waitForPrepare(t, b, 1)

	// When execution keeps reporting the same failed generation.
	r.mu.Lock()
	retryAt := r.imageHints[imageHintApp][published].retryAt
	r.mu.Unlock()
	if retryAt.IsZero() {
		t.Fatal("failed recovery must schedule a retry deadline")
	}
	for i := 0; i < 20; i++ {
		r.HintImageNotFound(imageHintApp, published)
	}

	// Then repeated hints leave the deadline unchanged and coalesce into one
	// pending intent, and no retry can run before the deadline.
	r.mu.Lock()
	hint := r.imageHints[imageHintApp][published]
	hints := len(r.imageHints[imageHintApp])
	r.mu.Unlock()
	if hint.retryAt != retryAt {
		t.Fatalf("retry deadline changed from %s to %s after repeated hints", retryAt, hint.retryAt)
	}
	if hints != 1 {
		t.Fatalf("pending hints = %d, want 1 (coalesced)", hints)
	}
	if got := b.prepares(); got != 1 {
		t.Fatalf("prepare calls = %d without a running pump, want 1", got)
	}
}

// TestImageNotFoundHintAfterPumpShutdownDoesNotBlock pins the shutdown
// boundary: once the pump has exited, a late hint neither blocks the caller
// nor panics.
func TestImageNotFoundHintAfterPumpShutdownDoesNotBlock(t *testing.T) {
	// Given a reconciler whose pump has already joined.
	r, _, _, pf := seededImageReconciler(t, 0)
	r.loops.Add(1)
	go r.pump()
	close(r.done)
	r.loops.Wait()

	// When a late hint arrives.
	finished := make(chan struct{})
	go func() {
		r.HintImageNotFound(imageHintApp, pf.Prepared())
		close(finished)
	}()

	// Then it returns promptly without panicking.
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("HintImageNotFound blocked after pump shutdown")
	}
}

// TestImageNotFoundHintIgnoresInvalidInput pins the guard rails: a nil
// receiver, an empty app name, a nil handle, and a handle without an image
// are all ignored — no pending hint, no pump wake.
func TestImageNotFoundHintIgnoresInvalidInput(t *testing.T) {
	// Given a reconciler with no hints recorded yet.
	r, _, _, _ := seededImageReconciler(t, 0)

	// When invalid hints are offered.
	var absent *Reconciler
	absent.HintImageNotFound(imageHintApp, &runtime.Prepared{Image: "img"})
	r.HintImageNotFound("", &runtime.Prepared{Image: "img"})
	r.HintImageNotFound(imageHintApp, nil)
	r.HintImageNotFound(imageHintApp, &runtime.Prepared{Name: imageHintApp})

	// Then nothing was recorded and the pump was never woken.
	r.mu.Lock()
	pending := len(r.imageHints)
	r.mu.Unlock()
	if pending != 0 {
		t.Fatalf("pending hint entries = %d, want 0", pending)
	}
	select {
	case <-r.imageHintWake:
		t.Fatal("an invalid hint must not wake the pump")
	default:
	}
}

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
// told apart from a normal content change. It returns the reconciler, the
// registry, the recording builder, and the initial prepared entry whose
// Prepared() handle is the exact published generation.
func seededImageReconciler(t *testing.T, debounce time.Duration) (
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
		})
	return r, reg, b, pf
}

// TestImageNotFoundHintRecoversPublishedGeneration pins the recovery seam: an
// unchanged reconcile skips preparation, but a hint naming the exact still-
// published generation bypasses that skip, reruns the normal Prepare path, and
// republishes a fresh available handle with no lingering pending entry.
func TestImageNotFoundHintRecoversPublishedGeneration(t *testing.T) {
	// Given an unchanged seeded app: the normal reconcile skips Prepare.
	r, reg, b, pf := seededImageReconciler(t, 0)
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

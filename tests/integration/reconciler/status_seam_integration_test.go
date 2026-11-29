//go:build integration

package reconciler_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/reconciler"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
)

// TestReconcileServiceStatusPersistedPreparingReconcilingReady drives the real
// reconciler over an app with services and pins the persisted lifecycle the
// worker exposes: preparing (written before the current generation's work),
// reconciling (at the convergence seam), and ready (after onComplete). It wires
// status callbacks the production worker wires and asserts the persisted status
// as each boundary runs. Mutations predate the watcher, so the enqueue fence
// provides the completion barrier and no fence app can pollute the log window.
func TestReconcileServiceStatusPersistedPreparingReconcilingReady(t *testing.T) {
	root := t.TempDir()
	dir := writeServicesDir(t, root, "svc-persist")
	tmpl := mustParse(servicesTemplate)
	baseFn := app.App{Name: "svc-persist", Dir: dir, Template: tmpl}

	st := testutil.NewState(t)
	fencingToken := recordSuccess(t, st, baseFn.Name, "img-svc-persist", "fp", time.Now(), baseFn)

	// Seed an active generation so the reconcile is an update (the skip path is
	// bypassed by changing content below).
	pf := runner.NewPrepared(baseFn, &runtime.Prepared{Name: baseFn.Name, Image: "img-svc-persist"}, &fakeBuilder{})

	var seen []string
	f := newBareFixture(t, st, root, &fakeBuilder{}, []*runner.PreparedApp{pf},
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.UpdateServicesWithStatus = func(name string, _ *app.Template, image string, onReconcileStart func(), onComplete func(error)) {
				// The reconciler wrote preparing before dispatching. Record the
				// persisted state at the convergence seam and at completion.
				onReconcileStart()
				if d, ok := st.GetApp(name); ok {
					seen = append(seen, d.Status)
				}
				onComplete(nil)
				if d, ok := st.GetApp(name); ok {
					seen = append(seen, d.Status)
				}
			}
		})
	f.r.SeedFencingToken(baseFn.Name, fencingToken)

	// Change content so the rebuild path runs and the update-services hook fires.
	if err := writeFileBytes(dir, "index.js", "export function hi(e, context){ console.log('v2'); }\n"); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	mark := f.logMark()
	f.start(t)
	f.enqueueFence(t, "svc-persist")

	if len(seen) != 2 || seen[0] != state.StatusReconciling || seen[1] != state.StatusReady {
		t.Fatalf("persisted status at seams = %v, want [reconciling ready]", seen)
	}
	final, _ := f.st.GetApp("svc-persist")
	if final.Status != state.StatusReady {
		t.Fatalf("final status = %q, want ready", final.Status)
	}
	f.waitLogFrom(t, mark, `msg="App: ready"`)
	if !strings.Contains(f.log.String()[mark:], `msg="App: ready"`) {
		t.Fatalf("successful state write did not produce App: ready:\n%s", f.log.String())
	}
}

func TestReconcileReadyLogSurvivesStateWriteFailure(t *testing.T) {
	root := t.TempDir()
	dir := writeServicesDir(t, root, "svc-state-write-error")
	tmpl := mustParse(servicesTemplate)
	fn := app.App{Name: "svc-state-write-error", Dir: dir, Template: tmpl}
	st := testutil.NewState(t)
	token := recordSuccess(t, st, fn.Name, "img-before", "fp-before", time.Now(), fn)
	pf := runner.NewPrepared(fn, &runtime.Prepared{Name: fn.Name, Image: "img-before"}, &fakeBuilder{})
	var completion func(error)
	f := newBareFixture(t, st, root, &fakeBuilder{}, []*runner.PreparedApp{pf},
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.UpdateServicesWithStatus = func(_ string, _ *app.Template, _ string, _ func(), onComplete func(error)) {
				completion = onComplete
			}
		})
	f.r.SeedFencingToken(fn.Name, token)
	if err := writeFileBytes(dir, "index.js", "export function hi(e, context){ console.log('v2'); }\n"); err != nil {
		t.Fatalf("write changed source: %v", err)
	}

	f.start(t)
	f.enqueueFence(t, fn.Name)
	if completion == nil {
		t.Fatal("service completion callback was not captured")
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close state before completion: %v", err)
	}
	mark := f.logMark()
	completion(nil)
	f.waitLogFrom(t, mark, `msg="App: ready"`)
	if !strings.Contains(f.log.String()[mark:], `msg="App: ready"`) {
		t.Fatalf("state write failure hid locally completed readiness:\n%s", f.log.String())
	}
}

func TestReconcileReadyLogSuppressedOnLifecycleCancellation(t *testing.T) {
	root := t.TempDir()
	dir := writeServicesDir(t, root, "svc-lifecycle-cancel")
	tmpl := mustParse(servicesTemplate)
	fn := app.App{Name: "svc-lifecycle-cancel", Dir: dir, Template: tmpl}
	st := testutil.NewState(t)
	token := recordSuccess(t, st, fn.Name, "img-before", "fp-before", time.Now(), fn)
	pf := runner.NewPrepared(fn, &runtime.Prepared{Name: fn.Name, Image: "img-before"}, &fakeBuilder{})
	var completion func(error)
	f := newBareFixture(t, st, root, &fakeBuilder{}, []*runner.PreparedApp{pf},
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.UpdateServicesWithStatus = func(_ string, _ *app.Template, _ string, _ func(), onComplete func(error)) {
				completion = onComplete
			}
		})
	f.r.SeedFencingToken(fn.Name, token)
	if err := writeFileBytes(dir, "index.js", "export function hi(e, context){ console.log('v2'); }\n"); err != nil {
		t.Fatalf("write changed source: %v", err)
	}

	// The production lifecycle context reaches the reconciler through
	// PrepareWatch (Start reuses it), so cancelling it cancels the lifecycle
	// exactly as the worker's shutdown does.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.startCtx(t, ctx, cancel)
	f.enqueueFence(t, fn.Name)
	if completion == nil {
		t.Fatal("service completion callback was not captured")
	}
	cancel()
	mark := f.logMark()
	completion(nil)
	if strings.Contains(f.log.String()[mark:], `msg="App: ready"`) {
		t.Fatalf("lifecycle-canceled completion logged ready:\n%s", f.log.String())
	}
}

// TestReconcileServiceFailureStatusRetainsGeneration pins the generation-safe
// failure semantics end to end: a service convergence failure after a successful
// build leaves a degraded (not unavailable) status when an active image exists,
// and the ready status is never reached.
func TestReconcileServiceFailureStatusRetainsGeneration(t *testing.T) {
	root := t.TempDir()
	dir := writeServicesDir(t, root, "svc-fail")
	tmpl := mustParse(servicesTemplate)
	baseFn := app.App{Name: "svc-fail", Dir: dir, Template: tmpl}

	st := testutil.NewState(t)
	fencingToken := recordSuccess(t, st, baseFn.Name, "img-svc-fail", "fp", time.Now(), baseFn)

	pf := runner.NewPrepared(baseFn, &runtime.Prepared{Name: baseFn.Name, Image: "img-svc-fail"}, &fakeBuilder{})
	f := newBareFixture(t, st, root, &fakeBuilder{}, []*runner.PreparedApp{pf},
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.UpdateServicesWithStatus = func(name string, _ *app.Template, image string, onReconcileStart func(), onComplete func(error)) {
				onReconcileStart()
				onComplete(errServiceConverge)
			}
		})
	f.r.SeedFencingToken(baseFn.Name, fencingToken)

	if err := writeFileBytes(dir, "index.js", "export function hi(e, context){ console.log('v2'); }\n"); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	f.start(t)
	f.enqueueFence(t, "svc-fail")

	final, ok := f.st.GetApp("svc-fail")
	if !ok {
		t.Fatal("expected svc-fail row")
	}
	if final.Status != state.StatusDegraded {
		t.Fatalf("status = %q, want degraded after a service failure with an active image", final.Status)
	}
	if final.Image != "img-svc-fail" {
		t.Fatalf("image = %q, want the retained active image", final.Image)
	}
}

// errServiceConverge is the sentinel service-convergence failure the status
// tests use.
var errServiceConverge = serviceBoom{"service converge failed"}

type serviceBoom struct{ msg string }

func (e serviceBoom) Error() string { return e.msg }

// TestReconcileStaleGenerationCompletionCannotOverwriteNewerStatus pins the
// generation guard: when a newer reconcile of the same app has begun, a
// stale in-flight generation's completion callback (success or failure) must be
// a no-op, so a slow service convergence from an older desired state can never
// resurrect an outdated ready/degraded status over the newer generation's
// outcome. The reconciler's callbacks are captured per generation (through a
// channel, which also fences both captures) and fired explicitly in the
// stale-then-current order.
func TestReconcileStaleGenerationCompletionCannotOverwriteNewerStatus(t *testing.T) {
	root := t.TempDir()
	dir := writeServicesDir(t, root, "svc-gen")
	tmpl := mustParse(servicesTemplate)
	baseFn := app.App{Name: "svc-gen", Dir: dir, Template: tmpl}

	type completion struct {
		onBegin  func()
		onFinish func(error)
	}
	capture := func(cfg *reconciler.Config) chan completion {
		ch := make(chan completion, 8)
		cfg.UpdateServicesWithStatus = func(name string, _ *app.Template, image string, onReconcileStart func(), onComplete func(error)) {
			ch <- completion{onBegin: onReconcileStart, onFinish: onComplete}
		}
		return ch
	}

	st := testutil.NewState(t)
	fencingToken := recordSuccess(t, st, baseFn.Name, "img-gen", "fp", time.Now(), baseFn)
	pf := runner.NewPrepared(baseFn, &runtime.Prepared{Name: baseFn.Name, Image: "img-gen"}, &fakeBuilder{})
	var completions chan completion
	f := newBareFixture(t, st, root, &fakeBuilder{}, []*runner.PreparedApp{pf},
		func(cfg *reconciler.Config, _ *state.State) {
			completions = capture(cfg)
		})
	f.r.SeedFencingToken(baseFn.Name, fencingToken)

	// Generation 1: content change triggers an update; capture its callbacks.
	if err := writeFileBytes(dir, "index.js", "export function hi(e, context){ console.log('v2'); }\n"); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	f.start(t)
	f.fence(t, "svc-gen")
	c1 := <-completions

	// Generation 2: another content change begins before generation 1 completes.
	if err := writeFileBytes(dir, "index.js", "export function hi(e, context){ console.log('v3'); }\n"); err != nil {
		t.Fatalf("write v3: %v", err)
	}
	f.fence(t, "svc-gen")
	c2 := <-completions

	// The stale generation 1 completes SUCCESSFULLY last: its callback must be
	// ignored because generation 2 is now current.
	c1.onBegin()
	c1.onFinish(nil)

	// Generation 2 completes with a FAILURE: only this may land.
	c2.onBegin()
	c2.onFinish(errServiceConverge)

	final, _ := f.st.GetApp("svc-gen")
	if final.Status != state.StatusDegraded {
		t.Fatalf("status = %q, want degraded (stale success must not overwrite the newer failure)", final.Status)
	}

	// Reverse order: a stale FAILURE after the current SUCCESS must not clobber
	// the ready status either.
	t.Run("stale failure after current success is ignored", func(t *testing.T) {
		f.stop(t)
		st2 := testutil.NewState(t)
		fencingToken2 := recordSuccess(t, st2, baseFn.Name, "img-gen", "fp", time.Now(), baseFn)

		var cs chan completion
		pf2 := runner.NewPrepared(baseFn, &runtime.Prepared{Name: baseFn.Name, Image: "img-gen"}, &fakeBuilder{})
		f2 := newBareFixture(t, st2, root, &fakeBuilder{},
			[]*runner.PreparedApp{pf2}, func(cfg *reconciler.Config, _ *state.State) {
				cs = capture(cfg)
			})
		f2.r.SeedFencingToken(baseFn.Name, fencingToken2)

		if err := writeFileBytes(dir, "index.js", "export function hi(e, context){ console.log('v4'); }\n"); err != nil {
			t.Fatalf("write v4: %v", err)
		}
		f2.start(t)
		f2.fence(t, "svc-gen")
		d1 := <-cs
		if err := writeFileBytes(dir, "index.js", "export function hi(e, context){ console.log('v5'); }\n"); err != nil {
			t.Fatalf("write v5: %v", err)
		}
		f2.fence(t, "svc-gen")
		d2 := <-cs
		d2.onBegin()
		d2.onFinish(nil) // current generation succeeds
		d1.onBegin()     // stale generation begins...
		d1.onFinish(errServiceConverge)

		got, _ := f2.st.GetApp("svc-gen")
		if got.Status != state.StatusReady {
			t.Fatalf("status = %q, want ready (stale failure must not overwrite the newer success)", got.Status)
		}
	})
}

//go:build integration

package reconciler_test

import (
	"context"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/reconciler"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
)

// readyServicesFixture builds a reconciler over an app that declares one
// service, with the registry carrying an available (prepared) entry and the
// state row recorded as ready — the state of an unchanged, already-converged
// app that the periodic tick verifies — with the status-aware service hook
// wired through the exported Config. The hook builder receives the state handle
// so its closures never reference the fixture under construction.
func readyServicesFixture(
	t *testing.T, root, name string,
	hook func(*state.State) func(string, *app.Template, string, func(), func(error)),
) (*fixture, app.App, state.FencingToken) {
	t.Helper()
	dir := writeServicesDir(t, root, name)
	tmpl := mustParse(servicesTemplate)
	fn := app.App{Name: name, Dir: dir, Template: tmpl}

	pf := runner.NewPrepared(fn, &runtime.Prepared{Name: name, Image: "img-" + name}, &fakeBuilder{})
	f := newFixture(t, root, &fakeBuilder{}, []*runner.PreparedApp{pf},
		func(cfg *reconciler.Config, st *state.State) {
			cfg.UpdateServicesWithStatus = hook(st)
		})
	// newFixture's seeding records the app as discovered (preparing); make it
	// ready, the status an unchanged periodic tick verifies.
	fp, err := app.Fingerprint(dir)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	fencingToken := recordSuccess(t, f.st, name, "img-"+name, fp, time.Now(), fn)
	f.r.SeedFencingToken(name, fencingToken)
	return f, fn, fencingToken
}

// TestUnchangedPeriodicPathDoesNotRecordPreparing pins the focused fix: the
// unchanged, already-available skip branch must NOT write the public preparing
// status (nor any status) just because it enqueues a periodic service
// self-heal. With a converged service pass (a no-op verification completing
// without corrective work), status and every reconcile timestamp stay ready.
func TestUnchangedPeriodicPathDoesNotRecordPreparing(t *testing.T) {
	root := t.TempDir()
	f, fn, _ := readyServicesFixture(t, root, "svc-unchanged",
		func(*state.State) func(string, *app.Template, string, func(), func(error)) {
			// A converged pass: the hook completes without firing
			// reconcile-start, exactly as the coordinator does for a no-op
			// verification.
			return func(_ string, _ *app.Template, _ string, _ func(), onComplete func(error)) {
				onComplete(nil)
			}
		})

	before, _ := f.st.GetApp(fn.Name)
	f.start(t)
	f.enqueueFence(t, fn.Name)
	after, ok := f.st.GetApp(fn.Name)
	if !ok {
		t.Fatal("expected state row")
	}
	if after.Status != state.StatusReady {
		t.Fatalf("status = %q, want ready (unchanged periodic path must not write preparing)", after.Status)
	}
	if after.LastReconcileStatus != before.LastReconcileStatus {
		t.Fatalf("last_reconcile_status = %q, want unchanged %q", after.LastReconcileStatus, before.LastReconcileStatus)
	}
	if after.LastReconcileAt != before.LastReconcileAt {
		t.Fatalf("last_reconcile_at = %q, want unchanged %q", after.LastReconcileAt, before.LastReconcileAt)
	}
	if after.UpdatedAt != before.UpdatedAt {
		t.Fatalf("updated_at = %q, want unchanged %q", after.UpdatedAt, before.UpdatedAt)
	}
}

// TestNoOpPeriodicPassStaysReadyWithoutReconciling pins that a fully-converged
// periodic pass emits no reconciling transition: the service observer fires
// only for actual corrective work, so a no-op verification leaves ready intact.
func TestNoOpPeriodicPassStaysReadyWithoutReconciling(t *testing.T) {
	root := t.TempDir()
	f, fn, _ := readyServicesFixture(t, root, "svc-noop",
		func(*state.State) func(string, *app.Template, string, func(), func(error)) {
			// A converged pass performs no corrective work: no onReconcileStart.
			return func(_ string, _ *app.Template, _ string, _ func(), onComplete func(error)) {
				onComplete(nil)
			}
		})

	f.start(t)
	f.enqueueFence(t, fn.Name)
	after, _ := f.st.GetApp(fn.Name)
	if after.Status != state.StatusReady {
		t.Fatalf("status = %q, want ready after a no-op periodic pass", after.Status)
	}
}

// statusProbeBuilder records the persisted app status observed at the
// Prepare boundary, proving the reconciler wrote preparing BEFORE preparing the
// new generation's image. It records only for the target app: fence-app
// preparations must not clobber the sample.
type statusProbeBuilder struct {
	st    *state.State
	name  string
	seen  string
	image string
}

func (b *statusProbeBuilder) Prepare(_ context.Context, fn app.App) (*runtime.Prepared, error) {
	if fn.Name == b.name {
		if d, ok := b.st.GetApp(b.name); ok {
			b.seen = d.Status
		}
	}
	return &runtime.Prepared{Name: fn.Name, Image: b.image}, nil
}

func (b *statusProbeBuilder) Execute(_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, _ bool) (runtime.ExecutionResult, error) {
	return runtime.ExecutionResult{}, nil
}

// TestActualDesiredChangeRecordsPreparingBeforePrepare pins that the rebuild
// path still writes preparing before the current generation's Prepare runs: a
// real desired-generation change is not silently treated as a periodic no-op.
func TestActualDesiredChangeRecordsPreparingBeforePrepare(t *testing.T) {
	root := t.TempDir()
	dir := writeServicesDir(t, root, "svc-change")
	tmpl := mustParse(servicesTemplate)
	fn := app.App{Name: "svc-change", Dir: dir, Template: tmpl}

	st := testutil.NewState(t)
	fencingToken := recordSuccess(t, st, fn.Name, "img-v1", "fp-v1", time.Now(), fn)

	pf := runner.NewPrepared(fn, &runtime.Prepared{Name: fn.Name, Image: "img-v1"}, &fakeBuilder{})
	probe := &statusProbeBuilder{st: st, name: fn.Name, image: "img-v2"}
	f := newBareFixture(t, st, root, probe, []*runner.PreparedApp{pf},
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.UpdateServices = func(string, *app.Template, string) {}
		})
	f.r.SeedFencingToken(fn.Name, fencingToken)

	// Change content so the fingerprint changes and a rebuild is warranted.
	if err := writeFileBytes(dir, "index.js", "export function hi(e, context){ console.log('v2'); }\n"); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	f.start(t)
	f.enqueueFence(t, fn.Name)

	if probe.seen != state.StatusPreparing {
		t.Fatalf("status observed at Prepare = %q, want preparing (recorded before the build)", probe.seen)
	}
}

// TestReconcilingReadyOrderingOnChange pins the persisted lifecycle for a real
// desired-generation change with services: reconciling (at the convergence
// seam) -> ready (at completion). The reconciler writes preparing before Prepare;
// services have no separate build boundary.
func TestReconcilingReadyOrderingOnChange(t *testing.T) {
	root := t.TempDir()
	dir := writeServicesDir(t, root, "svc-order")
	tmpl := mustParse(servicesTemplate)
	fn := app.App{Name: "svc-order", Dir: dir, Template: tmpl}

	st := testutil.NewState(t)
	fencingToken := recordSuccess(t, st, fn.Name, "img-v1", "fp-v1", time.Now(), fn)

	pf := runner.NewPrepared(fn, &runtime.Prepared{Name: fn.Name, Image: "img-svc-order"}, &fakeBuilder{})
	var seen []string
	f := newBareFixture(t, st, root, &fakeBuilder{}, []*runner.PreparedApp{pf},
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.UpdateServicesWithStatus = func(name string, _ *app.Template, image string, onReconcileStart func(), onComplete func(error)) {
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
	f.r.SeedFencingToken(fn.Name, fencingToken)

	if err := writeFileBytes(dir, "index.js", "export function hi(e, context){ console.log('v2'); }\n"); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	f.start(t)
	f.enqueueFence(t, fn.Name)

	want := []string{state.StatusReconciling, state.StatusReady}
	if len(seen) != len(want) {
		t.Fatalf("persisted statuses = %v, want %v", seen, want)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Fatalf("persisted statuses = %v, want %v", seen, want)
		}
	}
}

// TestCorrectivePeriodicPassCanReconcile pins that an unchanged periodic pass
// that performs real corrective service work (a crashed replica recreated)
// transitions ready -> reconciling -> ready, recording a fresh success while
// retaining the active image.
func TestCorrectivePeriodicPassCanReconcile(t *testing.T) {
	root := t.TempDir()
	var seen []string
	f, fn, _ := readyServicesFixture(t, root, "svc-heal",
		func(st *state.State) func(string, *app.Template, string, func(), func(error)) {
			return func(name string, _ *app.Template, image string, onReconcileStart func(), onComplete func(error)) {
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

	f.start(t)
	f.enqueueFence(t, fn.Name)

	if len(seen) != 2 || seen[0] != state.StatusReconciling || seen[1] != state.StatusReady {
		t.Fatalf("persisted statuses on a corrective pass = %v, want [reconciling ready]", seen)
	}
	after, _ := f.st.GetApp(fn.Name)
	if after.Image != "img-"+fn.Name {
		t.Fatalf("image = %q, want the retained active image", after.Image)
	}
}

// TestServiceLifecycleNeverPublishesBuilding pins the removal of the service
// build status: a real desired-generation change for an app with only
// services (an entrypoint service here) must never observe the persisted
// "building" status. The service path has no Relay-owned Dockerfile build, so
// the only transitions are the reconciler's preparing -> reconciling -> ready.
// The status is sampled at every callback boundary.
func TestServiceLifecycleNeverPublishesBuilding(t *testing.T) {
	root := t.TempDir()
	dir := writeServicesDir(t, root, "svc-nobuild")
	tmpl := mustParse(servicesTemplate)
	fn := app.App{Name: "svc-nobuild", Dir: dir, Template: tmpl}

	st := testutil.NewState(t)
	fencingToken := recordSuccess(t, st, fn.Name, "img-v1", "fp-v1", time.Now(), fn)

	pf := runner.NewPrepared(fn, &runtime.Prepared{Name: fn.Name, Image: "img-v2"}, &fakeBuilder{})
	seen := map[string]int{}
	sample := func(name string) {
		if d, ok := st.GetApp(name); ok {
			seen[d.Status]++
		}
	}
	f := newBareFixture(t, st, root, &fakeBuilder{}, []*runner.PreparedApp{pf},
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.UpdateServicesWithStatus = func(name string, _ *app.Template, image string, onReconcileStart func(), onComplete func(error)) {
				sample(name) // observed after the reconciler wrote preparing, before the seam
				onReconcileStart()
				sample(name)
				onComplete(nil)
				sample(name)
			}
		})
	f.r.SeedFencingToken(fn.Name, fencingToken)

	if err := writeFileBytes(dir, "index.js", "export function hi(e, context){ console.log('v2'); }\n"); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	f.start(t)
	f.enqueueFence(t, fn.Name)

	if seen[state.StatusBuilding] != 0 {
		t.Fatalf("service lifecycle observed building %d times, want 0 (statuses seen: %v)",
			seen[state.StatusBuilding], seen)
	}
	if seen[state.StatusReconciling] == 0 || seen[state.StatusReady] == 0 {
		t.Fatalf("service lifecycle missing reconciling/ready transitions: %v", seen)
	}
}

// TestActiveBuildPlusPeriodicTickDoesNotBecomePreparing pins that a periodic
// tick for an unchanged app whose status is building (an active
// managed-runtime build's status) must NOT regress the public status to
// preparing: the skip branch no longer writes preparing, and a no-op
// verification writes nothing.
func TestActiveBuildPlusPeriodicTickDoesNotBecomePreparing(t *testing.T) {
	root := t.TempDir()
	f, fn, fencingToken := readyServicesFixture(t, root, "svc-building",
		func(*state.State) func(string, *app.Template, string, func(), func(error)) {
			return func(name string, _ *app.Template, image string, onReconcileStart func(), onComplete func(error)) {
			}
		})

	// An active build's status stands in the store.
	if _, err := f.st.RecordReconcileBuilding(context.Background(), fn.Name, fencingToken); err != nil {
		t.Errorf("state write error: %v", err)
	}
	before, _ := f.st.GetApp(fn.Name)
	if before.Status != state.StatusBuilding {
		t.Fatalf("precondition: status = %q, want building", before.Status)
	}

	// A periodic tick verifies an unchanged, available app with a no-op
	// service pass.
	f.start(t)
	f.enqueueFence(t, fn.Name)

	after, _ := f.st.GetApp(fn.Name)
	if after.Status != state.StatusBuilding {
		t.Fatalf("status = %q, want building (periodic tick must not become preparing)", after.Status)
	}
	if after.UpdatedAt != before.UpdatedAt {
		t.Fatalf("updated_at = %q, want unchanged %q", after.UpdatedAt, before.UpdatedAt)
	}
}

// TestPeriodicSkipPathStaleCallbacksRemainGuarded pins the generation guard on
// an unchanged periodic pass: its captured callbacks must be a no-op once a
// newer desired generation has completed, so a slow stale convergence can never
// resurrect an outdated ready/reconciling status. Captures flow through a
// channel, which also fences each capture.
func TestPeriodicSkipPathStaleCallbacksRemainGuarded(t *testing.T) {
	root := t.TempDir()
	type callbacks struct {
		onReconcile func()
		onComplete  func(error)
	}
	var captured chan callbacks
	f, fn, _ := readyServicesFixture(t, root, "svc-skipgen",
		func(*state.State) func(string, *app.Template, string, func(), func(error)) {
			captured = make(chan callbacks, 8)
			return func(name string, _ *app.Template, image string, onReconcileStart func(), onComplete func(error)) {
				captured <- callbacks{onReconcile: onReconcileStart, onComplete: onComplete}
			}
		})

	// An unchanged pass captures callbacks for the current desired generation;
	// leave them pending.
	f.start(t)
	f.enqueueFence(t, fn.Name)
	c1 := <-captured

	// A newer desired generation starts (content changes) and completes before
	// the pending callbacks run.
	if err := writeFileBytes(fn.Dir, "index.js",
		"export function hi(e, context){ console.log('v2'); }\n"); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	f.fence(t, fn.Name)
	c2 := <-captured
	c2.onReconcile()
	c2.onComplete(nil)
	before, _ := f.st.GetApp(fn.Name)
	if before.Status != state.StatusReady {
		t.Fatalf("precondition: status = %q, want ready", before.Status)
	}

	// The older generation's callbacks must not land.
	c1.onReconcile()
	c1.onComplete(nil)

	after, _ := f.st.GetApp(fn.Name)
	if after.Status != state.StatusReady {
		t.Fatalf("status = %q, want ready (stale callbacks must not land)", after.Status)
	}
	if after.UpdatedAt != before.UpdatedAt {
		t.Fatalf("updated_at = %q, want unchanged %q (stale callbacks must be ignored)", after.UpdatedAt, before.UpdatedAt)
	}
	if after.LastReconcileStatus != before.LastReconcileStatus {
		t.Fatalf("last_reconcile_status = %q, want unchanged %q", after.LastReconcileStatus, before.LastReconcileStatus)
	}
}

//go:build !integration && !e2e

package runner

import (
	"context"
	"strings"
	"sync"
	"testing"

	"relay/internal/app"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// indexedTemplate parses one of the shared indexed template generations for an
// UpdateAppTemplate call, so rule/index assertions reuse the exact battery the
// index tests pin.
func indexedTemplate(t *testing.T, yaml string) *app.Template {
	t.Helper()
	tmpl, err := app.ParseTemplate([]byte(yaml))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	return tmpl
}

// pendingUpdateTmpl is the desired generation installed as pending beside the
// active entry: its distinct handler proves the pending rules survive an
// active-template update.
const pendingUpdateTmpl = `runtime: nodejs24.x
events:
  - handler: pending.rule
    pattern:
      event_name: [MODIFY]
`

// UpdateAppTemplate is a republish seam for AVAILABLE entries only: an absent
// name, a caller/app name mismatch, or an unavailable entry must leave the
// registry exactly as it was.
func TestRegistryUpdateAppTemplateRejectsAbsentAndUnavailable(t *testing.T) {
	t.Run("absent name", func(t *testing.T) {
		reg := New(nil, testutil.DiscardLogger()).Registry()

		if reg.UpdateAppTemplate("ghost", app.App{
			Name: "ghost", Template: indexedTemplate(t, indexedTmplB),
		}) {
			t.Fatal("UpdateAppTemplate on an absent name = true, want false")
		}
		if got := reg.GetByName("ghost"); got != nil {
			t.Fatalf("GetByName(ghost) = %v, want nil (a rejected update adds nothing)", got)
		}
	})

	t.Run("app name does not match the entry", func(t *testing.T) {
		reg := New([]*PreparedApp{
			parsedFn(t, "alpha", indexedTmplA, &countingExecutor{}),
		}, testutil.DiscardLogger()).Registry()
		before := reg.GetByName("alpha")
		oldTmpl := before.App().Template

		if reg.UpdateAppTemplate("alpha", app.App{
			Name: "other", Template: indexedTemplate(t, indexedTmplB),
		}) {
			t.Fatal("UpdateAppTemplate with a mismatched app name = true, want false")
		}
		if got := reg.GetByName("alpha"); got != before {
			t.Fatal("a rejected update must not republish the entry")
		}
		if got := reg.GetByName("alpha").App().Template; got != oldTmpl {
			t.Fatalf("template = %p, want the untouched %p", got, oldTmpl)
		}
	})

	t.Run("unavailable entry", func(t *testing.T) {
		broken := unavailableMatchFn(t, "broken")
		reg := New([]*PreparedApp{broken}, testutil.DiscardLogger()).Registry()
		before := reg.GetByName("broken")
		oldTmpl := before.App().Template

		if reg.UpdateAppTemplate("broken", app.App{
			Name: "broken", Template: indexedTemplate(t, indexedTmplB),
		}) {
			t.Fatal("UpdateAppTemplate on an unavailable entry = true, want false")
		}
		got := reg.GetByName("broken")
		if got != before {
			t.Fatal("a rejected update must not republish the entry")
		}
		if got.Prepared() != nil {
			t.Fatalf("Prepared() = %v, want nil (the entry stays unavailable)", got.Prepared())
		}
		if got.App().Template != oldTmpl {
			t.Fatalf("template = %p, want the untouched %p", got.App().Template, oldTmpl)
		}
	})
}

// For an available entry the update republishes the app definition with the
// SAME prepared handle and executor: the entry stays runnable, matching
// follows the new template through the rebuilt rule index (the old rules stop
// matching), the pending desired set is untouched, and a different app's entry
// is not disturbed.
func TestRegistryUpdateAppTemplateRepublishesAvailableEntry(t *testing.T) {
	exec := &recordingExecutor{}
	neighbor := newFn(t, "neighbor")
	target := parsedFn(t, "alpha", indexedTmplA, exec)
	r := New([]*PreparedApp{target, neighbor}, testutil.DiscardLogger())
	reg := r.Registry()
	reg.SetPending("alpha", app.App{
		Name: "alpha", Template: indexedTemplate(t, pendingUpdateTmpl),
	})
	before := reg.GetByName("alpha")
	oldTmpl := before.App().Template
	if oldTmpl == nil || before.Prepared() == nil {
		t.Fatalf("setup: template=%p prepared=%v, want both present",
			oldTmpl, before.Prepared())
	}

	// control: before the update the OLD rules drive matching.
	if err := r.Handle(context.Background(), "m",
		map[string]any{"status": "COMPLETED"}); err != nil {
		t.Fatalf("Handle before update: %v", err)
	}
	if handlers, _ := exec.got(); strings.Join(handlers, ",") != "handler.eq" {
		t.Fatalf("handlers before update = %v, want the old generation's [handler.eq]", handlers)
	}

	nextTmpl := indexedTemplate(t, indexedTmplB)
	if !reg.UpdateAppTemplate("alpha", app.App{Name: "alpha", Template: nextTmpl}) {
		t.Fatal("UpdateAppTemplate = false, want true for an available entry")
	}

	// the new definition is published while the prepared generation is kept
	// exactly as it was: same image handle, still available.
	after := reg.GetByName("alpha")
	if after.App().Template != nextTmpl {
		t.Fatalf("published template = %p, want the new %p",
			after.App().Template, nextTmpl)
	}
	if after.Prepared() == nil {
		t.Fatal("entry must stay available after a template update")
	}
	if after.Prepared() != before.Prepared() {
		t.Fatalf("prepared handle changed: before image %q, after image %q "+
			"(the update must reuse the prepared generation)",
			before.Prepared().Image, after.Prepared().Image)
	}
	if after.Prepared().Image != "x" {
		t.Fatalf("prepared image = %q, want the unchanged %q",
			after.Prepared().Image, "x")
	}

	// the rebuilt index drives matching from the NEW template: the same event
	// now runs only the new generation's rules, and the old rule never runs
	// again — while the executor (preserved on the entry) still executes.
	if err := r.Handle(context.Background(), "m",
		map[string]any{"status": "COMPLETED"}); err != nil {
		t.Fatalf("Handle after update: %v", err)
	}
	if handlers, _ := exec.got(); strings.Join(handlers, ",") != "handler.eq,handler.absent" {
		t.Fatalf("handlers after update = %v, want [handler.eq handler.absent] "+
			"(the old rule must not run again)", handlers)
	}
	if err := r.Handle(context.Background(), "m",
		map[string]any{"score": 92}); err != nil {
		t.Fatalf("Handle for the new generation's rule: %v", err)
	}
	if handlers, _ := exec.got(); strings.Join(handlers, ",") !=
		"handler.eq,handler.absent,handler.numeric,handler.absent" {
		t.Fatalf("cumulative handlers = %v, want the control plus exactly the "+
			"new generation's rules", handlers)
	}

	// the fresh index generation indexes the new entry, not the superseded one
	snap := reg.snapshotPinned()
	defer snap.release()
	if snap.rulesFor(after) == nil {
		t.Fatal("the new generation must carry a candidate index")
	}
	if snap.rulesFor(target) != nil {
		t.Fatal("the superseded entry must not appear in the new index generation")
	}

	// the pending desired set is untouched by a template update
	if !reg.HasPending("alpha") {
		t.Fatal("the pending desired entry must survive a template update")
	}
	if names := reg.PendingNames(); len(names) != 1 || names[0] != "alpha" {
		t.Fatalf("PendingNames = %v, want [alpha]", names)
	}
	if len(snap.pending) != 1 {
		t.Fatalf("snapshot pending entries = %d, want 1", len(snap.pending))
	}
	got := handlerNames(snap.matchingPendingRules(snap.pending[0],
		map[string]any{"event_name": "MODIFY"}))
	if strings.Join(got, ",") != "pending.rule" {
		t.Fatalf("pending rules after update = %v, want [pending.rule]", got)
	}

	// a different app's entry is not disturbed
	if reg.GetByName("neighbor") != neighbor {
		t.Fatal("a different app's entry must be untouched")
	}
}

// The republished entry takes a SHARE of the publication lease and the
// superseded entry's own reference is released after the swap, so the image's
// reference count stays at exactly one publication — no stranded share, no
// dropped admission — and removal releases it completely.
func TestRegistryUpdateAppTemplateKeepsPublicationLeaseRefs(t *testing.T) {
	exec := newLeaseExecutor()
	reg := New([]*PreparedApp{
		preparedWithLease(t, "a", "relay-app-a:v1", exec),
	}, testutil.DiscardLogger()).Registry()
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 1 {
		t.Fatalf("publication lease count = %d, want 1", got)
	}

	if !reg.UpdateAppTemplate("a", app.App{
		Name: "a", Template: indexedTemplate(t, indexedTmplB),
	}) {
		t.Fatal("UpdateAppTemplate = false, want true")
	}
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 1 {
		t.Fatalf("lease count after update = %d, want exactly 1 "+
			"(one shared publication; the old reference released)", got)
	}

	// the republished entry exposes a live publication pin of its own
	pin := reg.GetByName("a").SharePublication()
	if pin == nil {
		t.Fatal("the republished entry must expose its publication lease")
	}
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 2 {
		t.Fatalf("lease count while pinning = %d, want 2 (publication + pin)", got)
	}
	pin.Release()
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 1 {
		t.Fatalf("lease count after pin release = %d, want 1", got)
	}

	// removal releases the republished entry's reference completely
	reg.Replace("a", nil)
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 0 {
		t.Fatalf("lease count after removal = %d, want 0 (no stranded reference)", got)
	}
}

// A pre-update pinned snapshot keeps serving the OLD immutable app template
// and its generation's rules until it is closed, while a new lookup sees the
// new template; the image's lease refs stay correct through snapshot close and
// removal (the old publication is released by the update, the pin holds the
// image until the snapshot closes, and the republished entry then owns the
// single remaining reference).
func TestRegistryUpdateAppTemplateKeepsPinnedSnapshotOnOldTemplate(t *testing.T) {
	exec := newLeaseExecutor()
	oldTmpl := indexedTemplate(t, indexedTmplA)
	lease, err := exec.mgr.AcquireImageLease("relay-app-a:v1")
	if err != nil {
		t.Fatalf("acquire lease: %v", err)
	}
	pf := NewPrepared(
		app.App{Name: "a", Template: oldTmpl},
		&runtime.Prepared{Name: "a", Image: "relay-app-a:v1"},
		exec,
	)
	pf.lease = lease
	reg := New([]*PreparedApp{pf}, testutil.DiscardLogger()).Registry()

	snap := reg.snapshotPinned()
	if snap.pinFor(pf) == nil {
		t.Fatal("snapshot must pin the published image")
	}
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 2 {
		t.Fatalf("lease count after snapshot = %d, want 2 (publication + pin)", got)
	}

	nextTmpl := indexedTemplate(t, indexedTmplB)
	if !reg.UpdateAppTemplate("a", app.App{Name: "a", Template: nextTmpl}) {
		t.Fatal("UpdateAppTemplate = false, want true")
	}

	// the pre-update snapshot still observes the old immutable entry, its old
	// template, and its generation's rules — not resolved against the new entry
	if len(snap.fns) != 1 {
		t.Fatalf("snapshot apps = %d, want 1", len(snap.fns))
	}
	pinned := snap.fns[0]
	if pinned != pf {
		t.Fatal("the snapshot must keep serving the entry generation it pinned")
	}
	if pinned.App().Template != oldTmpl {
		t.Fatalf("snapshot template = %p, want the old immutable %p",
			pinned.App().Template, oldTmpl)
	}
	if got := handlerNames(snap.matchingRules(pinned,
		map[string]any{"status": "COMPLETED"})); len(got) != 1 || got[0] != "handler.eq" {
		t.Fatalf("snapshot rules = %v, want the old generation's [handler.eq]", got)
	}
	// the update released the old publication but the snapshot pin keeps the
	// image admitted alongside the republished entry's shared reference
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 2 {
		t.Fatalf("lease count after update = %d, want 2 (pin + republished entry)", got)
	}

	// while a new lookup sees the new template on the preserved generation
	fresh := reg.GetByName("a")
	if fresh.App().Template != nextTmpl {
		t.Fatalf("lookup template = %p, want the new %p", fresh.App().Template, nextTmpl)
	}
	if fresh.Prepared() == nil || fresh.Prepared().Image != "relay-app-a:v1" {
		t.Fatalf("prepared = %v, want the preserved relay-app-a:v1 generation", fresh.Prepared())
	}

	// closing the snapshot drops the pin: only the republished publication
	// remains
	snap.release()
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 1 {
		t.Fatalf("lease count after snapshot close = %d, want 1", got)
	}

	// a post-update snapshot pins the NEW entry, and its close plus the entry's
	// removal drain the image to zero with nothing stranded
	after := reg.snapshotPinned()
	if after.pinFor(fresh) == nil {
		t.Fatal("a post-update snapshot must pin the republished entry")
	}
	if len(after.fns) != 1 || after.fns[0].App().Template != nextTmpl {
		t.Fatal("a post-update snapshot must serve the new template")
	}
	after.release()
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 1 {
		t.Fatalf("lease count after post-update snapshot close = %d, want 1", got)
	}
	reg.Replace("a", nil)
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 0 {
		t.Fatalf("lease count after removal = %d, want 0 (no stranded pin)", got)
	}
}

// The share happens BEFORE the superseded entry's release, so a published
// entry's image is never transiently unadmitted: while an updater republishes
// the entry under bounded churn, an observer never sees a zero reference count,
// and the final state is exactly one publication that removal drains to zero.
func TestRegistryUpdateAppTemplateNeverDropsImageAdmission(t *testing.T) {
	exec := newLeaseExecutor()
	reg := New([]*PreparedApp{
		preparedWithLease(t, "a", "relay-app-a:v1", exec),
	}, testutil.DiscardLogger()).Registry()
	nextTmpl := indexedTemplate(t, indexedTmplB)

	const iterations = 200
	problems := make(chan string, 1)
	report := func(msg string) {
		select {
		case problems <- msg:
		default:
		}
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(stop)
		for i := 0; i < iterations; i++ {
			if !reg.UpdateAppTemplate("a", app.App{Name: "a", Template: nextTmpl}) {
				report("UpdateAppTemplate returned false for a published entry")
				return
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if got := exec.mgr.LeaseCount("relay-app-a:v1"); got == 0 {
				report("lease count dropped to 0 while the entry was published")
				return
			}
		}
	}()

	wg.Wait()
	select {
	case msg := <-problems:
		t.Fatal(msg)
	default:
	}
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 1 {
		t.Fatalf("lease count after churn = %d, want 1 (single publication, no stranded share)", got)
	}
	reg.Replace("a", nil)
	if got := exec.mgr.LeaseCount("relay-app-a:v1"); got != 0 {
		t.Fatalf("lease count after removal = %d, want 0", got)
	}
}

//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// imageMissingExecutionError builds the runtime's typed image-loss failure —
// ImageInspect proved the exact app image is gone — wrapped in the
// preparation-phase error production carries, so the notification check must
// travel the same wrap chain production sees.
func imageMissingExecutionError(image string) error {
	return &runtime.InfrastructureError{
		Phase: runtime.PhaseCreate,
		Err: fmt.Errorf("inspect image %q: no such image: %w",
			image, runtime.ErrImageNotFound),
	}
}

// unrelatedDockerNotFoundError is a generic Docker not-found (a missing
// control network, say) from the same execution phase: it must never be
// classified as the app image having been removed.
func unrelatedDockerNotFoundError() error {
	return &runtime.InfrastructureError{
		Phase: runtime.PhaseCreate,
		Err:   fmt.Errorf("create container: %w: network not found", cerrdefs.ErrNotFound),
	}
}

// imageLossExec fails every execution with a fixed error and counts its
// calls, so a test can drive one exact failure shape through the shared
// execution boundary.
type imageLossExec struct {
	mu    sync.Mutex
	calls int
	err   error
}

func (e *imageLossExec) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	e.mu.Lock()
	e.calls++
	e.mu.Unlock()
	return e.err
}

func (e *imageLossExec) callCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

// imageLossNotice is one recorded image-not-found hint.
type imageLossNotice struct {
	name      string
	published *runtime.Prepared
}

// noticeRecorder captures every hint the runner forwards.
type noticeRecorder struct {
	mu      sync.Mutex
	notices []imageLossNotice
}

func (n *noticeRecorder) record(name string, published *runtime.Prepared) {
	n.mu.Lock()
	n.notices = append(n.notices, imageLossNotice{name: name, published: published})
	n.mu.Unlock()
}

func (n *noticeRecorder) all() []imageLossNotice {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]imageLossNotice(nil), n.notices...)
}

// TestHandleNotifiesMissingActiveImageKeepingRetryOutcome pins the shared
// runner boundary for the event path: a typed not-found execution failure is
// forwarded once as a hint naming the app and the EXACT published generation
// handle, while the delivery outcome stays the unchanged retryable failure
// (plain error, one 1m backoff, not terminal, typed classification intact).
func TestHandleNotifiesMissingActiveImageKeepingRetryOutcome(t *testing.T) {
	// Given an event app whose executor fails as a removed active image does.
	exec := &imageLossExec{err: imageMissingExecutionError("orders:v1")}
	pf := alwaysMatchFn(t, "orders", exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When a matching event is delivered.
	err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})

	// Then the execution outcome is unchanged: a plain retryable error that
	// still carries the typed not-found classification.
	if err == nil || errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle error = %v, want a plain (retryable) error", err)
	}
	if !errors.Is(err, runtime.ErrImageNotFound) {
		t.Fatalf("Handle error = %v, want the typed image-missing classification preserved", err)
	}
	if len(prog.failures) != 1 || prog.failures[0] != time.Minute {
		t.Fatalf("failures = %v, want [1m]", prog.failures)
	}
	if prog.IsTerminal("orders/index.run") {
		t.Fatal("invocation must not be terminal after a retryable failure")
	}

	// And exactly one hint was forwarded for the exact published generation.
	notices := rec.all()
	if len(notices) != 1 {
		t.Fatalf("notices = %d, want 1", len(notices))
	}
	if notices[0].name != "orders" {
		t.Fatalf("notice app = %q, want orders", notices[0].name)
	}
	if notices[0].published != pf.Prepared() {
		t.Fatal("notice must carry the exact published generation handle")
	}
}

// TestHandleDoesNotNotifyForUnrelatedDockerNotFound pins the narrowed
// classification: a generic Docker not-found from the same execution phase
// (a missing control network, a vanished container) is not an image-loss
// signal and must never be forwarded, while its retryable outcome is unchanged.
func TestHandleDoesNotNotifyForUnrelatedDockerNotFound(t *testing.T) {
	// Given an event app whose executor fails with an unrelated Docker
	// not-found, wrapped exactly like a real create-phase failure.
	exec := &imageLossExec{err: unrelatedDockerNotFoundError()}
	pf := alwaysMatchFn(t, "orders", exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When a matching event is delivered.
	err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})

	// Then the failure stays retryable and no image-loss hint is forwarded.
	if err == nil || errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle error = %v, want a plain (retryable) error", err)
	}
	if len(prog.failures) != 1 || prog.failures[0] != time.Minute {
		t.Fatalf("failures = %v, want [1m]", prog.failures)
	}
	if got := rec.all(); len(got) != 0 {
		t.Fatalf("notices = %d, want 0 for an unrelated Docker not-found", len(got))
	}
}

// TestHandleDoesNotNotifyForNonNotFoundFailure pins the negative at the same
// shared boundary: an ordinary execution failure returns the same retryable
// outcome but is never forwarded as an image-loss hint.
func TestHandleDoesNotNotifyForNonNotFoundFailure(t *testing.T) {
	// Given an event app whose executor fails with an ordinary error.
	exec := &imageLossExec{err: errors.New("boom")}
	pf := alwaysMatchFn(t, "orders", exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When a matching event is delivered.
	err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})

	// Then the failure stays retryable and no hint is forwarded.
	if err == nil || errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle error = %v, want a plain (retryable) error", err)
	}
	if len(prog.failures) != 1 || prog.failures[0] != time.Minute {
		t.Fatalf("failures = %v, want [1m]", prog.failures)
	}
	if got := rec.all(); len(got) != 0 {
		t.Fatalf("notices = %d, want 0 for a non-not-found failure", len(got))
	}
}

// TestHandleMissingImageKeepsExhaustionOutcome pins that the hint never
// suppresses the terminal decision: with no retries left the same typed
// not-found failure still exhausts the invocation (DLQ-routed) after notifying.
func TestHandleMissingImageKeepsExhaustionOutcome(t *testing.T) {
	// Given a zero-retry app whose executor fails as a removed image does.
	exec := &imageLossExec{err: imageMissingExecutionError("orders:v1")}
	pf := fnWithRetries(t, "orders", 0, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When a matching event is delivered.
	err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})

	// Then the single attempt exhausts exactly as before the hint existed,
	// and the hint is still forwarded once.
	if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle error = %v, want ErrInvocationExhausted", err)
	}
	if !prog.IsTerminal("orders/index.run") {
		t.Fatal("invocation must be terminal (exhausted) after the final attempt")
	}
	if len(prog.failures) != 0 {
		t.Fatalf("failures = %v, want none (exhausted, not retried)", prog.failures)
	}
	notices := rec.all()
	if len(notices) != 1 || notices[0].published != pf.Prepared() {
		t.Fatalf("notices = %v, want exactly one for the published generation", notices)
	}
}

// TestHandleClaimFailureDoesNotNotify pins that a failure BEFORE execution
// never reaches the notification seam: an ambiguous TryStart claim spends no
// attempt, runs no executor, and forwards no hint, while the delivery keeps
// the unchanged claim-unconfirmed contract.
func TestHandleClaimFailureDoesNotNotify(t *testing.T) {
	// Given an event app whose claim store fails ambiguously.
	exec := &imageLossExec{err: imageMissingExecutionError("orders:v1")}
	pf := alwaysMatchFn(t, "orders", exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	prog.startErr = errors.New("redis unavailable")
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When a matching event is delivered.
	err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})

	// Then the claim failure surfaces unchanged, with no execution and no hint.
	if !errors.Is(err, brokerredis.ErrInvocationClaimUnconfirmed) {
		t.Fatalf("Handle error = %v, want ErrInvocationClaimUnconfirmed", err)
	}
	if exec.callCount() != 0 {
		t.Fatalf("executor calls = %d, want 0 when the claim failed", exec.callCount())
	}
	if got := rec.all(); len(got) != 0 {
		t.Fatalf("notices = %d, want 0 when the claim failed", len(got))
	}
}

// TestScheduleInvokeNotifiesMissingActiveImage covers the schedule path
// through the same shared execution boundary: InvokeHandler's not-found
// failure forwards one hint for the exact published generation.
func TestScheduleInvokeNotifiesMissingActiveImage(t *testing.T) {
	// Given a scheduled app whose executor fails as a removed image does.
	exec := &imageLossExec{err: imageMissingExecutionError("fn:v1")}
	pf := schedFn(t, "fn", exec, app.DefaultTimeout)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)

	// When the schedule occurrence is invoked.
	err := r.InvokeHandler(
		context.Background(), "1-0", "fn", "sched", "index.run", []byte(`{}`))

	// Then the failure surfaces and exactly one hint names the app and its
	// exact published generation.
	if err == nil {
		t.Fatal("expected InvokeHandler to fail")
	}
	if exec.callCount() != 1 {
		t.Fatalf("executor calls = %d, want 1", exec.callCount())
	}
	notices := rec.all()
	if len(notices) != 1 {
		t.Fatalf("notices = %d, want 1", len(notices))
	}
	if notices[0].name != "fn" || notices[0].published != pf.Prepared() {
		t.Fatalf("notice = {%q %p}, want {fn %p}",
			notices[0].name, notices[0].published, pf.Prepared())
	}
}

// TestManualInvokeNotifiesMissingActiveImage covers the manual path through
// the same shared execution boundary: InvokeApp's not-found failure forwards
// one hint for the exact published generation.
func TestManualInvokeNotifiesMissingActiveImage(t *testing.T) {
	// Given a manual-invocable app whose executor fails as a removed image does.
	exec := &imageLossExec{err: imageMissingExecutionError("fn:v1")}
	pf := alwaysMatchFn(t, "fn", exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)

	// When an operator invokes the app.
	count, err := r.InvokeApp(
		context.Background(), "fn", map[string]any{"event_name": "INSERT"})

	// Then the failure surfaces after one attempt and one hint is forwarded.
	if err == nil {
		t.Fatal("expected InvokeApp to fail")
	}
	if count != 1 {
		t.Fatalf("invoked = %d, want 1", count)
	}
	notices := rec.all()
	if len(notices) != 1 {
		t.Fatalf("notices = %d, want 1", len(notices))
	}
	if notices[0].name != "fn" || notices[0].published != pf.Prepared() {
		t.Fatalf("notice = {%q %p}, want {fn %p}",
			notices[0].name, notices[0].published, pf.Prepared())
	}
}

// TestMissingImageNoticeRequiresWiredNotifier pins that hinting is optional
// and reconfigurable: an unwired notifier never panics and surfaces the
// failure normally, and clearing the notifier stops the hints.
func TestMissingImageNoticeRequiresWiredNotifier(t *testing.T) {
	// Given a not-found failure with NO notifier wired.
	exec := &imageLossExec{err: imageMissingExecutionError("fn:v1")}
	pf := alwaysMatchFn(t, "fn", exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)

	// When the failure executes, then the notifier is wired and cleared.
	if err := r.Handle(context.Background(), "msg-none",
		map[string]any{"event_name": "INSERT"}); err == nil {
		t.Fatal("expected the not-found failure to surface without a notifier")
	}
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	r.SetImageNotFoundNotifier(nil)
	if err := r.Handle(context.Background(), "msg-cleared",
		map[string]any{"event_name": "INSERT"}); err == nil {
		t.Fatal("expected the not-found failure to surface after clearing the notifier")
	}

	// Then no hint was ever recorded.
	if got := rec.all(); len(got) != 0 {
		t.Fatalf("notices = %d, want 0 with the notifier cleared", len(got))
	}
}

// TestMissingImageNoticeSkipsPublishedHandleWithoutImage pins the guard on a
// published generation that carries no app image (a no-runtime generation):
// there is no image that could be missing, so no hint is forwarded.
func TestMissingImageNoticeSkipsPublishedHandleWithoutImage(t *testing.T) {
	// Given an available app whose published handle has no image reference.
	exec := &imageLossExec{err: imageMissingExecutionError("no-runtime")}
	pf := NewPrepared(
		app.App{
			Name: "fn",
			Template: &app.Template{
				Runtime: "nodejs24.x",
				Events:  []app.EventRule{alwaysMatchRule(time.Second)},
			},
		},
		&runtime.Prepared{Name: "fn"},
		exec,
	)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)

	// When the not-found failure executes.
	if err := r.Handle(context.Background(), "msg-1",
		map[string]any{"event_name": "INSERT"}); err == nil {
		t.Fatal("expected the not-found failure to surface")
	}

	// Then no hint is forwarded for an image-less generation.
	if got := rec.all(); len(got) != 0 {
		t.Fatalf("notices = %d, want 0 for a published handle without an image", len(got))
	}
}

//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// imageGateExec models an executor whose runtime can prove an app image is
// missing before an invocation claims an attempt. The check is independent of
// Execute, so a test can toggle availability between deliveries without
// changing the execution path.
type imageGateExec struct {
	mu        sync.Mutex
	missing   bool
	checkErr  error
	execErr   error
	checks    int
	calls     int
	lastImage string
}

func (e *imageGateExec) CheckExecutionImage(
	_ context.Context, prepared *runtime.Prepared,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.checks++
	e.lastImage = prepared.Image
	if e.checkErr != nil {
		return e.checkErr
	}
	if e.missing {
		return fmt.Errorf("inspect image %q: %w", prepared.Image, runtime.ErrImageNotFound)
	}
	return nil
}

func (e *imageGateExec) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	return e.execErr
}

func (e *imageGateExec) setMissing(missing bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.missing = missing
}

func (e *imageGateExec) setCheckErr(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.checkErr = err
}

func (e *imageGateExec) counts() (checks, calls int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.checks, e.calls
}

func (e *imageGateExec) checkedImage() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lastImage
}

// TestEventMissingImagePreflightSpendsNoAttemptAtZeroRetries pins the budget
// boundary for a zero-retry event invocation: a confirmed missing active image
// is detected before TryStart, so the delivery stays pending with no attempt
// spent, no failure/backoff, no exhaustion, and no execution. Once the image is
// available again the same invocation runs as attempt 1 and completes.
func TestEventMissingImagePreflightSpendsNoAttemptAtZeroRetries(t *testing.T) {
	exec := &imageGateExec{missing: true}
	pf := fnWithRetries(t, "orders", 0, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle error = %v, want ErrInvocationNotEligible", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle error = %v, must not exhaust a missing image", err)
	}
	checks, calls := exec.counts()
	if checks != 1 || calls != 0 {
		t.Fatalf("checks=%d calls=%d, want 1 check and 0 executions", checks, calls)
	}
	if got := exec.checkedImage(); got != pf.Prepared().Image {
		t.Fatalf("checked image = %q, want exact published image %q",
			got, pf.Prepared().Image)
	}
	prog.mu.Lock()
	attempts := prog.attempts["orders/index.run"]
	failures := len(prog.failures)
	prog.mu.Unlock()
	if attempts != 0 {
		t.Fatalf("attempts = %d, want 0 (pre-claim gate must not spend TryStart)", attempts)
	}
	if failures != 0 {
		t.Fatalf("failures = %d, want 0", failures)
	}
	if prog.IsTerminal("orders/index.run") {
		t.Fatal("missing image must not make the invocation terminal")
	}
	notices := rec.all()
	if len(notices) != 1 || notices[0].name != "orders" ||
		notices[0].published != pf.Prepared() {
		t.Fatalf("notices = %v, want one hint for the exact published generation", notices)
	}

	exec.setMissing(false)
	if err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"}); err != nil {
		t.Fatalf("Handle after image recovery: %v", err)
	}
	if !prog.IsComplete("orders/index.run") {
		t.Fatal("recovered invocation must complete")
	}
	if got := prog.attempts["orders/index.run"]; got != 1 {
		t.Fatalf("attempt after recovery = %d, want 1 (zero-retry budget preserved)", got)
	}
	checks, calls = exec.counts()
	if checks != 2 || calls != 1 {
		t.Fatalf("checks=%d calls=%d, want 2 checks and 1 execution", checks, calls)
	}
}

// TestEventMissingImagePreflightPreservesCompletedSibling pins sibling marker
// preservation: app A's image is missing while app B executes successfully in
// the same event. B completes and its marker stays intact; the message stays
// pending for A. After A recovers, B is not re-executed and A runs attempt 1.
func TestEventMissingImagePreflightPreservesCompletedSibling(t *testing.T) {
	missingExec := &imageGateExec{missing: true}
	healthyExec := &imageGateExec{}
	appA := buildFn(fnSpec{
		name:  "alpha",
		image: "relay-app-alpha:v1",
		rules: []app.EventRule{alwaysMatchRule(time.Second)},
	}, missingExec)
	appB := buildFn(fnSpec{
		name:  "beta",
		image: "relay-app-beta:v1",
		rules: []app.EventRule{alwaysMatchRule(time.Second)},
	}, healthyExec)
	r := NewWithMetrics([]*PreparedApp{appA, appB}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle error = %v, want ErrInvocationNotEligible", err)
	}
	if !prog.IsComplete("beta/index.run") {
		t.Fatal("healthy sibling must complete while the missing sibling stays pending")
	}
	if prog.IsTerminal("alpha/index.run") {
		t.Fatal("missing image sibling must stay non-terminal")
	}
	prog.mu.Lock()
	alphaAttempts := prog.attempts["alpha/index.run"]
	alphaFailures := len(prog.failures)
	prog.mu.Unlock()
	if alphaAttempts != 0 || alphaFailures != 0 {
		t.Fatalf("alpha attempts=%d failures=%d, want 0/0",
			alphaAttempts, alphaFailures)
	}
	checksA, callsA := missingExec.counts()
	checksB, callsB := healthyExec.counts()
	if checksA != 1 || callsA != 0 {
		t.Fatalf("alpha checks=%d calls=%d, want 1/0", checksA, callsA)
	}
	if checksB != 1 || callsB != 1 {
		t.Fatalf("beta checks=%d calls=%d, want 1/1", checksB, callsB)
	}
	notices := rec.all()
	if len(notices) != 1 || notices[0].name != "alpha" ||
		notices[0].published != appA.Prepared() {
		t.Fatalf("notices = %v, want one hint for alpha's published generation", notices)
	}

	missingExec.setMissing(false)
	if err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"}); err != nil {
		t.Fatalf("Handle after alpha recovery: %v", err)
	}
	if !prog.IsComplete("alpha/index.run") || !prog.IsComplete("beta/index.run") {
		t.Fatal("both invocations must be complete after recovery")
	}
	_, callsA = missingExec.counts()
	_, callsB = healthyExec.counts()
	if callsA != 1 || callsB != 1 {
		t.Fatalf("calls after recovery alpha=%d beta=%d, want 1/1 (no sibling re-run)",
			callsA, callsB)
	}
	if got := prog.attempts["alpha/index.run"]; got != 1 {
		t.Fatalf("alpha attempt after recovery = %d, want 1", got)
	}
}

// TestEventMissingImagePreflightStillRoutesExhaustedToDLQ pins the precise
// terminal fence: an invocation already exhausted before the image vanished is
// terminal work and must still drive the DLQ decision rather than being held
// pending by the preflight gate.
func TestEventMissingImagePreflightStillRoutesExhaustedToDLQ(t *testing.T) {
	exec := &imageGateExec{execErr: errors.New("boom")}
	pf := fnWithRetries(t, "orders", 0, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	if err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"}); !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("initial failing Handle = %v, want ErrInvocationExhausted", err)
	}
	if !prog.IsTerminal("orders/index.run") {
		t.Fatal("sanity: invocation must be exhausted")
	}

	exec.setMissing(true)
	err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})
	if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("redelivery with missing image = %v, want ErrInvocationExhausted (DLQ reroute)", err)
	}
}

// TestScheduleMissingImagePreflightSpendsNoAttemptAtZeroRetries pins the same
// pre-admission budget guarantee for schedule occurrences: a confirmed missing
// image leaves the occurrence pending without pinning a descriptor or claiming
// an attempt, and the recovery delivery executes as attempt 1.
func TestScheduleMissingImagePreflightSpendsNoAttemptAtZeroRetries(t *testing.T) {
	exec := &imageGateExec{missing: true}
	pf := schedFnRetries(t, "fn", exec, app.DefaultTimeout, 0)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("InvokeHandler error = %v, want ErrInvocationNotEligible", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("InvokeHandler error = %v, must not exhaust a missing image", err)
	}
	checks, calls := exec.counts()
	if checks != 1 || calls != 0 {
		t.Fatalf("checks=%d calls=%d, want 1 check and 0 executions", checks, calls)
	}
	prog.mu.Lock()
	attempts := prog.attempts["fn/index.run"]
	failures := len(prog.failures)
	pinned := prog.scheduleDesc
	prog.mu.Unlock()
	if attempts != 0 || failures != 0 {
		t.Fatalf("attempts=%d failures=%d, want 0/0", attempts, failures)
	}
	if pinned != nil {
		t.Fatal("missing image must not pin the schedule descriptor before execution")
	}
	if prog.IsTerminal("fn/index.run") {
		t.Fatal("missing image must not make the schedule invocation terminal")
	}
	notices := rec.all()
	if len(notices) != 1 || notices[0].name != "fn" ||
		notices[0].published != pf.Prepared() {
		t.Fatalf("notices = %v, want one hint for the exact published generation", notices)
	}

	exec.setMissing(false)
	if err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`)); err != nil {
		t.Fatalf("InvokeHandler after image recovery: %v", err)
	}
	if !prog.IsComplete("fn/index.run") {
		t.Fatal("recovered schedule invocation must complete")
	}
	if got := prog.attempts["fn/index.run"]; got != 1 {
		t.Fatalf("attempt after recovery = %d, want 1", got)
	}
}

// TestScheduleMissingImagePreflightStillRoutesExhaustedToDLQ pins the schedule
// terminal fence: an already exhausted schedule marker still routes to the DLQ
// even when its image is currently missing.
func TestScheduleMissingImagePreflightStillRoutesExhaustedToDLQ(t *testing.T) {
	exec := &imageGateExec{execErr: errors.New("boom")}
	pf := schedFnRetries(t, "fn", exec, app.DefaultTimeout, 0)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	if err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`)); !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("initial failing InvokeHandler = %v, want ErrInvocationExhausted", err)
	}
	if !prog.IsTerminal("fn/index.run") {
		t.Fatal("sanity: schedule invocation must be exhausted")
	}

	exec.setMissing(true)
	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("redelivery with missing image = %v, want ErrInvocationExhausted (DLQ reroute)", err)
	}
}

// TestMissingImagePreflightIgnoresUnknownInspectError pins the narrowness of
// the gate: only a positive image-not-found is treated as unavailability, while
// an inconclusive inspect failure proceeds to normal execution and hints
// nothing.
func TestMissingImagePreflightIgnoresUnknownInspectError(t *testing.T) {
	exec := &imageGateExec{checkErr: errors.New("daemon unavailable")}
	pf := alwaysMatchFn(t, "orders", exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	if err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"}); err != nil {
		t.Fatalf("Handle with unknown inspect error: %v", err)
	}
	if !prog.IsComplete("orders/index.run") {
		t.Fatal("unknown inspect error must not block a healthy execution")
	}
	checks, calls := exec.counts()
	if checks != 1 || calls != 1 {
		t.Fatalf("checks=%d calls=%d, want 1/1", checks, calls)
	}
	if got := rec.all(); len(got) != 0 {
		t.Fatalf("notices = %d, want 0 for an unknown inspect error", len(got))
	}
}

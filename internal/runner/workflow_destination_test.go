//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

func workflowEventFn(t *testing.T, exec Executor) *PreparedApp {
	t.Helper()
	return buildFn(fnSpec{name: "workflow-app", rules: []app.EventRule{{
		Workflow: "flow",
		Pattern:  app.Pattern{},
		Timeout:  time.Second,
		Retries:  0,
	}}}, exec)
}

// A matched workflow destination must never be dispatched as a handler, must
// not claim an attempt, and must leave the stream message pending: no ACK and
// no DLQ until workflow execution exists.
func TestHandleWorkflowDestinationFailsClosed(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{workflowEventFn(t, exec)},
		testutil.DiscardLogger(), metrics.New())

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.Handle(ctx, "1-0", map[string]any{"status": "ok"})
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("handle error = %v, want ErrInvocationNotEligible (pending, no ACK/DLQ)", err)
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (workflow must not dispatch as a handler)", exec.count())
	}
	if len(prog.attempts) != 0 {
		t.Fatalf("workflow destination claimed attempts: %v", prog.attempts)
	}
	if prog.IsComplete("workflow-app/workflow:flow") {
		t.Fatal("workflow destination must not be marked complete")
	}
}

// The state-free path has the same fail-closed behavior: no execution and a
// pending outcome rather than nil (which would ACK the message).
func TestHandleWorkflowDestinationFailsClosedWithoutState(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{workflowEventFn(t, exec)},
		testutil.DiscardLogger(), nil)

	err := r.Handle(context.Background(), "1-0", map[string]any{"status": "ok"})
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("handle error = %v, want ErrInvocationNotEligible", err)
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0", exec.count())
	}
}

// A schedule occurrence whose current definition targets a workflow is left
// pending before admission: no descriptor is pinned, no attempt is claimed, and
// the executor is never invoked with the workflow name as a handler.
func TestInvokeHandlerWorkflowDestinationFailsClosed(t *testing.T) {
	exec := &countingExecutor{}
	pf := buildFn(fnSpec{
		name: "workflow-app",
		schedules: []app.Schedule{{
			Name:     "sched",
			Workflow: "flow",
			Cron:     "0 3 * * *",
			Location: time.UTC,
			Timeout:  time.Second,
			Retries:  0,
		}},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), metrics.New())

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	err := r.InvokeHandler(ctx, "1-0", "workflow-app", "sched", "workflow:flow", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("schedule error = %v, want ErrInvocationNotEligible", err)
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0", exec.count())
	}
	if prog.scheduleDesc != nil {
		t.Fatalf("workflow schedule must not admit a descriptor: %+v", prog.scheduleDesc)
	}
}

// An already-admitted occurrence whose schedule was later changed to target a
// workflow still completes under its pinned handler. The pinned descriptor is
// authoritative; only an unadmitted workflow occurrence is held pending.
func TestInvokeHandlerPinnedDescriptorBeatsWorkflowChange(t *testing.T) {
	exec := &countingExecutor{}
	pf := buildFn(fnSpec{
		name: "workflow-app",
		schedules: []app.Schedule{{
			Name:     "sched",
			Workflow: "flow",
			Cron:     "0 3 * * *",
			Location: time.UTC,
			Timeout:  time.Second,
			Retries:  0,
		}},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), metrics.New())

	prog := newFakeInvocationState()
	prog.scheduleDesc = &brokerredis.ScheduleDescriptor{
		Schedule: "sched",
		Handler:  "index.run",
		Timeout:  time.Second,
		Retries:  0,
	}
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	if err := r.InvokeHandler(ctx, "1-0", "workflow-app", "sched", "workflow:flow", []byte(`{}`)); err != nil {
		t.Fatalf("admitted occurrence must finish under its pinned handler: %v", err)
	}
	if exec.count() != 1 {
		t.Fatalf("executor calls = %d, want 1", exec.count())
	}
}

// A message matching BOTH a handler rule and a workflow rule executes the
// handler once but still stays pending: the workflow share is unresolved, so
// the aggregate must not ACK the message just because the handler succeeded.
func TestHandleMixedHandlerAndWorkflowDestinationStaysPending(t *testing.T) {
	exec := &countingExecutor{}
	pf := buildFn(fnSpec{name: "mixed-app", rules: []app.EventRule{
		{Handler: "index.run", Pattern: app.Pattern{}, Timeout: time.Second, Retries: 0},
		{Workflow: "flow", Pattern: app.Pattern{}, Timeout: time.Second, Retries: 0},
	}}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), metrics.New())

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.Handle(ctx, "1-0", map[string]any{"status": "ok"})
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("handle error = %v, want ErrInvocationNotEligible (workflow share unresolved)", err)
	}
	if exec.count() != 1 {
		t.Fatalf("executor calls = %d, want 1 (only the handler rule executes)", exec.count())
	}
	if !prog.IsComplete("mixed-app/index.run") {
		t.Fatal("handler invocation must be marked complete")
	}
	if prog.IsComplete("mixed-app/workflow:flow") {
		t.Fatal("workflow destination must not be marked complete")
	}
	if len(prog.attempts) != 1 {
		t.Fatalf("claimed attempts = %v, want only the handler's", prog.attempts)
	}
}

// Manual invocation reports the unsupported workflow destination instead of
// executing the workflow name as a handler.
func TestInvokeAppWorkflowDestinationFailsClosed(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{workflowEventFn(t, exec)},
		testutil.DiscardLogger(), nil)

	count, _, err := r.InvokeApp(context.Background(), "workflow-app", map[string]any{"status": "ok"})
	if count != 0 {
		t.Fatalf("invoked = %d, want 0", count)
	}
	if err == nil || !strings.Contains(err.Error(), "workflow execution is not available") {
		t.Fatalf("err = %v, want unsupported workflow error", err)
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0", exec.count())
	}
}

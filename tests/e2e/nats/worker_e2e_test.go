//go:build e2e && nats

package nats_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"relay/internal/dlq"
	"relay/internal/testutil"
)

// TestWorkerNATSDeliversAndShutsDown runs the production worker entry point
// against Compose-managed JetStream, PostgreSQL, and the real Docker runtime. It
// proves readiness through the live control socket, a published event reaching a
// built runtime app whose handler calls back and settles with durable
// acknowledgment evidence, and a graceful shutdown on cancellation.
func TestWorkerNATSDeliversAndShutsDown(t *testing.T) {
	requireWorkerPaths(t)
	_ = testutil.RequireDocker(t)
	adm := requireAdmin(t)
	res := provision(t, adm)
	sink, callbackBase := newCallbackServer(t)
	writeApp(t, callbackBase+"/event")

	dsn := testutil.NewStateDSN(t)
	proc := startWorker(t, workerEnv(t, res, dsn, uniqueName(t, "e2e_node")))
	waitReady(t, proc)

	email := publish(t, adm, res.subject)
	select {
	case got := <-sink.calls:
		if got.tag != "event" || got.email != email {
			t.Fatalf("handler callback tag %q email %q, want tag %q email %q",
				got.tag, got.email, "event", email)
		}
	case <-time.After(settleTimeout):
		t.Fatalf("the runtime handler did not call back within %s\n%s", settleTimeout, proc.logs.String())
	}

	settled := waitForHandlerSettlement(t, res.kv)
	if !settled.SettlementAuthorized {
		t.Fatalf("settled state document has no durable settlement authorization: %+v", settled)
	}
	testutil.WaitFor(t, operationTimeout, "the durable consumer to have no pending acknowledgments", func() bool {
		return ackPending(t, adm, res) == 0
	})

	if err := proc.stop(t); err != nil {
		t.Fatalf("worker.Run returned %v after cancellation, want nil\n%s", err, proc.logs.String())
	}
	if !strings.Contains(proc.logs.String(), "Shutdown complete") {
		t.Fatalf("worker did not complete its shutdown path\n%s", proc.logs.String())
	}
}

func TestWorkerNATSPythonHandlerExecutes(t *testing.T) {
	requireWorkerPaths(t)
	_ = testutil.RequireDocker(t)
	adm := requireAdmin(t)
	res := provision(t, adm)
	sink, callbackBase := newCallbackServer(t)
	writePythonApp(t, callbackBase+"/event")

	proc := startWorker(t, workerEnv(t, res, testutil.NewStateDSN(t), uniqueName(t, "e2e_py_node")))
	waitReady(t, proc)
	email := publish(t, adm, res.subject)
	select {
	case got := <-sink.calls:
		if got.tag != "event" || got.email != email {
			t.Fatalf("Python handler callback tag %q email %q, want tag %q email %q",
				got.tag, got.email, "event", email)
		}
	case <-time.After(settleTimeout):
		t.Fatalf("Python runtime handler did not call back\n%s", proc.logs.String())
	}
	settled := waitForHandlerSettlement(t, res.kv)
	if !settled.SettlementAuthorized {
		t.Fatalf("Python invocation settled without authorization: %+v", settled)
	}
	testutil.WaitFor(t, operationTimeout, "the Python delivery acknowledgment", func() bool {
		return ackPending(t, adm, res) == 0
	})
	if err := proc.stop(t); err != nil {
		t.Fatalf("worker.Run returned %v after cancellation\n%s", err, proc.logs.String())
	}
}

func TestWorkerNATSFiltersEventsAndRunsEveryMatchingHandler(t *testing.T) {
	requireWorkerPaths(t)
	_ = testutil.RequireDocker(t)
	adm := requireAdmin(t)
	res := provision(t, adm)
	sink, callbackBase := newCallbackServer(t)
	writeTemplateApp(t, fmt.Sprintf(`runtime: nodejs24.x
env:
  CALLBACK_FIRST: %q
  CALLBACK_SECOND: %q
events:
  - handler: handler.first
    pattern:
      recordType: [INSERT]
      tableName: [users]
  - handler: handler.second
    pattern:
      recordType: [INSERT]
      tableName: [users]
`, callbackBase+"/first", callbackBase+"/second"),
		map[string]string{"handler.js": `async function call(url, event) {
  const response = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email: event.newImage.email }),
  });
  if (!response.ok) throw new Error("callback failed: " + response.status);
}

export async function first(event) {
  await call(process.env.CALLBACK_FIRST, event);
}
export async function second(event) {
  await call(process.env.CALLBACK_SECOND, event);
}
`})

	proc := startWorker(t, workerEnv(t, res, testutil.NewStateDSN(t), uniqueName(t, "e2e_filter_node")))
	waitReady(t, proc)
	publishPayload(t, adm, res.subject, `{"recordType":"INSERT","tableName":"orders","newImage":{"email":"filtered@example.com"}}`)
	settled := waitForFilteredSettlement(t, res.kv)
	if !settled.SettlementAuthorized || !settled.Classified {
		t.Fatalf("unmatched delivery settled without classification authorization: %+v", settled)
	}
	testutil.WaitFor(t, operationTimeout, "the nonmatching event acknowledgment", func() bool {
		return ackPending(t, adm, res) == 0
	})
	select {
	case got := <-sink.calls:
		t.Fatalf("nonmatching event invoked handler %q with %q", got.tag, got.email)
	case <-time.After(2 * time.Second):
	}

	email := publish(t, adm, res.subject)
	seen := make(map[string]bool, 2)
	for !seen["first"] || !seen["second"] {
		select {
		case got := <-sink.calls:
			if got.email != email {
				t.Fatalf("handler callback email = %q, want %q", got.email, email)
			}
			if got.tag != "first" && got.tag != "second" {
				t.Fatalf("callback tag %q does not identify a matching handler", got.tag)
			}
			if seen[got.tag] {
				t.Fatalf("handler %q ran twice for one event", got.tag)
			}
			seen[got.tag] = true
		case <-time.After(settleTimeout):
			t.Fatalf("both matching handlers did not run within %s, saw %v\n%s",
				settleTimeout, seen, proc.logs.String())
		}
	}
	testutil.WaitFor(t, operationTimeout, "all matching handler invocations to settle", func() bool {
		return ackPending(t, adm, res) == 0
	})
	if err := proc.stop(t); err != nil {
		t.Fatalf("worker.Run returned %v after cancellation\n%s", err, proc.logs.String())
	}
}
func TestWorkerNATSPersistsAndSettlesTerminalHandlerFailure(t *testing.T) {
	requireWorkerPaths(t)
	_ = testutil.RequireDocker(t)
	adm := requireAdmin(t)
	res := provision(t, adm)
	appName := writeTemplateApp(t, `runtime: nodejs24.x
events:
  - handler: handler.fail
    retries: 0
    pattern:
      recordType: [INSERT]
      tableName: [users]
`, map[string]string{"handler.js": `export async function fail() {
  throw new Error("intentional terminal failure");
}
`})
	dsn := testutil.NewStateDSN(t)
	st := testutil.OpenState(t, dsn)
	proc := startWorker(t, workerEnv(t, res, dsn, uniqueName(t, "e2e_dlq_node")))
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("worker logs:\n%s", proc.logs.String())
		}
	})
	waitReady(t, proc)

	publishPayload(t, adm, res.subject, `{"recordType":"INSERT","tableName":"users","newImage":{"email":"failure@example.com"}}`)

	var entry dlq.Entry
	testutil.WaitFor(t, settleTimeout, "the terminal handler failure to be durably written to PostgreSQL", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		entries, err := st.ListDLQEntries(ctx)
		if err != nil {
			return false
		}
		for _, candidate := range entries {
			if candidate.App == appName && candidate.Handler == "handler.fail" {
				entry = candidate
				return true
			}
		}
		return false
	})
	if entry.ID == "" {
		t.Fatal("terminal failure was not persisted as a PostgreSQL DLQ row")
	}
	testutil.WaitFor(t, operationTimeout, "the source acknowledgment and DLQ settlement", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		got, ok, err := st.GetDLQEntry(ctx, entry.ID)
		if err != nil || !ok || got.SettledAt == "" || ackPending(t, adm, res) != 0 {
			return false
		}
		entry = got
		return true
	})
	if entry.HandlerAttempts != 1 {
		t.Fatalf("handler attempts = %d, want 1", entry.HandlerAttempts)
	}
	if err := proc.stop(t); err != nil {
		t.Fatalf("worker.Run returned %v after cancellation\n%s", err, proc.logs.String())
	}
}

func TestWorkerNATSScheduleExecutesAcrossSequentialRestart(t *testing.T) {
	requireWorkerPaths(t)
	_ = testutil.RequireDocker(t)
	adm := requireAdmin(t)
	res := provision(t, adm)
	sink, callbackBase := newCallbackServer(t)
	writeTemplateApp(t, fmt.Sprintf(`runtime: nodejs24.x
env:
  CALLBACK_URL: %q
events:
  - handler: handler.event
    pattern:
      recordType: [INSERT]
      tableName: [unused]
schedules:
  - name: every-minute
    handler: handler.scheduled
    cron: "* * * * *"
`, callbackBase+"/event"), map[string]string{"handler.js": `export async function event() {}

export async function scheduled(occurrence) {
  const response = await fetch(process.env.CALLBACK_URL, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email: occurrence.scheduled_at }),
  });
  if (!response.ok) throw new Error("callback failed: " + response.status);
}
`})

	dsn := testutil.NewStateDSN(t)
	nodeID := uniqueName(t, "e2e_schedule_node")
	env := workerEnv(t, res, dsn, nodeID)

	first := startWorker(t, env)
	waitReady(t, first)
	firstOccurrence := waitForScheduleCallback(t, sink, first)

	// Given: the first occurrence's delivery carries durable settlement
	// authorization, acknowledgment evidence, and a zero pending-acknowledgment
	// count, the stopped worker leaves no un-ACKed delivery to redeliver.
	settled := waitForHandlerSettlement(t, res.kv)
	if !settled.SettlementAuthorized {
		t.Fatalf("first scheduled delivery settled without authorization: %+v", settled)
	}
	testutil.WaitFor(t, operationTimeout,
		"the first scheduled delivery acknowledgment", func() bool {
			return ackPending(t, adm, res) == 0
		})

	if err := first.stop(t); err != nil {
		t.Fatalf("first worker.Run returned %v after cancellation\n%s", err, first.logs.String())
	}

	// When: the sink is drained only after worker 1 fully stopped, any later
	// occurrence it executed while settlement waited is discarded, so the next
	// recorded callback can only originate from the restarted worker.
	drainScheduleCallbacks(sink)

	second := startWorker(t, env)
	waitReady(t, second)
	secondOccurrence := waitForScheduleCallback(t, sink, second)
	// Then: the callback arrived after worker 2 became the only running worker
	// and pins a strictly later occurrence, so worker 2 executed new work
	// rather than a redelivery of worker 1's first occurrence.
	if !secondOccurrence.After(firstOccurrence) {
		t.Fatalf("restarted worker executed occurrence at %s, want one after %s", secondOccurrence, firstOccurrence)
	}
	if err := second.stop(t); err != nil {
		t.Fatalf("restarted worker.Run returned %v after cancellation\n%s", err, second.logs.String())
	}
}

// drainScheduleCallbacks discards every callback already recorded. Callers
// invoke it only after the producing worker has fully stopped, so whatever it
// drops belongs to that worker.
func drainScheduleCallbacks(sink *callbackSink) {
	for {
		select {
		case <-sink.calls:
		default:
			return
		}
	}
}

func waitForScheduleCallback(t *testing.T, sink *callbackSink, proc *workerProcess) time.Time {
	t.Helper()
	select {
	case value := <-sink.calls:
		occurrence, err := time.Parse(time.RFC3339, value.email)
		if err != nil {
			t.Fatalf("schedule callback payload %q is not an RFC3339 scheduled_at: %v", value.email, err)
		}
		return occurrence
	case <-time.After(settleTimeout):
		t.Fatalf("scheduled handler did not call back within %s\n%s", settleTimeout, proc.logs.String())
		return time.Time{}
	}
}

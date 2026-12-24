//go:build benchmark

package benchmarks

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// These tests pin cross-cell isolation for handler callbacks. A callback whose
// event belongs to a retired cell must be retained as a diagnostic on the sink
// that published the event, must never mutate a later-attached sink, and must
// remain deterministic and race-safe across concurrent sink shutdown.

func runtimeCallbackIsolationIdentities() []runtimeCallbackIdentity {
	return []runtimeCallbackIdentity{
		{app: "isolation-app-a", handler: "handler.main"},
		{app: "isolation-app-b", handler: "handler.main"},
	}
}

func runtimeCallbackIsolationBody(
	eventID string, identity runtimeCallbackIdentity, workMs float64,
) runtimeCallbackBody {
	now := float64(time.Now().UnixNano()) / 1e6
	return runtimeCallbackBody{
		App: identity.app, EventID: eventID, Handler: identity.handler,
		WorkMs: workMs, StartedAtMs: now - workMs, EndedAtMs: now,
	}
}

func postRuntimeCallback(
	t *testing.T, c *runtimeCallbackServer, body runtimeCallbackBody,
) {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Errorf("marshal callback body: %v", err)
		return
	}
	req := httptest.NewRequest(http.MethodPost, "/callback", bytes.NewReader(payload))
	rec := httptest.NewRecorder()
	c.handle(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Errorf("callback response = %d, want %d", rec.Code, http.StatusNoContent)
	}
}

func driveRuntimeCallbackCell(
	t *testing.T, c *runtimeCallbackServer, eventID string,
	identities []runtimeCallbackIdentity,
) {
	t.Helper()
	for _, identity := range identities {
		postRuntimeCallback(t, c, runtimeCallbackIsolationBody(eventID, identity, 5))
	}
}

func requireRuntimeCallbackSummaryUnchanged(
	t *testing.T, label string, want, got runtimeCallbackSummary,
) {
	t.Helper()
	if got.totalCallbacks == want.totalCallbacks &&
		got.acceptedCallbacks == want.acceptedCallbacks &&
		got.completedEvents == want.completedEvents &&
		got.expectedEvents == want.expectedEvents &&
		got.expectedInvocations == want.expectedInvocations &&
		got.duplicates == want.duplicates &&
		got.unknownEvents == want.unknownEvents &&
		got.unexpectedHandlers == want.unexpectedHandlers &&
		got.orderDeviations == want.orderDeviations &&
		got.missingEvents == want.missingEvents &&
		len(got.latencies) == len(want.latencies) &&
		len(got.handlerDurationsMs) == len(want.handlerDurationsMs) &&
		len(got.intervals) == len(want.intervals) &&
		got.lastCompletion.Equal(want.lastCompletion) {
		return
	}
	t.Fatalf("%s mutated by an old-cell callback:\nwant %+v\ngot  %+v",
		label, want, got)
}

func requireRuntimeCallbackCounters(
	t *testing.T, label string, sum runtimeCallbackSummary,
	total, accepted, completed, duplicates, unknown, unexpected int,
) {
	t.Helper()
	if sum.totalCallbacks != total ||
		sum.acceptedCallbacks != accepted ||
		sum.completedEvents != completed ||
		sum.duplicates != duplicates ||
		sum.unknownEvents != unknown ||
		sum.unexpectedHandlers != unexpected {
		t.Fatalf("%s counters: total=%d accepted=%d completed=%d duplicates=%d "+
			"unknown=%d unexpected=%d, want total=%d accepted=%d completed=%d "+
			"duplicates=%d unknown=%d unexpected=%d",
			label, sum.totalCallbacks, sum.acceptedCallbacks, sum.completedEvents,
			sum.duplicates, sum.unknownEvents, sum.unexpectedHandlers,
			total, accepted, completed, duplicates, unknown, unexpected)
	}
}

func requireRuntimeCallbackDiagnostics(
	t *testing.T, label string, diag runtimeCallbackDiagnostics,
	total, accepted, completed, duplicates, unknown, unexpected int,
) {
	t.Helper()
	if diag.totalCallbacks != total ||
		diag.acceptedCallbacks != accepted ||
		diag.completedEvents != completed ||
		diag.duplicates != duplicates ||
		diag.unknownEvents != unknown ||
		diag.unexpectedHandlers != unexpected {
		t.Fatalf("%s diagnostics: total=%d accepted=%d completed=%d duplicates=%d "+
			"unknown=%d unexpected=%d, want total=%d accepted=%d completed=%d "+
			"duplicates=%d unknown=%d unexpected=%d",
			label, diag.totalCallbacks, diag.acceptedCallbacks, diag.completedEvents,
			diag.duplicates, diag.unknownEvents, diag.unexpectedHandlers,
			total, accepted, completed, duplicates, unknown, unexpected)
	}
}

func TestRuntimeCallbackCrossCellIsolation(t *testing.T) {
	identities := runtimeCallbackIsolationIdentities()

	t.Run("late callback after completed cell is retained on retired sink", func(t *testing.T) {
		c := &runtimeCallbackServer{}
		completed := newRuntimeCallbackSink(1, identities)
		c.setSink(completed)
		completed.markPublish("cell-completed-000001")
		driveRuntimeCallbackCell(t, c, "cell-completed-000001", identities)
		if got := completed.completedEventCount(); got != 1 {
			t.Fatalf("completed cell events = %d, want 1", got)
		}
		finalized := completed.summary()
		requireRuntimeCallbackCounters(t, "completed sink before retirement",
			finalized, len(identities), len(identities), 1, 0, 0, 0)
		c.setSink(nil)

		postRuntimeCallback(t, c, runtimeCallbackIsolationBody(
			"cell-completed-000001", identities[0], 5))

		requireRuntimeCallbackSummaryUnchanged(t, "retired completed sink",
			finalized, completed.summary())
		diag := completed.lateDiagnostics()
		requireRuntimeCallbackDiagnostics(t, "retired completed sink", diag,
			1, 0, 0, 1, 0, 0)
		if diag.missingEvents != 0 {
			t.Fatalf("retired completed sink diagnostics missingEvents = %d, want 0",
				diag.missingEvents)
		}
		if len(diag.latencies) != 0 || len(diag.intervals) != 0 {
			t.Fatalf("retired completed sink diagnostics recorded latency/interval: %+v", diag)
		}

		next := newRuntimeCallbackSink(1, identities)
		c.setSink(next)
		requireRuntimeCallbackSummaryUnchanged(t, "next sink",
			newRuntimeCallbackSink(1, identities).summary(), next.summary())
	})

	t.Run("late callback after cancelled cell is retained on retired sink", func(t *testing.T) {
		c := &runtimeCallbackServer{}
		cancelled := newRuntimeCallbackSink(1, identities)
		c.setSink(cancelled)
		cancelled.markPublish("cell-cancelled-000001")
		postRuntimeCallback(t, c, runtimeCallbackIsolationBody(
			"cell-cancelled-000001", identities[0], 5))
		finalized := cancelled.summary()
		requireRuntimeCallbackCounters(t, "cancelled sink before retirement",
			finalized, 1, 1, 0, 0, 0, 0)
		if finalized.missingEvents != 1 {
			t.Fatalf("cancelled sink missingEvents = %d, want 1",
				finalized.missingEvents)
		}
		c.setSink(nil)

		postRuntimeCallback(t, c, runtimeCallbackIsolationBody(
			"cell-cancelled-000001", identities[1], 5))

		requireRuntimeCallbackSummaryUnchanged(t, "retired cancelled sink",
			finalized, cancelled.summary())
		diag := cancelled.lateDiagnostics()
		requireRuntimeCallbackDiagnostics(t, "retired cancelled sink", diag,
			1, 1, 1, 0, 0, 0)
		if diag.missingEvents != 0 {
			t.Fatalf("retired cancelled sink missingEvents = %d, want 0 "+
				"(late callback must complete the event diagnostics)", diag.missingEvents)
		}
		if len(diag.intervals) != 1 || len(diag.latencies) != 1 {
			t.Fatalf("retired cancelled sink diagnostics intervals=%d latencies=%d, want 1 and 1",
				len(diag.intervals), len(diag.latencies))
		}
	})

	t.Run("late callback while next sink active does not mutate next sink", func(t *testing.T) {
		c := &runtimeCallbackServer{}
		old := newRuntimeCallbackSink(1, identities)
		c.setSink(old)
		old.markPublish("cell-old-000001")
		driveRuntimeCallbackCell(t, c, "cell-old-000001", identities)
		oldFinalized := old.summary()

		next := newRuntimeCallbackSink(1, identities)
		c.setSink(next)
		next.markPublish("cell-next-000001")
		postRuntimeCallback(t, c, runtimeCallbackIsolationBody(
			"cell-next-000001", identities[0], 5))
		before := next.summary()

		postRuntimeCallback(t, c, runtimeCallbackIsolationBody(
			"cell-old-000001", identities[0], 5))

		requireRuntimeCallbackSummaryUnchanged(t, "next sink", before, next.summary())
		requireRuntimeCallbackSummaryUnchanged(t, "retired old sink",
			oldFinalized, old.summary())
		diag := old.lateDiagnostics()
		requireRuntimeCallbackDiagnostics(t, "retired old sink", diag,
			1, 0, 0, 1, 0, 0)
	})

	t.Run("duplicate callback for completed event is counted as duplicate", func(t *testing.T) {
		c := &runtimeCallbackServer{}
		sink := newRuntimeCallbackSink(1, identities)
		c.setSink(sink)
		sink.markPublish("cell-duplicate-000001")
		driveRuntimeCallbackCell(t, c, "cell-duplicate-000001", identities)

		postRuntimeCallback(t, c, runtimeCallbackIsolationBody(
			"cell-duplicate-000001", identities[0], 5))

		sum := sink.summary()
		requireRuntimeCallbackCounters(t, "active sink", sum,
			len(identities)+1, len(identities), 1, 1, 0, 0)
		if diag := sink.lateDiagnostics(); diag.totalCallbacks != 0 {
			t.Fatalf("active sink late callbacks = %d, want 0", diag.totalCallbacks)
		}
		err := verifyRuntimeCallbacks(sum)
		if err == nil {
			t.Fatal("verifyRuntimeCallbacks() = nil for duplicate callback, want error")
		}
		if !strings.Contains(err.Error(), "duplicate callbacks") {
			t.Fatalf("verifyRuntimeCallbacks() = %v, want duplicate callback diagnostic", err)
		}
	})

	t.Run("concurrent callbacks during sink shutdown are retained and race safe", func(t *testing.T) {
		c := &runtimeCallbackServer{}
		shuttingDown := newRuntimeCallbackSink(1, identities)
		c.setSink(shuttingDown)
		shuttingDown.markPublish("cell-shutdown-000001")
		driveRuntimeCallbackCell(t, c, "cell-shutdown-000001", identities)

		const concurrentCallbacks = 64
		const stragglerCallbacks = 8
		lateBody := runtimeCallbackIsolationBody(
			"cell-shutdown-000001", identities[0], 5)
		release := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < concurrentCallbacks; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-release
				postRuntimeCallback(t, c, lateBody)
			}()
		}
		close(release)
		c.setSink(nil)
		wg.Wait()

		retiredSummary := shuttingDown.summary()
		retiredDiag := shuttingDown.lateDiagnostics()
		if retiredSummary.acceptedCallbacks != len(identities) ||
			retiredSummary.completedEvents != 1 ||
			retiredSummary.unknownEvents != 0 ||
			retiredSummary.unexpectedHandlers != 0 {
			t.Fatalf("retired shutting-down sink active counters: %+v", retiredSummary)
		}
		if retiredSummary.totalCallbacks+retiredDiag.totalCallbacks !=
			len(identities)+concurrentCallbacks {
			t.Fatalf("shutdown callbacks = active %d + late %d, want %d",
				retiredSummary.totalCallbacks, retiredDiag.totalCallbacks,
				len(identities)+concurrentCallbacks)
		}
		if retiredSummary.duplicates+retiredDiag.duplicates != concurrentCallbacks {
			t.Fatalf("shutdown duplicate callbacks = active %d + late %d, want %d",
				retiredSummary.duplicates, retiredDiag.duplicates, concurrentCallbacks)
		}
		if retiredDiag.acceptedCallbacks != 0 || retiredDiag.completedEvents != 0 ||
			retiredDiag.unknownEvents != 0 || retiredDiag.unexpectedHandlers != 0 {
			t.Fatalf("shutdown late diagnostics = %+v, want duplicates only", retiredDiag)
		}

		next := newRuntimeCallbackSink(1, identities)
		c.setSink(next)
		next.markPublish("cell-next-000001")
		nextBefore := next.summary()
		for i := 0; i < stragglerCallbacks; i++ {
			postRuntimeCallback(t, c, lateBody)
		}

		requireRuntimeCallbackSummaryUnchanged(t, "retired shutting-down sink",
			retiredSummary, shuttingDown.summary())
		requireRuntimeCallbackSummaryUnchanged(t, "next sink", nextBefore, next.summary())
		diagAfter := shuttingDown.lateDiagnostics()
		if diagAfter.totalCallbacks != retiredDiag.totalCallbacks+stragglerCallbacks ||
			diagAfter.duplicates != retiredDiag.duplicates+stragglerCallbacks {
			t.Fatalf("shutdown stragglers total=%d duplicates=%d, want total=%d duplicates=%d",
				diagAfter.totalCallbacks, diagAfter.duplicates,
				retiredDiag.totalCallbacks+stragglerCallbacks,
				retiredDiag.duplicates+stragglerCallbacks)
		}
		if diagAfter.acceptedCallbacks != retiredDiag.acceptedCallbacks ||
			diagAfter.completedEvents != retiredDiag.completedEvents {
			t.Fatalf("shutdown stragglers altered accepted/completed: %+v vs %+v",
				diagAfter, retiredDiag)
		}
		if sum := shuttingDown.summary(); sum.totalCallbacks+diagAfter.totalCallbacks !=
			len(identities)+concurrentCallbacks+stragglerCallbacks {
			t.Fatalf("retained shutdown callbacks = %d, want %d",
				sum.totalCallbacks+diagAfter.totalCallbacks,
				len(identities)+concurrentCallbacks+stragglerCallbacks)
		}

		driveRuntimeCallbackCell(t, c, "cell-next-000001", identities)
		requireRuntimeCallbackCounters(t, "next sink after shutdown",
			next.summary(), len(identities), len(identities), 1, 0, 0, 0)
	})

	t.Run("valid current cell callback is accepted", func(t *testing.T) {
		c := &runtimeCallbackServer{}
		current := newRuntimeCallbackSink(1, identities)
		c.setSink(current)
		current.markPublish("cell-current-000001")
		driveRuntimeCallbackCell(t, c, "cell-current-000001", identities)

		sum := current.summary()
		requireRuntimeCallbackCounters(t, "current sink", sum,
			len(identities), len(identities), 1, 0, 0, 0)
		if sum.missingEvents != 0 {
			t.Fatalf("current sink missingEvents = %d, want 0", sum.missingEvents)
		}
		if len(sum.intervals) != len(identities) {
			t.Fatalf("current sink intervals = %d, want %d",
				len(sum.intervals), len(identities))
		}
		if len(sum.latencies) != 1 {
			t.Fatalf("current sink latencies = %d, want 1", len(sum.latencies))
		}
		if sum.lastCompletion.IsZero() {
			t.Fatal("current sink lastCompletion is zero, want completion time retained")
		}
		if err := verifyRuntimeCallbacks(sum); err != nil {
			t.Fatalf("verifyRuntimeCallbacks() = %v, want nil", err)
		}
	})
}

//go:build integration && nats

// Parallel-sibling coverage through the REAL NATS processing path with the
// actual runner: one JetStream delivery matches two siblings that the
// bounded dispatcher runs concurrently — alpha held mid-flight behind a
// gate while beta completes — so their KV-backed invocation-state mutations
// (alpha's running claim, beta's completion, then alpha's exhaustion)
// contend on the shared per-delivery record through the production
// coordinator, and the mixed outcome settles exactly: no premature ACK
// while alpha runs, exactly one attributed DLQ row for the exhausted
// sibling, durable settlement authorization, and a settled row.
package nats_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"relay/internal/app"
	"relay/internal/delivery"
	"relay/internal/invocation"
	"relay/internal/observability/tracing"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// parallelGateExecutor holds its invocation on a release channel (closing
// entered exactly once) and then returns err.
type parallelGateExecutor struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	open    sync.Once
	err     error
	calls   atomic.Int64
}

func newParallelGateExecutor(err error) *parallelGateExecutor {
	return &parallelGateExecutor{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		err:     err,
	}
}

func (e *parallelGateExecutor) Execute(
	_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string,
) error {
	e.calls.Add(1)
	e.once.Do(func() { close(e.entered) })
	<-e.release
	return e.err
}

func (e *parallelGateExecutor) openGate() {
	e.open.Do(func() { close(e.release) })
}

// parallelSiblingFn builds an always-matching single-rule app with the given
// retry budget and a handler timeout far beyond the gated hold, so a
// redelivery during the hold observes alpha's running claim as protected
// instead of reclaiming a second attempt.
func parallelSiblingFn(
	t *testing.T, name string, retries int, exec runner.Executor,
) *runner.PreparedApp {
	t.Helper()
	return runner.NewPrepared(
		app.App{
			Name: name,
			Template: &app.Template{
				Runtime: "nodejs24.x",
				Events: []app.EventRule{{
					Handler: "index.run",
					Pattern: app.Pattern{},
					Timeout: 30 * time.Second,
					Retries: retries,
				}},
			},
		},
		&runtime.Prepared{Name: name, Image: "x"},
		exec,
	)
}

// waitForRecord polls the single delivery record until pred holds; on
// timeout it fails with the ACTUAL record (and key count) so a broken
// sibling-mutation expectation is diagnosable from the failure alone.
func waitForRecord(
	t *testing.T, scope *consumeScope, what string,
	pred func(observedStateRecord) bool,
) {
	t.Helper()
	deadline := time.Now().Add(operationTimeout)
	for time.Now().Before(deadline) {
		if record, ok := scope.observedRecord(); ok && pred(record) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s; record keys = %d, record = %+v",
		what, len(scope.records(t)), scope.recordJSON(t))
}

// installTracing installs an SDK tracer provider behind an in-memory exporter
// through the production Setup seam — the same path the worker uses, only the
// exporter swapped — so each sibling's function.invoke span yields a valid
// compact lineage that the durable record persists. Without a provider the
// global tracer is a no-op and RecordTrace is never reached. The global swap
// is restored on cleanup; this package's tests never run in parallel, so the
// swap is race-free (the same contract the runner's tracing tests rely on).
func installTracing(t *testing.T) {
	t.Helper()
	t.Setenv("OTEL_SDK_DISABLED", "")
	prev := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	exp := tracetest.NewInMemoryExporter()
	provider, err := tracing.Setup(context.Background(),
		testutil.DiscardLogger(), tracing.WithExporter(exp))
	if err != nil {
		t.Fatalf("tracing.Setup: %v", err)
	}
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(prev)
		otel.SetTextMapPropagator(prevProp)
	})
}

// TestConsumeRunnerParallelSiblingsMixedOutcomeSettles drives one delivery
// whose two siblings run concurrently through the real runner against the
// KV-backed invocation state:
//
//	Given alpha gated mid-flight and beta succeeding immediately,
//	both dispatched by the same Handle with tracing installed so each
//	sibling records its own durable trace lineage,
//	When beta has completed (its complete marker and trace lineage
//	persisted in the shared record) while alpha's running claim is still
//	held — sibling marker AND trace mutations applied concurrently to
//	one delivery record —
//	Then the delivery stays pending: exactly zero dispatches returned,
//	AckPending 1, stream preserved, no DLQ rows, no settlement
//	authorization, and both lineages are distinct valid traceparents,
//	When alpha is released and fails its only attempt (retries: 0),
//	Then exactly one DLQ row for alpha (attempt 1, this delivery) is
//	persisted and settled, settlement is authorized with ack evidence,
//	the delivery is ACKed and drained after exactly one runner dispatch.
func TestConsumeRunnerParallelSiblingsMixedOutcomeSettles(t *testing.T) {
	alpha := newParallelGateExecutor(errors.New("alpha boom"))
	beta := &countingExecutor{}
	r := runner.NewWithMetrics([]*runner.PreparedApp{
		parallelSiblingFn(t, "alpha", 0, alpha),
		parallelSiblingFn(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)

	installTracing(t)

	scope := newConsumeScope(t, nil)
	identity := scope.publishEvent(t, `{"parallel":"nats-mixed"}`)

	var dispatches atomic.Int64
	handler := func(ctx context.Context, msgID string, event map[string]any) error {
		// The handler ctx must carry the real per-delivery state (the
		// coordinator injects it); assert only that Handle proceeds.
		if _, ok := invocation.StateFrom(ctx); !ok {
			return errors.New("handler context carried no invocation state")
		}
		err := r.Handle(ctx, msgID, event)
		dispatches.Add(1)
		return err
	}
	run := scope.run(t, handler)
	// Registered AFTER scope.run so cleanup (LIFO) opens the gate before
	// the run cleanup cancels and joins Consume: a mid-test failure must
	// not leave the in-flight Handle blocked on the gate.
	t.Cleanup(alpha.openGate)

	// Parallel sync point: alpha is gated inside its handler; beta's
	// executor returned (its completion lands milliseconds later, pinned
	// by the record wait below).
	testutil.WaitFor(t, operationTimeout,
		"alpha gated in flight while beta completed", func() bool {
			select {
			case <-alpha.entered:
			default:
				return false
			}
			return beta.count() == 1
		})
	if got := dispatches.Load(); got != 0 {
		t.Fatalf("dispatches returned = %d, want 0 while alpha is "+
			"still gated (Handle joins every sibling before returning); "+
			"record = %+v", got, scope.recordJSON(t))
	}

	// Sibling mutation contention, persisted: one shared record carries
	// alpha's running claim (attempt 1, claim token intact) and beta's
	// durable completion simultaneously. A terminal complete entry keeps
	// only phase + deployment generation — the claim fields are dropped
	// by design — so beta is pinned on its phase alone. On timeout the
	// actual record is dumped for diagnosis.
	waitForRecord(t, scope,
		"shared record pins alpha running + beta complete",
		func(record observedStateRecord) bool {
			a, aok := record.Invocations["alpha/index.run"]
			b, bok := record.Invocations["beta/index.run"]
			return aok && bok &&
				a.Phase == "running" && a.Attempt == 1 &&
				a.Token != "" && b.Phase == "complete"
		})

	// Concurrent trace metadata updates on the same record: both
	// siblings stamped their function.invoke lineage through the
	// production RecordTrace mutation — beta's while alpha's claim is
	// still held — and neither write may be lost or corrupted.
	waitForRecord(t, scope,
		"both sibling trace lineages on the shared record",
		func(record observedStateRecord) bool {
			return record.Traces["alpha/index.run"] != "" &&
				record.Traces["beta/index.run"] != ""
		})
	traceSnap := scope.recordJSON(t)
	alphaLineage := traceSnap.Traces["alpha/index.run"]
	betaLineage := traceSnap.Traces["beta/index.run"]
	if _, ok := tracing.SpanContextFromString(alphaLineage); !ok {
		t.Fatalf("alpha lineage = %q, want a valid compact traceparent",
			alphaLineage)
	}
	if _, ok := tracing.SpanContextFromString(betaLineage); !ok {
		t.Fatalf("beta lineage = %q, want a valid compact traceparent",
			betaLineage)
	}
	if alphaLineage == betaLineage {
		t.Fatalf("sibling lineages = %q, want distinct trace metadata "+
			"per invocation", alphaLineage)
	}
	if rows := scope.rows(t); len(rows) != 0 {
		t.Fatalf("dead-letter rows = %+v, want none while alpha runs", rows)
	}
	if pending := scope.harness.consumerInfo().NumAckPending; pending != 1 {
		t.Fatalf("pending acknowledgments = %d, want 1 (no premature ACK)", pending)
	}
	if msgs := scope.harness.streamInfo().State.Msgs; msgs != 1 {
		t.Fatalf("stream messages = %d, want 1 (delivery preserved)", msgs)
	}
	record := scope.recordJSON(t)
	if record.SettlementAuthorized || record.AckEvidence != nil {
		t.Fatalf("record = %+v, want no settlement while alpha runs", record)
	}
	scope.requireDisposition(t, identity, delivery.Unknown)

	// Release alpha into its only-attempt failure (exhausted).
	alpha.openGate()

	testutil.WaitFor(t, operationTimeout,
		"one DLQ row persisted and the delivery acknowledged", func() bool {
			return len(scope.rows(t)) == 1 &&
				scope.harness.consumerInfo().NumAckPending == 0 &&
				scope.harness.streamInfo().State.Msgs == 0
		})
	testutil.WaitFor(t, operationTimeout,
		"the row settled from the confirmed acknowledgment", func() bool {
			rows := scope.rows(t)
			return len(rows) == 1 && rows[0].SettledAt != ""
		})

	rows := scope.rows(t)
	if len(rows) != 1 {
		t.Fatalf("dead-letter rows = %d, want exactly 1 (alpha only)", len(rows))
	}
	row := rows[0]
	if row.App != "alpha" || row.Handler != "index.run" ||
		row.HandlerAttempts != 1 {
		t.Errorf("row attribution = (%s/%s, attempts %d), want "+
			"(alpha/index.run, 1)", row.App, row.Handler, row.HandlerAttempts)
	}
	if row.SourceMessageID != identity.String() || row.SettledAt == "" {
		t.Errorf("row provenance/settlement = (message %q, settled_at %q), "+
			"want this delivery, settled", row.SourceMessageID, row.SettledAt)
	}
	finalRecord := scope.recordJSON(t)
	if !finalRecord.SettlementAuthorized || finalRecord.AckEvidence == nil {
		t.Fatalf("record = %+v, want durable authorization and ack "+
			"evidence after settlement", finalRecord)
	}
	if entry := finalRecord.Invocations["alpha/index.run"]; entry.Phase != "exhausted" ||
		entry.Attempt != 1 {
		t.Fatalf("alpha marker = %+v, want exhausted attempt 1", entry)
	}
	if entry := finalRecord.Invocations["beta/index.run"]; entry.Phase != "complete" {
		t.Fatalf("beta marker = %+v, want complete", entry)
	}
	scope.requireDisposition(t, identity, delivery.Settled)
	if got := dispatches.Load(); got != 1 {
		t.Fatalf("dispatches = %d, want exactly 1 (no duplicate runner "+
			"dispatch across the gated hold and settlement)", got)
	}
	if alpha.calls.Load() != 1 || beta.count() != 1 {
		t.Fatalf("calls alpha=%d beta=%d, want 1/1 (no re-execution across "+
			"redeliveries during the gated hold)",
			alpha.calls.Load(), beta.count())
	}
	run.stop(t)
}

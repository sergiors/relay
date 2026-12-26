//go:build integration && nats

package nats_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/delivery"
	"relay/internal/invocation"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

type fanoutExecutor struct {
	name    string
	barrier *fanoutBarrier
	calls   atomic.Int64
}

type fanoutBarrier struct {
	entered chan string
	release chan struct{}
}

func (e *fanoutExecutor) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	e.calls.Add(1)
	e.barrier.entered <- e.name
	<-e.barrier.release
	return nil
}

func TestConsumeRunnerParallelFanoutKVMutations(t *testing.T) {
	for _, fanout := range []int{5, 10, 25} {
		t.Run(fmt.Sprint(fanout), func(t *testing.T) {
			active := min(fanout, runner.DefaultMaxConcurrentInvocations)
			barrier := &fanoutBarrier{
				entered: make(chan string, fanout),
				release: make(chan struct{}),
			}
			executors := make([]*fanoutExecutor, fanout)
			apps := make([]*runner.PreparedApp, fanout)
			for i := range apps {
				executors[i] = &fanoutExecutor{
					name: fmt.Sprintf("fanout-%02d", i), barrier: barrier,
				}
				apps[i] = parallelSiblingFn(
					t, executors[i].name, 0, executors[i])
			}
			r := runner.NewWithMetrics(apps, testutil.DiscardLogger(), nil)
			r.SetMaxConcurrentInvocations(runner.DefaultMaxConcurrentInvocations)

			scope := newConsumeScope(t, nil)
			identity := scope.publishEvent(t, `{"parallel":"fanout"}`)
			var dispatches atomic.Int64
			run := scope.run(t, func(ctx context.Context, msgID string, event map[string]any) error {
				if _, ok := invocation.StateFrom(ctx); !ok {
					return fmt.Errorf("handler context has no invocation state")
				}
				err := r.Handle(ctx, msgID, event)
				dispatches.Add(1)
				return err
			})
			t.Cleanup(func() {
				select {
				case <-barrier.release:
				default:
					close(barrier.release)
				}
			})

			entered := make(map[string]struct{}, active)
			for range active {
				select {
				case name := <-barrier.entered:
					entered[name] = struct{}{}
				case <-time.After(operationTimeout):
					t.Fatalf("only %d of %d expected handlers reached barrier; entered %v",
						len(entered), active, entered)
				}
			}
			if len(entered) != active {
				t.Fatalf("distinct handlers at barrier = %d, want %d: %v",
					len(entered), active, entered)
			}
			running := scope.recordJSON(t)
			tokens := make(map[string]string, active)
			for name := range entered {
				marker, ok := running.Invocations[name+"/index.run"]
				if !ok || marker.Phase != "running" ||
					marker.Attempt != 1 || marker.Token == "" {
					t.Fatalf("running marker %q = %+v, present %v; want attempt 1 with token",
						name, marker, ok)
				}
				if previous, duplicate := tokens[marker.Token]; duplicate {
					t.Fatalf("claim token %q shared by %q and %q",
						marker.Token, previous, name)
				}
				tokens[marker.Token] = name
			}
			close(barrier.release)

			testutil.WaitFor(t, operationTimeout, "fanout settlement", func() bool {
				return scope.harness.consumerInfo().NumAckPending == 0 &&
					scope.harness.streamInfo().State.Msgs == 0
			})
			record := scope.recordJSON(t)
			if !record.SettlementAuthorized || record.AckEvidence == nil {
				t.Fatalf("record lacks settlement authorization/ACK evidence: %+v", record)
			}
			if got := dispatches.Load(); got != 1 {
				t.Fatalf("Handle dispatches = %d, want 1", got)
			}
			if len(record.Invocations) != fanout {
				t.Fatalf("durable invocation markers = %d, want %d: %+v",
					len(record.Invocations), fanout, record.Invocations)
			}
			for i, exec := range executors {
				name := fmt.Sprintf("fanout-%02d/index.run", i)
				marker, ok := record.Invocations[name]
				if !ok || marker.Phase != "complete" {
					t.Errorf("marker %q = %+v, present %v; want durable complete marker",
						name, marker, ok)
				}
				if got := exec.calls.Load(); got != 1 {
					t.Errorf("executor %q calls = %d, want 1", name, got)
				}
			}
			scope.requireDisposition(t, identity, delivery.Settled)
			if rows := scope.rows(t); len(rows) != 0 {
				t.Errorf("dead-letter rows = %+v, want none", rows)
			}
			run.stop(t)
		})
	}
}

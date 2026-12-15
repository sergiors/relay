//go:build integration && nats

package nats_test

import (
	"context"
	"sync"
	"testing"
	"time"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

// TestWorkerBackendComposesBrokerContract drives the exact adapter the worker
// uses (OpenWorker + broker.Backend + broker.Consumer) against real JetStream
// and PostgreSQL. It proves startup binding covers the invocation-state bucket,
// readiness reflects live acquisition, the worker's gauge registration is
// accepted, a delivery is handled and settled, the inspector the worker's
// reconciliation loop uses reports Settled, the trimmer stays a native no-op,
// and cancellation joins the consume loop.
func TestWorkerBackendComposesBrokerContract(t *testing.T) {
	adm := requireAdmin(t)
	bucket, _ := newStateBucket(t, adm)
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = bucket
	})
	store := testutil.OpenState(t, testutil.NewStateDSN(t))

	backend, err := brokernats.OpenWorker(h.config, h.log)
	if err != nil {
		t.Fatalf("OpenWorker: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if err := backend.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	if backend.Stream() != h.stream || backend.Group() != h.group {
		t.Fatalf("Stream/Group = %q/%q, want %q/%q",
			backend.Stream(), backend.Group(), h.stream, h.group)
	}

	h.publish(`{"worker":"composition"}`)

	var handled struct {
		mu    sync.Mutex
		ids   []string
		count int
	}
	consumer := backend.NewConsumer(broker.ConsumerConfig{
		Consumer:          "node-a",
		Log:               h.log,
		Metrics:           metrics.New(),
		MaxBufferedEvents: 4,
		MaxEventBytes:     1 << 20,
		DLQStore:          store,
	})
	consumer.AddGaugeSource(&noopGaugeSource{})

	runCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- consumer.Consume(runCtx, func(_ context.Context, msgID string, event map[string]any) error {
			if got, _ := event["worker"].(string); got != "composition" {
				t.Errorf("decoded event = %v, want the published payload", event)
			}
			handled.mu.Lock()
			handled.ids = append(handled.ids, msgID)
			handled.count++
			handled.mu.Unlock()
			return nil
		})
	}()

	testutil.WaitFor(t, operationTimeout, "the worker handler to run", func() bool {
		handled.mu.Lock()
		defer handled.mu.Unlock()
		return handled.count >= 1
	})
	testutil.WaitFor(t, operationTimeout, "the delivery to be acknowledged", func() bool {
		return h.consumerInfo().NumAckPending == 0
	})
	if healthy, reason := consumer.ReadinessReason(); !healthy {
		t.Fatalf("ReadinessReason = false/%q after a successful delivery", reason)
	}
	if !consumer.Healthy() {
		t.Fatal("consumer is not healthy after a successful delivery")
	}

	handled.mu.Lock()
	msgID := handled.ids[0]
	handled.mu.Unlock()
	disposition, err := backend.NewDeliveryInspector().Inspect(ctx, h.stream, h.group, msgID)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if disposition != delivery.Settled {
		t.Fatalf("Inspect = %q, want %q", disposition, delivery.Settled)
	}

	if trimmed, err := backend.NewTrimmer().TrimAcked(ctx, h.stream, "0-0"); err != nil || trimmed != 0 {
		t.Fatalf("TrimAcked = %d, %v; want the native no-op", trimmed, err)
	}

	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Consume returned %v after cancellation, want nil", err)
		}
	case <-time.After(operationTimeout):
		t.Fatal("Consume did not return after cancellation")
	}
}

// TestWorkerBackendEnsureGroupRequiresInvocationStateBucket proves the worker's
// startup binding fails closed when the operator-provisioned state bucket is
// missing, instead of deferring the failure to the first delivery.
func TestWorkerBackendEnsureGroupRequiresInvocationStateBucket(t *testing.T) {
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = uniqueName(t, "missing_state")
	})
	backend, err := brokernats.OpenWorker(h.config, h.log)
	if err != nil {
		t.Fatalf("OpenWorker: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if err := backend.EnsureGroup(ctx); err == nil {
		t.Fatal("EnsureGroup = nil error, want a missing-bucket failure")
	}
}

type noopGaugeSource struct{}

func (noopGaugeSource) Refresh(context.Context) {}

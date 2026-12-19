//go:build integration && nats

package nats_test

import (
	"context"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	"relay/internal/delivery"
	"relay/internal/testutil/brokertest"
)

// TestDeliverySettlementConformance runs the shared broker-neutral delivery
// settlement conformance suite against the real NATS adapter under both
// supported source-retention policies. WorkQueue removes acknowledged
// messages; Limits retains them, so the scenarios assert settlement through
// the production inspector and dead-letter marks instead of stream message
// counts.
func TestDeliverySettlementConformance(t *testing.T) {
	for _, tc := range []struct {
		name      string
		retention jetstream.RetentionPolicy
	}{
		{"work_queue", jetstream.WorkQueuePolicy},
		{"limits", jetstream.LimitsPolicy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			retention := tc.retention
			brokertest.RunDeliverySettlementConformance(
				t, brokertest.SettlementFixture{
					NewScope: func(t *testing.T) brokertest.SettlementScope {
						t.Helper()
						h := newHarnessWithRetention(t, retention, nil)
						h.ensureGroup()
						return brokertest.SettlementScope{
							Publish: func(
								t *testing.T, ctx context.Context,
								payload string,
							) string {
								t.Helper()
								ack, err := h.admin.js.Publish(
									ctx, h.subject, []byte(payload))
								if err != nil {
									t.Fatalf("publish: %v", err)
								}
								return h.identity(ack.Sequence).String()
							},
							Inspect: func(
								t *testing.T, ctx context.Context,
								messageID string,
							) (delivery.Disposition, error) {
								t.Helper()
								return h.backend.NewDeliveryInspector().Inspect(
									ctx, h.stream, h.group, messageID)
							},
							NewConsumer: func(
								t *testing.T, cfg broker.ConsumerConfig,
							) broker.Consumer {
								t.Helper()
								return h.backend.NewConsumer(cfg)
							},
						}
					},
				},
			)
		})
	}
}

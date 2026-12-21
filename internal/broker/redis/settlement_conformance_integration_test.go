//go:build integration

// TestDeliverySettlementConformance runs the reusable broker-neutral delivery
// settlement conformance suite (internal/testutil/brokertest) against the real
// Redis adapter through the production broker.Consumer and broker.Inspector
// surfaces. Each scenario uses an isolated stream/group namespace whose keys
// are removed on subtest cleanup. It REQUIRES Redis at TEST_REDIS_URI, failing
// rather than skipping when it is absent.
package redis

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	broker "relay/internal/broker"
	"relay/internal/delivery"
	"relay/internal/testutil"
	"relay/internal/testutil/brokertest"
)

func TestDeliverySettlementConformance(t *testing.T) {
	cli := testutil.RequireRedis(t)

	fixture := brokertest.SettlementFixture{
		NewScope: func(t *testing.T) brokertest.SettlementScope {
			t.Helper()
			stream := testutil.Unique("settlementconf", t.Name())
			const group = "settlementconf"
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(
					context.Background(), 5*time.Second)
				defer cancel()
				_ = cli.Del(
					ctx, stream, GroupGenerationKey(stream, group)).Err()
				prefix := "relay:invocation:" +
					EncodeComponent(stream) + ":" +
					EncodeComponent(group) + ":"
				var cursor uint64
				for {
					keys, next, err := cli.Scan(
						ctx, cursor, prefix+"*", 100).Result()
					if err != nil {
						return
					}
					for _, key := range keys {
						_ = cli.Del(ctx, key).Err()
					}
					if next == 0 {
						return
					}
					cursor = next
				}
			})
			backend, err := Open(Config{
				Address: testutil.RequireEnv(t, "TEST_REDIS_URI"),
				Stream:  stream,
				Group:   group,
			}, testutil.DiscardLogger())
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = backend.Close() })
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := backend.EnsureGroup(ctx); err != nil {
				t.Fatalf("EnsureGroup: %v", err)
			}
			inspector := backend.NewDeliveryInspector()
			return brokertest.SettlementScope{
				Publish: func(
					t *testing.T, ctx context.Context, payload string,
				) string {
					t.Helper()
					id, err := cli.XAdd(ctx, &redis.XAddArgs{
						Stream: stream,
						Values: map[string]any{"value": payload},
					}).Result()
					if err != nil {
						t.Fatalf("XAdd: %v", err)
					}
					return id
				},
				Inspect: func(
					t *testing.T, ctx context.Context, messageID string,
				) (delivery.Disposition, error) {
					t.Helper()
					return inspector.Inspect(ctx, stream, group, messageID)
				},
				NewConsumer: func(
					t *testing.T, cfg broker.ConsumerConfig,
				) broker.Consumer {
					t.Helper()
					return NewConsumer(ConsumerConfig{
						Client:              cli,
						Stream:              stream,
						Group:               group,
						Consumer:            "settlement-conformance",
						Block:               25 * time.Millisecond,
						Count:               1,
						MinPendingIdle:      time.Hour,
						ReclaimInterval:     time.Hour,
						Log:                 cfg.Log,
						Metrics:             cfg.Metrics,
						MaxBufferedEvents:   cfg.MaxBufferedEvents,
						MaxEventBytes:       cfg.MaxEventBytes,
						InvocationRetention: cfg.InvocationRetention,
						DLQStore:            cfg.DLQStore,
						ScheduleRunner:      cfg.ScheduleRunner,
					})
				},
			}
		},
	}
	brokertest.RunDeliverySettlementConformance(t, fixture)
}

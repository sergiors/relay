//go:build integration

// TestSchedulePublisherConformance runs the reusable schedule-publication
// conformance suite (internal/testutil/brokertest) against the real Redis
// publisher: the existing *SchedulePublisher (the production cron.Publisher)
// as INDEPENDENT instances over one per-subtest isolated stream (distinct
// workers of one deployment sharing one namespace), with a narrow observer
// over exactly the envelopes that namespace stored (XRange value fields,
// fail-closed on a missing/non-string value).
//
// Dedup markers are keyed by occurrence identity
// ("relay:schedule:<app>:..."), not by the stream prefix, so occurrences run
// under one per-run unique app family whose markers are deleted on suite
// cleanup. Provider-specific publish-script mechanics (rollback on XADD
// failure, dedup TTL windows, trace fields) stay in the existing provider
// suites; this fixture proves only the neutral publish-if-new contract. It
// REQUIRES Redis at REDIS_TEST_ADDR (default localhost:6379), failing rather
// than skipping when it is absent.
package redis

import (
	"context"
	"fmt"
	"testing"

	"github.com/redis/go-redis/v9"

	"relay/internal/cron"
	"relay/internal/testutil"
	"relay/internal/testutil/brokertest"
)

func TestSchedulePublisherConformance(t *testing.T) {
	cli := testutil.RequireRedis(t)

	fixture := brokertest.SchedulePublisherFixture{
		UniqueApp: func(tb testing.TB) string {
			app := testutil.Unique("sconf", tb.Name())
			tb.Cleanup(func() {
				cleanupPublisherFamily(context.Background(), cli, app)
			})
			return app
		},
		NewScope: func(tb testing.TB) brokertest.SchedulePublisherScope {
			stream := testutil.Unique("sconfscope", tb.Name())
			tb.Cleanup(func() {
				_ = cli.Del(context.Background(), stream).Err()
			})
			return brokertest.SchedulePublisherScope{
				// Every call returns an independent publisher over the
				// SAME isolated stream: one logical namespace, modeling
				// distinct workers of one deployment. Redis dedup markers
				// are keyed by occurrence identity, so all instances share
				// one dedup domain within this scope.
				NewPublisher: func() cron.Publisher {
					return NewPublisher(
						cli, stream, testutil.DiscardLogger(), nil)
				},
				StoredEnvelopes: func(tb testing.TB) ([]string, error) {
					entries, err := cli.XRange(
						context.Background(), stream, "-", "+").Result()
					if err != nil {
						return nil, err
					}
					envelopes := make([]string, 0, len(entries))
					for _, entry := range entries {
						value, ok := entry.Values["value"].(string)
						if !ok {
							return nil, fmt.Errorf(
								"stream entry %s has no string value field",
								entry.ID)
						}
						envelopes = append(envelopes, value)
					}
					return envelopes, nil
				},
			}
		},
	}
	brokertest.RunSchedulePublisherConformance(t, fixture)
}

// cleanupPublisherFamily deletes the dedup markers of one run-unique app
// family. The keys are keyed by occurrence identity, never by the stream
// prefix, so the scan is bounded to "relay:schedule:<app>:*" — this suite's
// own markers only. It runs from t.Cleanup, where a scan failure is
// best-effort and must never mask the test's own outcome.
func cleanupPublisherFamily(
	ctx context.Context, cli *redis.Client, app string,
) {
	match := "relay:schedule:" + app + ":*"
	var cursor uint64
	for {
		keys, next, err := cli.Scan(ctx, cursor, match, 0).Result()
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
}

//go:build integration

// TestInvocationStateConformance runs the reusable broker-neutral invocation
// lifecycle conformance suite (internal/testutil/brokertest) against the real
// Redis adapter. The fixture binds the suite to a per-run unique (stream,
// group) scope, one invocation-state hash per scenario (deleted on subtest
// cleanup), and a deterministic clock injected through the adapter's
// WithClock test hook, so protection horizons and retry backoffs assert exact
// boundaries without sleeping.
//
// Provider-specific mechanics (script atomicity under concurrency, PEL
// recovery, ACK/DLQ ordering) intentionally stay in the package's other
// suites; this fixture proves only the neutral contract's mandatory
// semantics. It REQUIRES Redis at REDIS_TEST_ADDR (default
// localhost:6379), failing rather than skipping when it is absent.
package redis

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"relay/internal/invocation"
	"relay/internal/testutil"
	"relay/internal/testutil/brokertest"
)

func TestInvocationStateConformance(t *testing.T) {
	cli := testutil.RequireRedis(t)
	stream := testutil.Unique("conformance", t.Name())
	const group = "conformance"
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	var mu sync.Mutex
	now := time.Now()
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	fixture := brokertest.InvocationStateFixture{
		NewState: func(tb testing.TB, msgID string) invocation.State {
			key := InvocationStateKey(stream, group, msgID)
			tb.Cleanup(func() { _ = cli.Del(context.Background(), key).Err() })
			return NewInvocationState(
				context.Background(),
				&invocationStore{client: cli},
				stream, group, msgID, log,
				WithClock(clock),
			)
		},
		Advance: advance,
	}
	brokertest.RunInvocationStateConformance(t, fixture)
}

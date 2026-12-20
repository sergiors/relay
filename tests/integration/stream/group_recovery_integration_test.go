//go:build integration

// Focused F-03 regression coverage for consumer-group recovery against a real
// Redis server, through the exported Consumer API and independent Redis
// observations: an active XGROUP DESTROY is repaired automatically without
// restarting the Consumer (processing resumes from ID 0 with the shared
// generation token re-minted), the same holds when the whole stream key is
// deleted, and concurrent consumers recover from the same loss without a
// duplicate claim (BUSYGROUP is benign for the loser). The package-local
// suite keeps the tests that drive the private recovery/pacing entry points
// and the ACK generation fence.
package stream_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

// hasGroup reports whether the named consumer group exists on the brokerredis.
func hasGroup(t *testing.T, cli *redis.Client, streamName, group string) bool {
	t.Helper()
	groups, err := cli.XInfoGroups(context.Background(), streamName).Result()
	if err != nil {
		return false
	}
	for _, g := range groups {
		if g.Name == group {
			return true
		}
	}
	return false
}

// lastDeliveredID returns the group's last-delivered ID, or "" when the group
// does not exist.
func lastDeliveredID(t *testing.T, cli *redis.Client, streamName, group string) string {
	t.Helper()
	groups, err := cli.XInfoGroups(context.Background(), streamName).Result()
	if err != nil {
		return ""
	}
	for _, g := range groups {
		if g.Name == group {
			return g.LastDeliveredID
		}
	}
	return ""
}

// recoveryCounter reads one labeled consumer-group recovery counter from the
// registry.
func recoveryCounter(m *metrics.Registry, result string) int64 {
	return m.CounterLabels(metrics.MetricGroupRecoveries, []metrics.Label{
		{Name: "result", Value: result},
	})
}

// groupGenerationToken reads the shared group-generation key as an opaque
// token (the layout mirrors the one cleanupEnvRedisKeys already owns). The
// production accessor for the parsed value is package-private, so the tests
// compare tokens instead: every recovery must mint a NEW one.
func groupGenerationToken(t *testing.T, cli *redis.Client, streamName, group string) string {
	t.Helper()
	key := "relay:stream-group-generation:" + streamName + ":" + group
	token, err := cli.Get(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("read group generation token: %v", err)
	}
	return token
}

// TestIntegrationXGroupDestroyRecreatedFromZeroProcessingResumes pins the F-03
// runtime repair: while Consume is running, an external actor destroys the
// active consumer group. The next group operation observes NOGROUP and the
// Consumer recreates the group at ID 0 WITHOUT being restarted — the backlog
// replays (including the previously acknowledged entry), completed invocation
// state dedupes its re-execution, the new event runs exactly once, and
// readiness returns to healthy.
func TestIntegrationXGroupDestroyRecreatedFromZeroProcessingResumes(t *testing.T) {
	testutil.RequireRedis(t)
	m := metrics.New()
	e := newEnv(t, brokerredis.ConsumerConfig{Metrics: m})

	var mu sync.Mutex
	executed := map[string]int{}
	skipped := map[string]int{}
	e.start(func(ctx context.Context, msgID string, _ map[string]any) error {
		p, ok := invocationStateFromCtx(t, ctx)
		if !ok {
			return errors.New("no invocation state in ctx")
		}
		// Retained completed state dedupes a replayed entry: skip the handler
		// and let the message be acknowledged again.
		if p.IsComplete("fn/h") {
			mu.Lock()
			skipped[msgID]++
			mu.Unlock()
			return nil
		}
		started, claim, _, err := p.TryStart("fn/h", 5*time.Second)
		if err != nil {
			return err
		}
		if !started {
			return brokerredis.ErrInvocationNotEligible
		}
		mu.Lock()
		executed[msgID]++
		mu.Unlock()
		if !p.MarkComplete("fn/h", claim) {
			return errors.New("mark complete refused")
		}
		return nil
	})
	counts := func(msgID string) (run, skip int) {
		mu.Lock()
		defer mu.Unlock()
		return executed[msgID], skipped[msgID]
	}

	// Given a running consumer that processed and acknowledged one event.
	first := e.xadd(t, `{"a":1}`)
	testutil.WaitFor(t, 8*time.Second, "first event executed once", func() bool {
		run, _ := counts(first)
		return run == 1
	})
	e.waitGone(t, first)
	oldToken := groupGenerationToken(t, e.client, e.stream, e.group)

	// When an external actor destroys the active group while Consume runs and
	// a new event arrives.
	if err := e.client.XGroupDestroy(context.Background(), e.stream, e.group).Err(); err != nil {
		t.Fatalf("xgroup destroy: %v", err)
	}
	second := e.xadd(t, `{"b":2}`)

	// Then the group is recreated at ID 0 by the same Consumer: the replay
	// reaches the new event (so the recreated group's last-delivered ID passes
	// it) and the new event executes exactly once.
	testutil.WaitFor(t, 10*time.Second, "group recreated and second event processed", func() bool {
		if !hasGroup(t, e.client, e.stream, e.group) {
			return false
		}
		if lastDeliveredID(t, e.client, e.stream, e.group) != second {
			return false
		}
		run, _ := counts(second)
		if run != 1 {
			return false
		}
		_, pendingEntry := e.pending()[second]
		return !pendingEntry
	})

	// The replayed acknowledged entry was re-delivered from ID 0 but its
	// retained completed state deduped the handler: still exactly one
	// execution, one observed skip.
	runFirst, skipFirst := counts(first)
	if runFirst != 1 {
		t.Fatalf("first event executions = %d, want 1 (completed state must dedupe the replay)", runFirst)
	}
	if skipFirst < 1 {
		t.Fatalf("first event skips = %d, want >= 1 (the replay must reach the completed state)", skipFirst)
	}

	// The recovery is observable: the shared generation token was re-minted,
	// the recovery metric counted, and readiness is healthy again (a confirmed
	// consumption success cleared the recovering state).
	if newToken := groupGenerationToken(t, e.client, e.stream, e.group); newToken == oldToken {
		t.Fatalf("group generation token = %q after recovery, want a freshly minted token", newToken)
	}
	created := recoveryCounter(m, metrics.GroupRecoveryCreated)
	existing := recoveryCounter(m, metrics.GroupRecoveryExisting)
	if created+existing < 1 {
		t.Fatalf("group recoveries = created %d existing %d, want >= 1", created, existing)
	}
	testutil.WaitFor(t, 5*time.Second, "consumer healthy after recovery", func() bool {
		return e.consumer.Healthy()
	})
	e.stop(t)
}

// TestIntegrationConcurrentConsumersRecoverGroupLossWithoutDuplicateClaim
// pins the multi-consumer recovery contract: two Consumers share one
// stream/group, an external actor destroys the group while both are running,
// and both repair their view (the second XGROUP CREATE gets BUSYGROUP, which is
// benign). The next event is executed exactly once across both consumers —
// neither the concurrent recovery nor a cross-consumer reclaim produces a
// duplicate claim.
func TestIntegrationConcurrentConsumersRecoverGroupLossWithoutDuplicateClaim(t *testing.T) {
	testutil.RequireRedis(t)
	prefix := fmt.Sprintf("grploss-%d", time.Now().UnixNano())
	streamName, group := prefix+"-stream", prefix+"-group"
	mA, mB := metrics.New(), metrics.New()
	envA := newEnv(t, brokerredis.ConsumerConfig{
		Stream: streamName, Group: group, Consumer: prefix + "-A", Metrics: mA,
	})
	envB := newEnv(t, brokerredis.ConsumerConfig{
		Stream: streamName, Group: group, Consumer: prefix + "-B", Metrics: mB,
	})

	var runs atomic.Int64
	handler := func(ctx context.Context, _ string, _ map[string]any) error {
		p, ok := invocationStateFromCtx(t, ctx)
		if !ok {
			return errors.New("no invocation state in ctx")
		}
		if p.IsComplete("fn/h") {
			return nil
		}
		started, claim, _, err := p.TryStart("fn/h", 5*time.Second)
		if err != nil {
			return err
		}
		if !started {
			return brokerredis.ErrInvocationNotEligible
		}
		runs.Add(1)
		if !p.MarkComplete("fn/h", claim) {
			return errors.New("mark complete refused")
		}
		return nil
	}
	envA.start(handler)
	envB.start(handler)

	// When the shared group is destroyed while both consume loops are live.
	if err := envA.client.XGroupDestroy(context.Background(), streamName, group).Err(); err != nil {
		t.Fatalf("xgroup destroy: %v", err)
	}
	id := envA.xadd(t, `{"a":1}`)

	// Then the group comes back (one creator, one benign BUSYGROUP loser) and
	// the event is claimed and executed exactly once across both consumers,
	// then acknowledged.
	testutil.WaitFor(t, 10*time.Second, "group recovered and event executed once", func() bool {
		if !hasGroup(t, envA.client, streamName, group) {
			return false
		}
		if runs.Load() != 1 {
			return false
		}
		_, stillPending := envA.pending()[id]
		return !stillPending
	})
	// A late duplicate would re-run after the first completion was recorded;
	// hold the single-execution invariant while both loops keep running.
	waitSustained(t, "exactly one execution across both consumers", 600*time.Millisecond, func() bool {
		return runs.Load() == 1
	})

	if total := recoveryCounter(mA, metrics.GroupRecoveryCreated) +
		recoveryCounter(mA, metrics.GroupRecoveryExisting) +
		recoveryCounter(mB, metrics.GroupRecoveryCreated) +
		recoveryCounter(mB, metrics.GroupRecoveryExisting); total < 1 {
		t.Fatalf("group recoveries across both consumers = %d, want >= 1", total)
	}
	if failed := recoveryCounter(mA, metrics.GroupRecoveryFailed) +
		recoveryCounter(mB, metrics.GroupRecoveryFailed); failed != 0 {
		t.Fatalf("group recovery failures = %d, want 0 (BUSYGROUP is benign, not a failure)", failed)
	}
	testutil.WaitFor(t, 5*time.Second, "both consumers healthy after recovery", func() bool {
		return envA.consumer.Healthy() && envB.consumer.Healthy()
	})
	envA.stop(t)
	envB.stop(t)
}

// TestIntegrationStreamKeyDeletionRecreatedProcessingResumes pins stream
// deletion (not only XGROUP DESTROY): when the whole stream key disappears
// under a running Consumer, the next group operation observes NOGROUP, the
// shared recovery recreates the stream (MKSTREAM) and its group at ID 0, and
// processing resumes — without restarting the Consumer.
func TestIntegrationStreamKeyDeletionRecreatedProcessingResumes(t *testing.T) {
	testutil.RequireRedis(t)
	m := metrics.New()
	e := newEnv(t, brokerredis.ConsumerConfig{Metrics: m})

	var mu sync.Mutex
	runs := map[string]int{}
	e.start(func(ctx context.Context, msgID string, _ map[string]any) error {
		p, ok := invocationStateFromCtx(t, ctx)
		if !ok {
			return errors.New("no invocation state in ctx")
		}
		if p.IsComplete("fn/h") {
			return nil
		}
		started, claim, _, err := p.TryStart("fn/h", 5*time.Second)
		if err != nil {
			return err
		}
		if !started {
			return brokerredis.ErrInvocationNotEligible
		}
		mu.Lock()
		runs[msgID]++
		mu.Unlock()
		p.MarkComplete("fn/h", claim)
		return nil
	})
	count := func(msgID string) int {
		mu.Lock()
		defer mu.Unlock()
		return runs[msgID]
	}

	// Given a running consumer that processed one event from a real brokerredis.
	first := e.xadd(t, `{"a":1}`)
	testutil.WaitFor(t, 8*time.Second, "first event processed", func() bool {
		return count(first) == 1
	})
	e.waitGone(t, first)

	// When the whole stream key is deleted (stream AND group vanish) and a
	// producer appends the next event to the bare stream key.
	if err := e.client.Del(context.Background(), e.stream).Err(); err != nil {
		t.Fatalf("del stream: %v", err)
	}
	second := e.xadd(t, `{"b":2}`)

	// Then recovery recreates stream + group from ID 0 and the event is
	// processed exactly once by the same Consumer.
	testutil.WaitFor(t, 10*time.Second, "stream and group recreated, second event processed", func() bool {
		if !hasGroup(t, e.client, e.stream, e.group) {
			return false
		}
		if count(second) != 1 {
			return false
		}
		_, stillPending := e.pending()[second]
		return !stillPending
	})
	if got := lastDeliveredID(t, e.client, e.stream, e.group); got != second {
		t.Fatalf("last-delivered = %q, want %q (the recreated group replays from ID 0)", got, second)
	}
	if created := recoveryCounter(m, metrics.GroupRecoveryCreated); created < 1 {
		t.Fatalf("group recovery creations = %d, want >= 1", created)
	}
	testutil.WaitFor(t, 5*time.Second, "consumer healthy after stream recreation", func() bool {
		return e.consumer.Healthy()
	})
	e.stop(t)
}

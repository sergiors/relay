//go:build integration

// This file exercises the schedule publisher (atomic publish-if-new Lua script)
// against a real Redis server. It is excluded from the default suite by the
// integration build tag and, like the stream integration suite, REQUIRES Redis
// at REDIS_TEST_ADDR (default localhost:6379); a missing dependency fails the
// affected tests rather than skipping them.
//
// The suite is black-box: every assertion observes Redis itself (stream
// entries, and dedup keys discovered by scanning this test's own
// occurrence-identity family) or the exported publisher API, never the
// publisher's private key derivation or script.
package schedule_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	oteltrace "go.opentelemetry.io/otel/trace"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/schedule"
	"relay/internal/testutil"
)

// ptestEnv provisions a unique stream name for one test and, on completion,
// cleans up the owned keys (its stream plus the dedup keys under its own
// app-name family). The dedup key scan is bounded to that family because
// the keys are keyed by occurrence identity, not by the stream prefix.
type ptestEnv struct {
	client *redis.Client
	stream string
	prefix string
}

func newPTestEnv(t *testing.T, cli *redis.Client) *ptestEnv {
	t.Helper()
	prefix := fmt.Sprintf("psched-%d", time.Now().UnixNano())
	stream := prefix + "-stream"
	t.Cleanup(func() {
		ctx := context.Background()
		_ = cli.Del(ctx, stream).Err()
		cleanupScheduleKeys(ctx, cli, prefix)
	})
	return &ptestEnv{client: cli, stream: stream, prefix: prefix}
}

// scanScheduleKeys returns the dedup keys whose app-name component is this
// env's unique prefix, or an error when the key family cannot be read. Dedup
// keys are keyed by occurrence identity
// ("relay:schedule:<app>:<handler>:<instant>"), never by the stream prefix, so
// the scan is bounded to `relay:schedule:<prefix>:*` — this test's own keys
// only. The prefix is generated from [0-9-] so it needs no percent-encoding
// (unlike arbitrary user names in the consumer's key grammar), and no separator it
// contains can collide with another test's. Tests discover the key a publish
// wrote through this scan instead of the private key derivation.
//
// A SCAN failure returns NO keys at all, never a partial family: an assertion
// must not be able to read an unreadable family as "zero keys" or as a
// truncated exact-count match. Callers either fail the test
// (requireScheduleKeys) or are explicitly best-effort (cleanupScheduleKeys).
func scanScheduleKeys(ctx context.Context, cli *redis.Client, prefix string) ([]string, error) {
	match := "relay:schedule:" + prefix + ":*"
	var (
		keys   []string
		cursor uint64
	)
	for {
		batch, next, err := cli.Scan(ctx, cursor, match, 0).Result()
		if err != nil {
			return nil, err
		}
		keys = append(keys, batch...)
		if next == 0 {
			return keys, nil
		}
		cursor = next
	}
}

// cleanupScheduleKeys scans for and deletes the dedup keys of this env's
// family (see scanScheduleKeys for why the scan is bounded this way). It is
// deliberately best-effort: it runs from t.Cleanup, where a scan failure must
// not mask the test's own outcome, so the error is ignored here — assertion
// paths go through requireScheduleKeys, which fails the test instead.
func cleanupScheduleKeys(ctx context.Context, cli *redis.Client, prefix string) {
	keys, _ := scanScheduleKeys(ctx, cli, prefix)
	for _, key := range keys {
		_ = cli.Del(ctx, key).Err()
	}
}

// requireScheduleKeys returns this env's dedup-key family and fails the test
// when the family cannot be read, so an exact-count assertion can never pass
// or fail on a scan error rather than on the keys themselves.
func requireScheduleKeys(t *testing.T, e *ptestEnv) []string {
	t.Helper()
	keys, err := scanScheduleKeys(context.Background(), e.client, e.prefix)
	if err != nil {
		t.Fatalf("scan dedup key family for %q: %v", e.prefix, err)
	}
	return keys
}

// requireOnlyDedupKey returns the single dedup key of this env's family and
// fails when the family holds a different number of keys: each test publishes
// the occurrences it asserts on, so the observable publish footprint is exact.
func requireOnlyDedupKey(t *testing.T, e *ptestEnv, want int) string {
	t.Helper()
	keys := requireScheduleKeys(t, e)
	if len(keys) != want {
		t.Fatalf("dedup key family holds %d keys, want %d (%v)", len(keys), want, keys)
	}
	if want == 0 {
		return ""
	}
	return keys[0]
}

// TestIntegrationScanScheduleKeysSurfacesError pins the fixture's fail-closed
// read: a SCAN that cannot run reports an error and no keys, so the
// exact-count assertions can never interpret an unreadable key family as "zero
// keys" or as a partial match. A closed client is the deterministic transport
// failure seam — no extra infrastructure.
func TestIntegrationScanScheduleKeysSurfacesError(t *testing.T) {
	cli := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	if err := cli.Close(); err != nil {
		t.Fatalf("close client: %v", err)
	}
	keys, err := scanScheduleKeys(context.Background(), cli, "psched-scanerr")
	if err == nil {
		t.Fatalf("scan on a closed client = (keys %v, nil), want an error", keys)
	}
	if keys != nil {
		t.Fatalf("failed scan returned keys %v, want none so failure can never read as a valid family", keys)
	}
}

// newUniqueOccurrence returns an Occurrence whose identity is unique to this test
// invocation: its app-name component is the env's unixnano-based prefix, so
// the dedup key (`relay:schedule:<prefix>:...`) never collides with another
// test's and cleanup can be scoped to that prefix. The ScheduledAt instant is a
// fixed, second-aligned test instant; occurrences derived within a test differ by
// instant or schedule name (see TestIntegrationDifferentOccurrencesPublishIndependently).
func newUniqueOccurrence(prefix string) schedule.Occurrence {
	return schedule.Occurrence{
		App:         prefix,
		Schedule:    "cleanup",
		Handler:     "jobs.cleanup.handler",
		ScheduledAt: time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC),
	}
}

// First publish returns true, writes exactly one stream entry, and leaves a dedup
// key holding the occurrence ID with a positive TTL (~14d).
func TestIntegrationPublishIfNewWritesEntryAndTTLedDedupKey(t *testing.T) {
	cli := testutil.RequireRedis(t)
	e := newPTestEnv(t, cli)
	p := brokerredis.NewPublisher(cli, e.stream, testutil.DiscardLogger(), nil)

	ctx := context.Background()
	o := newUniqueOccurrence(e.prefix)
	published, err := p.PublishOccurrence(ctx, o)
	if err != nil {
		t.Fatalf("PublishOccurrence: %v", err)
	}
	if !published {
		t.Fatal("first publish should report published=true")
	}

	if n := e.client.XLen(ctx, e.stream).Val(); n != 1 {
		t.Fatalf("stream length = %d, want 1", n)
	}
	key := requireOnlyDedupKey(t, e, 1)
	if v, err := e.client.Get(ctx, key).Result(); err != nil {
		t.Fatalf("dedup key missing: %v", err)
	} else if v != o.ID() {
		t.Fatalf("dedup key value = %q, want the occurrence ID", v)
	}
	// The dedup key must live ~14 days: long enough to outlast the 7-day durable
	// outbox retention, and finite (<15 days) so it is not effectively permanent.
	ttl := e.client.PTTL(ctx, key).Val()
	if ttl <= 0 {
		t.Fatalf("dedup key PTTL = %s, want positive (~14d)", ttl)
	}
	if ttl < 13*24*time.Hour || ttl > 15*24*time.Hour {
		t.Fatalf("dedup key PTTL = %s, want ~14d (13d..15d)", ttl)
	}
}

// A duplicate publication returns (false, nil) and still leaves exactly one entry.
func TestIntegrationDuplicateIsNoOp(t *testing.T) {
	cli := testutil.RequireRedis(t)
	e := newPTestEnv(t, cli)
	p := brokerredis.NewPublisher(cli, e.stream, testutil.DiscardLogger(), nil)

	ctx := context.Background()
	o := newUniqueOccurrence(e.prefix)
	if _, err := p.PublishOccurrence(ctx, o); err != nil {
		t.Fatalf("first publish: %v", err)
	}
	published, err := p.PublishOccurrence(ctx, o)
	if err != nil {
		t.Fatalf("second publish: %v", err)
	}
	if published {
		t.Fatal("duplicate publish should report published=false")
	}
	if n := e.client.XLen(ctx, e.stream).Val(); n != 1 {
		t.Fatalf("stream length after duplicate = %d, want 1", n)
	}
}

// A duplicate publication must NOT refresh the dedup key's TTL: the key is set
// only on the first, authoritative publish (the EXISTS branch returns before the
// SET), so its lifetime is measured from the initial publish and a retry cannot
// extend dedup protection past the intended window.
func TestIntegrationDuplicateDoesNotRefreshTTL(t *testing.T) {
	cli := testutil.RequireRedis(t)
	e := newPTestEnv(t, cli)
	p := brokerredis.NewPublisher(cli, e.stream, testutil.DiscardLogger(), nil)

	ctx := context.Background()
	o := newUniqueOccurrence(e.prefix)
	if _, err := p.PublishOccurrence(ctx, o); err != nil {
		t.Fatalf("first publish: %v", err)
	}
	key := requireOnlyDedupKey(t, e, 1)
	first := e.client.PTTL(ctx, key).Val()
	if first <= 0 {
		t.Fatalf("dedup key PTTL after first publish = %s, want positive", first)
	}

	// Expire most of the TTL, then publish a duplicate and confirm the remaining
	// TTL did not jump back toward 14d.
	if err := e.client.PExpire(ctx, key, 30*time.Minute).Err(); err != nil {
		t.Fatalf("PExpire: %v", err)
	}
	if published, err := p.PublishOccurrence(ctx, o); err != nil || published {
		t.Fatalf("duplicate publish = (%v,%v), want (false,nil)", published, err)
	}
	after := e.client.PTTL(ctx, key).Val()
	if after > 31*time.Minute {
		t.Fatalf("dedup key PTTL after duplicate = %s, want it NOT refreshed (~30m)", after)
	}
	if n := e.client.XLen(ctx, e.stream).Val(); n != 1 {
		t.Fatalf("stream length after duplicate = %d, want 1", n)
	}
}

// An ambiguous publish (Redis commits the publication but the client's
// response is lost) followed by a retry that finds the still-live dedup key
// resolves as a clean duplicate with exactly one stream entry. The lost
// response is modelled by dropping the first attempt's outcome: the server
// has committed the entry and key, the caller never learns the result, and the
// later retry must observe the committed state as a duplicate.
func TestIntegrationAmbiguousPublishRetryIsDuplicate(t *testing.T) {
	cli := testutil.RequireRedis(t)
	e := newPTestEnv(t, cli)
	p := brokerredis.NewPublisher(cli, e.stream, testutil.DiscardLogger(), nil)
	ctx := context.Background()
	o := newUniqueOccurrence(e.prefix)

	// Commit the authoritative publish and DROP its reply: Redis may have
	// committed both the entry and the key, but the response was lost.
	_, _ = p.PublishOccurrence(ctx, o)

	if n := e.client.XLen(ctx, e.stream).Val(); n != 1 {
		t.Fatalf("stream length after the committed-but-unanswered attempt = %d, want 1", n)
	}
	if n := len(requireScheduleKeys(t, e)); n != 1 {
		t.Fatalf("dedup keys after the committed-but-unanswered attempt = %d, want 1", n)
	}

	// The retry of the SAME occurrence must be a clean duplicate: the dedup key
	// is still live, so no second entry is appended.
	published, err := p.PublishOccurrence(ctx, o)
	if err != nil {
		t.Fatalf("retry publish: %v", err)
	}
	if published {
		t.Fatal("a retry after a committed publish must be a duplicate")
	}
	if n := e.client.XLen(ctx, e.stream).Val(); n != 1 {
		t.Fatalf("stream length = %d, want exactly 1 (no second entry)", n)
	}
	if n := len(requireScheduleKeys(t, e)); n != 1 {
		t.Fatalf("dedup keys = %d, want 1", n)
	}
}

// Different occurrences publish independently, each with its own entry + key.
func TestIntegrationDifferentOccurrencesPublishIndependently(t *testing.T) {
	cli := testutil.RequireRedis(t)
	e := newPTestEnv(t, cli)
	p := brokerredis.NewPublisher(cli, e.stream, testutil.DiscardLogger(), nil)

	o1 := newUniqueOccurrence(e.prefix)
	o2 := schedule.Occurrence{App: e.prefix, Schedule: "cleanup", Handler: "jobs.cleanup.handler", ScheduledAt: o1.ScheduledAt.Add(time.Minute)}
	o3 := schedule.Occurrence{App: e.prefix, Schedule: "other", Handler: "jobs.other.handler", ScheduledAt: o1.ScheduledAt}

	ctx := context.Background()
	for _, o := range []schedule.Occurrence{o1, o2, o3} {
		published, err := p.PublishOccurrence(ctx, o)
		if err != nil {
			t.Fatalf("publish %q: %v", o.ID(), err)
		}
		if !published {
			t.Fatalf("first publish of %q reported duplicate", o.ID())
		}
	}
	if n := e.client.XLen(ctx, e.stream).Val(); n != 3 {
		t.Fatalf("stream length = %d, want 3", n)
	}
	if n := len(requireScheduleKeys(t, e)); n != 3 {
		t.Fatalf("dedup keys = %d, want 3 (one per occurrence)", n)
	}
	// Republishing any of them is a no-op.
	dup, _ := p.PublishOccurrence(ctx, o2)
	if dup {
		t.Fatal("republish of an already-published occurrence reported published=true")
	}
	if n := e.client.XLen(ctx, e.stream).Val(); n != 3 {
		t.Fatalf("stream length after duplicate = %d, want 3", n)
	}
	if n := len(requireScheduleKeys(t, e)); n != 3 {
		t.Fatalf("dedup keys after duplicate = %d, want 3", n)
	}
}

// Atomicity/failure: when the stream name is a wrong-type (STRING) key, the
// XADD inside the script fails and the dedup key must NOT exist — no
// key-without-entry window (a failed script leaves neither).
func TestIntegrationPublishFailureLeavesNoKey(t *testing.T) {
	cli := testutil.RequireRedis(t)
	e := newPTestEnv(t, cli)
	p := brokerredis.NewPublisher(cli, e.stream, testutil.DiscardLogger(), nil)

	ctx := context.Background()
	// Make the stream name a wrong-type key so the script's XADD errors.
	if r := e.client.Set(ctx, e.stream, "not-a-stream", 0); r.Err() != nil {
		t.Fatalf("set wrong-type key: %v", r.Err())
	}

	o := newUniqueOccurrence(e.prefix)
	_, err := p.PublishOccurrence(ctx, o)
	if err == nil {
		t.Fatal("publish against a wrong-type stream should error")
	}
	requireOnlyDedupKey(t, e, 0)
}

// Bounded-recovery retry: the cron publisher retries the SAME occurrence after a
// transient failure. Because a failed script leaves NEITHER the dedup key nor an
// entry, the retry must succeed and write exactly one entry (and a further
// retry/recovery is a clean duplicate). This is the atomicity invariant the
// bounded publication recovery depends on.
func TestIntegrationPublishFailureThenRetryPublishesOnce(t *testing.T) {
	cli := testutil.RequireRedis(t)
	e := newPTestEnv(t, cli)
	p := brokerredis.NewPublisher(cli, e.stream, testutil.DiscardLogger(), nil)
	ctx := context.Background()
	o := newUniqueOccurrence(e.prefix)

	// First attempt fails (wrong-type stream), leaving no dedup key.
	if r := e.client.Set(ctx, e.stream, "not-a-stream", 0); r.Err() != nil {
		t.Fatalf("set wrong-type key: %v", r.Err())
	}
	if _, err := p.PublishOccurrence(ctx, o); err == nil {
		t.Fatal("first attempt should fail against a wrong-type stream")
	}
	requireOnlyDedupKey(t, e, 0)
	// The transient fault clears; the retry of the SAME occurrence succeeds.
	if err := e.client.Del(ctx, e.stream).Err(); err != nil {
		t.Fatalf("clear wrong-type key: %v", err)
	}
	published, err := p.PublishOccurrence(ctx, o)
	if err != nil {
		t.Fatalf("retry publish: %v", err)
	}
	if !published {
		t.Fatal("retry after a failed attempt should publish")
	}
	if n := e.client.XLen(ctx, e.stream).Val(); n != 1 {
		t.Fatalf("stream length after retry = %d, want 1", n)
	}
	requireOnlyDedupKey(t, e, 1)
	// A later recovery of the same occurrence is a clean duplicate no-op.
	dup, err := p.PublishOccurrence(ctx, o)
	if err != nil {
		t.Fatalf("duplicate publish: %v", err)
	}
	if dup {
		t.Fatal("a repeated recovery of an already-published occurrence must be a duplicate")
	}
	if n := e.client.XLen(ctx, e.stream).Val(); n != 1 {
		t.Fatalf("stream length after repeated recovery = %d, want 1", n)
	}
}

// A publish with a trace context writes the W3C fields as flat stream metadata
// beside the occurrence's `value`, so a consumer can continue the trace; a
// publish with no trace context writes exactly `value` carrying the untouched
// envelope and nothing else. The entry the script writes is the exact shape the
// stream envelope decoder expects: the untouched envelope as the sole body
// field `value`, with no stream key and no coordination fields.
func TestIntegrationPublishWritesTraceFieldsBesideEvent(t *testing.T) {
	cli := testutil.RequireRedis(t)
	e := newPTestEnv(t, cli)
	p := brokerredis.NewPublisher(cli, e.stream, testutil.DiscardLogger(), nil)
	ctx := context.Background()

	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	sc := oteltrace.NewSpanContext(oteltrace.SpanContextConfig{
		TraceID:    mustTraceID(t, "4bf92f3577b34da6a3ce929d0e0e4736"),
		SpanID:     mustSpanID(t, "00f067aa0ba902b7"),
		TraceFlags: oteltrace.FlagsSampled,
		Remote:     true,
	})
	traced := oteltrace.ContextWithRemoteSpanContext(ctx, sc)
	tracedID := newUniqueOccurrence(e.prefix)
	if _, err := p.PublishOccurrence(traced, tracedID); err != nil {
		t.Fatalf("publish traced: %v", err)
	}
	entries, err := cli.XRange(ctx, e.stream, "-", "+").Result()
	if err != nil || len(entries) != 1 {
		t.Fatalf("XRange = %d entries (err %v), want 1", len(entries), err)
	}
	values := entries[0].Values
	env, _ := tracedID.Envelope()
	if values["value"] != string(env) {
		t.Errorf("value = %v, want the untouched envelope", values["value"])
	}
	if _, ok := values["key"]; ok {
		t.Errorf("traced entry carries a `key` field %v; the transport is value-only", values["key"])
	}
	if values["traceparent"] == "" || values["traceparent"] == traceparent {
		// The injected traceparent belongs to the schedule.publish child and must
		// carry the remote TRACE id (not equal the remote span's own header).
		t.Errorf("traceparent = %v, want the injected schedule.publish traceparent", values["traceparent"])
	}

	// A second, untraced occurrence writes only the value field.
	plain := newUniqueOccurrence(e.prefix)
	plain.ScheduledAt = plain.ScheduledAt.Add(time.Minute)
	if _, err := p.PublishOccurrence(ctx, plain); err != nil {
		t.Fatalf("publish plain: %v", err)
	}
	entries, err = cli.XRange(ctx, e.stream, "-", "+").Result()
	if err != nil || len(entries) != 2 {
		t.Fatalf("XRange = %d entries (err %v), want 2", len(entries), err)
	}
	plainValues := entries[1].Values
	if len(plainValues) != 1 {
		t.Errorf("untraced entry has fields %v, want only value", plainValues)
	}
	if plainValues["value"] == "" {
		t.Errorf("untraced value = %v, want the occurrence envelope", plainValues["value"])
	}
	if _, ok := plainValues["key"]; ok {
		t.Error("untraced entry carries a `key` field; the transport is value-only")
	}
	if _, ok := plainValues["traceparent"]; ok {
		t.Error("untraced entry carries a traceparent field")
	}
}

func mustTraceID(t *testing.T, hex string) oteltrace.TraceID {
	t.Helper()
	id, err := oteltrace.TraceIDFromHex(hex)
	if err != nil {
		t.Fatalf("trace id %q: %v", hex, err)
	}
	return id
}

func mustSpanID(t *testing.T, hex string) oteltrace.SpanID {
	t.Helper()
	id, err := oteltrace.SpanIDFromHex(hex)
	if err != nil {
		t.Fatalf("span id %q: %v", hex, err)
	}
	return id
}

//go:build integration

// This file pins the complete atomic invocation-coverage validation inside the
// ACK Lua script against a real Redis server: before ANY write or XACK, the
// script scans every non-reserved invocation field and refuses (status 5, no
// write, delivery pending) on uncovered exhausted markers, attempt mismatches,
// unresolved nonterminal markers (active or elapsed), noncanonical or
// malformed values, malformed field identities, and supplied obligations with
// no durable counterpart — while matching coverage, reserved "__" sibling
// fields, and the missing-payload skip flag keep settlement working. Excluded
// from the default suite by the integration build tag; REQUIRES Redis at
// TEST_REDIS_URI, failing rather than skipping when absent.
package redis

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"relay/internal/delivery"
	"relay/internal/testutil"
)

// coverageEnv is one real message in its group PEL with a caller-controlled
// invocation-state hash, ready for one ACK attempt.
type coverageEnv struct {
	t      *testing.T
	store  invocationStateStore
	client *redis.Client
	stream string
	group  string
	msgID  string
	key    string
	ctx    context.Context
}

func newCoverageEnv(t *testing.T) *coverageEnv {
	t.Helper()
	cli := testutil.RequireRedis(t)
	store, stream, group, msgID := ackRetainEnv(t, cli)
	return &coverageEnv{
		t:      t,
		store:  store,
		client: cli,
		stream: stream,
		group:  group,
		msgID:  msgID,
		key:    InvocationStateKey(stream, group, msgID),
		ctx:    context.Background(),
	}
}

// seed writes valid current invocation state: every invocation marker
// carries its explicit canonical standalone generation ("0") unless the
// caller supplied an explicit generation for that invocation.
func (e *coverageEnv) seed(fields map[string]any) {
	e.t.Helper()
	if len(fields) == 0 {
		return
	}
	seeded := make(map[string]any, len(fields)*2)
	for field, value := range fields {
		seeded[field] = value
		if strings.HasPrefix(field, "__") {
			continue
		}
		if _, ok := fields[generationField(field)]; !ok {
			seeded[generationField(field)] = "0"
		}
	}
	if err := e.client.HSet(e.ctx, e.key, seeded).Err(); err != nil {
		e.t.Fatalf("seed invocation state: %v", err)
	}
}

// seedRaw writes fields verbatim, for deliberate missing/malformed
// generation fixtures that must fail closed.
func (e *coverageEnv) seedRaw(fields map[string]any) {
	e.t.Helper()
	if len(fields) == 0 {
		return
	}
	if err := e.client.HSet(e.ctx, e.key, fields).Err(); err != nil {
		e.t.Fatalf("seed invocation state: %v", err)
	}
}

// requireUncovered asserts the status-6 typed refusal surface: nothing
// settled, nothing written, the delivery pending — and the bounded uncovered
// obligations returned with exact identities and retained attempts for the
// shared recovery pass.
func (e *coverageEnv) requireUncovered(t *testing.T, res terminalAckResult, err error, want map[string]int) {
	t.Helper()
	if err != nil {
		t.Fatalf("ackAndRetainTerminal: %v", err)
	}
	if res.Settled || res.Disposition != dispositionUncoveredExhaustions {
		t.Fatalf("result = %+v, want an uncovered-exhaustions refusal", res)
	}
	if res.Removed || res.Retained {
		t.Fatalf("result = %+v, want no removal and no retention (status 6 writes nothing)", res)
	}
	if len(res.UncoveredExhaustions) != len(want) {
		t.Fatalf("uncovered = %+v, want exactly %+v", res.UncoveredExhaustions, want)
	}
	for _, iv := range res.UncoveredExhaustions {
		if want[iv.App+"/"+iv.Handler] != iv.Attempts {
			t.Errorf("uncovered %s attempts = %d, want %d", iv.Invocation(), iv.Attempts, want[iv.App+"/"+iv.Handler])
		}
	}
	if res.RefusalCode != "" || res.RefusalField != "" {
		t.Fatalf("refusal = (%q, %q), want status-6 metadata only", res.RefusalCode, res.RefusalField)
	}
	if !streamPending(t, e.client, e.stream, e.group, e.msgID) {
		t.Fatal("message left the PEL despite the refusal (the delivery must stay pending)")
	}
	if exists, err := e.client.HExists(e.ctx, e.key, terminalField).Result(); err != nil || exists {
		t.Fatalf("terminal marker written despite the refusal: exists=%v err=%v", exists, err)
	}
	if exists, err := e.client.HExists(e.ctx, e.key, AckReceiptField).Result(); err != nil || exists {
		t.Fatalf("ACK receipt written despite the refusal: exists=%v err=%v", exists, err)
	}
	if d := settlementDisposition(res.Disposition); d != delivery.Pending {
		t.Fatalf("settlementDisposition = %v, want pending", d)
	}
}

// ack runs one ACK attempt with the supplied coverage bound to the context.
func (e *coverageEnv) ack(covered ...ackCoveredInvocation) (terminalAckResult, error) {
	ctx := e.ctx
	if covered != nil {
		ctx = withAckCoverage(ctx, covered)
	}
	return e.store.ackAndRetainTerminal(
		ctx, e.stream, e.group, e.msgID, DefaultInvocationRetention, false)
}

// requireRefused asserts the status-5 refusal surface: nothing settled, no
// write, the delivery still pending, the marker intact, and the fixed
// reason/field reported.
func (e *coverageEnv) requireRefused(t *testing.T, res terminalAckResult, err error, code, field string) {
	t.Helper()
	if err != nil {
		t.Fatalf("ackAndRetainTerminal: %v", err)
	}
	if res.Settled || res.Disposition != dispositionUnresolvedState {
		t.Fatalf("result = %+v, want an unresolved-state refusal", res)
	}
	if res.Removed || res.Retained {
		t.Fatalf("result = %+v, want no removal and no retention (status 5 writes nothing)", res)
	}
	if res.RefusalCode != code {
		t.Fatalf("refusal code = %q, want %q", res.RefusalCode, code)
	}
	if res.RefusalField != field {
		t.Fatalf("refusal field = %q, want %q", res.RefusalField, field)
	}
	if !streamPending(t, e.client, e.stream, e.group, e.msgID) {
		t.Fatal("message left the PEL despite the refusal (the delivery must stay pending)")
	}
	if exists, err := e.client.HExists(e.ctx, e.key, terminalField).Result(); err != nil || exists {
		t.Fatalf("terminal marker written despite the refusal: exists=%v err=%v", exists, err)
	}
	if exists, err := e.client.HExists(e.ctx, e.key, AckReceiptField).Result(); err != nil || exists {
		t.Fatalf("ACK receipt written despite the refusal: exists=%v err=%v", exists, err)
	}
}

const (
	coverageAlpha = "alpha/index.run"
	coverageBeta  = "beta/mod.run"
)

// coverageToken is a recognizable canonical claim token so tests can assert it
// never leaks through refusals' diagnostics.
const coverageToken = "feedfacefeedfacefeedfacefeedface"

// exhaustedField renders a canonical exhausted marker at the given attempt
// with the recognizable coverage token.
func exhaustedField(attempt int) string {
	return "exhausted:" + strconv.Itoa(attempt) + ":" + coverageToken
}

func TestIntegrationAckCoverageUncoveredExhaustedMarkerReturnsObligations(t *testing.T) {
	e := newCoverageEnv(t)
	e.seed(map[string]any{coverageAlpha: exhaustedField(3)})

	res, err := e.ack()
	e.requireUncovered(t, res, err, map[string]int{coverageAlpha: 3})

	if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); !strings.HasPrefix(v, "exhausted:3:") {
		t.Fatalf("marker = %q, want the exhausted:3 marker intact", v)
	}
}

func TestIntegrationAckCoverageAttemptMismatchRefuses(t *testing.T) {
	e := newCoverageEnv(t)
	e.seed(map[string]any{coverageAlpha: "exhausted:3:feedfacefeedfacefeedfacefeedface"})

	res, err := e.ack(ackCoveredInvocation{invocation: coverageAlpha, attempt: 1})
	e.requireRefused(t, res, err, "exhausted_attempt_mismatch", coverageAlpha)
}

func TestIntegrationAckCoverageMatchingCoverageSettles(t *testing.T) {
	e := newCoverageEnv(t)
	e.seed(map[string]any{
		coverageAlpha:      "exhausted:3:feedfacefeedfacefeedfacefeedface",
		coverageBeta:       "ok",
		"__classification": "1",
	})

	res, err := e.ack(ackCoveredInvocation{invocation: coverageAlpha, attempt: 3})
	if err != nil {
		t.Fatalf("ackAndRetainTerminal: %v", err)
	}
	if !res.Settled || !res.Removed || !res.Retained {
		t.Fatalf("result = %+v, want settled+removed+retained with complete coverage", res)
	}
	if streamPending(t, e.client, e.stream, e.group, e.msgID) {
		t.Fatal("message still pending after a covered settlement")
	}
	if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); !strings.HasPrefix(v, "exhausted:3:") {
		t.Fatalf("marker = %q, want the terminal-retained exhausted marker intact", v)
	}
}

func TestIntegrationAckCoverageRefusesUnresolvedAndMalformedState(t *testing.T) {
	now := time.Now().UnixMilli()
	cases := []struct {
		name  string
		field string
		value string
		code  string
	}{
		{"active running", coverageAlpha,
			"running:" + strconv.FormatInt(now+60000, 10) + ":2:feedfacefeedfacefeedfacefeedface",
			"unresolved_invocation"},
		{"elapsed running", coverageAlpha,
			"running:" + strconv.FormatInt(now-60000, 10) + ":2:feedfacefeedfacefeedfacefeedface",
			"unresolved_invocation"},
		{"active backoff", coverageAlpha,
			"next_attempt_at:" + strconv.FormatInt(now+60000, 10) + ":4:feedfacefeedfacefeedfacefeedface",
			"unresolved_invocation"},
		{"noncanonical nonterminal", coverageAlpha,
			"running:" + strconv.FormatInt(now, 10) + ":0:feedfacefeedfacefeedfacefeedface",
			"noncanonical_nonterminal"},
		{"unknown marker", coverageAlpha, "bogus", "malformed_invocation"},
		{"invalid exhausted shape", coverageAlpha,
			"exhausted:abc:feedfacefeedfacefeedfacefeedface",
			"malformed_invocation"},
		{"malformed field identity", "alpha", "ok", "malformed_invocation_field"},
		{"empty handler identity", "alpha/", "ok", "malformed_invocation_field"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newCoverageEnv(t)
			e.seed(map[string]any{tc.field: tc.value})

			res, err := e.ack()
			e.requireRefused(t, res, err, tc.code, tc.field)
			if v := marker(t, e.client, e.stream, e.group, e.msgID, tc.field); v != tc.value {
				t.Fatalf("marker = %q, want %q preserved verbatim", v, tc.value)
			}
		})
	}
}

func TestIntegrationAckCoverageObligationsWithoutStateRefuse(t *testing.T) {
	t.Run("absent hash", func(t *testing.T) {
		e := newCoverageEnv(t)
		res, err := e.ack(ackCoveredInvocation{invocation: coverageAlpha, attempt: 3})
		e.requireRefused(t, res, err, "missing_covered_exhausted", coverageAlpha)
	})

	t.Run("hash without the covered field", func(t *testing.T) {
		e := newCoverageEnv(t)
		e.seed(map[string]any{coverageBeta: "ok"})
		res, err := e.ack(ackCoveredInvocation{invocation: coverageAlpha, attempt: 3})
		e.requireRefused(t, res, err, "missing_covered_exhausted", coverageAlpha)
	})
}

func TestIntegrationAckCoverageReservedFieldsNeedNoObligation(t *testing.T) {
	e := newCoverageEnv(t)
	e.seed(map[string]any{
		"__classification":        "1",
		"__schedule":              "sd1|nightly|mod.run|desc",
		"__trace:alpha/index.run": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		coverageBeta:              "ok",
	})

	res, err := e.ack()
	if err != nil {
		t.Fatalf("ackAndRetainTerminal: %v", err)
	}
	if !res.Settled {
		t.Fatalf("result = %+v, want settled (reserved sibling fields are not invocation identities)", res)
	}
}

func TestIntegrationAckCoverageMissingPayloadSkipClearsDanglingReference(t *testing.T) {
	e := newCoverageEnv(t)
	// A terminal-complete marker (no outstanding exhausted obligation) is
	// cleared by the missing-payload skip path; an exhausted marker would
	// fail closed and stay pending (see the skip-coverage preservation
	// coverage in ack_retain_integration_test.go).
	e.seed(map[string]any{coverageAlpha: "ok"})

	res, err := e.store.ackAndRetainTerminal(
		withAckSkipCoverage(e.ctx), e.stream, e.group, e.msgID,
		DefaultInvocationRetention, true)
	if err != nil {
		t.Fatalf("ackAndRetainTerminal(skip): %v", err)
	}
	if !res.Settled || !res.Removed {
		t.Fatalf("result = %+v, want settled+removed (the data-loss cleanup path retains its semantics)", res)
	}
	if streamPending(t, e.client, e.stream, e.group, e.msgID) {
		t.Fatal("dangling PEL reference not cleared by the skip path")
	}
}

func TestIntegrationAckCoverageMalformedCoverageArgumentsError(t *testing.T) {
	for name, covered := range map[string][]ackCoveredInvocation{
		"duplicate invocation": {
			{invocation: coverageAlpha, attempt: 3},
			{invocation: coverageAlpha, attempt: 3},
		},
		"zero attempt":   {{invocation: coverageAlpha, attempt: 0}},
		"empty field":    {{invocation: "", attempt: 1}},
		"reserved field": {{invocation: "__terminal", attempt: 1}},
		"no slash":       {{invocation: "alpha", attempt: 1}},
		"leading slash":  {{invocation: "/index.run", attempt: 1}},
		"trailing slash": {{invocation: "alpha/", attempt: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			e := newCoverageEnv(t)
			e.seed(map[string]any{coverageAlpha: "exhausted:3:feedfacefeedfacefeedfacefeedface"})

			if _, err := e.ack(covered...); err == nil {
				t.Fatal("ackAndRetainTerminal = nil error, want a malformed-coverage error reply")
			}
			if !streamPending(t, e.client, e.stream, e.group, e.msgID) {
				t.Fatal("message left the PEL despite malformed coverage")
			}
			if exists, err := e.client.HExists(e.ctx, e.key, terminalField).Result(); err != nil || exists {
				t.Fatalf("terminal marker written despite malformed coverage: exists=%v err=%v", exists, err)
			}
		})
	}
}

func TestIntegrationAckCoverageConcurrentExhaustionCannotUncoverAConfirmedSettlement(t *testing.T) {
	e := newCoverageEnv(t)
	e.seed(map[string]any{coverageBeta: "ok"})

	// A settled confirmation with complete coverage: every observed field is
	// terminal-complete and no obligation is outstanding.
	res, err := e.ack()
	if err != nil || !res.Settled {
		t.Fatalf("ackAndRetainTerminal = (%+v, %v), want settled", res, err)
	}

	// The mirror leg: a terminal exhausted marker that becomes durable (for
	// example a concurrent replica's MarkExhausted landing after the read pass)
	// with NO corresponding supplied obligation must be refused rather than
	// ACKed away. The message was already drained by the confirmed settlement
	// above, so a fresh env proves the refusal leg independently.
	fresh := newCoverageEnv(t)
	fresh.seed(map[string]any{
		coverageBeta:  "ok",
		coverageAlpha: "exhausted:2:feedfacefeedfacefeedfacefeedface",
	})
	res, err = fresh.ack()
	fresh.requireUncovered(t, res, err, map[string]int{coverageAlpha: 2})
}

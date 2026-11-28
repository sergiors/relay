package stream

import (
	"context"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"io"
	"log/slog"
	"relay/internal/observability/tracing"
	"strings"
	"testing"
	"time"
)

// invocationStateFromCtx returns the per-message InvocationState carried in
// ctx. It reports failure with t.Errorf (which, unlike t.Fatalf/t.FailNow, is
// safe to call from a handler goroutine) and returns ok=false so the handler
// can return an error instead of aborting the test goroutine. testutil.WaitFor
// still times out if no handler ever claims the message, so a missing state
// does not silently pass.
func invocationStateFromCtx(t *testing.T, ctx context.Context) (InvocationState, bool) {
	t.Helper()
	p, ok := InvocationStateFrom(ctx)
	if !ok {
		t.Errorf("no invocation state in ctx")
	}
	return p, ok
}

// waitSustained polls pred until it has held continuously for the given
// duration. It is the deterministic replacement for a fixed "grace period"
// sleep when we must assert that some state persists for a minimum window
// (e.g. a message stays pending / a protected invocation is not re-run). It
// fails the test if the state does not hold. Callers must invoke it from the
// test goroutine.
func waitSustained(t *testing.T, what string, dur time.Duration, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	holdStart := time.Time{}
	for time.Now().Before(deadline) {
		if pred() {
			if holdStart.IsZero() {
				holdStart = time.Now()
			} else if time.Since(holdStart) >= dur {
				return
			}
		} else {
			holdStart = time.Time{}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s to hold for %v", what, dur)
}

// activeToken extracts the claim token from a well-formed active marker
// ("running:<dl>:<n>:<token>" or "next_attempt_at:<dl>:<n>:<token>"). It is the
// in-memory fake's CAS key, mirroring the scripts' token comparison. It returns
// "" for a non-active marker.
func activeToken(v string) string {
	switch {
	case strings.HasPrefix(v, "running:"):
		_, claim, ok := parseActiveValue(v[len("running:"):])
		if ok {
			return claim.Token
		}
	case strings.HasPrefix(v, "next_attempt_at:"):
		_, claim, ok := parseActiveValue(v[len("next_attempt_at:"):])
		if ok {
			return claim.Token
		}
	}
	return ""
}

// withSpanRecorder installs an SDK provider backed by an in-memory exporter
// through the production Setup seam, restoring the globals on cleanup. The
// stream package's tests do not run in parallel, so the global swap is
// race-free within the package.
type spanRecorder struct {
	exp      *tracetest.InMemoryExporter
	provider *tracing.Provider
}

func withSpanRecorder(t *testing.T) *spanRecorder {
	t.Helper()
	// The production Setup honors OTEL_SDK_DISABLED; clear it so an ambient
	// value in the test environment cannot disable the injected exporter.
	t.Setenv("OTEL_SDK_DISABLED", "")
	prev := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	exp := tracetest.NewInMemoryExporter()
	provider, err := tracing.Setup(context.Background(), slog.New(slog.NewTextHandler(io.Discard, nil)), tracing.WithExporter(exp))
	if err != nil {
		t.Fatalf("tracing.Setup: %v", err)
	}
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(prev)
		otel.SetTextMapPropagator(prevProp)
	})
	return &spanRecorder{exp: exp, provider: provider}
}

func (r *spanRecorder) spans(t *testing.T) tracetest.SpanStubs {
	t.Helper()
	if err := r.provider.ForceFlush(context.Background()); err != nil {
		t.Fatalf("ForceFlush: %v", err)
	}
	return r.exp.GetSpans()
}

func spanByName(t *testing.T, rec *spanRecorder, name string) tracetest.SpanStub {
	t.Helper()
	var found []tracetest.SpanStub
	for _, s := range rec.spans(t) {
		if s.Name == name {
			found = append(found, s)
		}
	}
	if len(found) != 1 {
		t.Fatalf("found %d spans named %q, want 1", len(found), name)
	}
	return found[0]
}

// seamInvocation is the "<app>/<handler>" identity the seam tests key on.
func seamInvocation(d ScheduleDescriptor) string { return "fn/" + d.Handler }

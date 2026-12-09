//go:build !integration && !e2e

package stream

import (
	"context"
	"log/slog"
	"math"
	"testing"
	"time"
)

// TestScheduleAdmissionHorizonSaturatesInsteadOfWrapping pins the defensive
// arithmetic behind the persisted claim horizon: an extreme descriptor timeout
// plus the preparation margin saturates at the maximum duration instead of
// overflowing negative. An overflowed deadline would land in the PAST and make
// a freshly claimed occurrence immediately eligible again — a duplicate
// execution of an invocation whose container may still be preparing.
func TestScheduleAdmissionHorizonSaturatesInsteadOfWrapping(t *testing.T) {
	store := newFakeInvocationStore(nil)
	base := time.Now()
	p := NewInvocationState(
		context.Background(), store, "s", "g", "m-0", slog.New(slog.DiscardHandler),
		WithClock(func() time.Time { return base }),
	)
	const margin = 2 * time.Minute
	huge := time.Duration(math.MaxInt64) - time.Second
	seam := func(d ScheduleDescriptor) string { return "fn/" + d.Handler }

	adm, err := p.TryStartScheduled(
		ScheduleDescriptor{Schedule: "cleanup", Handler: "jobs.huge", Timeout: huge, Retries: 0},
		margin, ScheduleRejectionNone, seam,
	)
	if err != nil || !adm.Started {
		t.Fatalf("admission = (%+v, %v), want started", adm, err)
	}

	kind, deadline, _, ok := parseInvocationState(store.fields["fn/jobs.huge"])
	if !ok || kind != kindRunning {
		t.Fatalf("persisted marker = %q, want a running marker", store.fields["fn/jobs.huge"])
	}
	// Saturated: ~292 years out (the maximum duration). An overflow would have
	// wrapped the horizon far into the past instead.
	if !deadline.After(base.Add(100 * 365 * 24 * time.Hour)) {
		t.Fatalf("persisted horizon deadline = %s (base %s), want a far-future saturated deadline",
			deadline, base)
	}
}

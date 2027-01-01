//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"testing"
	"time"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/testutil"
)

// reserveTrackingState records whether the runner used the reserve-only
// boundary or the potentially claiming scheduled admission, so tests can pin
// that local rejection paths never call TryStartScheduled.
type reserveTrackingState struct {
	*fakeInvocationState
	reserveCalls          int
	tryStartScheduledCall int
	hideScheduleDescOnce  bool
}

func (s *reserveTrackingState) ScheduleDescriptor() (brokerredis.ScheduleDescriptor, bool) {
	if s.hideScheduleDescOnce {
		s.hideScheduleDescOnce = false
		return brokerredis.ScheduleDescriptor{}, false
	}
	return s.fakeInvocationState.ScheduleDescriptor()
}

func (s *reserveTrackingState) ReserveScheduleRejection(
	kind brokerredis.ScheduleRejection,
) (brokerredis.ScheduleAdmission, error) {
	s.reserveCalls++
	return s.fakeInvocationState.ReserveScheduleRejection(kind)
}

func (s *reserveTrackingState) TryStartScheduled(
	desc brokerredis.ScheduleDescriptor,
	protectionMargin time.Duration,
	rejection brokerredis.ScheduleRejection,
	invocationFor func(brokerredis.ScheduleDescriptor) string,
) (brokerredis.ScheduleAdmission, error) {
	s.tryStartScheduledCall++
	return s.fakeInvocationState.TryStartScheduled(
		desc, protectionMargin, rejection, invocationFor)
}

func newReserveTrackingState() *reserveTrackingState {
	return &reserveTrackingState{fakeInvocationState: newFakeInvocationState()}
}

func pinScheduleDescriptor(
	prog *reserveTrackingState, schedule, handler string,
) {
	desc := brokerredis.ScheduleDescriptor{
		Schedule: schedule,
		Handler:  handler,
		Timeout:  time.Minute,
		Retries:  0,
	}
	prog.scheduleDesc = &desc
}

// TestScheduleLocalRejectionUsesReserveOnlyBoundary pins F3's reserve-only
// contract for every local rejection outcome: no path calls TryStartScheduled
// (never claims), the reservation/disposition matches ReserveScheduleRejection,
// and a valid terminal rejection is preserved even while the image is missing.
func TestScheduleLocalRejectionUsesReserveOnlyBoundary(t *testing.T) {
	t.Run("pinned active descriptor stays pending without claim", func(t *testing.T) {
		exec := &imageGateExec{missing: true}
		pf := schedTmplFn(t, exec) // local template has no cleanup schedule
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		prog := newReserveTrackingState()
		pinScheduleDescriptor(prog, "cleanup", "jobs.new")
		prog.hideScheduleDescOnce = true
		prog.running["fn/jobs.new"] = time.Now().Add(time.Hour)
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		err := r.InvokeHandler(ctx, "m-0", "fn", "cleanup", "jobs.old", []byte(`{}`))
		if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
			t.Fatalf("InvokeHandler error = %v, want ErrInvocationNotEligible", err)
		}
		if errors.Is(err, brokerredis.ErrInvocationObsolete) || errors.Is(err, brokerredis.ErrScheduleInvalid) {
			t.Fatalf("stale rejection over an admitted occurrence = %v, must not be terminal", err)
		}
		if prog.reserveCalls != 1 || prog.tryStartScheduledCall != 0 {
			t.Fatalf("reserveCalls=%d tryStartScheduledCalls=%d, want 1/0 (no TryStart on reserve-only path)",
				prog.reserveCalls, prog.tryStartScheduledCall)
		}
		prog.mu.Lock()
		attempts := len(prog.attempts)
		rejection := prog.rejection
		prog.mu.Unlock()
		if attempts != 0 {
			t.Fatalf("claimed attempts = %d, want 0", attempts)
		}
		if rejection != brokerredis.ScheduleRejectionNone {
			t.Fatalf("reserved rejection = %v, want none when admission wins", rejection)
		}
		checks, calls := exec.counts()
		if checks != 0 || calls != 0 {
			t.Fatalf("checks=%d calls=%d, want 0/0 (reserve-only path neither preflights nor executes)", checks, calls)
		}
	})

	t.Run("pinned complete descriptor acknowledgements without claim", func(t *testing.T) {
		exec := &imageGateExec{missing: true}
		pf := schedTmplFn(t, exec)
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		prog := newReserveTrackingState()
		pinScheduleDescriptor(prog, "cleanup", "jobs.new")
		prog.hideScheduleDescOnce = true
		prog.done["fn/jobs.new"] = true
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		err := r.InvokeHandler(ctx, "m-0", "fn", "cleanup", "jobs.old", []byte(`{}`))
		if err != nil {
			t.Fatalf("InvokeHandler error = %v, want nil ACK for completed admission", err)
		}
		if prog.reserveCalls != 1 || prog.tryStartScheduledCall != 0 {
			t.Fatalf("reserveCalls=%d tryStartScheduledCalls=%d, want 1/0", prog.reserveCalls, prog.tryStartScheduledCall)
		}
		prog.mu.Lock()
		attempts := len(prog.attempts)
		rejection := prog.rejection
		prog.mu.Unlock()
		if attempts != 0 || rejection != brokerredis.ScheduleRejectionNone {
			t.Fatalf("attempts=%d rejection=%v, want 0/none", attempts, rejection)
		}
		if _, calls := exec.counts(); calls != 0 {
			t.Fatalf("executor calls = %d, want 0", calls)
		}
	})

	t.Run("pinned exhausted descriptor routes to DLQ without claim", func(t *testing.T) {
		exec := &imageGateExec{missing: true}
		pf := schedTmplFn(t, exec)
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		prog := newReserveTrackingState()
		pinScheduleDescriptor(prog, "cleanup", "jobs.new")
		prog.hideScheduleDescOnce = true
		prog.exhausted["fn/jobs.new"] = 2
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		err := r.InvokeHandler(ctx, "m-0", "fn", "cleanup", "jobs.old", []byte(`{}`))
		if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
			t.Fatalf("InvokeHandler error = %v, want ErrInvocationExhausted", err)
		}
		var he *brokerredis.HandlerExhaustedError
		if !errors.As(err, &he) || len(he.Invocations) != 1 {
			t.Fatalf("error = %v, want one typed exhausted invocation", err)
		}
		if got := he.Invocations[0]; got.App != "fn" || got.Handler != "jobs.new" || got.Attempts != 2 {
			t.Fatalf("exhausted invocation = %+v, want fn/jobs.new attempt 2", got)
		}
		if prog.reserveCalls != 1 || prog.tryStartScheduledCall != 0 {
			t.Fatalf("reserveCalls=%d tryStartScheduledCalls=%d, want 1/0", prog.reserveCalls, prog.tryStartScheduledCall)
		}
		prog.mu.Lock()
		attempts := len(prog.attempts)
		rejection := prog.rejection
		prog.mu.Unlock()
		if attempts != 0 || rejection != brokerredis.ScheduleRejectionNone {
			t.Fatalf("attempts=%d rejection=%v, want 0/none", attempts, rejection)
		}
		if _, calls := exec.counts(); calls != 0 {
			t.Fatalf("executor calls = %d, want 0", calls)
		}
	})

	t.Run("first reservation preserves obsolete rejection while image missing", func(t *testing.T) {
		exec := &imageGateExec{missing: true}
		pf := schedTmplFn(t, exec)
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		prog := newReserveTrackingState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		err := r.InvokeHandler(ctx, "m-0", "fn", "cleanup", "jobs.old", []byte(`{}`))
		if !errors.Is(err, brokerredis.ErrInvocationObsolete) {
			t.Fatalf("InvokeHandler error = %v, want ErrInvocationObsolete", err)
		}
		if prog.rejection != brokerredis.ScheduleRejectionObsolete {
			t.Fatalf("reserved rejection = %v, want obsolete", prog.rejection)
		}
		if prog.reserveCalls != 1 || prog.tryStartScheduledCall != 0 {
			t.Fatalf("reserveCalls=%d tryStartScheduledCalls=%d, want 1/0", prog.reserveCalls, prog.tryStartScheduledCall)
		}
		prog.mu.Lock()
		attempts := len(prog.attempts)
		prog.mu.Unlock()
		if attempts != 0 {
			t.Fatalf("attempts = %d, want 0", attempts)
		}
		checks, calls := exec.counts()
		if checks != 0 || calls != 0 {
			t.Fatalf("checks=%d calls=%d, want 0/0 (terminal rejection preserved without preflight)", checks, calls)
		}
	})

	t.Run("first reservation preserves invalid rejection while image missing", func(t *testing.T) {
		exec := &imageGateExec{missing: true}
		pf := occApp(t, "fn", "cleanup", "jobs.run", "0 3 * * *", time.UTC, exec)
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		prog := newReserveTrackingState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		at := time.Date(2026, 7, 1, 3, 30, 0, 0, time.UTC)
		err := r.InvokeOccurrence(ctx, "m-0", occOcc("fn", "cleanup", "jobs.run", at), []byte(`{}`))
		if !errors.Is(err, brokerredis.ErrScheduleInvalid) {
			t.Fatalf("InvokeOccurrence error = %v, want ErrScheduleInvalid", err)
		}
		if prog.rejection != brokerredis.ScheduleRejectionInvalid {
			t.Fatalf("reserved rejection = %v, want invalid", prog.rejection)
		}
		if prog.reserveCalls != 1 || prog.tryStartScheduledCall != 0 {
			t.Fatalf("reserveCalls=%d tryStartScheduledCalls=%d, want 1/0", prog.reserveCalls, prog.tryStartScheduledCall)
		}
		prog.mu.Lock()
		attempts := len(prog.attempts)
		prog.mu.Unlock()
		if attempts != 0 {
			t.Fatalf("attempts = %d, want 0", attempts)
		}
		checks, calls := exec.counts()
		if checks != 0 || calls != 0 {
			t.Fatalf("checks=%d calls=%d, want 0/0", checks, calls)
		}
	})

	t.Run("reservation error stays pending without claim", func(t *testing.T) {
		exec := &imageGateExec{missing: true}
		pf := schedTmplFn(t, exec)
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		prog := newReserveTrackingState()
		prog.startErr = errors.New("redis down")
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		err := r.InvokeHandler(ctx, "m-0", "fn", "cleanup", "jobs.old", []byte(`{}`))
		if !errors.Is(err, brokerredis.ErrInvocationNotEligible) || !errors.Is(err, brokerredis.ErrInvocationClaimUnconfirmed) {
			t.Fatalf("InvokeHandler error = %v, want pending + unconfirmed", err)
		}
		if prog.reserveCalls != 1 || prog.tryStartScheduledCall != 0 {
			t.Fatalf("reserveCalls=%d tryStartScheduledCalls=%d, want 1/0", prog.reserveCalls, prog.tryStartScheduledCall)
		}
		prog.mu.Lock()
		attempts := len(prog.attempts)
		rejection := prog.rejection
		prog.mu.Unlock()
		if attempts != 0 || rejection != brokerredis.ScheduleRejectionNone {
			t.Fatalf("attempts=%d rejection=%v, want 0/none", attempts, rejection)
		}
		if _, calls := exec.counts(); calls != 0 {
			t.Fatalf("executor calls = %d, want 0", calls)
		}
	})
}

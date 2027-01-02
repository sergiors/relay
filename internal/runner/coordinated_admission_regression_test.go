//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"relay/internal/app"
	invstate "relay/internal/invocation"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

type blockedWarmAdmissionExecutor struct {
	entered chan struct{}
	attempt chan struct{}
	release chan struct{}
	once    sync.Once
	ready   atomic.Bool
}

type unavailableWarmTryExecutor struct {
	entered  chan struct{}
	notify   chan struct{}
	attempts atomic.Int32
}

func (e *unavailableWarmTryExecutor) AcquireWarmPermit(
	context.Context,
) (*runtime.WarmPermit, error) {
	return nil, nil
}

func (e *unavailableWarmTryExecutor) TryAcquireWarmPermitFor(
	context.Context, runtime.WarmRequest,
) (*runtime.WarmPermit, <-chan struct{}, error) {
	if e.attempts.Add(1) == 1 {
		close(e.entered)
	}
	return nil, e.notify, nil
}

func (e *unavailableWarmTryExecutor) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	return nil
}

func (e *blockedWarmAdmissionExecutor) AcquireWarmPermit(
	ctx context.Context,
) (*runtime.WarmPermit, error) {
	return e.AcquireWarmPermitFor(ctx, runtime.WarmRequest{})
}

func (e *blockedWarmAdmissionExecutor) AcquireWarmPermitFor(
	ctx context.Context, _ runtime.WarmRequest,
) (*runtime.WarmPermit, error) {
	e.once.Do(func() { close(e.entered) })
	select {
	case <-e.release:
		e.ready.Store(true)
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (e *blockedWarmAdmissionExecutor) TryAcquireWarmPermitFor(
	context.Context, runtime.WarmRequest,
) (*runtime.WarmPermit, <-chan struct{}, error) {
	e.once.Do(func() { close(e.entered) })
	select {
	case e.attempt <- struct{}{}:
	default:
	}
	if e.ready.Load() {
		return nil, nil, nil
	}
	select {
	case <-e.release:
		e.ready.Store(true)
		return nil, nil, nil
	default:
	}
	return nil, e.release, nil
}

func (e *blockedWarmAdmissionExecutor) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	return nil
}

func TestScheduleWarmWaitDoesNotHoldInvocationSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec := &blockedWarmAdmissionExecutor{
			entered: make(chan struct{}),
			attempt: make(chan struct{}, 1),
			release: make(chan struct{}),
		}
		pf := schedFn(t, "fn", exec, time.Second)
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		r.SetMaxConcurrentInvocations(1)

		done := make(chan error, 1)
		go func() {
			done <- r.InvokeHandler(
				t.Context(), "", "fn", "", "index.run", []byte(`{}`),
			)
		}()
		<-exec.entered
		synctest.Wait()

		if got := len(r.globalSem.Load().slots); got != 0 {
			t.Errorf("global invocation slots held during warm wait = %d, want 0", got)
		}

		close(exec.release)
		if err := <-done; err != nil {
			t.Fatalf("InvokeHandler = %v, want nil", err)
		}
	})
}

func TestCoordinatedAdmissionCancellationDoesNotSpinOrHoldSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec := &unavailableWarmTryExecutor{
			entered: make(chan struct{}),
			notify:  make(chan struct{}),
		}
		pf := schedFn(t, "fn", exec, time.Second)
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		r.SetMaxConcurrentInvocations(1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		done := make(chan bool, 1)
		go func() {
			_, releaseSlots, demand, admitted, _ := r.reserveExecutionResources(ctx, pf)
			if releaseSlots != nil {
				releaseSlots()
			}
			if demand != nil {
				demand.Release()
			}
			done <- admitted
		}()
		<-exec.entered
		synctest.Wait()
		if got := len(r.globalSem.Load().slots); got != 0 {
			t.Errorf("global slots retained while warm admission waits = %d, want 0", got)
		}
		cancel()
		if admitted := <-done; admitted {
			t.Fatal("canceled warm admission succeeded")
		}
		if got := exec.attempts.Load(); got != 1 {
			t.Errorf("warm admission attempts = %d, want 1 without a capacity signal", got)
		}
		if got := r.inFlight.Load(); got != 0 {
			t.Errorf("in-flight invocations after cancellation = %d, want 0", got)
		}
	})
}

func TestEventSlotWaitDoesNotAttemptWarmAdmission(t *testing.T) {
	exec := &unavailableWarmTryExecutor{
		entered: make(chan struct{}),
		notify:  make(chan struct{}),
	}
	pf := buildFn(fnSpec{
		name: "fn", rules: []app.EventRule{alwaysMatchRule(time.Second)},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.slotWait = time.Millisecond
	r.globalSem.Load().slots <- struct{}{}
	defer r.globalSem.Load().release()

	if err := r.Handle(
		context.Background(), "m", map[string]any{"status": "ok"},
	); !errors.Is(err, invstate.ErrInvocationNotEligible) {
		t.Fatalf("Handle with saturated global slot = %v, want not eligible", err)
	}
	if got := exec.attempts.Load(); got != 0 {
		t.Errorf("warm admission attempts while invocation slot unavailable = %d, want 0", got)
	}
}

func TestCompetingEventAndScheduleRetryAfterWarmCapacityChange(t *testing.T) {
	exec := &blockedWarmAdmissionExecutor{
		entered: make(chan struct{}),
		attempt: make(chan struct{}, 4),
		release: make(chan struct{}),
	}
	pf := buildFn(fnSpec{
		name: "fn", rules: []app.EventRule{alwaysMatchRule(time.Second)},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.warmWait = time.Second

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	results := make(chan error, 2)
	go func() {
		results <- r.Handle(ctx, "event", map[string]any{"status": "ok"})
	}()
	go func() {
		results <- r.InvokeHandler(
			ctx, "", "fn", "", "index.run", []byte(`{}`))
	}()

	for range 2 {
		select {
		case <-exec.attempt:
		case <-ctx.Done():
			t.Fatal("event and schedule did not reach warm admission")
		}
	}
	close(exec.release)
	for range 2 {
		select {
		case err := <-results:
			if err != nil {
				t.Errorf("competing invocation = %v, want progress", err)
			}
		case <-ctx.Done():
			t.Fatal("event and schedule did not progress after capacity release")
		}
	}
}

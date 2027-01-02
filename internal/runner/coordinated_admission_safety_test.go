//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	brokerredis "relay/internal/broker/redis"
	invstate "relay/internal/invocation"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// Use the production occurrence entry point and the try-capable executor path.
// An open token means unavailable. A nil token means unconditional admission.
type admissionSafetyExecutor struct {
	captureExecutor
	probe      func(string) <-chan struct{}
	resolve    func(context.Context, string) error
	executions int
}

func (e *admissionSafetyExecutor) Execute(
	ctx context.Context,
	prepared *runtime.Prepared,
	handler string,
	payload []byte,
	extraEnv []string,
) error {
	e.executions++
	return e.captureExecutor.Execute(ctx, prepared, handler, payload, extraEnv)
}

func (e *admissionSafetyExecutor) ResolveExecutionImage(
	ctx context.Context,
	prepared *runtime.Prepared,
) (runtime.ExecutionImageResolution, error) {
	if e.resolve == nil {
		return runtime.ExecutionImageResolution{}, nil
	}
	return runtime.ExecutionImageResolution{}, e.resolve(ctx, prepared.Image)
}

func (*admissionSafetyExecutor) AcquireWarmPermit(
	context.Context,
) (*runtime.WarmPermit, error) {
	panic("unexpected blocking warm admission")
}

func (e *admissionSafetyExecutor) TryAcquireWarmPermitFor(
	_ context.Context, req runtime.WarmRequest,
) (*runtime.WarmPermit, <-chan struct{}, error) {
	return nil, e.probe(req.Image), nil
}

func admissionSafetyApp(
	t *testing.T, e *admissionSafetyExecutor, image, handler string,
) *PreparedApp {
	t.Helper()
	pf := occApp(t, "fn", "cleanup", handler, "0 3 * * *", time.UTC, e)
	pf.prepared.Image = image
	return pf
}

func checkAdmissionSlotsFree(t *testing.T, r *Runner) {
	t.Helper()
	global, local := r.concurrencySems("fn", 1)
	g, l, n := len(global.slots), len(local.slots), r.inFlight.Load()
	if g != 0 || l != 0 || n != 0 {
		t.Errorf("held global=%d app=%d inFlight=%d, want all zero", g, l, n)
	}
}

func checkNoScheduleAttempt(t *testing.T, state *fakeInvocationState) {
	t.Helper()
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.scheduleDesc != nil || len(state.attempts) != 0 {
		t.Errorf("unexpected admission, descriptor=%+v attempts=%v",
			state.scheduleDesc, state.attempts)
	}
}

func invokeAdmissionOccurrence(ctx context.Context, r *Runner) error {
	firing := time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC)
	occ := occOcc("fn", "cleanup", "jobs.envelope", firing)
	return r.InvokeOccurrence(ctx, "m-review", occ, []byte(`{}`))
}

func TestAdmissionSafetyProbePanicReleasesSlots(t *testing.T) {
	fault := errors.New("injected warm probe panic")
	exec := &admissionSafetyExecutor{
		probe: func(string) <-chan struct{} { panic(fault) },
	}
	pf := admissionSafetyApp(t, exec, "img-1", "jobs.first")
	r := New([]*PreparedApp{pf}, testutil.DiscardLogger())
	r.SetMaxConcurrentInvocations(1)
	state := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(t.Context(), state)

	func() {
		defer func() {
			if got := recover(); got != fault {
				t.Errorf("recovered %v, want the original probe panic", got)
			}
		}()
		_ = invokeAdmissionOccurrence(ctx, r)
	}()

	checkAdmissionSlotsFree(t, r)
	checkNoScheduleAttempt(t, state)
	if t.Failed() {
		return
	}
	exec.probe = func(string) <-chan struct{} { return nil }
	retryCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := invokeAdmissionOccurrence(retryCtx, r); err != nil {
		t.Fatalf("same occurrence after panic returned %v", err)
	}
	checkAdmissionSlotsFree(t, r)
}

func TestAdmissionSafetyZeroSlotWaitIsImmediate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		probes := 0
		exec := &admissionSafetyExecutor{
			probe: func(string) <-chan struct{} {
				probes++
				return nil
			},
		}
		pf := admissionSafetyApp(t, exec, "img-1", "jobs.first")
		r := New([]*PreparedApp{pf}, testutil.DiscardLogger())
		r.SetMaxConcurrentInvocations(1)
		r.slotWait = 0
		state := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(t.Context(), state)
		holdGlobalSlot(r)
		start := time.Now()
		err := invokeAdmissionOccurrence(ctx, r)
		elapsed := time.Since(start)
		releaseGlobalSlot(r)

		if !errors.Is(err, invstate.ErrInvocationNotEligible) {
			t.Errorf("saturated occurrence returned %v, want pending", err)
		}
		if elapsed != 0 || probes != 0 {
			t.Errorf("elapsed=%s probes=%d, want immediate refusal and zero probes",
				elapsed, probes)
		}
		checkNoScheduleAttempt(t, state)
		checkAdmissionSlotsFree(t, r)
		if err := invokeAdmissionOccurrence(ctx, r); err != nil || probes != 1 {
			t.Errorf("free slot with zero wait returned %v, probes=%d", err, probes)
		}
		checkAdmissionSlotsFree(t, r)
	})
}

func TestAdmissionSafetyReloadDuringWarmWait(t *testing.T) {
	for _, tc := range []struct {
		name    string
		expires bool
	}{
		{"latest-handler", false},
		{"repeated-refresh-keeps-original-deadline", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				first := make(chan struct{})
				second := make(chan struct{})
				never := make(chan struct{})
				exec := &admissionSafetyExecutor{
					probe: func(image string) <-chan struct{} {
						var token <-chan struct{}
						switch image {
						case "img-1":
							token = first
						case "img-2":
							if !tc.expires {
								return nil
							}
							token = second
						case "img-3":
							token = never
						default:
							panic("unexpected image " + image)
						}
						select {
						case <-token:
							return nil
						default:
							return token
						}
					},
				}
				pf := admissionSafetyApp(t, exec, "img-1", "jobs.first")
				next := admissionSafetyApp(t, exec, "img-2", "jobs.second")
				r := New([]*PreparedApp{pf}, testutil.DiscardLogger())
				r.SetMaxConcurrentInvocations(1)
				r.slotWait, r.warmWait = 5*time.Second, 5*time.Second
				state := newFakeInvocationState()
				ctx := brokerredis.WithInvocationState(t.Context(), state)
				start := time.Now()
				done := make(chan error, 1)
				go func() { done <- invokeAdmissionOccurrence(ctx, r) }()
				synctest.Wait()
				checkAdmissionSlotsFree(t, r)

				// Each virtual time advance is shorter than the original window.
				<-time.After(2 * time.Second)
				r.Registry().Replace("fn", next)
				close(first)
				synctest.Wait()
				if tc.expires {
					checkAdmissionSlotsFree(t, r)
					<-time.After(2 * time.Second)
					last := admissionSafetyApp(t, exec, "img-3", "jobs.third")
					r.Registry().Replace("fn", last)
					close(second)
				}
				err := <-done
				elapsed := time.Since(start)
				checkAdmissionSlotsFree(t, r)
				desc, pinned := state.ScheduleDescriptor()
				handler, _ := exec.got()
				if tc.expires {
					checkNoScheduleAttempt(t, state)
					if !errors.Is(err, invstate.ErrInvocationNotEligible) || pinned || handler != "" {
						t.Errorf("want pending, got %v pinned=%t handler=%q",
							err, pinned, handler)
					}
					if elapsed != 5*time.Second {
						t.Errorf("admission took %s, want the original 5s deadline",
							elapsed)
					}
					return
				}
				if err != nil || !pinned || desc.Handler != "jobs.second" ||
					handler != "jobs.second" || exec.executions != 1 {
					t.Errorf("want jobs.second once, got %v pinned=%t desc=%+v handler=%q executions=%d",
						err, pinned, desc, handler, exec.executions)
				}
				state.mu.Lock()
				firstAttempts := state.attempts["fn/jobs.first"]
				secondAttempts := state.attempts["fn/jobs.second"]
				state.mu.Unlock()
				if firstAttempts != 0 || secondAttempts != 1 {
					t.Errorf("attempts first=%d second=%d, want 0 and 1",
						firstAttempts, secondAttempts)
				}
			})
		})
	}
}

func TestAdmissionSafetyRefreshPreflightKeepsOriginalDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := make(chan struct{})
		second := make(chan struct{})
		never := make(chan struct{})
		exec := &admissionSafetyExecutor{
			probe: func(image string) <-chan struct{} {
				var notify <-chan struct{}
				switch image {
				case "img-1":
					notify = first
				case "img-2":
					notify = second
				case "img-3":
					notify = never
				default:
					panic("unexpected image " + image)
				}
				select {
				case <-notify:
					return nil
				default:
					return notify
				}
			},
			resolve: func(ctx context.Context, image string) error {
				if image != "img-2" {
					return nil
				}
				<-ctx.Done()
				return ctx.Err()
			},
		}
		pf := admissionSafetyApp(t, exec, "img-1", "jobs.first")
		r := New([]*PreparedApp{pf}, testutil.DiscardLogger())
		r.SetMaxConcurrentInvocations(1)
		r.slotWait, r.warmWait = 5*time.Second, 5*time.Second
		state := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(t.Context(), state)
		start := time.Now()
		done := make(chan error, 1)
		go func() { done <- invokeAdmissionOccurrence(ctx, r) }()
		synctest.Wait()
		checkAdmissionSlotsFree(t, r)

		<-time.After(2 * time.Second)
		next := admissionSafetyApp(t, exec, "img-2", "jobs.second")
		r.Registry().Replace("fn", next)
		close(first)
		synctest.Wait()
		checkAdmissionSlotsFree(t, r)

		<-time.After(2 * time.Second)
		last := admissionSafetyApp(t, exec, "img-3", "jobs.third")
		r.Registry().Replace("fn", last)
		close(second)
		err := <-done

		if !errors.Is(err, invstate.ErrInvocationNotEligible) {
			t.Errorf("refresh preflight returned %v, want pending", err)
		}
		if elapsed := time.Since(start); elapsed != 5*time.Second {
			t.Errorf("refresh preflight took %s, want the original 5s deadline",
				elapsed)
		}
		checkNoScheduleAttempt(t, state)
		checkAdmissionSlotsFree(t, r)
		if handler, _ := exec.got(); handler != "" || exec.executions != 0 {
			t.Errorf("preflight executed handler %q %d times",
				handler, exec.executions)
		}
	})
}

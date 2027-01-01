//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// TestSchedulePersistedRejectionWinsOverMissingImagePreflight pins that a
// persisted terminal schedule rejection remains authoritative when an
// occurrence with a now-valid template is redelivered while the app image is
// unavailable: the image gate must not leave it pending, and the runner must
// disposition the stored rejection without claiming or writing new state.
func TestSchedulePersistedRejectionWinsOverMissingImagePreflight(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rejection brokerredis.ScheduleRejection
		wantErr   error
	}{
		{
			name:      "obsolete",
			rejection: brokerredis.ScheduleRejectionObsolete,
			wantErr:   brokerredis.ErrInvocationObsolete,
		},
		{
			name:      "invalid",
			rejection: brokerredis.ScheduleRejectionInvalid,
			wantErr:   brokerredis.ErrScheduleInvalid,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &imageGateExec{missing: true}
			pf := schedTmplFn(t, exec, sched("cleanup", "jobs.run", time.Minute, 0))
			r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
			rec := &noticeRecorder{}
			r.SetImageNotFoundNotifier(rec.record)
			prog := newFakeInvocationState()
			prog.rejection = tc.rejection
			ctx := brokerredis.WithInvocationState(context.Background(), prog)

			at := time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC)
			err := r.InvokeOccurrence(ctx, "m-0",
				occOcc("fn", "cleanup", "jobs.run", at), []byte(`{}`))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("InvokeOccurrence error = %v, want %v from persisted rejection", err, tc.wantErr)
			}
			if errors.Is(err, brokerredis.ErrInvocationNotEligible) {
				t.Fatalf("InvokeOccurrence error = %v, want terminal persisted rejection, not pending", err)
			}
			if prog.rejection != tc.rejection {
				t.Fatalf("stored rejection = %v, want %v (unchanged, no fabricated reservation)",
					prog.rejection, tc.rejection)
			}
			if _, ok := prog.ScheduleDescriptor(); ok {
				t.Fatal("persisted rejection must not pin a descriptor")
			}
			prog.mu.Lock()
			attempts := len(prog.attempts)
			prog.mu.Unlock()
			if attempts != 0 {
				t.Fatalf("attempts = %d, want 0 (no claim)", attempts)
			}
			checks, calls := exec.counts()
			if checks != 1 || calls != 0 {
				t.Fatalf("checks=%d calls=%d, want 1/0", checks, calls)
			}
			if got := rec.all(); len(got) != 0 {
				t.Fatalf("notices = %v, want none for a terminal persisted rejection", got)
			}
		})
	}
}

// TestSchedulePersistedRejectionPreflightReadFailuresStayPending pins that a
// missing, unknown, or unreadable persisted rejection leaves the schedule
// occurrence pending on the image-unavailable path without claiming or writing.
func TestSchedulePersistedRejectionPreflightReadFailuresStayPending(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*fakeInvocationState)
	}{
		{
			name:  "no persisted rejection",
			setup: func(*fakeInvocationState) {},
		},
		{
			name: "read error",
			setup: func(p *fakeInvocationState) {
				p.rejectionReadErr = errors.New("redis down")
			},
		},
		{
			name: "unknown stored kind",
			setup: func(p *fakeInvocationState) {
				p.rejection = brokerredis.ScheduleRejection(99)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &imageGateExec{missing: true}
			pf := schedTmplFn(t, exec, sched("cleanup", "jobs.run", time.Minute, 0))
			r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
			prog := newFakeInvocationState()
			tc.setup(prog)
			ctx := brokerredis.WithInvocationState(context.Background(), prog)

			at := time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC)
			err := r.InvokeOccurrence(ctx, "m-0",
				occOcc("fn", "cleanup", "jobs.run", at), []byte(`{}`))
			if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
				t.Fatalf("InvokeOccurrence error = %v, want ErrInvocationNotEligible", err)
			}
			if errors.Is(err, brokerredis.ErrScheduleInvalid) ||
				errors.Is(err, brokerredis.ErrInvocationObsolete) {
				t.Fatalf("InvokeOccurrence error = %v, must not terminalize unresolved state", err)
			}
			if prog.rejectionReads != 1 {
				t.Fatalf("rejection reads = %d, want 1", prog.rejectionReads)
			}
			if _, ok := prog.ScheduleDescriptor(); ok {
				t.Fatal("pending path must not pin a descriptor")
			}
			prog.mu.Lock()
			attempts := len(prog.attempts)
			prog.mu.Unlock()
			if attempts != 0 {
				t.Fatalf("attempts = %d, want 0 (no claim)", attempts)
			}
		})
	}
}

// TestScheduleFirstRejectionAndImageAvailableAvoidReadOnlyQuery pins that the
// new read-only rejection query runs only on the missing-image/timeout path:
// ordinary image availability neither queries it nor changes first-time
// rejection reservation or valid execution.
func TestScheduleFirstRejectionAndImageAvailableAvoidReadOnlyQuery(t *testing.T) {
	t.Run("first-time invalid reserves with image available", func(t *testing.T) {
		exec := &imageGateExec{}
		pf := occApp(t, "fn", "cleanup", "jobs.run", "0 3 * * *", time.UTC, exec)
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		prog := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		at := time.Date(2026, 7, 1, 3, 30, 0, 0, time.UTC)
		err := r.InvokeOccurrence(ctx, "m-0",
			occOcc("fn", "cleanup", "jobs.run", at), []byte(`{}`))
		if !errors.Is(err, brokerredis.ErrScheduleInvalid) {
			t.Fatalf("InvokeOccurrence error = %v, want ErrScheduleInvalid", err)
		}
		if prog.rejection != brokerredis.ScheduleRejectionInvalid {
			t.Fatalf("reserved rejection = %v, want invalid", prog.rejection)
		}
		if prog.rejectionReads != 0 {
			t.Fatalf("rejection reads = %d, want 0 on the ordinary path", prog.rejectionReads)
		}
	})

	t.Run("available image executes valid occurrence without query", func(t *testing.T) {
		exec := &imageGateExec{}
		pf := schedTmplFn(t, exec, sched("cleanup", "jobs.run", time.Minute, 0))
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		prog := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		at := time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC)
		if err := r.InvokeOccurrence(ctx, "m-0",
			occOcc("fn", "cleanup", "jobs.run", at), []byte(`{}`)); err != nil {
			t.Fatalf("InvokeOccurrence error = %v", err)
		}
		if prog.rejectionReads != 0 {
			t.Fatalf("rejection reads = %d, want 0 when the image is available", prog.rejectionReads)
		}
		checks, calls := exec.counts()
		if checks != 1 || calls != 1 {
			t.Fatalf("checks=%d calls=%d, want 1/1", checks, calls)
		}
	})
}

// TestSchedulePersistedRejectionWinsOverTimeoutPreflight pins the timeout half
// of the image-preflight path: an authoritative persisted rejection is still
// dispositioned terminally when image inspection times out.
func TestSchedulePersistedRejectionWinsOverTimeoutPreflight(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rejection brokerredis.ScheduleRejection
		wantErr   error
	}{
		{
			name:      "obsolete",
			rejection: brokerredis.ScheduleRejectionObsolete,
			wantErr:   brokerredis.ErrInvocationObsolete,
		},
		{
			name:      "invalid",
			rejection: brokerredis.ScheduleRejectionInvalid,
			wantErr:   brokerredis.ErrScheduleInvalid,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				exec := &boundedPreflightExec{block: true}
				pf := NewPrepared(
					app.App{
						Name: "fn",
						Template: &app.Template{
							Runtime:   "nodejs24.x",
							Schedules: []app.Schedule{sched("cleanup", "jobs.run", time.Minute, 0)},
						},
					},
					&runtime.Prepared{Name: "fn", Image: "x"},
					exec,
				)
				r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
				prog := newFakeInvocationState()
				prog.rejection = tc.rejection
				ctx := brokerredis.WithInvocationState(t.Context(), prog)

				at := time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC)
				err := r.InvokeOccurrence(ctx, "m-0",
					occOcc("fn", "cleanup", "jobs.run", at), []byte(`{}`))
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("InvokeOccurrence error = %v, want %v from persisted rejection", err, tc.wantErr)
				}
				if errors.Is(err, brokerredis.ErrInvocationNotEligible) {
					t.Fatalf("InvokeOccurrence error = %v, want terminal persisted rejection, not pending", err)
				}
				if prog.rejection != tc.rejection {
					t.Fatalf("stored rejection = %v, want %v (unchanged, no fabricated reservation)",
						prog.rejection, tc.rejection)
				}
				if _, ok := prog.ScheduleDescriptor(); ok {
					t.Fatal("persisted rejection must not pin a descriptor")
				}
				prog.mu.Lock()
				attempts := len(prog.attempts)
				prog.mu.Unlock()
				if attempts != 0 {
					t.Fatalf("attempts = %d, want 0 (no claim)", attempts)
				}
				checks, calls := exec.counts()
				if checks != 1 || calls != 0 {
					t.Fatalf("checks=%d calls=%d, want 1/0", checks, calls)
				}
			})
		})
	}
}

// TestScheduleRejectionTimeoutReadFailuresStayPending pins the timeout half
// of the read-failure contract: when image inspection times out and the
// persisted rejection cannot be resolved (absent, unreadable, or an unknown
// stored kind), the occurrence stays pending with no admission and no
// fabricated terminal disposition.
func TestScheduleRejectionTimeoutReadFailuresStayPending(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*fakeInvocationState)
	}{
		{
			name:  "no persisted rejection",
			setup: func(*fakeInvocationState) {},
		},
		{
			name: "read error",
			setup: func(p *fakeInvocationState) {
				p.rejection = brokerredis.ScheduleRejectionInvalid
				p.rejectionReadErr = errors.New("redis down")
			},
		},
		{
			name: "unknown stored kind",
			setup: func(p *fakeInvocationState) {
				p.rejection = brokerredis.ScheduleRejection(99)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				exec := &boundedPreflightExec{block: true}
				pf := NewPrepared(
					app.App{
						Name: "fn",
						Template: &app.Template{
							Runtime:   "nodejs24.x",
							Schedules: []app.Schedule{sched("cleanup", "jobs.run", time.Minute, 0)},
						},
					},
					&runtime.Prepared{Name: "fn", Image: "x"},
					exec,
				)
				r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
				prog := newFakeInvocationState()
				tc.setup(prog)
				stored := prog.rejection
				ctx := brokerredis.WithInvocationState(t.Context(), prog)

				at := time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC)
				err := r.InvokeOccurrence(ctx, "m-0",
					occOcc("fn", "cleanup", "jobs.run", at), []byte(`{}`))
				if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
					t.Fatalf("InvokeOccurrence error = %v, want ErrInvocationNotEligible", err)
				}
				if errors.Is(err, brokerredis.ErrScheduleInvalid) ||
					errors.Is(err, brokerredis.ErrInvocationObsolete) {
					t.Fatalf("InvokeOccurrence error = %v, must not terminalize unresolved state", err)
				}
				if prog.rejectionReads != 1 {
					t.Fatalf("rejection reads = %d, want 1", prog.rejectionReads)
				}
				if prog.rejection != stored {
					t.Fatalf("stored rejection = %v, want %v (unchanged, no fabricated reservation)",
						prog.rejection, stored)
				}
				if _, ok := prog.ScheduleDescriptor(); ok {
					t.Fatal("pending path must not pin a descriptor")
				}
				prog.mu.Lock()
				attempts := len(prog.attempts)
				prog.mu.Unlock()
				if attempts != 0 {
					t.Fatalf("attempts = %d, want 0 (no claim)", attempts)
				}
				checks, calls := exec.counts()
				if checks != 1 || calls != 0 {
					t.Fatalf("checks=%d calls=%d, want 1/0", checks, calls)
				}
			})
		})
	}
}

// TestScheduleRejectionReadErrorMissingImageStillNotifies pins that a failed
// persisted-rejection read on the missing-image path falls through to the
// normal pending disposition: the image-loss hint still fires, nothing is
// claimed or reserved, and the stored kind is left for a later delivery.
func TestScheduleRejectionReadErrorMissingImageStillNotifies(t *testing.T) {
	exec := &imageGateExec{missing: true}
	pf := schedTmplFn(t, exec, sched("cleanup", "jobs.run", time.Minute, 0))
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	prog.rejection = brokerredis.ScheduleRejectionInvalid
	prog.rejectionReadErr = errors.New("redis down")
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	at := time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC)
	err := r.InvokeOccurrence(ctx, "m-0",
		occOcc("fn", "cleanup", "jobs.run", at), []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("InvokeOccurrence error = %v, want ErrInvocationNotEligible", err)
	}
	if errors.Is(err, brokerredis.ErrScheduleInvalid) {
		t.Fatalf("InvokeOccurrence error = %v, must not guess the unreadable kind", err)
	}
	if prog.rejectionReads != 1 {
		t.Fatalf("rejection reads = %d, want 1", prog.rejectionReads)
	}
	if prog.rejection != brokerredis.ScheduleRejectionInvalid {
		t.Fatalf("stored rejection = %v, want invalid (unchanged)", prog.rejection)
	}
	if _, ok := prog.ScheduleDescriptor(); ok {
		t.Fatal("pending path must not pin a descriptor")
	}
	prog.mu.Lock()
	attempts := len(prog.attempts)
	prog.mu.Unlock()
	if attempts != 0 {
		t.Fatalf("attempts = %d, want 0 (no claim)", attempts)
	}
	checks, calls := exec.counts()
	if checks != 1 || calls != 0 {
		t.Fatalf("checks=%d calls=%d, want 1/0", checks, calls)
	}
	if got := rec.all(); len(got) != 1 {
		t.Fatalf("notices = %v, want one image-not-found hint on the pending path", got)
	}
}

// TestSchedulePersistedRejectionAvailableImageSkipsReadOnlyQuery pins that
// with an available image the read-only rejection query never runs: the
// atomic admission boundary still enforces a persisted rejection (no claim,
// no execution), and even a store whose read would fail executes a valid
// occurrence normally because the query is not on that path.
func TestSchedulePersistedRejectionAvailableImageSkipsReadOnlyQuery(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rejection brokerredis.ScheduleRejection
		wantErr   error
	}{
		{
			name:      "obsolete",
			rejection: brokerredis.ScheduleRejectionObsolete,
			wantErr:   brokerredis.ErrInvocationObsolete,
		},
		{
			name:      "invalid",
			rejection: brokerredis.ScheduleRejectionInvalid,
			wantErr:   brokerredis.ErrScheduleInvalid,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &imageGateExec{}
			pf := schedTmplFn(t, exec, sched("cleanup", "jobs.run", time.Minute, 0))
			r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
			prog := newFakeInvocationState()
			prog.rejection = tc.rejection
			ctx := brokerredis.WithInvocationState(context.Background(), prog)

			at := time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC)
			err := r.InvokeOccurrence(ctx, "m-0",
				occOcc("fn", "cleanup", "jobs.run", at), []byte(`{}`))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("InvokeOccurrence error = %v, want %v from persisted rejection", err, tc.wantErr)
			}
			if prog.rejectionReads != 0 {
				t.Fatalf("rejection reads = %d, want 0 when the image is available", prog.rejectionReads)
			}
			if prog.rejection != tc.rejection {
				t.Fatalf("stored rejection = %v, want %v (unchanged)", prog.rejection, tc.rejection)
			}
			if _, ok := prog.ScheduleDescriptor(); ok {
				t.Fatal("persisted rejection must not pin a descriptor")
			}
			prog.mu.Lock()
			attempts := len(prog.attempts)
			prog.mu.Unlock()
			if attempts != 0 {
				t.Fatalf("attempts = %d, want 0 (no claim)", attempts)
			}
			checks, calls := exec.counts()
			if checks != 1 || calls != 0 {
				t.Fatalf("checks=%d calls=%d, want 1/0", checks, calls)
			}
		})
	}

	t.Run("read error store still executes when image available", func(t *testing.T) {
		exec := &imageGateExec{}
		pf := schedTmplFn(t, exec, sched("cleanup", "jobs.run", time.Minute, 0))
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		prog := newFakeInvocationState()
		prog.rejectionReadErr = errors.New("redis down")
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		at := time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC)
		if err := r.InvokeOccurrence(ctx, "m-0",
			occOcc("fn", "cleanup", "jobs.run", at), []byte(`{}`)); err != nil {
			t.Fatalf("InvokeOccurrence error = %v", err)
		}
		if prog.rejectionReads != 0 {
			t.Fatalf("rejection reads = %d, want 0 when the image is available", prog.rejectionReads)
		}
		checks, calls := exec.counts()
		if checks != 1 || calls != 1 {
			t.Fatalf("checks=%d calls=%d, want 1/1", checks, calls)
		}
	})
}

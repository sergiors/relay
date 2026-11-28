package cron

import (
	"context"
	"errors"
	oteltrace "go.opentelemetry.io/otel/trace"
	"io"
	"log/slog"
	"relay/internal/schedule"
	"relay/internal/state"
	"sync"
	"time"

	"relay/internal/observability/metrics"
)

// testScheduler constructs a Scheduler with an installed deterministic outbox so
// schedule publication is enabled, matching the pre-storage-gate test behavior.
// Production always installs a real outbox or marks the scheduler unavailable;
// this helper exists only so standalone scheduling tests need not repeat the
// wiring. Tests that exercise the no-outbox or unavailable paths construct the
// scheduler with New/NewWithMetrics directly instead.
func testScheduler(pub Publisher, logger *slog.Logger) *Scheduler {
	s := New(pub, logger)
	s.SetOutbox(newFakeOutbox())
	return s
}

// testSchedulerWithMetrics is the metrics-recording counterpart of testScheduler.
func testSchedulerWithMetrics(pub Publisher, logger *slog.Logger, m *metrics.Registry) *Scheduler {
	s := NewWithMetrics(pub, logger, m)
	s.SetOutbox(newFakeOutbox())
	return s
}

// fakePending is one record in the fake outbox.
type fakePending struct {
	p          state.PendingOccurrence
	leaseUntil time.Time
	claimToken int64
}

// fakeOutbox is a deterministic in-memory Outbox with the same claim/lease
// semantics as the PostgreSQL store. Error injection seams let each failure window
// be exercised without a real database. ignoreLease models a lease race: every
// caller sees every due row, so callers must tolerate overlapping claims (the
// Redis publish-if-new is what makes that safe). It is mutex-protected, so it is
// safe to drive from concurrent RunPendingOnce calls.
//
// nowFn stamps each saved row's retention deadline (state.PendingRetention from
// the fake clock); nil falls back to time.Now. Tests that exercise expiry set it
// to a fixed instant so the deadline is deterministic.
type fakeOutbox struct {
	mu    sync.Mutex
	rows  map[string]*fakePending
	order []string

	saved   []string
	deleted []string
	expired []string

	rescheduled map[string]time.Time

	saveErr    error
	claimErr   error
	reschedErr error
	deleteErr  error
	expireErr  error
	dueErr     error

	// dueCalls counts NextPendingDue probes, so a test can prove a degrade wake
	// caused an immediate recovery probe without polling.
	dueCalls int

	nowFn       func() time.Time
	ignoreLease bool

	// Read-only aggregate seam (outboxStatsReader), so the scheduler's metrics
	// source is exercisable with a deterministic fake. statsErr, when set, makes
	// PendingOutboxStats fail so the stale-gauge path can be pinned.
	statsAgg state.OutboxStats
	statsErr error
}

func newFakeOutbox() *fakeOutbox {
	return &fakeOutbox{rows: map[string]*fakePending{}, rescheduled: map[string]time.Time{}}
}

// clock returns the fake's retention clock, defaulting to time.Now.
func (f *fakeOutbox) clock() time.Time {
	if f.nowFn != nil {
		return f.nowFn()
	}
	return time.Now()
}

// PendingOutboxStats makes fakeOutbox satisfy the read-only aggregate the
// scheduler's metrics source samples (outboxStatsReader). It returns the
// configured aggregate (or error) and never mutates the fake's rows.
func (f *fakeOutbox) PendingOutboxStats(context.Context) (state.OutboxStats, error) {
	if f.statsErr != nil {
		return state.OutboxStats{}, f.statsErr
	}
	return f.statsAgg, nil
}

func (f *fakeOutbox) SavePendingOccurrence(_ context.Context, p state.PendingOccurrence) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.saveErr != nil {
		return false, f.saveErr
	}
	if _, ok := f.rows[p.ID]; ok {
		return false, nil
	}
	// Mirror the store: stamp the retention deadline at first insert and never
	// refresh it on a re-save.
	if p.ExpiresAt.IsZero() {
		p.ExpiresAt = f.clock().Add(state.PendingRetention)
	}
	f.rows[p.ID] = &fakePending{p: p}
	f.order = append(f.order, p.ID)
	f.saved = append(f.saved, p.ID)
	return true, nil
}

func (f *fakeOutbox) ClaimPendingOccurrences(ctx context.Context, now, leaseUntil time.Time, limit int) ([]state.PendingOccurrence, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	var out []state.PendingOccurrence
	for _, id := range f.order {
		r, ok := f.rows[id]
		if !ok {
			continue
		}
		// Mirror the store: expired rows are never claimable.
		if !r.p.ExpiresAt.After(now) {
			continue
		}
		if !f.ignoreLease && (r.p.NextAttempt.After(now) || r.leaseUntil.After(now)) {
			continue
		}
		r.leaseUntil = leaseUntil
		r.claimToken++
		claimed := r.p
		claimed.ClaimToken = r.claimToken
		out = append(out, claimed)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (f *fakeOutbox) ExpirePendingOccurrences(_ context.Context, now time.Time, limit int) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.expireErr != nil {
		return 0, f.expireErr
	}
	n := 0
	kept := f.order[:0]
	for _, id := range f.order {
		r, ok := f.rows[id]
		if !ok {
			continue
		}
		if n < limit && !r.p.ExpiresAt.After(now) {
			delete(f.rows, id)
			f.expired = append(f.expired, id)
			n++
			continue
		}
		kept = append(kept, id)
	}
	f.order = kept
	return n, nil
}

func (f *fakeOutbox) ReschedulePendingOccurrence(_ context.Context, id string, claimToken int64, nextAttempt time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.reschedErr != nil {
		return f.reschedErr
	}
	r, ok := f.rows[id]
	if !ok {
		return nil
	}
	// Mirror the store's fencing: a superseded claimant's write matches nothing.
	if claimToken != 0 && r.claimToken != claimToken {
		return nil
	}
	r.p.Attempts++
	r.p.NextAttempt = nextAttempt
	r.leaseUntil = time.Time{}
	f.rescheduled[id] = nextAttempt
	return nil
}

func (f *fakeOutbox) DeletePendingOccurrence(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deleteErr != nil {
		return f.deleteErr
	}
	if _, ok := f.rows[id]; ok {
		delete(f.rows, id)
		f.deleted = append(f.deleted, id)
	}
	return nil
}

// DeletePendingOccurrenceClaimed mirrors the store's fenced delete: a stale
// claim token (a superseded claimant) matches nothing and deletes no row.
func (f *fakeOutbox) DeletePendingOccurrenceClaimed(_ context.Context, id string, claimToken int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deleteErr != nil {
		return false, f.deleteErr
	}
	r, ok := f.rows[id]
	if !ok {
		return false, nil
	}
	if claimToken != 0 && r.claimToken != claimToken {
		return false, nil
	}
	delete(f.rows, id)
	f.deleted = append(f.deleted, id)
	return true, nil
}

func (f *fakeOutbox) NextPendingDue(ctx context.Context, now time.Time) (time.Time, bool, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dueCalls++
	if f.dueErr != nil {
		return time.Time{}, false, f.dueErr
	}
	var (
		best time.Time
		ok   bool
	)
	for _, r := range f.rows {
		if !r.p.ExpiresAt.After(now) {
			continue
		}
		// Mirror the store: the wake instant is the earlier of the next claim
		// time and the retention deadline, so a row whose backoff outlives its
		// expiry still wakes the loop for cleanup.
		d := r.p.NextAttempt
		if r.leaseUntil.After(d) {
			d = r.leaseUntil
		}
		if r.p.ExpiresAt.Before(d) {
			d = r.p.ExpiresAt
		}
		if !ok || d.Before(best) {
			best, ok = d, true
		}
	}
	return best, ok, nil
}

// has reports whether a record with id is still present.
func (f *fakeOutbox) has(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.rows[id]
	return ok
}

func (f *fakeOutbox) gotSaved() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.saved...)
}

func (f *fakeOutbox) gotDeleted() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.deleted...)
}

func (f *fakeOutbox) gotExpired() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.expired...)
}

// gotDueCalls returns how many NextPendingDue probes the fake has served.
func (f *fakeOutbox) gotDueCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dueCalls
}

// setDueErr installs a NextPendingDue failure under the fake's lock, so a test
// can flip the store to "failing" without racing the retry worker.
func (f *fakeOutbox) setDueErr(err error) {
	f.mu.Lock()
	f.dueErr = err
	f.mu.Unlock()
}

// setSaveErr installs a SavePendingOccurrence failure under the fake's lock.
func (f *fakeOutbox) setSaveErr(err error) {
	f.mu.Lock()
	f.saveErr = err
	f.mu.Unlock()
}

// pendingOccurrence builds the occurrence a persisted record reconstructs.
func pendingOccurrence(id, handler string) schedule.Occurrence {
	return schedule.Occurrence{
		App:         "app-" + id,
		Schedule:    "sched-" + id,
		Handler:     handler,
		ScheduledAt: time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC),
	}
}

// pubResult is one scripted PublishOccurrence outcome.
type pubResult struct {
	published bool
	err       error
}

// fakePublisher records the (app, handler, due instant) of each published
// occurrence along with a scripted result. Results are consumed in order from
// script; once exhausted the last entry repeats. With an empty script the
// default published/err fields are used (the original behavior). When block is
// non-nil, a publish blocks until the job's ctx is cancelled OR block is closed,
// and then observes whether the ctx was cancelled. Every publish also signals
// fired and observes ctx cancellation while signaling, so a retry loop is
// released by cancellation rather than leaking.
type fakePublisher struct {
	mu        sync.Mutex
	calls     []schedule.Occurrence
	ids       map[string]int
	script    []pubResult
	next      int
	published bool
	err       error
	fired     chan struct{} // signals a completed publish
	block     chan struct{}
	cancel    chan struct{} // closed when a publish observed ctx cancellation
	cancels   int
	ctxSpans  []oteltrace.SpanContext // span context observed on each publish call
}

func newFakePublisher(n int) *fakePublisher {
	return &fakePublisher{published: true, fired: make(chan struct{}, n), cancel: make(chan struct{}, n), ids: map[string]int{}}
}

func (f *fakePublisher) PublishOccurrence(ctx context.Context, o schedule.Occurrence) (bool, error) {
	if f.block != nil {
		select {
		case <-ctx.Done():
			f.observeCancel()
			return false, ctx.Err()
		case <-f.block:
		}
	}
	f.mu.Lock()
	pub, err := f.published, f.err
	if len(f.script) > 0 {
		s := f.script[min(f.next, len(f.script)-1)]
		f.next++
		pub, err = s.published, s.err
	}
	f.calls = append(f.calls, o)
	if f.ids == nil {
		f.ids = map[string]int{}
	}
	f.ids[o.ID()]++
	f.ctxSpans = append(f.ctxSpans, oteltrace.SpanContextFromContext(ctx))
	f.mu.Unlock()
	select {
	case <-ctx.Done():
		f.observeCancel()
		return false, ctx.Err()
	case f.fired <- struct{}{}:
	}
	return pub, err
}

func (f *fakePublisher) observeCancel() {
	f.mu.Lock()
	f.cancels++
	f.mu.Unlock()
	select {
	case f.cancel <- struct{}{}:
	default:
	}
}

func (f *fakePublisher) got() []schedule.Occurrence {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]schedule.Occurrence(nil), f.calls...)
}

// callCount returns how many publish attempts were recorded.
func (f *fakePublisher) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

// callsFor returns how many attempts recorded exactly the given occurrence ID.
func (f *fakePublisher) callsFor(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ids[id]
}

// spans returns the span context observed on each publish call.
func (f *fakePublisher) spans() []oteltrace.SpanContext {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]oteltrace.SpanContext(nil), f.ctxSpans...)
}

func (f *fakePublisher) waitFired(n int) bool {
	for i := 0; i < n; i++ {
		select {
		case <-f.fired:
		case <-time.After(3 * time.Second):
			return false
		}
	}
	return true
}

func (f *fakePublisher) waitCancel(n int) bool {
	for i := 0; i < n; i++ {
		select {
		case <-f.cancel:
		case <-time.After(3 * time.Second):
			return false
		}
	}
	return true
}

// errBoom is a sentinel publish error used to exercise the non-fatal error path.
var errBoom = errors.New("boom")

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// noWait is the deterministic Scheduler.wait used by retry tests: it never
// sleeps and never cancels, so the bounded retry policy is exercised without
// wall-clock waits.
func noWait(context.Context, time.Duration) bool { return true }

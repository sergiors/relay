package runner

import (
	"context"
	"fmt"
	"reflect"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"time"

	"relay/internal/app"
	"relay/internal/observability/metrics"
	"relay/internal/runtime"
)

// eventWarmBypassLimit bounds how many times a task that requires a lower
// priority admission class (create or replacement) may be passed over while
// higher-priority reuse/create admissions proceed. Warm-compatible reuse is
// preferred first, creation with free capacity second, and authorized
// replacement third; that preference is strict within a scheduling round and
// bounded across rounds so cold work cannot starve under sustained warm
// traffic without arbitrary time-based delays.
const eventWarmBypassLimit = 4

// eventPrepWorkerLimit bounds the distinct preparation pool (secret/env
// resolution and exact runtime request/image-identity resolution). Preparation
// is not invocation execution, so this pool is independent of
// MAX_CONCURRENT_INVOCATIONS and never consumes an execution worker; it is
// still a small fixed bound so no per-task goroutine or unbounded queue exists.
const eventPrepWorkerLimit = 8

// executionReservationAdmitter is the optional runtime capability the Runner
// uses to pre-admit an invocation's warm-pool/global-warm capacity before the
// durable claim. *runtime.Manager implements it; fake/in-process executors that
// do not implement it keep the legacy blocking warm-admission path.
type executionReservationAdmitter interface {
	ResolveExecutionRequest(
		ctx context.Context,
		prepared *runtime.Prepared,
		extraEnv []string,
		allowReplacement bool,
	) runtime.ExecutionReservationRequest
	TryReserveExecution(
		req runtime.ExecutionReservationRequest,
	) runtime.ExecutionTryResult
}

func reservationAdmitterFor(exec Executor) executionReservationAdmitter {
	if admitter, ok := exec.(executionReservationAdmitter); ok {
		return admitter
	}
	return nil
}

func managedConfigEnvName(name string) bool {
	return name == "RELAY_OTEL_PROVIDER" || strings.HasPrefix(name, "OTEL_")
}

func templateHasManagedConfigEnv(tmpl *app.Template) bool {
	if tmpl == nil {
		return false
	}
	for _, ev := range tmpl.EnvList() {
		if managedConfigEnvName(ev.Name) {
			return true
		}
	}
	for _, sb := range tmpl.SecretList() {
		if managedConfigEnvName(sb.Name) {
			return true
		}
	}
	return false
}

func preparedNeedsInvocationEnv(pf *PreparedApp) bool {
	return pf != nil && pf.prepared != nil &&
		pf.prepared.HasManagedInvocationConfig() &&
		templateHasManagedConfigEnv(pf.fn.Template)
}

func (r *Runner) slotWaitDuration() time.Duration {
	if r.slotWait > 0 {
		return r.slotWait
	}
	return slotWaitTimeout
}

func (r *Runner) warmWaitDuration() time.Duration {
	if r.warmWait > 0 {
		return r.warmWait
	}
	return warmAdmitWait
}

// eventBatch is one Handle delivery's complete matched-task set. Handle owns
// the payload, task pointers, snapshot pins/leases, results, and context until
// the batch is joined (done closed after every task is terminal).
type eventBatch struct {
	seq      uint64
	dispatch eventDelivery
	tasks    []*eventTask
	results  []ruleExecutionResult
	cancel   context.CancelFunc

	remaining int
	done      chan struct{}
	panicked  bool
	panicVal  any
	panicStk  []byte

	// lastFairPos is the persistent intra-delivery cursor: the next fair order
	// starts after the last served task so saturated workers rotate through
	// every app/rule instead of always favouring the first.
	lastFairPos int
}

type schedulerRun struct {
	stop         chan struct{}
	wg           sync.WaitGroup
	workers      int
	starting     int
	idle         []*schedulerWorker
	prepWorkers  int
	prepStarting int
	prepIdle     []*prepWorker
}

type schedulerWorker struct {
	ch      chan scheduledWork
	startup bool
}

type prepWorker struct {
	ch      chan *eventTask
	startup bool
}

type scheduledWorkKind uint8

const (
	workPrepare scheduledWorkKind = iota
	workExecute
)

type scheduledWork struct {
	kind scheduledWorkKind
	task *eventTask
}

type prepResult struct {
	prepared    bool
	extraEnv    []string
	envPrepared bool
	envErr      error
	request     runtime.ExecutionReservationRequest
	final       *ruleExecutionResult
}

// admissionMode selects the runtime capacity class an admission pass may
// reserve. The scheduler runs actual runtime reservation attempts per pass
// (reuse-only, then reuse-or-create, then authorized replacement), never
// classifying from stale snapshots.
type admissionMode uint8

const (
	admitModeReuseOnly admissionMode = iota
	admitModeReuseOrCreate
	admitModeAllowReplace
)

// admissionScheduler is the single shared scheduling/admission domain for one
// Runner. Every event delivery submits its complete batch atomically; one
// event-driven coordinator selects tasks in fair round-robin order, marks an
// attempt and reserves an idle worker under s.mu, performs every external
// slot/runtime reservation and release AFTER releasing s.mu, and then publishes
// the outcome back under s.mu with phase/attempt validation. It starts no
// goroutine until a delivery has work and exits its coordinator/workers once
// all batches are joined, so temporary Runners that are never closed leak
// nothing.
type admissionScheduler struct {
	r *Runner

	mu         sync.Mutex
	notify     chan struct{}
	pending    map[*eventTask]struct{}
	batches    []*eventBatch
	run        *schedulerRun
	closing    bool
	closed     chan struct{}
	coordWG    sync.WaitGroup
	batchSeq   uint64
	lastSeq    uint64
	attemptSeq uint64
	pumpCount  uint64
	pumpAgain  bool
}

func newAdmissionScheduler(r *Runner) *admissionScheduler {
	return &admissionScheduler{
		r:       r,
		notify:  make(chan struct{}),
		pending: make(map[*eventTask]struct{}),
		closed:  make(chan struct{}),
	}
}

func (s *admissionScheduler) signalLocked() {
	if s.notify == nil {
		s.notify = make(chan struct{})
	}
	close(s.notify)
	s.notify = make(chan struct{})
}

func (s *admissionScheduler) signal() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.signalLocked()
	s.mu.Unlock()
}

func (s *admissionScheduler) isClosed() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// executeEventBatch registers one delivery's complete task slice with the
// Runner's shared scheduler and blocks until every task is terminal or the
// Runner closes. The results slice is pre-initialized to outcomePendingSkip so
// a task abandoned by cancellation/panic/shutdown can never aggregate as a
// zero-value outcomeExecuted. A task panic is re-raised on the Handle goroutine
// after every sibling has been joined, matching the sequential/previous
// dispatcher contract.
func (r *Runner) executeEventBatch(
	dispatch eventDelivery,
	ruleTasks []eventRuleTask,
	cancel context.CancelFunc,
) []ruleExecutionResult {
	results := make([]ruleExecutionResult, len(ruleTasks))
	for i := range results {
		results[i].outcome = outcomePendingSkip
	}
	if len(ruleTasks) == 0 {
		return results
	}
	s := r.sched
	if s == nil {
		for i := range ruleTasks {
			results[i] = r.executeEventRule(
				dispatch, ruleTasks[i].pf, ruleTasks[i].rule,
				ruleTasks[i].invocation, ruleTasks[i].timeout, ruleTasks[i].lease,
			)
		}
		return results
	}

	now := time.Now()
	logicalWait := 2 * r.slotWaitDuration()
	batch := &eventBatch{
		dispatch:    dispatch,
		results:     results,
		cancel:      cancel,
		remaining:   len(ruleTasks),
		done:        make(chan struct{}),
		lastFairPos: -1,
	}
	tasks := make([]*eventTask, len(ruleTasks))
	for i, rt := range ruleTasks {
		reserver := reservationAdmitterFor(rt.pf.executor)
		task := &eventTask{
			batch:              batch,
			index:              i,
			pf:                 rt.pf,
			rule:               rt.rule,
			invocation:         rt.invocation,
			timeout:            rt.timeout,
			lease:              rt.lease,
			registeredAt:       now,
			logicalDeadline:    now.Add(logicalWait),
			reserver:           reserver,
			needsEnvResolution: preparedNeedsInvocationEnv(rt.pf),
			prepared:           reserver == nil,
		}
		tasks[i] = task
	}
	order := orderEventTasks(tasks)
	for pos, task := range order {
		task.fairPos = pos
	}
	batch.tasks = tasks

	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return results
	}
	s.batchSeq++
	batch.seq = s.batchSeq
	s.batches = append(s.batches, batch)
	for _, task := range tasks {
		s.pending[task] = struct{}{}
	}
	if s.run == nil {
		run := &schedulerRun{stop: make(chan struct{})}
		s.run = run
		s.coordWG.Add(1)
		go s.coordinate(run)
	} else {
		// A registration can land while the coordinator is in an in-flight pump
		// (for example blocked in external admission). The signal alone may be
		// consumed before the coordinator captures its wait channel, so also
		// request a post-round rescan; the pump's own snapshot will not include
		// the newly registered batch.
		s.pumpAgain = true
	}
	s.signalLocked()
	s.mu.Unlock()

	<-batch.done
	if batch.panicked {
		panic(batch.panicVal)
	}
	return results
}

func (s *admissionScheduler) coordinate(run *schedulerRun) {
	defer s.coordWG.Done()
	for {
		s.runPump(run)
		s.mu.Lock()
		if s.run != run {
			s.mu.Unlock()
			return
		}
		if s.pumpAgain {
			s.pumpAgain = false
			s.mu.Unlock()
			continue
		}
		if len(s.batches) == 0 {
			// Stop the idle worker generation while keeping the run slot
			// reserved, so a delivery arriving during teardown joins this same
			// coordinator instead of creating an overlapping pool.
			stop := run.stop
			s.mu.Unlock()
			close(stop)
			run.wg.Wait()
			s.mu.Lock()
			if len(s.batches) == 0 || s.run != run {
				if s.run == run {
					s.run = nil
				}
				s.mu.Unlock()
				return
			}
			run.stop = make(chan struct{})
			run.workers = 0
			run.starting = 0
			run.idle = nil
			run.prepWorkers = 0
			run.prepStarting = 0
			run.prepIdle = nil
			s.signalLocked()
			s.mu.Unlock()
			continue
		}
		cases, timer := s.waitCasesLocked()
		s.mu.Unlock()

		reflect.Select(cases)
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
	}
}

func (s *admissionScheduler) waitCasesLocked() ([]reflect.SelectCase, *time.Timer) {
	cases := make([]reflect.SelectCase, 0, 8)
	seen := make(map[<-chan struct{}]struct{})
	add := func(ch <-chan struct{}) {
		if ch == nil {
			return
		}
		if _, ok := seen[ch]; ok {
			return
		}
		seen[ch] = struct{}{}
		cases = append(cases, reflect.SelectCase{
			Dir:  reflect.SelectRecv,
			Chan: reflect.ValueOf(ch),
		})
	}
	add(s.notify)
	earliest := time.Time{}
	seenBatch := make(map[*eventBatch]struct{})
	for task := range s.pending {
		if _, ok := seenBatch[task.batch]; !ok {
			seenBatch[task.batch] = struct{}{}
			if task.batch.dispatch.ctx != nil {
				add(task.batch.dispatch.ctx.Done())
			}
		}
		if deadline := task.currentDeadline(); !deadline.IsZero() &&
			(earliest.IsZero() || deadline.Before(earliest)) {
			earliest = deadline
		}
		if task.slotWake != nil {
			add(task.slotWake.Done())
		}
		for _, ch := range task.runtimeWake.Sources() {
			add(ch)
		}
	}
	var timer *time.Timer
	if !earliest.IsZero() {
		delay := time.Until(earliest)
		if delay < 0 {
			delay = 0
		}
		timer = time.NewTimer(delay)
		cases = append(cases, reflect.SelectCase{
			Dir:  reflect.SelectRecv,
			Chan: reflect.ValueOf(timer.C),
		})
	}
	return cases, timer
}

func (s *admissionScheduler) maxWorkers() int {
	n := int(s.r.maxConcurrentInvocations.Load())
	if n < 1 {
		n = DefaultMaxConcurrentInvocations
	}
	return n
}

func (s *admissionScheduler) startWorkerLocked(run *schedulerRun) {
	w := &schedulerWorker{ch: make(chan scheduledWork, 1), startup: true}
	run.workers++
	run.starting++
	run.wg.Add(1)
	go s.workerLoop(run, w)
}

func (s *admissionScheduler) workerLoop(run *schedulerRun, w *schedulerWorker) {
	defer run.wg.Done()
	for {
		s.mu.Lock()
		if w.startup {
			w.startup = false
			if run.starting > 0 {
				run.starting--
			}
		}
		run.idle = append(run.idle, w)
		s.pumpAgain = true
		s.signalLocked()
		s.mu.Unlock()

		select {
		case work := <-w.ch:
			s.runScheduledWork(work)
		case <-run.stop:
			select {
			case work := <-w.ch:
				s.runScheduledWork(work)
				continue
			default:
			}
			s.mu.Lock()
			for i, idle := range run.idle {
				if idle == w {
					run.idle = append(run.idle[:i], run.idle[i+1:]...)
					break
				}
			}
			s.mu.Unlock()
			return
		}
	}
}

func (s *admissionScheduler) popIdleLocked(run *schedulerRun) *schedulerWorker {
	if len(run.idle) == 0 {
		return nil
	}
	w := run.idle[len(run.idle)-1]
	run.idle = run.idle[:len(run.idle)-1]
	return w
}

func (s *admissionScheduler) startPrepWorkerLocked(run *schedulerRun) {
	w := &prepWorker{ch: make(chan *eventTask, 1), startup: true}
	run.prepWorkers++
	run.prepStarting++
	run.wg.Add(1)
	go s.prepWorkerLoop(run, w)
}

func (s *admissionScheduler) prepWorkerLoop(run *schedulerRun, w *prepWorker) {
	defer run.wg.Done()
	for {
		s.mu.Lock()
		if w.startup {
			w.startup = false
			if run.prepStarting > 0 {
				run.prepStarting--
			}
		}
		run.prepIdle = append(run.prepIdle, w)
		s.pumpAgain = true
		s.signalLocked()
		s.mu.Unlock()

		select {
		case task := <-w.ch:
			s.runScheduledWork(scheduledWork{kind: workPrepare, task: task})
		case <-run.stop:
			select {
			case task := <-w.ch:
				s.runScheduledWork(scheduledWork{kind: workPrepare, task: task})
				continue
			default:
			}
			s.mu.Lock()
			for i, idle := range run.prepIdle {
				if idle == w {
					run.prepIdle = append(run.prepIdle[:i], run.prepIdle[i+1:]...)
					break
				}
			}
			s.mu.Unlock()
			return
		}
	}
}

func (s *admissionScheduler) popPrepIdleLocked(run *schedulerRun) *prepWorker {
	if len(run.prepIdle) == 0 {
		return nil
	}
	w := run.prepIdle[len(run.prepIdle)-1]
	run.prepIdle = run.prepIdle[:len(run.prepIdle)-1]
	return w
}

// spawnPrepWorkersLocked scales the distinct bounded preparation pool. Prep
// workers never execute handlers and are separate from the execution worker
// pool, so a slow secret/Docker-identity preparation cannot hide warm-ready
// execution work. The pool is capped by the same global invocation limit and
// spawned only while unprepared pending tasks exist.
func (s *admissionScheduler) spawnPrepWorkersLocked(run *schedulerRun) {
	limit := eventPrepWorkerLimit
	if limit < 1 {
		limit = 1
	}
	need := 0
	for task := range s.pending {
		if task.phase == taskPending && task.reserver != nil && !task.prepared {
			need++
		}
	}
	busy := run.prepWorkers - len(run.prepIdle) - run.prepStarting
	demand := busy + need
	if demand > limit {
		demand = limit
	}
	for run.prepWorkers < demand {
		s.startPrepWorkerLocked(run)
	}
}

// spawnWorkersLocked scales the worker pool to min(maxWorkers, active/reserved
// workers + pending tasks), accounting for existing idle workers. A global
// concurrency increase therefore grows a running pool deterministically while
// never spawning more than the current cap or over-spawning beyond demand.
func (s *admissionScheduler) spawnWorkersLocked(run *schedulerRun) {
	maxWorkers := s.maxWorkers()
	// idle workers are already counted in run.workers; the rest are
	// reserved/admitting/executing/preparing workers.
	busy := run.workers - len(run.idle) - run.starting
	demand := busy + len(s.pending)
	if demand > maxWorkers {
		demand = maxWorkers
	}
	for run.workers < demand {
		s.startWorkerLocked(run)
	}
}

// runPump performs one fair scheduling round with strict capacity priority:
// warmed compatible reuse first, then creation with free capacity, then
// authorized replacement, with bounded bypass promotion for cold work. Each
// pass performs real atomic runtime reservations outside s.mu.
func (s *admissionScheduler) runPump(run *schedulerRun) {
	s.mu.Lock()
	s.pumpCount++
	s.pumpAgain = false
	if s.closing {
		s.finalizePendingLocked(func(*eventTask) ruleExecutionResult {
			return ruleExecutionResult{outcome: outcomePendingSkip}
		})
		s.signalLocked()
		s.mu.Unlock()
		return
	}
	now := time.Now()
	pendingSnapshot := make([]*eventTask, 0, len(s.pending))
	for task := range s.pending {
		pendingSnapshot = append(pendingSnapshot, task)
	}
	for _, task := range pendingSnapshot {
		if task.phase != taskPending {
			continue
		}
		if task.batch.dispatch.ctx.Err() != nil || s.r.lifecycleCtx.Err() != nil {
			s.finishTaskLocked(task, ruleExecutionResult{outcome: outcomeCanceled}, false, nil, nil)
			continue
		}
		if task.expired(now) {
			s.finishTaskLocked(task, ruleExecutionResult{outcome: outcomePendingSkip}, false, nil, nil)
		}
	}
	if len(s.pending) == 0 {
		s.signalLocked()
		s.mu.Unlock()
		return
	}
	s.spawnWorkersLocked(run)
	s.spawnPrepWorkersLocked(run)
	ordered := s.fairPendingLocked()
	promoted := make([]*eventTask, 0)
	prepCandidates := make([]*eventTask, 0)
	for _, task := range ordered {
		if task.phase != taskPending {
			continue
		}
		if task.reserver != nil && !task.prepared {
			prepCandidates = append(prepCandidates, task)
			continue
		}
		if task.slotWaiting {
			continue
		}
		if task.priorityBypasses >= eventWarmBypassLimit {
			promoted = append(promoted, task)
		}
	}
	s.mu.Unlock()

	// Preparation runs on its own bounded pool before/independently of the
	// execution passes; unprepared tasks never occupy an execution worker or
	// hide prepared warm-ready work.
	for _, task := range prepCandidates {
		s.mu.Lock()
		if s.closing || task.phase != taskPending {
			s.mu.Unlock()
			continue
		}
		if len(run.prepIdle) == 0 {
			s.spawnPrepWorkersLocked(run)
			if len(run.prepIdle) == 0 {
				s.mu.Unlock()
				break
			}
		}
		s.dispatchPrepLocked(run, task)
		s.signalLocked()
		s.mu.Unlock()
	}

	handled := make(map[*eventTask]struct{}, len(ordered))
	dispatchedAny := false

	runPass := func(tasks []*eventTask, mode admissionMode) bool {
		for _, task := range tasks {
			if _, ok := handled[task]; ok {
				continue
			}
			s.mu.Lock()
			pending := task.phase == taskPending
			s.mu.Unlock()
			if !pending {
				continue
			}
			outcome := s.attemptTask(run, task, mode)
			switch outcome {
			case admitDispatched:
				dispatchedAny = true
				handled[task] = struct{}{}
			case admitReplacementDeferred:
				handled[task] = struct{}{}
			case admitNotReusable, admitNotApplicable:
				// Keep the task pending for the lower-priority passes.
			case admitSkipped:
				handled[task] = struct{}{}
			case admitWaiting, admitFinalized:
				handled[task] = struct{}{}
			case admitNoWorker:
				return false
			case admitPanicked:
				return false
			}
		}
		return true
	}

	// Priority 0: bounded promotion of cold work that was bypassed across
	// earlier rounds. It gets one attempt before reuse so it cannot starve
	// behind continuous warm-compatible traffic.
	if len(promoted) > 0 {
		if !runPass(promoted, admitModeAllowReplace) {
			s.finishPump(run, dispatchedAny)
			return
		}
	}

	// Priority 1: actual compatible warm reuse across all pending tasks.
	reuseTasks := make([]*eventTask, 0, len(ordered))
	for _, task := range ordered {
		if _, ok := handled[task]; ok {
			continue
		}
		reuseTasks = append(reuseTasks, task)
	}
	if !runPass(reuseTasks, admitModeReuseOnly) {
		s.finishPump(run, dispatchedAny)
		return
	}

	// Priority 2: creation with free capacity (reuse-or-create) for tasks not
	// already admitted by the reuse pass.
	createTasks := make([]*eventTask, 0, len(ordered))
	for _, task := range ordered {
		if _, ok := handled[task]; ok {
			continue
		}
		createTasks = append(createTasks, task)
	}
	var deferred []*eventTask
	for _, task := range createTasks {
		if _, ok := handled[task]; ok {
			continue
		}
		s.mu.Lock()
		pending := task.phase == taskPending
		s.mu.Unlock()
		if !pending {
			continue
		}
		outcome := s.attemptTask(run, task, admitModeReuseOrCreate)
		switch outcome {
		case admitDispatched:
			dispatchedAny = true
			handled[task] = struct{}{}
		case admitReplacementDeferred:
			deferred = append(deferred, task)
			handled[task] = struct{}{}
		case admitNoWorker:
			s.mu.Lock()
			for _, pendingTask := range ordered {
				if _, ok := handled[pendingTask]; ok {
					continue
				}
				if pendingTask.phase == taskPending && pendingTask.replacementPending {
					deferred = append(deferred, pendingTask)
				}
			}
			s.mu.Unlock()
			goto replacementPass
		case admitPanicked:
			return
		default:
			handled[task] = struct{}{}
		}
	}

replacementPass:
	// Priority 3: authorized replacement for tasks that require it, bounded by
	// the warm-bypass counter when no idle worker remains.
	for _, task := range deferred {
		if _, ok := handled[task]; !ok {
			handled[task] = struct{}{}
		}
		s.mu.Lock()
		if task.phase != taskPending {
			s.mu.Unlock()
			continue
		}
		if len(run.idle) == 0 {
			s.mu.Unlock()
			continue
		}
		s.mu.Unlock()
		outcome := s.attemptTask(run, task, admitModeAllowReplace)
		switch outcome {
		case admitDispatched:
			dispatchedAny = true
		case admitPanicked:
			return
		}
	}
	s.finishPump(run, dispatchedAny)
}

func (s *admissionScheduler) finishPump(run *schedulerRun, dispatchedAny bool) {
	s.mu.Lock()
	if dispatchedAny {
		for task := range s.pending {
			if task.phase == taskPending && !task.slotWaiting {
				task.priorityBypasses++
			}
		}
	}
	if len(run.idle) == 0 {
		// No execution worker is ready to admit anything right now. Drop wait
		// tokens for pending tasks so an already-fired (closed) capacity token
		// cannot spin the coordinator while a worker is busy; worker completion
		// or readiness always re-pumps and rechecks current state.
		for task := range s.pending {
			task.slotWake = nil
			task.runtimeWake = runtime.ExecutionWakeToken{}
		}
	}
	for task := range s.pending {
		if task.runtimeWaiting && !task.warmWaitCounted {
			task.warmWaitCounted = true
			s.r.metrics.Inc(metrics.MetricRuntimeWarmWaits)
		}
	}
	s.spawnWorkersLocked(run)
	s.signalLocked()
	s.mu.Unlock()
}

func (s *admissionScheduler) finalizePendingLocked(
	build func(*eventTask) ruleExecutionResult,
) {
	pending := make([]*eventTask, 0, len(s.pending))
	for task := range s.pending {
		pending = append(pending, task)
	}
	for _, task := range pending {
		if task.phase != taskPending {
			continue
		}
		s.finishTaskLocked(task, build(task), false, nil, nil)
	}
}

type admitOutcome uint8

const (
	admitWaiting admitOutcome = iota
	admitDispatched
	admitReplacementDeferred
	admitFinalized
	admitNoWorker
	admitSkipped
	admitPanicked
	admitNotReusable
	admitNotApplicable
)

type admissionAttempt struct {
	task            *eventTask
	seq             uint64
	worker          *schedulerWorker
	mode            admissionMode
	app             string
	concurrency     int
	reserver        executionReservationAdmitter
	envErr          error
	prepared        bool
	logicalAdmitted bool
	request         runtime.ExecutionReservationRequest
}

type admissionAttemptKind uint8

const (
	attemptDispatch admissionAttemptKind = iota
	attemptWaitSlot
	attemptWaitRuntime
	attemptFinalized
	attemptNoReuse
	attemptPanicked
)

type admissionAttemptResult struct {
	kind            admissionAttemptKind
	slots           *SlotReservation
	reservation     *runtime.ExecutionReservation
	slotWake        SlotWakeToken
	runtimeWake     runtime.ExecutionWakeToken
	slotOutcome     SlotTryOutcome
	deferred        bool
	logicalAdmitted bool
	runtimeDeadline time.Time
	panicked        bool
	panicVal        any
	stack           []byte
}

func (r *admissionAttemptResult) releaseResources() {
	if r == nil {
		return
	}
	if r.reservation != nil {
		r.reservation.Release()
		r.reservation = nil
	}
	if r.slots != nil {
		r.slots.Release()
		r.slots = nil
	}
}

// performAdmission performs all external slot/runtime reservation work WITHOUT
// holding the scheduler lock. Logical slots are acquired first (matching the
// runner's pre-claim admission order and avoiding runtime reservation attempts
// while the app/global slot is unavailable); only once the slot is held does a
// runtime-capable task attempt its exact pass-mode runtime reservation. Any
// refused runtime outcome releases the slot before returning. A panic releases
// every local resource before returning a panicked result, so cleanup never
// occurs under s.mu.
func (s *admissionScheduler) performAdmission(a admissionAttempt) (result admissionAttemptResult) {
	var slots *SlotReservation
	var reservation *runtime.ExecutionReservation
	defer func() {
		if pv := recover(); pv != nil {
			if reservation != nil {
				reservation.Release()
				reservation = nil
			}
			if slots != nil {
				slots.Rollback()
				slots = nil
			}
			result = admissionAttemptResult{
				kind:     attemptPanicked,
				panicked: true,
				panicVal: pv,
				stack:    debug.Stack(),
			}
		}
	}()

	slotRes := s.r.TryReserveSlots(a.app, a.concurrency)
	if slotRes.Outcome != SlotAcquired || slotRes.Reservation == nil {
		return admissionAttemptResult{
			kind:        attemptWaitSlot,
			slotOutcome: slotRes.Outcome,
			slotWake:    slotRes.Wake,
		}
	}
	slots = slotRes.Reservation
	startTiming := func(out *admissionAttemptResult) {
		if !a.logicalAdmitted {
			out.logicalAdmitted = true
			out.runtimeDeadline = time.Now().Add(s.r.warmWaitDuration())
		}
	}

	runtimeTask := a.reserver != nil && a.envErr == nil && a.prepared
	if !runtimeTask {
		out := admissionAttemptResult{kind: attemptDispatch, slots: slots}
		startTiming(&out)
		return out
	}

	req := a.request
	req.AllowReplacement = false
	switch a.mode {
	case admitModeReuseOnly:
		req.Mode = runtime.ExecutionAdmitReuseOnly
	case admitModeReuseOrCreate:
		req.Mode = runtime.ExecutionAdmitReuseOrCreate
	case admitModeAllowReplace:
		req.Mode = runtime.ExecutionAdmitAllowReplacement
		req.AllowReplacement = true
	}
	try := a.reserver.TryReserveExecution(req)

	// Every non-dispatch runtime outcome rolls the transient logical slot back
	// before returning. The attempt never dispatches, so an unchanged hold must
	// not publish a capacity-change wake to peer slot waiters (that would make a
	// runtime-refused task and a slot-waiting peer re-wake each other forever).
	// Rollback still returns the capacity, updates the gauge, wakes blocking
	// semaphore waiters, and signals if a concurrent caller captured a token
	// while the hold was visible. No runtime resource is acquired without a
	// held slot and no admitted resource waits for a worker.
	releaseSlots := func() {
		if slots != nil {
			slots.Rollback()
			slots = nil
		}
	}

	switch try.Outcome {
	case runtime.ExecutionReservedReuse,
		runtime.ExecutionReservedCreate,
		runtime.ExecutionReservedReplace:
		if try.Reservation == nil {
			releaseSlots()
			if a.mode == admitModeReuseOnly {
				return admissionAttemptResult{kind: attemptNoReuse}
			}
			out := admissionAttemptResult{kind: attemptWaitRuntime, runtimeWake: try.Wake}
			startTiming(&out)
			return out
		}
		reservation = try.Reservation
		out := admissionAttemptResult{
			kind:        attemptDispatch,
			slots:       slots,
			reservation: reservation,
		}
		startTiming(&out)
		return out
	case runtime.ExecutionReuseUnavailable:
		releaseSlots()
		if a.mode == admitModeReuseOnly {
			return admissionAttemptResult{kind: attemptNoReuse}
		}
		out := admissionAttemptResult{kind: attemptWaitRuntime, runtimeWake: try.Wake}
		startTiming(&out)
		return out
	case runtime.ExecutionReplacementRequired:
		releaseSlots()
		if a.mode == admitModeReuseOnly {
			return admissionAttemptResult{kind: attemptNoReuse}
		}
		out := admissionAttemptResult{
			kind:        attemptWaitRuntime,
			runtimeWake: try.Wake,
			deferred:    a.mode != admitModeAllowReplace,
		}
		startTiming(&out)
		return out
	case runtime.ExecutionTemporarilyUnavailable:
		releaseSlots()
		if a.mode == admitModeReuseOnly {
			return admissionAttemptResult{kind: attemptNoReuse}
		}
		out := admissionAttemptResult{kind: attemptWaitRuntime, runtimeWake: try.Wake}
		startTiming(&out)
		return out
	case runtime.ExecutionClosed, runtime.ExecutionInvalidated:
		releaseSlots()
		return admissionAttemptResult{kind: attemptFinalized}
	default:
		releaseSlots()
		if a.mode == admitModeReuseOnly {
			return admissionAttemptResult{kind: attemptNoReuse}
		}
		out := admissionAttemptResult{kind: attemptWaitRuntime, runtimeWake: try.Wake}
		startTiming(&out)
		return out
	}
}

// attemptTask performs one task's admission transition with strict lock
// discipline: selection/marking under s.mu, external slot/runtime reservation
// and any resource release outside s.mu, then result publication under s.mu
// validated against the task's phase and attempt generation.
func (s *admissionScheduler) attemptTask(
	run *schedulerRun, task *eventTask, mode admissionMode,
) admitOutcome {
	s.mu.Lock()
	if s.closing || task.phase != taskPending {
		s.mu.Unlock()
		return admitSkipped
	}
	if task.batch.dispatch.ctx.Err() != nil || s.r.lifecycleCtx.Err() != nil {
		s.finishTaskLocked(task, ruleExecutionResult{outcome: outcomeCanceled}, false, nil, nil)
		s.signalLocked()
		s.mu.Unlock()
		return admitFinalized
	}
	if task.expired(time.Now()) {
		s.finishTaskLocked(task, ruleExecutionResult{outcome: outcomePendingSkip}, false, nil, nil)
		s.signalLocked()
		s.mu.Unlock()
		return admitFinalized
	}
	if mode == admitModeReuseOnly {
		if task.reserver == nil || task.envErr != nil || !task.prepared {
			s.mu.Unlock()
			return admitNotApplicable
		}
	}
	if task.reserver != nil && !task.prepared {
		// Preparation is owned by the separate bounded prep pool; an
		// unprepared task must never consume an execution worker.
		s.mu.Unlock()
		return admitNotApplicable
	}
	if len(run.idle) == 0 {
		s.spawnWorkersLocked(run)
	}
	w := s.popIdleLocked(run)
	if w == nil {
		// Clear consumed wait tokens before yielding without a worker; a
		// closed token retained on a pending task would make the coordinator's
		// wake select return immediately while every worker is busy.
		task.slotWake = nil
		task.runtimeWake = runtime.ExecutionWakeToken{}
		s.mu.Unlock()
		return admitNoWorker
	}
	s.attemptSeq++
	seq := s.attemptSeq
	task.phase = taskAdmitting
	task.attemptSeq = seq
	delete(s.pending, task)
	task.slotWake = nil
	task.runtimeWake = runtime.ExecutionWakeToken{}
	action := admissionAttempt{
		task:            task,
		seq:             seq,
		worker:          w,
		mode:            mode,
		app:             task.pf.fn.Name,
		concurrency:     task.pf.fn.Template.Concurrency,
		reserver:        task.reserver,
		envErr:          task.envErr,
		prepared:        task.prepared,
		logicalAdmitted: task.logicalAdmitted,
		request:         task.request,
	}
	s.mu.Unlock()

	result := s.performAdmission(action)
	if result.panicked {
		s.handleSchedulerPanic(run, action, result.panicVal, result.stack)
		return admitPanicked
	}

	s.mu.Lock()
	valid := task.phase == taskAdmitting && task.attemptSeq == seq
	canceled := s.closing || task.batch.dispatch.ctx.Err() != nil ||
		s.r.lifecycleCtx.Err() != nil
	expired := !canceled && task.expired(time.Now())
	if !valid || canceled || expired {
		run.idle = append(run.idle, action.worker)
		s.signalLocked()
		s.mu.Unlock()
		result.releaseResources()
		if valid {
			s.mu.Lock()
			if task.phase == taskAdmitting && task.attemptSeq == seq {
				outcome := outcomePendingSkip
				if canceled {
					outcome = outcomeCanceled
				}
				s.finishTaskLocked(
					task, ruleExecutionResult{outcome: outcome}, false, nil, nil)
				s.signalLocked()
			}
			s.mu.Unlock()
		}
		return admitFinalized
	}
	if result.logicalAdmitted && !task.logicalAdmitted {
		task.logicalAdmitted = true
		task.runtimeDeadline = result.runtimeDeadline
	}

	switch result.kind {
	case attemptDispatch:
		slots, reservation := result.slots, result.reservation
		result.slots, result.reservation = nil, nil
		task.slots = slots
		task.reservation = reservation
		task.replacementPending = false
		task.runtimeWaiting = false
		task.slotWaiting = false
		task.priorityBypasses = 0
		task.phase = taskRunning
		task.slotWake = nil
		task.runtimeWake = runtime.ExecutionWakeToken{}
		work := scheduledWork{kind: workExecute, task: task}
		select {
		case action.worker.ch <- work:
			s.noteServedLocked(task)
			s.signalLocked()
			s.mu.Unlock()
			return admitDispatched
		default:
			task.slots = nil
			task.reservation = nil
			run.idle = append(run.idle, action.worker)
			s.signalLocked()
			s.mu.Unlock()
			cleanup := &admissionAttemptResult{
				slots: slots, reservation: reservation}
			cleanup.releaseResources()
			s.mu.Lock()
			s.finishTaskLocked(
				task, ruleExecutionResult{outcome: outcomePendingSkip},
				false, nil, nil)
			s.signalLocked()
			s.mu.Unlock()
			return admitFinalized
		}
	case attemptWaitSlot:
		task.phase = taskPending
		s.pending[task] = struct{}{}
		task.slotWake = result.slotWake
		task.runtimeWake = runtime.ExecutionWakeToken{}
		task.slotWaiting = true
		task.runtimeWaiting = false
		if result.slotOutcome == SlotAppSaturated {
			if !task.waitedApp {
				task.waitedApp = true
				s.r.metrics.Inc(metrics.MetricConcurrencyWaits)
			}
		} else if !task.waitedGlobal {
			task.waitedGlobal = true
			s.r.metrics.Inc(metrics.MetricConcurrencyWaits)
		}
		run.idle = append(run.idle, action.worker)
		s.signalLocked()
		s.mu.Unlock()
		return admitWaiting
	case attemptWaitRuntime:
		task.phase = taskPending
		s.pending[task] = struct{}{}
		task.slotWake = nil
		task.runtimeWake = result.runtimeWake
		task.slotWaiting = false
		task.runtimeWaiting = true
		if result.deferred {
			task.replacementPending = true
		}
		run.idle = append(run.idle, action.worker)
		s.signalLocked()
		s.mu.Unlock()
		if result.deferred {
			return admitReplacementDeferred
		}
		return admitWaiting
	case attemptNoReuse:
		// Leave wake tokens cleared: the lower-priority create pass follows in
		// this same round with actual reservation attempts, and if no worker
		// remains the next worker completion/prep notification drives the pump.
		task.phase = taskPending
		s.pending[task] = struct{}{}
		task.slotWake = nil
		task.runtimeWake = runtime.ExecutionWakeToken{}
		task.slotWaiting = false
		task.runtimeWaiting = false
		run.idle = append(run.idle, action.worker)
		s.signalLocked()
		s.mu.Unlock()
		return admitNotReusable
	case attemptFinalized:
		run.idle = append(run.idle, action.worker)
		s.finishTaskLocked(
			task, ruleExecutionResult{outcome: outcomePendingSkip}, false, nil, nil)
		s.signalLocked()
		s.mu.Unlock()
		return admitFinalized
	default:
		run.idle = append(run.idle, action.worker)
		s.signalLocked()
		s.mu.Unlock()
		return admitWaiting
	}
}

// handleSchedulerPanic records a coordinator admission panic on every active
// batch, finishes only tasks that are not owned by an executing worker
// (pending/admitting), returns the reserved worker, and cancels batch contexts
// OUTSIDE s.mu so preparing/running workers observe cancellation, release their
// holds, and join through their normal completion path.
func (s *admissionScheduler) handleSchedulerPanic(
	run *schedulerRun, action admissionAttempt, pv any, stack []byte,
) {
	s.mu.Lock()
	if action.task.phase == taskAdmitting && action.task.attemptSeq == action.seq {
		s.finishTaskLocked(
			action.task, ruleExecutionResult{}, true, pv, stack)
	}
	if action.worker != nil {
		run.idle = append(run.idle, action.worker)
	}
	var cancels []context.CancelFunc
	batches := append([]*eventBatch(nil), s.batches...)
	for _, batch := range batches {
		if !batch.panicked {
			batch.panicked = true
			batch.panicVal = pv
			batch.panicStk = stack
		}
		if batch.cancel != nil {
			cancels = append(cancels, batch.cancel)
		}
	}
	pending := make([]*eventTask, 0, len(s.pending))
	for task := range s.pending {
		pending = append(pending, task)
	}
	for _, task := range pending {
		if task.phase != taskPending {
			continue
		}
		s.finishTaskLocked(
			task, ruleExecutionResult{outcome: outcomePendingSkip}, false, nil, nil)
	}
	s.signalLocked()
	s.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func (s *admissionScheduler) dispatchPrepLocked(run *schedulerRun, task *eventTask) bool {
	w := s.popPrepIdleLocked(run)
	if w == nil {
		return false
	}
	task.phase = taskPreparing
	delete(s.pending, task)
	task.slotWake = nil
	task.runtimeWake = runtime.ExecutionWakeToken{}
	select {
	case w.ch <- task:
		s.noteServedLocked(task)
		return true
	default:
		s.pending[task] = struct{}{}
		task.phase = taskPending
		run.prepIdle = append(run.prepIdle, w)
		return false
	}
}

func (s *admissionScheduler) noteServedLocked(task *eventTask) {
	task.batch.lastFairPos = task.fairPos
	s.lastSeq = task.batch.seq
}

// fairPendingLocked builds the complete fair order of pending tasks: batches
// are served round-robin from a persistent batch cursor, each batch rotates its
// fair app-interleaved task order after its persistent task cursor, and the
// batch lists are interleaved task-by-task so one delivery's fan-out cannot
// reserve all scheduling turns.
func (s *admissionScheduler) fairPendingLocked() []*eventTask {
	if len(s.pending) == 0 {
		return nil
	}
	var after, before []*eventBatch
	for _, batch := range s.batches {
		if batch.seq > s.lastSeq {
			after = append(after, batch)
		} else {
			before = append(before, batch)
		}
	}
	batches := append(after, before...)
	lists := make([][]*eventTask, len(batches))
	for i, batch := range batches {
		lists[i] = s.fairBatchPendingLocked(batch)
	}
	var out []*eventTask
	for {
		progressed := false
		for i := range lists {
			if len(lists[i]) == 0 {
				continue
			}
			out = append(out, lists[i][0])
			lists[i] = lists[i][1:]
			progressed = true
		}
		if !progressed {
			break
		}
	}
	return out
}

func (s *admissionScheduler) fairBatchPendingLocked(batch *eventBatch) []*eventTask {
	var after, before []*eventTask
	for _, task := range batch.tasks {
		if _, ok := s.pending[task]; !ok {
			continue
		}
		if task.fairPos > batch.lastFairPos {
			after = append(after, task)
		} else {
			before = append(before, task)
		}
	}
	sort.Slice(after, func(i, j int) bool { return after[i].fairPos < after[j].fairPos })
	sort.Slice(before, func(i, j int) bool { return before[i].fairPos < before[j].fairPos })
	return append(after, before...)
}

func (s *admissionScheduler) runScheduledWork(work scheduledWork) {
	task := work.task
	switch work.kind {
	case workPrepare:
		var res prepResult
		var panicVal any
		var stack []byte
		panicked := false
		func() {
			defer func() {
				if pv := recover(); pv != nil {
					panicked = true
					panicVal = pv
					stack = debug.Stack()
				}
			}()
			res = s.r.prepareScheduledTask(task)
		}()
		if panicked {
			s.r.log.Error("Event rule worker panicked",
				"panic_value", fmt.Sprintf("%v", panicVal),
				"stack", string(stack),
			)
			s.completeTaskPanic(task, panicVal, stack)
			return
		}
		s.completePrep(task, res)
	case workExecute:
		var res ruleExecutionResult
		var panicVal any
		var stack []byte
		panicked := false
		func() {
			defer task.releaseHolds()
			defer func() {
				if pv := recover(); pv != nil {
					panicked = true
					panicVal = pv
					stack = debug.Stack()
				}
			}()
			res = s.r.executeEventTasks(task)
		}()
		if panicked {
			s.r.log.Error("Event rule worker panicked",
				"panic_value", fmt.Sprintf("%v", panicVal),
				"stack", string(stack),
			)
			s.completeTaskPanic(task, panicVal, stack)
			return
		}
		s.completeExecute(task, res)
	}
}

func (s *admissionScheduler) completePrep(task *eventTask, res prepResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if task.phase != taskPreparing {
		return
	}
	if res.final != nil {
		s.finishTaskLocked(task, *res.final, false, nil, nil)
		s.signalLocked()
		return
	}
	task.prepared = res.prepared
	task.extraEnv = res.extraEnv
	task.envPrepared = res.envPrepared
	task.envErr = res.envErr
	task.request = res.request
	task.phase = taskPending
	s.pending[task] = struct{}{}
	s.pumpAgain = true
	s.signalLocked()
}

func (s *admissionScheduler) completeExecute(task *eventTask, res ruleExecutionResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if task.phase != taskRunning {
		return
	}
	s.finishTaskLocked(task, res, false, nil, nil)
	s.signalLocked()
}

func (s *admissionScheduler) completeTaskPanic(task *eventTask, pv any, stack []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if task.phase != taskPreparing && task.phase != taskRunning {
		return
	}
	s.finishTaskLocked(
		task, ruleExecutionResult{outcome: outcomePendingSkip}, true, pv, stack)
	s.signalLocked()
}

// finishTaskLocked publishes a task's terminal state under s.mu. It never
// releases admission resources: coordinator-side resources are released
// outside the lock before this call, and worker-owned resources are released
// by the worker's defer before completion. It is safe to call on pending,
// admitting, preparing, and running tasks exactly once.
func (s *admissionScheduler) finishTaskLocked(
	task *eventTask,
	result ruleExecutionResult,
	panicked bool,
	panicVal any,
	stack []byte,
) {
	if task.phase == taskDone {
		return
	}
	delete(s.pending, task)
	task.clearSensitive()
	task.phase = taskDone
	batch := task.batch
	if panicked {
		if !batch.panicked {
			batch.panicked = true
			batch.panicVal = panicVal
			batch.panicStk = stack
		}
	} else {
		batch.results[task.index] = result
	}
	batch.remaining--
	if batch.remaining == 0 {
		for i, b := range s.batches {
			if b == batch {
				s.batches = append(s.batches[:i], s.batches[i+1:]...)
				break
			}
		}
		close(batch.done)
	}
}

func (s *admissionScheduler) beginClose() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if !s.closing {
		s.closing = true
		s.finalizePendingLocked(func(*eventTask) ruleExecutionResult {
			return ruleExecutionResult{outcome: outcomePendingSkip}
		})
		s.signalLocked()
		s.mu.Unlock()
		go func() {
			s.coordWG.Wait()
			close(s.closed)
		}()
		return
	}
	s.mu.Unlock()
}

func (r *Runner) prepareScheduledTask(task *eventTask) prepResult {
	dispatchCtx := task.batch.dispatch.ctx
	ctx, cancel := context.WithDeadline(dispatchCtx, task.logicalDeadline)
	defer cancel()

	if dispatchCtx.Err() != nil || r.sched.isClosed() || r.lifecycleCtx.Err() != nil {
		return prepResult{final: &ruleExecutionResult{outcome: outcomeCanceled}}
	}
	if !time.Now().Before(task.logicalDeadline) {
		return prepResult{final: &ruleExecutionResult{outcome: outcomePendingSkip}}
	}

	res := prepResult{}
	if task.needsEnvResolution {
		env, err := r.resolveInvocationExtraEnv(ctx, task.pf.fn.Template)
		if err != nil {
			if dispatchCtx.Err() != nil || r.sched.isClosed() || r.lifecycleCtx.Err() != nil {
				return prepResult{final: &ruleExecutionResult{outcome: outcomeCanceled}}
			}
			if !time.Now().Before(task.logicalDeadline) || ctx.Err() != nil {
				return prepResult{final: &ruleExecutionResult{outcome: outcomePendingSkip}}
			}
			res.prepared = true
			res.envErr = err
			return res
		}
		res.extraEnv = env
		res.envPrepared = true
	}

	if ctxErr := ctx.Err(); ctxErr != nil {
		if dispatchCtx.Err() != nil || r.sched.isClosed() || r.lifecycleCtx.Err() != nil {
			return prepResult{final: &ruleExecutionResult{outcome: outcomeCanceled}}
		}
		return prepResult{final: &ruleExecutionResult{outcome: outcomePendingSkip}}
	}
	req := task.reserver.ResolveExecutionRequest(ctx, task.pf.prepared, res.extraEnv, false)
	if dispatchCtx.Err() != nil || r.sched.isClosed() || r.lifecycleCtx.Err() != nil {
		return prepResult{final: &ruleExecutionResult{outcome: outcomeCanceled}}
	}
	if !time.Now().Before(task.logicalDeadline) {
		return prepResult{final: &ruleExecutionResult{outcome: outcomePendingSkip}}
	}
	res.prepared = true
	res.request = req
	return res
}

func (r *Runner) isClosed() bool {
	return r.sched != nil && r.sched.isClosed()
}

// CloseContext marks the Runner closed, cancels its lifecycle context (so
// pending admission and in-flight invocations observe shutdown), and joins the
// scheduler coordinator/workers and every delivery they own. It is idempotent;
// returning nil means all Runner-owned work has been released and joined.
func (r *Runner) CloseContext(ctx context.Context) error {
	if r == nil || r.sched == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if r.lifecycleCancel != nil {
		r.lifecycleCancel()
	}
	r.sched.beginClose()
	select {
	case <-r.sched.closed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close blocks until the Runner lifecycle has fully joined.
func (r *Runner) Close() {
	_ = r.CloseContext(context.Background())
}

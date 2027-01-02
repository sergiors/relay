package runner

import (
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"relay/internal/app"
	"relay/internal/runtime"
)

// eventRuleTask is one matched available rule prepared for execution. Tasks
// carry the immutable per-delivery inputs shared with the dispatcher: the
// pinned snapshot entry, its image lease, the immutable event map on dispatch,
// and the matched rule value. A task is executed exactly once and its indexed
// result has a single owner.
type eventRuleTask struct {
	pf         *PreparedApp
	rule       app.EventRule
	invocation string
	timeout    time.Duration
	lease      *runtime.ImageLease
}

// executeEventTasks runs multiple independent matched rules through a bounded
// per-event worker pool. The pool size is the runner's current global invocation
// cap (default 8), clipped to the number of tasks: a high fan-out event never
// spawns one goroutine per match. Because up to MAX_BUFFERED_EVENTS deliveries
// can be in Handle concurrently, the dispatcher goroutine bound is at most
// MAX_BUFFERED_EVENTS × MAX_CONCURRENT_INVOCATIONS (128 by default), while
// actual execution remains gated by the global concurrency semaphore.
//
// The results slice is pre-initialized to outcomePendingSkip so an entry left
// unstarted by parent cancellation can never aggregate as a zero-value
// outcomeExecuted. Each worker writes only its own indexed entry and all
// workers are joined before the caller reduces results in original match order.
func (r *Runner) executeEventTasks(
	dispatch eventDelivery,
	tasks []eventRuleTask,
) []ruleExecutionResult {
	results := make([]ruleExecutionResult, len(tasks))
	for i := range results {
		results[i].outcome = outcomePendingSkip
	}

	workers := int(r.maxConcurrentInvocations.Load())
	if workers < 1 {
		workers = DefaultMaxConcurrentInvocations
	}
	if workers > len(tasks) {
		workers = len(tasks)
	}

	// Register demand for every matched task before any worker executes, so
	// warm admission can see all matched apps while choosing between covering
	// an app and expanding one that already owns capacity.
	adm := r.warmAdmitterResolver()
	demands := make([]runtime.WarmDemandRegistration, len(tasks))
	for i := range tasks {
		demands[i] = beginWarmDemand(adm, tasks[i].pf)
	}
	defer func() {
		for _, demand := range demands {
			if demand != nil {
				demand.Release()
			}
		}
	}()

	order := fairEventTaskOrder(tasks)
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	// A panic outside executeEventRule's own executor boundary must not kill
	// the process from a worker goroutine: capture it, join every started
	// worker, then re-raise on the Handle goroutine so the delivery's panic
	// boundary sees it exactly as the sequential path did.
	var panicMu sync.Mutex
	var panicValue any
	var panicStack []byte
	panicked := false
	for range workers {
		go func() {
			defer wg.Done()
			defer func() {
				if value := recover(); value != nil {
					panicMu.Lock()
					if !panicked {
						panicked = true
						panicValue = value
						panicStack = debug.Stack()
					}
					panicMu.Unlock()
				}
			}()
			for {
				if dispatch.ctx.Err() != nil {
					return
				}
				position := int(next.Add(1)) - 1
				if position >= len(order) {
					return
				}
				index := order[position]
				task := tasks[index]
				results[index] = r.executeEventRule(
					dispatch, task.pf, task.rule, task.invocation,
					task.timeout, task.lease, demands[index],
				)
			}
		}()
	}
	wg.Wait()
	if panicked {
		r.log.Error("Event rule worker panicked",
			"panic_value", fmt.Sprintf("%v", panicValue),
			"stack", string(panicStack),
		)
		panic(panicValue)
	}
	return results
}

// fairEventTaskOrder returns task indices in app round-robin order while
// preserving each app's rule declaration order. A high fan-out app whose
// per-app capacity is saturated therefore cannot occupy every dispatcher worker
// with waiters before a later app's task in the same event is offered. The
// original task indices (and thus aggregation order) are unchanged.
func fairEventTaskOrder(tasks []eventRuleTask) []int {
	groups := make([][]int, 0)
	groupByApp := make(map[string]int)
	for i := range tasks {
		name := tasks[i].pf.fn.Name
		group, ok := groupByApp[name]
		if !ok {
			group = len(groups)
			groupByApp[name] = group
			groups = append(groups, nil)
		}
		groups[group] = append(groups[group], i)
	}
	if len(groups) <= 1 {
		order := make([]int, len(tasks))
		for i := range order {
			order[i] = i
		}
		return order
	}
	order := make([]int, 0, len(tasks))
	cursor := make([]int, len(groups))
	for len(order) < len(tasks) {
		for group := range groups {
			if cursor[group] >= len(groups[group]) {
				continue
			}
			order = append(order, groups[group][cursor[group]])
			cursor[group]++
		}
	}
	return order
}

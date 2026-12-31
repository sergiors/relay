package runner

import (
	"relay/internal/app"
	"relay/internal/runtime"
	"time"
)

// eventRuleTask is one matched available rule prepared for execution. Tasks
// carry the immutable per-delivery inputs shared with the scheduler: the pinned
// snapshot entry, its image lease, the immutable event map on dispatch, and the
// matched rule value.
type eventRuleTask struct {
	pf         *PreparedApp
	rule       app.EventRule
	invocation string
	timeout    time.Duration
	lease      *runtime.ImageLease
}

// eventTask is the scheduler-owned per-task state for one matched rule of one
// delivery. The Handle call owns the batch, payload, snapshot pins, leases, and
// results until the batch is joined; the scheduler only references them during
// the batch lifetime and never outlives Handle.
type eventTask struct {
	batch *eventBatch
	index int

	pf         *PreparedApp
	rule       app.EventRule
	invocation string
	timeout    time.Duration
	lease      *runtime.ImageLease

	registeredAt    time.Time
	logicalDeadline time.Time
	runtimeDeadline time.Time
	logicalAdmitted bool

	fairPos    int
	phase      taskPhase
	attemptSeq uint64

	// Runtime reservation capability and its exact pre-claim preparation.
	reserver           executionReservationAdmitter
	needsEnvResolution bool
	prepared           bool
	extraEnv           []string
	envPrepared        bool
	envErr             error
	request            runtime.ExecutionReservationRequest

	// Admission resources currently owned for this task. The scheduler moves
	// them from pending admission to the worker, which releases them after the
	// claim attempt/execution.
	slots       *SlotReservation
	reservation *runtime.ExecutionReservation

	// Event-driven wait tokens for a deferred pre-claim admission.
	slotWake           SlotWakeToken
	runtimeWake        runtime.ExecutionWakeToken
	slotWaiting        bool
	replacementPending bool
	priorityBypasses   int
	runtimeWaiting     bool
	warmWaitCounted    bool
	waitedApp          bool
	waitedGlobal       bool
}

type taskPhase uint8

const (
	taskPending taskPhase = iota
	taskAdmitting
	taskPreparing
	taskRunning
	taskDone
)

func (t *eventTask) currentDeadline() time.Time {
	if t.logicalAdmitted {
		return t.runtimeDeadline
	}
	return t.logicalDeadline
}

func (t *eventTask) expired(now time.Time) bool {
	deadline := t.currentDeadline()
	return !deadline.IsZero() && !now.Before(deadline)
}

// releaseHolds returns every admission resource this task still owns. It is
// idempotent and safe on every path, including a worker panic unwind.
func (t *eventTask) releaseHolds() {
	if t.slots != nil {
		t.slots.Release()
		t.slots = nil
	}
	if t.reservation != nil {
		t.reservation.Release()
		t.reservation = nil
	}
}

func (t *eventTask) clearSensitive() {
	clear(t.extraEnv)
	t.extraEnv = nil
}

// orderEventTasks returns task pointers in the delivery's fair app round-robin
// order while preserving each app's rule declaration order. Tasks are later
// rotated by the batch's persistent cursor so no rule or app is permanently
// first when workers are saturated.
func orderEventTasks(tasks []*eventTask) []*eventTask {
	groups := make([][]*eventTask, 0)
	groupByApp := make(map[string]int)
	for _, task := range tasks {
		name := task.pf.fn.Name
		group, ok := groupByApp[name]
		if !ok {
			group = len(groups)
			groupByApp[name] = group
			groups = append(groups, nil)
		}
		groups[group] = append(groups[group], task)
	}
	if len(groups) <= 1 {
		return append([]*eventTask(nil), tasks...)
	}
	order := make([]*eventTask, 0, len(tasks))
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

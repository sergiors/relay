package state

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"relay/internal/app"
)

// Workflow persistence foundations.
//
// This file defines the persisted workflow model and its pure
// validation/normalization. workflow_store.go owns the transactional SQL for
// the execution root; workflow_store_transition.go and workflow_store_query.go
// own step/task transitions and read projections. See doc.go for the
// package-level lifecycle, replay, and payload-fidelity guarantees.

// MaxWorkflowStepEntries bounds the number of logical step entries one
// execution may persist. It is a hard cap on occurrences (loop revisits count);
// history events and task attempts are deliberately NOT counted by this limit.
// An execution that would enter step 10,001 is terminalized as failed instead.
const MaxWorkflowStepEntries = 10_000

// WorkflowClaimLease is the fixed production lease duration. The 2m10s margin
// mirrors the runtime's bounded infrastructure preparation (2m) and invocation
// teardown (10s) allowances, so a live attempt is not reclaimed while it can
// still legitimately run. State deliberately does not import runtime for these
// budgets; keep this equation in sync with runtime/execution_timeout.go.
const WorkflowClaimLease = app.MaxTimeout + 2*time.Minute + 10*time.Second

// WorkflowPublicationLease bounds one publisher's confirmation window. An
// expired publishing lease is reclaimable; a confirmed publication is durable
// and is never republished.
const WorkflowPublicationLease = 30 * time.Second

// WorkflowExecutionStatus is the PUBLIC lifecycle projection. Internal
// readiness/claim/retry states never appear here.
type WorkflowExecutionStatus string

const (
	WorkflowExecutionRunning   WorkflowExecutionStatus = "RUNNING"
	WorkflowExecutionWaiting   WorkflowExecutionStatus = "WAITING"
	WorkflowExecutionSucceeded WorkflowExecutionStatus = "SUCCEEDED"
	WorkflowExecutionFailed    WorkflowExecutionStatus = "FAILED"
	WorkflowExecutionTimedOut  WorkflowExecutionStatus = "TIMED_OUT"
	WorkflowExecutionCancelled WorkflowExecutionStatus = "CANCELED"
)

func (s WorkflowExecutionStatus) valid() bool {
	switch s {
	case WorkflowExecutionRunning, WorkflowExecutionWaiting,
		WorkflowExecutionSucceeded, WorkflowExecutionFailed,
		WorkflowExecutionTimedOut, WorkflowExecutionCancelled:
		return true
	default:
		return false
	}
}

// WorkflowTerminalReason is the durable, structured classification of why an
// execution reached a terminal activity. It is empty for non-terminal
// executions. Unlike LastError, it is a finite code safe for filtering and
// metrics; the human-readable failure detail stays in LastError. A definitive
// task failure with no catch and an explicit fail step are distinct causes, as
// are deadline expiry and the step-entry limit.
type WorkflowTerminalReason string

const (
	WorkflowTerminalReasonSucceeded      WorkflowTerminalReason = "succeeded"
	WorkflowTerminalReasonTaskFailure    WorkflowTerminalReason = "task_failure"
	WorkflowTerminalReasonFailStep       WorkflowTerminalReason = "fail_step"
	WorkflowTerminalReasonCancelled      WorkflowTerminalReason = "cancelled"
	WorkflowTerminalReasonDeadline       WorkflowTerminalReason = "deadline_exceeded"
	WorkflowTerminalReasonStepEntryLimit WorkflowTerminalReason = "step_entry_limit"
)

// WorkflowExecutionActivity is the INTERNAL persisted activity state. It owns
// readiness, claim eligibility, parking on wait/retry, and terminal storage;
// WorkflowExecutionStatus is derived from it for callers.
type WorkflowExecutionActivity string

const (
	WorkflowActivityPending   WorkflowExecutionActivity = "pending"
	WorkflowActivityReady     WorkflowExecutionActivity = "ready"
	WorkflowActivityRunning   WorkflowExecutionActivity = "running"
	WorkflowActivityWaiting   WorkflowExecutionActivity = "waiting"
	WorkflowActivityRetrying  WorkflowExecutionActivity = "retrying"
	WorkflowActivitySucceeded WorkflowExecutionActivity = "succeeded"
	WorkflowActivityFailed    WorkflowExecutionActivity = "failed"
	WorkflowActivityCancelled WorkflowExecutionActivity = "cancelled"
	WorkflowActivityTimedOut  WorkflowExecutionActivity = "timed_out"
)

func (a WorkflowExecutionActivity) terminal() bool {
	switch a {
	case WorkflowActivitySucceeded, WorkflowActivityFailed,
		WorkflowActivityCancelled, WorkflowActivityTimedOut:
		return true
	default:
		return false
	}
}

func (a WorkflowExecutionActivity) publicStatus() WorkflowExecutionStatus {
	switch a {
	case WorkflowActivityWaiting:
		return WorkflowExecutionWaiting
	case WorkflowActivitySucceeded:
		return WorkflowExecutionSucceeded
	case WorkflowActivityFailed:
		return WorkflowExecutionFailed
	case WorkflowActivityTimedOut:
		return WorkflowExecutionTimedOut
	case WorkflowActivityCancelled:
		return WorkflowExecutionCancelled
	default:
		return WorkflowExecutionRunning
	}
}

// WorkflowPublicationState is the durable PG-native publication projection. It
// is independent of task activity/claim authority.
type WorkflowPublicationState string

const (
	WorkflowPublicationUnpublished WorkflowPublicationState = "unpublished"
	WorkflowPublicationPending     WorkflowPublicationState = "pending"
	WorkflowPublicationPublishing  WorkflowPublicationState = "publishing"
	WorkflowPublicationPublished   WorkflowPublicationState = "published"
)

// WorkflowPublication is the publication fence/outcome stored on an execution.
// Generation is the readiness epoch: it increments every time new work becomes
// eligible (initial readiness, a transition into runnable/waiting work, a
// released claim, or a retry). Token is the publisher-lease token within one
// generation. A published message carries the generation it was produced for,
// and a claim must present it, so a stale delivery cannot claim a later epoch.
type WorkflowPublication struct {
	State       WorkflowPublicationState `json:"state"`
	Generation  int64                    `json:"generation"`
	Token       int64                    `json:"token"`
	Owner       string                   `json:"owner,omitempty"`
	Instance    string                   `json:"instance,omitempty"`
	LeaseUntil  time.Time                `json:"lease_until,omitzero"`
	PublishedAt time.Time                `json:"published_at,omitzero"`
}

// WorkflowPublicationClaim is one fenced publication lease. Generation identifies
// the readiness epoch the publisher must include in the delivered message.
type WorkflowPublicationClaim struct {
	ExecutionID string
	Generation  int64
	Token       int64
	Owner       string
	Instance    string
	LeaseUntil  time.Time
}

// WorkflowPublicationRequest asks for up to Limit ready, unpublished executions.
type WorkflowPublicationRequest struct {
	Owner    string
	Instance string
	Limit    int
}

// WorkflowPublicationOutcome is the explicit publisher result.
type WorkflowPublicationOutcome string

const (
	WorkflowPublicationConfirmed WorkflowPublicationOutcome = "confirmed"
	WorkflowPublicationRetry     WorkflowPublicationOutcome = "retry"
)

// WorkflowTriggerKind identifies the source of an execution's trigger.
type WorkflowTriggerKind string

const (
	WorkflowTriggerEvent    WorkflowTriggerKind = "event"
	WorkflowTriggerSchedule WorkflowTriggerKind = "schedule"
	WorkflowTriggerManual   WorkflowTriggerKind = "manual"
)

func (k WorkflowTriggerKind) valid() bool {
	switch k {
	case WorkflowTriggerEvent, WorkflowTriggerSchedule, WorkflowTriggerManual:
		return true
	default:
		return false
	}
}

// WorkflowStepStatus is the state of one persisted step occurrence.
type WorkflowStepStatus string

const (
	WorkflowStepEntered   WorkflowStepStatus = "entered"
	WorkflowStepRunning   WorkflowStepStatus = "running"
	WorkflowStepWaiting   WorkflowStepStatus = "waiting"
	WorkflowStepRetrying  WorkflowStepStatus = "retrying"
	WorkflowStepSucceeded WorkflowStepStatus = "succeeded"
	WorkflowStepFailed    WorkflowStepStatus = "failed"
	WorkflowStepCancelled WorkflowStepStatus = "cancelled"
)

// WorkflowTaskAttemptStatus is the state of one task attempt.
type WorkflowTaskAttemptStatus string

const (
	WorkflowTaskAttemptRunning   WorkflowTaskAttemptStatus = "running"
	WorkflowTaskAttemptSucceeded WorkflowTaskAttemptStatus = "succeeded"
	WorkflowTaskAttemptFailed    WorkflowTaskAttemptStatus = "failed"
	// WorkflowTaskAttemptAbandoned means the claimant lost its lease (or the
	// execution deadline expired) while the attempt was in flight. The handler
	// may or may not have run: the outcome is unknown. An abandoned attempt is
	// infrastructure recovery, not a definitive handler failure, so it consumes
	// no task retry budget and cannot take the task's catch transition.
	WorkflowTaskAttemptAbandoned WorkflowTaskAttemptStatus = "abandoned"
)

// Settled attempt outcomes recorded in attempt metadata. They are distinct from
// the caller's failure disposition: an attempt can request a retry and still
// settle as exhausted when it consumes the final logical attempt.
const (
	WorkflowTaskAttemptOutcomeSucceeded = "succeeded"
	WorkflowTaskAttemptOutcomeAbandoned = "abandoned"
)

// WorkflowTrigger is the caller-supplied canonical trigger identity. State
// persists Identity verbatim; it never derives, splits, or concatenates it from
// Kind, Name, or any other field, so the caller owns collision semantics.
//
// Event callers pass WorkflowEventTriggerIdentity(stream, group, messageID,
// app.EventRule.InvocationIdentity()). InvocationIdentity identifies the
// effective rule only; the logical delivery identity (source stream, consumer
// group, message ID) distinguishes separate events and must be composed with it
// collision-safely. Schedule callers pass schedule.Occurrence.ID(), which
// composes the stable schedule name with the absolute scheduled instant. Manual
// callers pass their own canonical key. Name is human-readable diagnostics
// only: it is not part of the deduplication key.
type WorkflowTrigger struct {
	Kind     WorkflowTriggerKind `json:"kind"`
	Identity string              `json:"identity"`
	Name     string              `json:"name,omitempty"`
}

// WorkflowClaim identifies one worker's fencing lease on an execution. Token is
// zero before the first claim and positive after every claim.
type WorkflowClaim struct {
	Token      int64     `json:"token"`
	Owner      string    `json:"owner,omitempty"`
	Instance   string    `json:"instance,omitempty"`
	LeaseUntil time.Time `json:"lease_until,omitzero"`
}

// WorkflowFence is the exact execution/claim pair every mutation must present.
// A write whose token does not match the current claim updates no row and
// returns ErrWorkflowFence, so a superseded claimant cannot advance work.
type WorkflowFence struct {
	ExecutionID string
	ClaimToken  int64
}

// WorkflowExecution is one durable workflow run. Definition is the immutable
// normalized app.Workflow snapshot captured at trigger time and is never
// updated by a later template change. Input is the original trigger JSON text
// and never changes. Payload is the workflow's current JSON context,
// initialized from Input at creation and snapshotted by each step occurrence.
// Input and Payload are exact JSON text (not decoded or canonicalized) so a
// workflow sees the same bytes the trigger supplied. Metadata is normalized
// trigger diagnostics stored as JSONB. TerminalReason classifies a terminal
// outcome; LastError carries its human-readable detail. A successful task
// result stays only on its attempt row; the occurrence derives output from its
// latest successful retry cycle. RedriveGeneration identifies a future manual
// redrive cycle so attempts can preserve history while resetting the same
// logical task's failure budget.
type WorkflowExecution struct {
	ID                  string                    `json:"id"`
	App                 string                    `json:"app"`
	Workflow            string                    `json:"workflow"`
	Definition          app.Workflow              `json:"definition"`
	Trigger             WorkflowTrigger           `json:"trigger"`
	Input               string                    `json:"input"`
	Metadata            json.RawMessage           `json:"metadata"`
	Payload             string                    `json:"payload"`
	Status              WorkflowExecutionStatus   `json:"status"`
	Activity            WorkflowExecutionActivity `json:"activity"`
	TerminalReason      WorkflowTerminalReason    `json:"terminal_reason,omitempty"`
	Publication         WorkflowPublication       `json:"publication"`
	EligibleAt          time.Time                 `json:"eligible_at"`
	Deadline            time.Time                 `json:"deadline"`
	CurrentStep         string                    `json:"current_step,omitempty"`
	CurrentStepKind     app.WorkflowStepKind      `json:"current_step_kind,omitempty"`
	CurrentStepSequence int64                     `json:"current_step_sequence,omitempty"`
	StepEntryCount      int64                     `json:"step_entry_count"`
	RedriveGeneration   int64                     `json:"redrive_generation"`
	HistorySequence     int64                     `json:"history_sequence"`
	Claim               WorkflowClaim             `json:"claim"`
	LastError           string                    `json:"last_error,omitempty"`
	CreatedAt           time.Time                 `json:"created_at"`
	UpdatedAt           time.Time                 `json:"updated_at"`
	StartedAt           time.Time                 `json:"started_at,omitzero"`
	FinishedAt          time.Time                 `json:"finished_at,omitzero"`
}

// WorkflowExecutionSummary is the list/inspection view without the definition,
// input, payload, or metadata bodies. It is deliberately a separate projection
// rather than a composition of WorkflowExecution: an embedded shared view would
// either expose those bodies in list JSON or require custom marshalling, while
// the separate field list keeps row scanning direct.
type WorkflowExecutionSummary struct {
	ID                  string                    `json:"id"`
	App                 string                    `json:"app"`
	Workflow            string                    `json:"workflow"`
	Trigger             WorkflowTrigger           `json:"trigger"`
	Status              WorkflowExecutionStatus   `json:"status"`
	Activity            WorkflowExecutionActivity `json:"activity"`
	TerminalReason      WorkflowTerminalReason    `json:"terminal_reason,omitempty"`
	Publication         WorkflowPublication       `json:"publication"`
	EligibleAt          time.Time                 `json:"eligible_at"`
	Deadline            time.Time                 `json:"deadline"`
	CurrentStep         string                    `json:"current_step,omitempty"`
	CurrentStepKind     app.WorkflowStepKind      `json:"current_step_kind,omitempty"`
	CurrentStepSequence int64                     `json:"current_step_sequence,omitempty"`
	StepEntryCount      int64                     `json:"step_entry_count"`
	RedriveGeneration   int64                     `json:"redrive_generation"`
	HistorySequence     int64                     `json:"history_sequence"`
	Claim               WorkflowClaim             `json:"claim"`
	LastError           string                    `json:"last_error,omitempty"`
	CreatedAt           time.Time                 `json:"created_at"`
	UpdatedAt           time.Time                 `json:"updated_at"`
	StartedAt           time.Time                 `json:"started_at,omitzero"`
	FinishedAt          time.Time                 `json:"finished_at,omitzero"`
}

// WorkflowExecutionCreate is one deduplicated trigger insertion. Definition must
// be the already validated current workflow graph; state captures its normalized
// JSON snapshot and never re-reads /apps. Creation time, eligibility, and the
// absolute deadline are derived by the database clock: deadline is creation
// time plus the definition timeout, capped at the 90-day workflow maximum.
// Creation also persists the start-step occurrence atomically.
type WorkflowExecutionCreate struct {
	App        string
	Workflow   string
	Definition app.Workflow
	Trigger    WorkflowTrigger
	// Input is the exact immutable trigger JSON text and the initial workflow
	// payload. Empty means JSON null; a non-empty value must be valid JSON and
	// is stored byte-for-byte as the execution input, the execution payload, and
	// the start occurrence's input.
	Input string
	// Metadata is optional normalized trigger diagnostics. Empty means {}.
	// It must be a JSON object and is stored as JSONB.
	Metadata json.RawMessage
}

// WorkflowClaimRequest asks for up to Limit eligible executions. Owner and
// Instance are the claiming worker's stable identity and fresh process
// incarnation. Eligibility and the lease are computed from the database clock;
// callers cannot supply them. PublicationGeneration is required and fences the
// claim to one readiness epoch: a delivery produced for an older generation
// cannot claim work that has since been re-armed. A broker delivery must pass
// the generation it was published for; there is no unfenced execution claim.
// Recovery of an expired running lease is still a normal claim and must present
// the execution's current generation.
type WorkflowClaimRequest struct {
	Owner                 string
	Instance              string
	PublicationGeneration int64
	Limit                 int
}

// WorkflowExecutionFilter selects a stable, cursor-paginated execution list.
// The cursor is the (CreatedAt, ID) of the last row of the previous page.
type WorkflowExecutionFilter struct {
	App            string
	Workflow       string
	Statuses       []WorkflowExecutionStatus
	AfterCreatedAt time.Time
	AfterID        string
	Limit          int
}

// WorkflowStepOccurrence is one entry into one declared step. Entering a step
// creates a new row every time (including a loop revisit); Sequence is the
// execution's history event that created the occurrence. Non-task kinds are
// recorded exactly like task kinds. Input is the exact execution payload JSON at
// entry, captured once for the whole occurrence (never per attempt). Output is
// the exact task result JSON of the latest successful attempt by retry_cycle.
// A later cycle's success supersedes the prior output while earlier attempts
// remain inspectable; output is absent unless the occurrence itself is
// succeeded. OutputAttemptSequence is that attempt's sequence when a result is
// present, and HasOutput is true exactly when the result is present (an explicit
// JSON null is HasOutput with Output "null"). Switch decisions are represented
// by SelectedBranch, SelectedCase, and SelectedDefault rather than an output
// payload; SelectedBranch is derived from TransitionTo for switch steps.
// AttemptCount counts started physical invocations, including attempts later
// abandoned by lease recovery. FailureCount counts definitive handler failures
// for the current redrive cycle, so the task retry budget is compared against
// FailureCount and infrastructure recovery never consumes a retry. A future
// redrive increments the execution generation and resets this budget while
// preserving prior attempts.
type WorkflowStepOccurrence struct {
	ExecutionID           string               `json:"execution_id"`
	Sequence              int64                `json:"sequence"`
	Name                  string               `json:"name"`
	Kind                  app.WorkflowStepKind `json:"kind"`
	Status                WorkflowStepStatus   `json:"status"`
	EnteredAt             time.Time            `json:"entered_at"`
	UpdatedAt             time.Time            `json:"updated_at"`
	CompletedAt           time.Time            `json:"completed_at,omitzero"`
	WaitUntil             time.Time            `json:"wait_until,omitzero"`
	NextAttemptAt         time.Time            `json:"next_attempt_at,omitzero"`
	TransitionTo          string               `json:"transition_to,omitempty"`
	SelectedBranch        string               `json:"selected_branch,omitempty"`
	SelectedCase          int                  `json:"selected_case"`
	SelectedDefault       bool                 `json:"selected_default"`
	Input                 string               `json:"input"`
	OutputAttemptSequence int64                `json:"output_attempt_sequence,omitempty"`
	HasOutput             bool                 `json:"has_output"`
	Output                string               `json:"output,omitempty"`
	AttemptCount          int                  `json:"attempt_count"`
	FailureCount          int                  `json:"failure_count"`
	LastError             string               `json:"last_error,omitempty"`
}

// WorkflowTaskAttempt is one persisted physical task invocation. Sequence is the
// execution's shared history sequence of the attempt_started event that created
// the row; it is the stable, unique attempt reference callers settle by.
// StepSequence is the step occurrence ID (the step_entered event that created
// the occurrence), RetryCycle is the execution's redrive generation, and Attempt
// is the 1-based physical ordinal within (StepSequence, RetryCycle). The natural
// identity is (StepSequence, RetryCycle, Attempt); physical attempts keep
// advancing across infrastructure recovery, while the task retry budget counts
// only definitive failures. A retry cycle has at most one successful attempt, so
// a later cycle's success supersedes the occurrence's derived output without
// deleting or hiding earlier attempts. Result is exact JSON text when HasResult
// is true (an explicit JSON null is HasResult with Result "null"); it is never
// decoded or normalized. HasResult is derived from result IS NOT NULL and is
// never stored. Status abandoned means the outcome is unknown.
type WorkflowTaskAttempt struct {
	ExecutionID  string                    `json:"execution_id"`
	Sequence     int64                     `json:"sequence"`
	StepSequence int64                     `json:"step_sequence"`
	RetryCycle   int64                     `json:"retry_cycle"`
	Attempt      int                       `json:"attempt"`
	Status       WorkflowTaskAttemptStatus `json:"status"`
	StartedAt    time.Time                 `json:"started_at"`
	FinishedAt   time.Time                 `json:"finished_at,omitzero"`
	Duration     time.Duration             `json:"duration"`
	Error        string                    `json:"error,omitempty"`
	Result       string                    `json:"result,omitempty"`
	HasResult    bool                      `json:"has_result"`
	Metadata     json.RawMessage           `json:"metadata"`
}

// WorkflowTaskAttemptMetadata carries optional execution facts captured at the
// real handler start or settlement. Empty fields are omitted; state never
// invents values. Disposition is the caller's classification of a definitive
// failure (retry/exhausted); Outcome is the settled classification written by
// state (succeeded, retry, exhausted, or abandoned). An abandoned attempt has an
// abandoned outcome and no definitive failure disposition. Payloads/results stay
// in their TEXT columns, not here.
type WorkflowTaskAttemptMetadata struct {
	WorkerID      string `json:"worker_id,omitempty"`
	NodeID        string `json:"node_id,omitempty"`
	AppRevision   string `json:"app_revision,omitempty"`
	Fingerprint   string `json:"fingerprint,omitempty"`
	Runtime       string `json:"runtime,omitempty"`
	TraceID       string `json:"trace_id,omitempty"`
	CorrelationID string `json:"correlation_id,omitempty"`
	ErrorClass    string `json:"error_class,omitempty"`
	Disposition   string `json:"disposition,omitempty"`
	Outcome       string `json:"outcome,omitempty"`
}

// WorkflowTaskAttemptStart begins the next physical task attempt of the current
// task step. The attempt number is derived from the step occurrence, never
// supplied by the caller. It is not constrained by the definitive-failure retry
// budget: an attempt abandoned by lease recovery is retried at the same logical
// position until the execution deadline.
type WorkflowTaskAttemptStart struct {
	Fence        WorkflowFence
	StepSequence int64
	Metadata     WorkflowTaskAttemptMetadata
}

// WorkflowTaskAttemptSuccess records a successful task attempt and its exact
// result JSON. AttemptSequence is the stable physical attempt reference
// (workflow_task_attempts.sequence) returned by StartWorkflowTaskAttempt.
// Replaying the same settlement returns the committed attempt as a readback;
// a different result is rejected. Transitioning to the next step is a separate
// TransitionWorkflowStep call so a crash between the two leaves a recoverable
// succeeded occurrence instead of silently skipping a transition.
type WorkflowTaskAttemptSuccess struct {
	Fence           WorkflowFence
	AttemptSequence int64
	// Result is the exact captured result JSON. Runtime captures a handler with
	// no explicit return as the four-byte JSON null, so a successful settlement
	// always has a result: empty or invalid JSON is rejected, while the text
	// "null" is a captured JSON null rather than an absent result.
	Result   string
	Metadata WorkflowTaskAttemptMetadata
}

// WorkflowTaskAttemptFailure records a definitive failed task attempt.
// Disposition=retry parks the execution in retrying at database-now + the
// shared retry.Backoff schedule when the definitive-failure budget remains.
// Disposition=exhausted (or retry requested when this failure consumes the
// final allowed attempt) marks the occurrence failed while leaving the
// execution claimed and running, so the caller can take the task's catch
// transition or fail the workflow with TransitionWorkflowStep.
//
// Every recorded failure increments the occurrence's FailureCount. Abandoned
// attempts (lease recovery or deadline expiry) do not, so repeated
// infrastructure recovery at the same logical position never exhausts the
// budget.
//
// WorkflowTaskFailureDisposition is the caller's explicit classification of a
// failed task attempt. State derives the retry instant from the database clock
// and the shared retry.Backoff schedule; it never infers the disposition from
// error text.
type WorkflowTaskFailureDisposition string

const (
	WorkflowTaskFailureRetry     WorkflowTaskFailureDisposition = "retry"
	WorkflowTaskFailureExhausted WorkflowTaskFailureDisposition = "exhausted"
)

func (d WorkflowTaskFailureDisposition) valid() bool {
	return d == WorkflowTaskFailureRetry || d == WorkflowTaskFailureExhausted
}

type WorkflowTaskAttemptFailure struct {
	// AttemptSequence is the stable physical attempt reference
	// (workflow_task_attempts.sequence) returned by StartWorkflowTaskAttempt.
	AttemptSequence int64
	Fence           WorkflowFence
	Error           string
	Disposition     WorkflowTaskFailureDisposition
	Metadata        WorkflowTaskAttemptMetadata
}

// WorkflowStepTransition completes the current step. Exactly one of Next and
// Terminal is set. Next enters that declared step atomically; terminal finishes
// the execution. A failed occurrence may still transition to its catch step.
// LastError is the human-readable terminal detail; it is recorded only with
// Terminal and ignored for Next.
type WorkflowStepTransition struct {
	Fence        WorkflowFence
	StepSequence int64
	Next         string
	Terminal     WorkflowExecutionStatus
	LastError    string
	// SwitchCase is the selected zero-based switch case index. It is ignored
	// for non-switch steps and when SwitchDefault is true.
	SwitchCase int
	// SwitchDefault selects the switch's default destination.
	SwitchDefault bool
}

// WorkflowHistoryEventKind identifies one append-only execution history event.
type WorkflowHistoryEventKind string

const (
	WorkflowHistoryExecutionCreated   WorkflowHistoryEventKind = "execution_created"
	WorkflowHistoryExecutionReady     WorkflowHistoryEventKind = "execution_ready"
	WorkflowHistoryExecutionClaimed   WorkflowHistoryEventKind = "execution_claimed"
	WorkflowHistoryExecutionPublished WorkflowHistoryEventKind = "execution_published"
	WorkflowHistoryPublicationClaimed WorkflowHistoryEventKind = "publication_claimed"
	WorkflowHistoryPublicationRetry   WorkflowHistoryEventKind = "publication_retry"
	WorkflowHistoryExecutionReleased  WorkflowHistoryEventKind = "execution_released"
	WorkflowHistoryClaimRecovered     WorkflowHistoryEventKind = "claim_lease_recovered"
	WorkflowHistoryStepEntered        WorkflowHistoryEventKind = "step_entered"
	WorkflowHistoryWaitStarted        WorkflowHistoryEventKind = "wait_started"
	WorkflowHistoryStepCompleted      WorkflowHistoryEventKind = "step_completed"
	WorkflowHistoryStepFailed         WorkflowHistoryEventKind = "step_failed"
	WorkflowHistoryAttemptStarted     WorkflowHistoryEventKind = "attempt_started"
	WorkflowHistoryAttemptSucceeded   WorkflowHistoryEventKind = "attempt_succeeded"
	WorkflowHistoryAttemptFailed      WorkflowHistoryEventKind = "attempt_failed"
	WorkflowHistoryRetryScheduled     WorkflowHistoryEventKind = "retry_scheduled"
	WorkflowHistoryExecutionSucceeded WorkflowHistoryEventKind = "execution_succeeded"
	WorkflowHistoryExecutionFailed    WorkflowHistoryEventKind = "execution_failed"
	WorkflowHistoryExecutionCancelled WorkflowHistoryEventKind = "execution_cancelled"
	WorkflowHistoryExecutionTimedOut  WorkflowHistoryEventKind = "execution_timed_out"
)

// WorkflowHistoryEvent is one append-only row from workflow_history. Sequence is
// the history EVENT ID. StepSequence is the occurrence ID (the step_entered
// event that created the occurrence); it is zero for execution-wide events and
// differs from Sequence whenever a later event concerns that occurrence.
// Details holds structured, normalized event facts (next branch, wait/deadline
// instants, lease facts). Exact payloads and task results stay in the execution
// payload and occurrence/attempt TEXT columns rather than being copied here.
type WorkflowHistoryEvent struct {
	ExecutionID  string                   `json:"execution_id"`
	Sequence     int64                    `json:"sequence"`
	Event        WorkflowHistoryEventKind `json:"event"`
	StepSequence int64                    `json:"step_sequence,omitempty"`
	StepName     string                   `json:"step_name,omitempty"`
	StepKind     app.WorkflowStepKind     `json:"step_kind,omitempty"`
	Attempt      int                      `json:"attempt,omitempty"`
	Status       string                   `json:"status,omitempty"`
	Message      string                   `json:"message,omitempty"`
	Details      json.RawMessage          `json:"details"`
	OccurredAt   time.Time                `json:"occurred_at"`
}

// DefaultWorkflowListLimit and MaxWorkflowListLimit bound operator list reads.
const (
	DefaultWorkflowListLimit = 50
	MaxWorkflowListLimit     = 500
)

// WorkflowDueCursor is the (eligible_at, id) position after the last row of a
// due-work page. An empty cursor starts at the beginning.
type WorkflowDueCursor struct {
	EligibleAt time.Time
	ID         string
}

// WorkflowRetention is the recommended terminal-execution retention. It is a
// policy constant only: state never deletes execution history automatically.
// A worker/operator calls PruneWorkflowExecutions with an explicit cutoff.
const WorkflowRetention = 30 * 24 * time.Hour

// Workflow persistence errors. They are stable, comparable sentinels for
// callers; database failures wrap their PostgreSQL cause instead.
var (
	ErrWorkflowNotFound          = errors.New("workflow execution not found")
	ErrWorkflowFence             = errors.New("workflow execution claim fence is stale")
	ErrWorkflowTerminal          = errors.New("workflow execution is terminal")
	ErrWorkflowNotRunning        = errors.New("workflow execution is not running")
	ErrWorkflowNotDue            = errors.New("workflow execution is not yet due")
	ErrWorkflowAlreadyStarted    = errors.New("workflow execution has already started")
	ErrWorkflowInvalidState      = errors.New("workflow execution is in an invalid state for this transition")
	ErrWorkflowStepTerminal      = errors.New("workflow step occurrence is terminal")
	ErrWorkflowStepNotCurrent    = errors.New("workflow step occurrence is not the current step")
	ErrWorkflowAttemptInProgress = errors.New("workflow task attempt is already running")
	ErrWorkflowAttemptNotRunning = errors.New("workflow task attempt is not running")
	ErrWorkflowAttemptsExhausted = errors.New("workflow task retry budget is exhausted")
	ErrWorkflowReplayMismatch    = errors.New("workflow replay does not match the committed outcome")
	ErrWorkflowStepLimit         = errors.New("workflow execution step-entry limit reached")
	ErrWorkflowDeadline          = errors.New("workflow execution deadline exceeded")
	ErrWorkflowClaimExpired      = errors.New("workflow execution claim lease expired")
)

// WorkflowClaimExpiredError is the typed stale-authority result returned when a
// claim-bound operation presents a token whose lease has already expired. A
// settlement that obtains the row lock after expiry is rejected even if no
// reclaimer has claimed the row yet.
type WorkflowClaimExpiredError struct {
	ExecutionID string
	ClaimToken  int64
	LeaseUntil  time.Time
	Now         time.Time
}

func (e *WorkflowClaimExpiredError) Error() string {
	return fmt.Sprintf("%s: %s (token=%d lease_until=%s now=%s)",
		e.ExecutionID, ErrWorkflowClaimExpired.Error(), e.ClaimToken,
		e.LeaseUntil.UTC().Format(time.RFC3339Nano),
		e.Now.UTC().Format(time.RFC3339Nano))
}

func (e *WorkflowClaimExpiredError) Is(target error) bool {
	return target == ErrWorkflowClaimExpired
}

// newWorkflowExecutionID returns a random 128-bit execution identifier. It is
// only a surrogate key: trigger deduplication uses (app, trigger kind, trigger
// identity), so a deduplicated insertion never depends on this value.
func newWorkflowExecutionID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate workflow execution ID: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// marshalWorkflowDefinition returns the normalized definition JSON produced by
// app.Workflow's existing MarshalJSON (which sorts steps and preserves switch
// case order). The encoded text is the immutable snapshot stored on the
// execution; state does not keep a separate hash because nothing consumes one.
func marshalWorkflowDefinition(def app.Workflow) (string, error) {
	if strings.TrimSpace(def.Name) == "" {
		return "", fmt.Errorf("workflow definition: name is required")
	}
	if strings.TrimSpace(def.Start) == "" {
		return "", fmt.Errorf("workflow definition %q: start is required", def.Name)
	}
	if len(def.Steps) == 0 {
		return "", fmt.Errorf("workflow definition %q: steps are required", def.Name)
	}
	encoded, err := json.Marshal(def)
	if err != nil {
		return "", fmt.Errorf("marshal workflow definition %q: %w", def.Name, err)
	}
	var round app.Workflow
	if err := json.Unmarshal(encoded, &round); err != nil {
		return "", fmt.Errorf("normalize workflow definition %q: %w", def.Name, err)
	}
	return string(encoded), nil
}

// normalizeWorkflowJSONText validates exact JSON text and supplies a caller's
// empty-value fallback. It never compresses, reorders, or re-encodes the text.
func normalizeWorkflowJSONText(value, fallback string) (string, error) {
	if value == "" {
		value = fallback
	}
	if !json.Valid([]byte(value)) {
		return "", fmt.Errorf("invalid JSON text")
	}
	return value, nil
}

// normalizeWorkflowMetadata validates optional JSONB metadata as an object.
func normalizeWorkflowMetadata(raw json.RawMessage) (string, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return "{}", nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		return "", fmt.Errorf("metadata must be a JSON object: %w", err)
	}
	if object == nil {
		return "", fmt.Errorf("metadata must be a JSON object")
	}
	return string(raw), nil
}

// validateWorkflowCreate validates and normalizes one insertion. It never
// re-parses a template: Definition is expected to be the already validated graph
// the caller loaded from /apps.
func validateWorkflowCreate(in WorkflowExecutionCreate) (string, string, string, error) {
	appName := strings.TrimSpace(in.App)
	workflowName := strings.TrimSpace(in.Workflow)
	if appName == "" {
		return "", "", "", fmt.Errorf("workflow execution: app is required")
	}
	if workflowName == "" {
		return "", "", "", fmt.Errorf("workflow execution: workflow is required")
	}
	if in.Definition.Name != workflowName {
		return "", "", "", fmt.Errorf(
			"workflow execution: definition name %q does not match workflow %q",
			in.Definition.Name, workflowName)
	}
	if !in.Trigger.Kind.valid() {
		return "", "", "", fmt.Errorf(
			"workflow execution: invalid trigger kind %q", in.Trigger.Kind)
	}
	if strings.TrimSpace(in.Trigger.Identity) == "" {
		return "", "", "", fmt.Errorf("workflow execution: trigger identity is required")
	}
	definition, err := marshalWorkflowDefinition(in.Definition)
	if err != nil {
		return "", "", "", err
	}
	input, err := normalizeWorkflowJSONText(in.Input, "null")
	if err != nil {
		return "", "", "", fmt.Errorf("workflow execution input: %w", err)
	}
	metadata, err := normalizeWorkflowMetadata(in.Metadata)
	if err != nil {
		return "", "", "", fmt.Errorf("workflow execution: %w", err)
	}
	return definition, input, metadata, nil
}

func validateWorkflowJSONResult(result string) (string, error) {
	if result == "" {
		return "", fmt.Errorf("workflow task result is required")
	}
	if !json.Valid([]byte(result)) {
		return "", fmt.Errorf("workflow task result is not valid JSON")
	}
	return result, nil
}

func validateClaimRequest(req WorkflowClaimRequest) error {
	if strings.TrimSpace(req.Owner) == "" {
		return fmt.Errorf("workflow claim: owner is required")
	}
	if strings.TrimSpace(req.Instance) == "" {
		return fmt.Errorf("workflow claim: instance is required")
	}
	if req.Limit <= 0 {
		return fmt.Errorf("workflow claim: limit must be positive")
	}
	if req.PublicationGeneration <= 0 {
		return fmt.Errorf("workflow claim: publication generation must be positive")
	}
	return nil
}

func validateWorkflowFence(fence WorkflowFence) error {
	if strings.TrimSpace(fence.ExecutionID) == "" {
		return fmt.Errorf("workflow fence: execution ID is required")
	}
	if fence.ClaimToken <= 0 {
		return fmt.Errorf("workflow fence: claim token must be positive")
	}
	return nil
}

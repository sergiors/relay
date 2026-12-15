package nats

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"relay/internal/invocation"
)

const (
	// stateSchemaVersion versions the JSON document stored under each delivery
	// key. A record with any other version is rejected rather than interpreted.
	stateSchemaVersion = 1
	// stateKeyPrefix namespaces Relay-owned delivery records. Bucket names are
	// operator-owned; keys are Relay-owned.
	stateKeyPrefix = "inv.v1"
)

// statePhase is the persisted lifecycle phase of one invocation. Deadlines are
// integer Unix milliseconds and tokens are opaque claim identities.
type statePhase string

const (
	phaseRunning   statePhase = "running"
	phaseFailed    statePhase = "failed"
	phaseComplete  statePhase = "complete"
	phaseExhausted statePhase = "exhausted"
)

// stateRecord is the single durable document of one NATS delivery. All
// invocations matched by the message, the one-time classification claim, the
// pinned schedule descriptor, any reserved schedule rejection, and trace
// lineages share this record, so each mutation is one revision CAS.
type stateRecord struct {
	Schema      int                          `json:"schema"`
	Classified  bool                         `json:"classified,omitempty"`
	Descriptor  *stateDescriptor             `json:"descriptor,omitempty"`
	Rejection   invocation.ScheduleRejection `json:"rejection,omitempty"`
	Invocations map[string]stateInvocation   `json:"invocations,omitempty"`
	Traces      map[string]string            `json:"traces,omitempty"`
	// SettlementAuthorized is the durable, monotonic authorization to settle
	// this delivery. It is never broker settlement proof: the source ACK is a
	// separate operation, so the settlement inspector remains unsupported.
	SettlementAuthorized bool `json:"settlement_authorized,omitempty"`
}

type stateInvocation struct {
	Attempt        int        `json:"attempt"`
	Token          string     `json:"token,omitempty"`
	Phase          statePhase `json:"phase"`
	DeadlineMillis int64      `json:"deadline_ms,omitempty"`
}

type stateDescriptor struct {
	Schedule      string `json:"schedule"`
	Handler       string `json:"handler"`
	TimeoutMillis int64  `json:"timeout_ms"`
	Retries       int    `json:"retries"`
}

func emptyStateRecord() stateRecord {
	return stateRecord{
		Schema:      stateSchemaVersion,
		Invocations: make(map[string]stateInvocation),
		Traces:      make(map[string]string),
	}
}

// invocationStateKey is the deterministic, injective key of one delivery's
// durable record. Stream and consumer names are hex-encoded so separators and
// arbitrary name characters cannot alias two scopes; an empty component becomes
// "-" (hex output never contains a dash). The stream sequence is the decimal
// JetStream sequence.
func invocationStateKey(identity MessageIdentity) string {
	return stateKeyPrefix + "." +
		encodeStateKeyPart(identity.Stream) + "." +
		encodeStateKeyPart(identity.Consumer) + "." +
		strconv.FormatUint(identity.Sequence, 10)
}

func encodeStateKeyPart(value string) string {
	if value == "" {
		return "-"
	}
	return hex.EncodeToString([]byte(value))
}

func encodeStateRecord(record stateRecord) ([]byte, error) {
	record.Schema = stateSchemaVersion
	data, err := json.Marshal(record)
	if err != nil {
		return nil, fmt.Errorf("nats: encode invocation state: %w", err)
	}
	return data, nil
}

// decodeStateRecord parses and validates one record. Unknown fields, an unknown
// schema version, trailing JSON, and malformed lifecycle values are all errors:
// state must never be silently misinterpreted.
func decodeStateRecord(data []byte) (stateRecord, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var record stateRecord
	if err := decoder.Decode(&record); err != nil {
		return stateRecord{}, fmt.Errorf("nats: decode invocation state: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return stateRecord{}, fmt.Errorf("nats: decode invocation state: trailing data")
	}
	if record.Invocations == nil {
		record.Invocations = make(map[string]stateInvocation)
	}
	if record.Traces == nil {
		record.Traces = make(map[string]string)
	}
	if err := record.validate(); err != nil {
		return stateRecord{}, err
	}
	return record, nil
}

func (record stateRecord) validate() error {
	if record.Schema != stateSchemaVersion {
		return fmt.Errorf(
			"nats: invocation state schema %d is unsupported (want %d)",
			record.Schema, stateSchemaVersion)
	}
	if record.Rejection < invocation.ScheduleRejectionNone ||
		record.Rejection > invocation.ScheduleRejectionInvalid {
		return fmt.Errorf("nats: invocation state has unknown rejection %d", record.Rejection)
	}
	if record.Descriptor != nil {
		if record.Descriptor.Schedule == "" || record.Descriptor.Handler == "" {
			return fmt.Errorf("nats: invocation state has a descriptor without schedule or handler")
		}
		if record.Descriptor.TimeoutMillis < 0 || record.Descriptor.Retries < 0 {
			return fmt.Errorf("nats: invocation state has a negative descriptor timeout or retries")
		}
		if record.Descriptor.TimeoutMillis > int64(math.MaxInt64/time.Millisecond) {
			return fmt.Errorf("nats: invocation state descriptor timeout overflows")
		}
	}
	for name, entry := range record.Invocations {
		if name == "" {
			return fmt.Errorf("nats: invocation state has an empty invocation name")
		}
		switch entry.Phase {
		case phaseRunning, phaseFailed:
			if entry.Attempt < 1 || entry.Token == "" || entry.DeadlineMillis < 0 {
				return fmt.Errorf(
					"nats: invocation state %q has an invalid active marker", name)
			}
		case phaseExhausted:
			if entry.Attempt < 1 || entry.Token == "" {
				return fmt.Errorf(
					"nats: invocation state %q has an invalid exhausted marker", name)
			}
		case phaseComplete:
			if entry.Attempt < 0 || entry.DeadlineMillis < 0 {
				return fmt.Errorf(
					"nats: invocation state %q has an invalid complete marker", name)
			}
		default:
			return fmt.Errorf(
				"nats: invocation state %q has unknown phase %q", name, entry.Phase)
		}
	}
	for name, lineage := range record.Traces {
		if name == "" || lineage == "" {
			return fmt.Errorf("nats: invocation state has an empty trace reference")
		}
	}
	if record.SettlementAuthorized {
		if record.Descriptor != nil && len(record.Invocations) == 0 {
			return fmt.Errorf(
				"nats: settlement-authorized invocation state has a descriptor without a terminal invocation")
		}
		if len(record.Invocations) == 0 && !record.Classified &&
			record.Rejection == invocation.ScheduleRejectionNone {
			return fmt.Errorf(
				"nats: settlement-authorized invocation state has no classification or schedule rejection evidence")
		}
		for name, entry := range record.Invocations {
			if entry.Phase == phaseRunning || entry.Phase == phaseFailed {
				return fmt.Errorf(
					"nats: settlement-authorized invocation state %q still has an active marker",
					name)
			}
		}
	}
	return nil
}

func descriptorFromState(state *stateDescriptor) invocation.ScheduleDescriptor {
	if state == nil {
		return invocation.ScheduleDescriptor{}
	}
	return invocation.ScheduleDescriptor{
		Schedule: state.Schedule,
		Handler:  state.Handler,
		Timeout:  time.Duration(state.TimeoutMillis) * time.Millisecond,
		Retries:  state.Retries,
	}
}

func stateDescriptorFromInvocation(
	desc invocation.ScheduleDescriptor,
) *stateDescriptor {
	timeout := desc.Timeout.Milliseconds()
	if timeout < 0 {
		timeout = 0
	}
	retries := desc.Retries
	if retries < 0 {
		retries = 0
	}
	return &stateDescriptor{
		Schedule:      desc.Schedule,
		Handler:       desc.Handler,
		TimeoutMillis: timeout,
		Retries:       retries,
	}
}

// exhaustedInvocations converts terminal exhausted markers into the runner's
// per-invocation attribution. A field without a usable "<app>/<handler>"
// identity is skipped, matching the Redis adapter's conservative behavior.
func exhaustedInvocations(record *stateRecord) []invocation.ExhaustedInvocation {
	out := make([]invocation.ExhaustedInvocation, 0)
	for name, entry := range record.Invocations {
		if entry.Phase != phaseExhausted {
			continue
		}
		app, handler, ok := strings.Cut(name, "/")
		if !ok || app == "" || handler == "" || entry.Attempt < 1 {
			continue
		}
		out = append(out, invocation.ExhaustedInvocation{
			App: app, Handler: handler, Attempts: entry.Attempt,
		})
	}
	return out
}

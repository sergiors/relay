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
	// Version 2 binds every acknowledgment intent and evidence document to the
	// resource generation of the delivery.
	stateSchemaVersion = 2
	// stateKeyPrefix namespaces Relay-owned delivery records and versions their
	// key grammar. Bucket names are operator-owned; keys are Relay-owned. Grammar
	// version 2 embeds the stream and consumer generation, so a sequence reused
	// by a recreated resource is a different record rather than an older one.
	stateKeyPrefix = "inv.v2"
)

// stateDLQPersistence is the durable proof of whether a delivery persisted
// dead-letter rows. The zero value is unproven and never authorizes skipping the
// settlement mark.
type stateDLQPersistence string

const (
	stateDLQUnproven stateDLQPersistence = ""
	stateDLQNone     stateDLQPersistence = "none"
	stateDLQRows     stateDLQPersistence = "rows"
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
	// this delivery. It permits, but never proves, the source ACK.
	SettlementAuthorized bool `json:"settlement_authorized,omitempty"`
	// DLQPersistence records whether settlement must mark PostgreSQL dead-letter
	// rows. "rows" means rows were persisted for this delivery; "none" proves no
	// rows were persisted and lets settlement skip the mark. Empty is an
	// record without that proof, so settlement still marks conservatively.
	DLQPersistence stateDLQPersistence `json:"dlq_persistence,omitempty"`
	// AckIntent records the exact delivery attempt Relay is about to
	// acknowledge. It is written before the ACK is sent, so a lost
	// acknowledgment reply can later be resolved against the consumer's
	// acknowledgment floor instead of being inferred.
	AckIntent *stateAckIntent `json:"ack_intent,omitempty"`
	// AckEvidence records confirmed broker settlement. It is written only after
	// JetStream confirms the ACK or its acknowledgment floor proves it.
	AckEvidence *stateAckEvidence `json:"ack_evidence,omitempty"`
}

// stateAckIntent binds an acknowledgment attempt to the exact transport
// identity observed on the acquired handle, including the resource generation.
// ConsumerSequence is the earliest attempt observed for the delivery: it is
// lowered, never raised, before an older handle acknowledges. The floor proof is
// therefore tied to a real attempted delivery, while any confirmed attempt at or
// above it can establish evidence without depending on a later attempt that may
// never be sent.
type stateAckIntent struct {
	Stream               string `json:"stream"`
	Consumer             string `json:"consumer"`
	StreamCreatedNanos   int64  `json:"stream_created_nanos"`
	ConsumerCreatedNanos int64  `json:"consumer_created_nanos"`
	StreamSequence       uint64 `json:"stream_sequence"`
	ConsumerSequence     uint64 `json:"consumer_sequence"`
}

// stateAckEvidence is the durable proof that one delivery is settled. proof
// records how it was established, never an inferred outcome. ConsumerSequence
// never precedes the intent's recorded attempt, so durable evidence cannot
// contradict the intent it belongs to.
type stateAckEvidence struct {
	Stream               string          `json:"stream"`
	Consumer             string          `json:"consumer"`
	StreamCreatedNanos   int64           `json:"stream_created_nanos"`
	ConsumerCreatedNanos int64           `json:"consumer_created_nanos"`
	StreamSequence       uint64          `json:"stream_sequence"`
	ConsumerSequence     uint64          `json:"consumer_sequence"`
	Proof                SettlementProof `json:"proof"`
	AckedAtMillis        int64           `json:"acked_at_ms"`
}

// matchesDelivery reports whether the intent describes identity. The consumer
// sequence is deliberately not compared: a stale handle and a later
// redelivery target the same logical delivery.
func (intent stateAckIntent) matchesDelivery(identity MessageIdentity) bool {
	return intent.Stream == identity.Stream &&
		intent.Consumer == identity.Consumer &&
		intent.StreamCreatedNanos == identity.Generation.StreamCreatedNanos &&
		intent.ConsumerCreatedNanos == identity.Generation.ConsumerCreatedNanos &&
		intent.StreamSequence == identity.Sequence
}

// validateScope rejects an intent or evidence document that cannot identify a
// delivery attempt in one resource generation.
func (intent stateAckIntent) validateScope() error {
	if intent.Stream == "" || intent.Consumer == "" {
		return fmt.Errorf("nats: acknowledgment intent has an incomplete stream or consumer")
	}
	if intent.StreamCreatedNanos <= 0 || intent.ConsumerCreatedNanos <= 0 {
		return fmt.Errorf("nats: acknowledgment intent has no resource generation")
	}
	if intent.StreamSequence == 0 || intent.ConsumerSequence == 0 {
		return fmt.Errorf("nats: acknowledgment intent has a zero sequence")
	}
	return nil
}

func (evidence stateAckEvidence) validateScope() error {
	if evidence.Stream == "" || evidence.Consumer == "" {
		return fmt.Errorf("nats: acknowledgment evidence has an incomplete stream or consumer")
	}
	if evidence.StreamCreatedNanos <= 0 || evidence.ConsumerCreatedNanos <= 0 {
		return fmt.Errorf("nats: acknowledgment evidence has no resource generation")
	}
	if evidence.StreamSequence == 0 || evidence.ConsumerSequence == 0 {
		return fmt.Errorf("nats: acknowledgment evidence has a zero sequence")
	}
	if !evidence.Proof.validForEvidence() {
		return fmt.Errorf("nats: acknowledgment evidence has unknown proof %q", evidence.Proof)
	}
	if evidence.AckedAtMillis < 0 {
		return fmt.Errorf("nats: acknowledgment evidence has a negative time")
	}
	return nil
}

// matchesDelivery reports whether the evidence belongs to identity.
func (evidence stateAckEvidence) matchesDelivery(identity MessageIdentity) bool {
	return evidence.Stream == identity.Stream &&
		evidence.Consumer == identity.Consumer &&
		evidence.StreamCreatedNanos == identity.Generation.StreamCreatedNanos &&
		evidence.ConsumerCreatedNanos == identity.Generation.ConsumerCreatedNanos &&
		evidence.StreamSequence == identity.Sequence
}

type stateInvocation struct {
	Attempt        int        `json:"attempt"`
	Token          string     `json:"token,omitempty"`
	Phase          statePhase `json:"phase"`
	DeadlineMillis int64      `json:"deadline_ms,omitempty"`
	// DeploymentGeneration records the deployment generation of the matching
	// view that admitted this marker (0 for local/standalone or legacy state).
	// Retirement refuses markers admitted by a generation newer than the
	// settlement snapshot's attested generation.
	DeploymentGeneration        int64 `json:"deployment_generation"`
	deploymentGenerationPresent bool
}

func (entry *stateInvocation) UnmarshalJSON(data []byte) error {
	type wire stateInvocation
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var decoded wire
	if err := decoder.Decode(&decoded); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("trailing invocation data")
		}
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	generation, ok := fields["deployment_generation"]
	if !ok || bytes.Equal(bytes.TrimSpace(generation), []byte("null")) {
		return errors.New("deployment_generation is required")
	}
	*entry = stateInvocation(decoded)
	entry.deploymentGenerationPresent = true
	return nil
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
// "-" (hex output never contains a dash). Both resource generation components
// are encoded so a sequence reused by a recreated stream or consumer addresses
// a new record, and the stream sequence is the decimal JetStream sequence.
func invocationStateKey(identity MessageIdentity) string {
	return stateKeyPrefix + "." +
		encodeStateKeyPart(identity.Stream) + "." +
		encodeStateKeyPart(identity.Consumer) + "." +
		encodeStateKeyNanos(identity.Generation.StreamCreatedNanos) + "." +
		encodeStateKeyNanos(identity.Generation.ConsumerCreatedNanos) + "." +
		strconv.FormatUint(identity.Sequence, 10)
}

func encodeStateKeyPart(value string) string {
	if value == "" {
		return "-"
	}
	return hex.EncodeToString([]byte(value))
}

// encodeStateKeyNanos encodes one positive resource generation component as
// lowercase hex. An unknown generation is encoded as "0", which parsing rejects:
// without both generation components a key cannot be bound to a resource
// generation.
func encodeStateKeyNanos(nanos int64) string {
	if nanos <= 0 {
		return "0"
	}
	return strconv.FormatInt(nanos, 16)
}

// parseInvocationStateKey decodes a Relay delivery key back into its identity.
// It accepts only keys this package wrote: the prefix, two encoded names, two
// known generation components, and a non-zero decimal sequence, re-encoded exactly.
// A foreign, malformed, legacy, generation-less, or non-canonical key fails
// closed, so cleanup cannot expire data it cannot bind to one delivery of one
// resource generation.
func parseInvocationStateKey(key string) (MessageIdentity, error) {
	rest, ok := strings.CutPrefix(key, stateKeyPrefix+".")
	if !ok {
		return MessageIdentity{}, fmt.Errorf(
			"nats: invocation state key %q has no delivery prefix", key)
	}
	streamPart, rest, ok := strings.Cut(rest, ".")
	if !ok {
		return MessageIdentity{}, fmt.Errorf(
			"nats: invocation state key %q is incomplete", key)
	}
	consumerPart, rest, ok := strings.Cut(rest, ".")
	if !ok {
		return MessageIdentity{}, fmt.Errorf(
			"nats: invocation state key %q is incomplete", key)
	}
	streamCreatedPart, rest, ok := strings.Cut(rest, ".")
	if !ok {
		return MessageIdentity{}, fmt.Errorf(
			"nats: invocation state key %q is incomplete", key)
	}
	consumerCreatedPart, sequencePart, ok := strings.Cut(rest, ".")
	if !ok || strings.Contains(sequencePart, ".") {
		return MessageIdentity{}, fmt.Errorf(
			"nats: invocation state key %q is incomplete", key)
	}
	stream, err := decodeStateKeyPart(streamPart)
	if err != nil {
		return MessageIdentity{}, err
	}
	consumer, err := decodeStateKeyPart(consumerPart)
	if err != nil {
		return MessageIdentity{}, err
	}
	streamCreated, err := parseStateKeyNanos(streamCreatedPart)
	if err != nil {
		return MessageIdentity{}, fmt.Errorf(
			"nats: invocation state key %q has an invalid stream generation: %w",
			key, err)
	}
	consumerCreated, err := parseStateKeyNanos(consumerCreatedPart)
	if err != nil {
		return MessageIdentity{}, fmt.Errorf(
			"nats: invocation state key %q has an invalid consumer generation: %w",
			key, err)
	}
	sequence, err := strconv.ParseUint(sequencePart, 10, 64)
	if err != nil || sequence == 0 {
		return MessageIdentity{}, fmt.Errorf(
			"nats: invocation state key %q has an invalid sequence", key)
	}
	identity := MessageIdentity{
		Stream:   stream,
		Consumer: consumer,
		Sequence: sequence,
		Generation: ResourceGeneration{
			StreamCreatedNanos:   streamCreated,
			ConsumerCreatedNanos: consumerCreated,
		},
	}
	if !identity.valid() {
		return MessageIdentity{}, fmt.Errorf(
			"nats: invocation state key %q is missing its stream, consumer, sequence, or resource generation",
			key)
	}
	if invocationStateKey(identity) != key {
		return MessageIdentity{}, fmt.Errorf(
			"nats: invocation state key %q is not canonical", key)
	}
	return identity, nil
}

func decodeStateKeyPart(value string) (string, error) {
	if value == "-" {
		return "", nil
	}
	decoded, err := hex.DecodeString(value)
	if err != nil {
		return "", fmt.Errorf("nats: invocation state key component %q: %w", value, err)
	}
	return string(decoded), nil
}

func parseStateKeyNanos(value string) (int64, error) {
	nanos, err := strconv.ParseInt(value, 16, 64)
	if err != nil || nanos <= 0 {
		return 0, errors.New("generation component is not a positive hex value")
	}
	return nanos, nil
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
		if !entry.deploymentGenerationPresent || entry.DeploymentGeneration < 0 {
			return fmt.Errorf(
				"nats: invocation state %q has an invalid deployment generation", name)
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
	switch record.DLQPersistence {
	case stateDLQUnproven, stateDLQNone, stateDLQRows:
	default:
		return fmt.Errorf(
			"nats: invocation state has unknown dead-letter persistence %q",
			record.DLQPersistence)
	}
	if record.DLQPersistence != stateDLQUnproven &&
		!record.SettlementAuthorized {
		return fmt.Errorf(
			"nats: invocation state has dead-letter persistence without settlement authorization")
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
	if record.AckIntent != nil {
		if !record.SettlementAuthorized {
			return fmt.Errorf(
				"nats: invocation state has an acknowledgment intent without settlement authorization")
		}
		if err := record.AckIntent.validateScope(); err != nil {
			return err
		}
	}
	if record.AckEvidence != nil {
		if err := record.AckEvidence.validateScope(); err != nil {
			return err
		}
		if record.AckIntent == nil {
			return fmt.Errorf(
				"nats: invocation state has acknowledgment evidence without an intent")
		}
		if !record.AckEvidence.matchesDelivery(MessageIdentity{
			Stream:   record.AckIntent.Stream,
			Consumer: record.AckIntent.Consumer,
			Sequence: record.AckIntent.StreamSequence,
			Generation: ResourceGeneration{
				StreamCreatedNanos:   record.AckIntent.StreamCreatedNanos,
				ConsumerCreatedNanos: record.AckIntent.ConsumerCreatedNanos,
			},
		}) {
			return fmt.Errorf(
				"nats: invocation state acknowledgment evidence does not belong to its intent")
		}
		if record.AckEvidence.ConsumerSequence < record.AckIntent.ConsumerSequence {
			return fmt.Errorf(
				"nats: invocation state acknowledgment evidence precedes its intent")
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

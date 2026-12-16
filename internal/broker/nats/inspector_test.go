package nats

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/delivery"
	"relay/internal/testutil"
)

// fakeInvocationStore resolves the fixture state store for inspection.
type fakeInvocationStore struct {
	store stateStore
	err   error
	calls atomic.Int64
}

func (f *fakeInvocationStore) stateStore(context.Context) (stateStore, error) {
	f.calls.Add(1)
	return f.store, f.err
}

func (f *fakeInvocationStore) callCount() int64 {
	return f.calls.Load()
}

// failingGetStore makes every record read fail.
type failingGetStore struct {
	*fakeStateStore
	err error
}

func (s failingGetStore) get(context.Context, string) ([]byte, uint64, error) {
	return nil, 0, s.err
}

func newTestInspector(
	store stateStore, floor ackFloorSource,
) (*DeliveryInspector, *fakeInvocationStore) {
	provider := &fakeInvocationStore{store: store}
	inspector := newDeliveryInspector(
		Config{Stream: "events", Consumer: "relay"},
		testutil.DiscardLogger(), provider, floor,
	)
	inspector.now = func() time.Time { return settlementTestNow }
	return inspector, provider
}

func TestDeliveryInspectorRejectsForeignOrMalformedIdentity(t *testing.T) {
	identity := settlementTestIdentity(42)
	provider := &fakeInvocationStore{store: newFakeStateStore()}
	inspector := newDeliveryInspector(
		Config{Stream: "events", Consumer: "relay"},
		testutil.DiscardLogger(), provider, &fakeAckFloor{},
	)
	tests := map[string][3]string{
		"empty source":     {"", "relay", identity.String()},
		"empty group":      {"events", "", identity.String()},
		"empty message id": {"events", "relay", ""},
		"foreign source":   {"other", "relay", identity.String()},
		"foreign group":    {"events", "other", identity.String()},
		"unscoped id":      {"events", "relay", "42"},
		"zero sequence":    {"events", "relay", `"events":"relay":1:2:0`},
		"trailing data":    {"events", "relay", `"events":"relay":1:2:42x`},
		"wrong id source":  {"events", "relay", `"other":"relay":1:2:42`},
		"wrong id group":   {"events", "relay", `"events":"other":1:2:42`},
		"non canonical":    {"events", "relay", `"\u0065vents":"relay":1:2:42`},
		"no generation":    {"events", "relay", `"events":"relay":42`},
		"zero generation":  {"events", "relay", `"events":"relay":0:2:42`},
		"negative generation": {
			"events", "relay", `"events":"relay":-1:2:42`,
		},
		"extra component": {
			"events", "relay", `"events":"relay":1:2:42:7`,
		},
	}
	for name, args := range tests {
		t.Run(name, func(t *testing.T) {
			disposition, err := inspector.Inspect(
				t.Context(), args[0], args[1], args[2])
			if err == nil {
				t.Fatalf("Inspect(%q, wait an error) = %v, want a refusal",
					args, disposition)
			}
			if disposition != delivery.Unknown {
				t.Fatalf("Inspect disposition = %v, want Unknown", disposition)
			}
		})
	}
	if provider.callCount() != 0 {
		t.Fatalf("state store was resolved %d times for rejected identities",
			provider.callCount())
	}
}

func TestDeliveryInspectorReportsUnknownWithoutAcknowledgmentEvidence(t *testing.T) {
	identity := settlementTestIdentity(43)

	t.Run("missing record", func(t *testing.T) {
		store := newFakeStateStore()
		floor := &fakeAckFloor{}
		inspector, _ := newTestInspector(store, floor)
		disposition, err := inspector.Inspect(
			t.Context(), identity.Stream, identity.Consumer, identity.String())
		if err != nil || disposition != delivery.Unknown {
			t.Fatalf("Inspect = (%v, %v), want Unknown without error",
				disposition, err)
		}
		if floor.callCount() != 0 {
			t.Fatalf("acknowledgment floor read %d times without an intent",
				floor.callCount())
		}
	})

	t.Run("unauthorized record", func(t *testing.T) {
		store := newFakeStateStore()
		if err := store.createRecord(identity, stateRecord{Classified: true}); err != nil {
			t.Fatalf("seed record: %v", err)
		}
		floor := &fakeAckFloor{}
		inspector, _ := newTestInspector(store, floor)
		disposition, err := inspector.Inspect(
			t.Context(), identity.Stream, identity.Consumer, identity.String())
		if err != nil || disposition != delivery.Unknown {
			t.Fatalf("Inspect = (%v, %v), want Unknown without error",
				disposition, err)
		}
	})

	t.Run("authorized without intent", func(t *testing.T) {
		store := newFakeStateStore()
		seedAuthorizedRecord(t, store, identity)
		floor := &fakeAckFloor{}
		inspector, _ := newTestInspector(store, floor)
		disposition, err := inspector.Inspect(
			t.Context(), identity.Stream, identity.Consumer, identity.String())
		if err != nil || disposition != delivery.Unknown {
			t.Fatalf("Inspect = (%v, %v), want Unknown without an ACK attempt",
				disposition, err)
		}
		if floor.callCount() != 0 {
			t.Fatalf("acknowledgment floor read %d times without an intent",
				floor.callCount())
		}
	})

	t.Run("floor does not cover the attempt", func(t *testing.T) {
		store := newFakeStateStore()
		if err := store.createRecord(identity, stateRecord{
			Classified:           true,
			SettlementAuthorized: true,
			AckIntent: &stateAckIntent{
				Stream: identity.Stream, Consumer: identity.Consumer,
				StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
				ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
				StreamSequence:       identity.Sequence, ConsumerSequence: 5,
			},
		}); err != nil {
			t.Fatalf("seed record: %v", err)
		}
		floor := &fakeAckFloor{floor: jetstream.SequencePair{
			Stream: identity.Sequence, Consumer: 4,
		}}
		inspector, _ := newTestInspector(store, floor)
		disposition, err := inspector.Inspect(
			t.Context(), identity.Stream, identity.Consumer, identity.String())
		if err != nil || disposition != delivery.Unknown {
			t.Fatalf("Inspect = (%v, %v), want Unknown for a gap below the delivery",
				disposition, err)
		}
		if floor.callCount() != 1 {
			t.Fatalf("acknowledgment floor calls = %d, want 1", floor.callCount())
		}
	})
}

func TestDeliveryInspectorSettledFromRecordedEvidence(t *testing.T) {
	identity := settlementTestIdentity(44)
	store := newFakeStateStore()
	intent := stateAckIntent{
		Stream: identity.Stream, Consumer: identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence, ConsumerSequence: 3,
	}
	evidence := stateAckEvidence{
		Stream: identity.Stream, Consumer: identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence, ConsumerSequence: 3,
		Proof:         SettlementProofDoubleAck,
		AckedAtMillis: settlementTestNow.UnixMilli(),
	}
	if err := store.createRecord(identity, stateRecord{
		Classified:           true,
		SettlementAuthorized: true,
		AckIntent:            &intent,
		AckEvidence:          &evidence,
	}); err != nil {
		t.Fatalf("seed record: %v", err)
	}
	floor := &fakeAckFloor{err: errors.New("floor must not be needed")}
	inspector, _ := newTestInspector(store, floor)

	disposition, err := inspector.Inspect(
		t.Context(), identity.Stream, identity.Consumer, identity.String())
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect = (%v, %v), want Settled from recorded evidence",
			disposition, err)
	}
	if floor.callCount() != 0 {
		t.Fatalf("acknowledgment floor calls = %d, want 0", floor.callCount())
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckEvidence == nil || *record.AckEvidence != evidence {
		t.Fatal("inspection overwrote recorded evidence")
	}
}

func TestDeliveryInspectorSettledFromAckFloorAndRecordsEvidence(t *testing.T) {
	identity := settlementTestIdentity(45)
	store := newFakeStateStore()
	intent := stateAckIntent{
		Stream: identity.Stream, Consumer: identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence, ConsumerSequence: 6,
	}
	if err := store.createRecord(identity, stateRecord{
		Classified:           true,
		SettlementAuthorized: true,
		AckIntent:            &intent,
	}); err != nil {
		t.Fatalf("seed record: %v", err)
	}
	floor := &fakeAckFloor{floor: jetstream.SequencePair{
		Stream: identity.Sequence, Consumer: 6,
	}}
	inspector, _ := newTestInspector(store, floor)

	disposition, err := inspector.Inspect(
		t.Context(), identity.Stream, identity.Consumer, identity.String())
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect = (%v, %v), want Settled from the acknowledgment floor",
			disposition, err)
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckEvidence == nil {
		t.Fatal("inspection did not persist acknowledgment-floor evidence")
	}
	if record.AckEvidence.Proof != SettlementProofAckFloor {
		t.Fatalf("evidence proof = %q, want %q",
			record.AckEvidence.Proof, SettlementProofAckFloor)
	}
	if record.AckEvidence.AckedAtMillis != settlementTestNow.UnixMilli() {
		t.Fatalf("evidence time = %d, want %d",
			record.AckEvidence.AckedAtMillis, settlementTestNow.UnixMilli())
	}

	again, err := inspector.Inspect(
		t.Context(), identity.Stream, identity.Consumer, identity.String())
	if err != nil || again != delivery.Settled {
		t.Fatalf("second Inspect = (%v, %v), want Settled from evidence",
			again, err)
	}
	if floor.callCount() != 1 {
		t.Fatalf("acknowledgment floor calls = %d, want one observation",
			floor.callCount())
	}
}

func TestDeliveryInspectorFailuresPreserveRows(t *testing.T) {
	identity := settlementTestIdentity(46)

	t.Run("state store unavailable", func(t *testing.T) {
		provider := &fakeInvocationStore{err: errors.New("bucket unavailable")}
		inspector := newDeliveryInspector(
			Config{Stream: "events", Consumer: "relay"},
			testutil.DiscardLogger(), provider, &fakeAckFloor{},
		)
		disposition, err := inspector.Inspect(
			t.Context(), identity.Stream, identity.Consumer, identity.String())
		if err == nil || disposition != delivery.Unknown {
			t.Fatalf("Inspect = (%v, %v), want Unknown with an error",
				disposition, err)
		}
	})

	t.Run("record read failure", func(t *testing.T) {
		store := failingGetStore{
			fakeStateStore: newFakeStateStore(),
			err:            errors.New("record unavailable"),
		}
		inspector, _ := newTestInspector(store, &fakeAckFloor{})
		disposition, err := inspector.Inspect(
			t.Context(), identity.Stream, identity.Consumer, identity.String())
		if err == nil || disposition != delivery.Unknown {
			t.Fatalf("Inspect = (%v, %v), want Unknown with an error",
				disposition, err)
		}
	})

	t.Run("acknowledgment floor read failure", func(t *testing.T) {
		store := newFakeStateStore()
		intent := stateAckIntent{
			Stream: identity.Stream, Consumer: identity.Consumer,
			StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
			ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
			StreamSequence:       identity.Sequence, ConsumerSequence: 1,
		}
		if err := store.createRecord(identity, stateRecord{
			Classified:           true,
			SettlementAuthorized: true,
			AckIntent:            &intent,
		}); err != nil {
			t.Fatalf("seed record: %v", err)
		}
		floor := &fakeAckFloor{err: errors.New("consumer unavailable")}
		inspector, _ := newTestInspector(store, floor)
		disposition, err := inspector.Inspect(
			t.Context(), identity.Stream, identity.Consumer, identity.String())
		if err == nil || disposition != delivery.Unknown {
			t.Fatalf("Inspect = (%v, %v), want Unknown with an error",
				disposition, err)
		}
		record, ok := readSettlementRecord(t, store, identity)
		if !ok || record.AckEvidence != nil {
			t.Fatal("an unreadable acknowledgment floor recorded evidence")
		}
	})
}

func TestParseMessageIdentity(t *testing.T) {
	valid := []MessageIdentity{
		{Stream: "events", Consumer: "relay", Sequence: 42, Generation: testGeneration},
		{
			Stream: `weird"stream`, Consumer: `back\slash`, Sequence: 1,
			Generation: testGeneration,
		},
		{
			Stream: "unicode-é", Consumer: "tab\tname", Sequence: 18446744073709551615,
			Generation: ResourceGeneration{
				StreamCreatedNanos: 1700000000000000003, ConsumerCreatedNanos: 4,
			},
		},
	}
	for _, identity := range valid {
		messageID := identity.String()
		got, err := parseMessageIdentity(
			identity.Stream, identity.Consumer, messageID)
		if err != nil {
			t.Fatalf("parseMessageIdentity(%q): %v", messageID, err)
		}
		if got != identity {
			t.Fatalf("parseMessageIdentity(%q) = %+v, want %+v",
				messageID, got, identity)
		}
	}

	base := MessageIdentity{
		Stream: "events", Consumer: "relay", Sequence: 42,
		Generation: testGeneration,
	}
	invalid := []struct {
		name      string
		source    string
		group     string
		messageID string
	}{
		{"unscoped", "events", "relay", "42"},
		{"legacy grammar", "events", "relay", `"events":"relay":42`},
		{"no generation", "events", "relay", `"events":"relay":42:1`},
		{"zero stream generation", "events", "relay", `"events":"relay":0:1:42`},
		{"zero consumer generation", "events", "relay", `"events":"relay":1:0:42`},
		{"zero sequence", "events", "relay",
			`"events":"relay":1700000000000000001:1700000000000000002:0`},
		{"negative generation", "events", "relay", `"events":"relay":-1:2:42`},
		{"unterminated", "events", "relay", `"events:"relay":1:2:42`},
		{"trailing data", "events", "relay",
			`"events":"relay":1700000000000000001:1700000000000000002:42 extra`},
		{"foreign source", "other", "relay", base.String()},
		{"foreign group", "events", "other", base.String()},
		{"non canonical escape", "events", "relay",
			`"\u0065vents":"relay":1700000000000000001:1700000000000000002:42`},
	}
	for _, tt := range invalid {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseMessageIdentity(
				tt.source, tt.group, tt.messageID); err == nil {
				t.Fatalf("parseMessageIdentity(%q) succeeded, want error",
					tt.messageID)
			}
		})
	}
}

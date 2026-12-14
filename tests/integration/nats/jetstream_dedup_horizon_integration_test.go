//go:build integration && nats

package nats_test

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TestFourteenDayDuplicateWindowIsAcceptedAndReportedExactly is configuration
// feasibility evidence for the production-size dedup horizon: a stream
// configured with a 14-day duplicate window must be accepted by the server and
// StreamInfo must report exactly that window. The window is exercised only by
// a repeated message-id publish inside it; the test does not wait out the
// horizon and makes no claim about expiry timing or restart persistence.
func TestFourteenDayDuplicateWindowIsAcceptedAndReportedExactly(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	const horizon = 14 * 24 * time.Hour
	name := uniqueName(t, "dedup-horizon")
	subject := "relay.it." + name + ".events"
	streamName := name + "-stream"
	messageID := uniqueName(t, "msgid")
	payload := []byte(`{"event":"dedup-horizon"}`)

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       streamName,
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Duplicates: horizon,
	})

	info := streamInfo(t, stream)
	if info.Config.Duplicates != horizon {
		t.Fatalf("stream duplicate window = %s, want exactly %s (server did not "+
			"report the configured production-size horizon)",
			info.Config.Duplicates, horizon)
	}

	// The configured window is active for dedup: a repeated id inside the
	// window is reported as a duplicate without waiting out the horizon.
	first := publish(t, js, subject, payload, jetstream.WithMsgID(messageID))
	if first.Duplicate {
		t.Fatal("first publish reported duplicate")
	}
	second := publish(t, js, subject, payload, jetstream.WithMsgID(messageID))
	if !second.Duplicate {
		t.Fatal("second publish with the same message id was not reported as a duplicate")
	}
	if second.Sequence != first.Sequence {
		t.Fatalf("duplicate publish sequence = %d, want original %d",
			second.Sequence, first.Sequence)
	}
	if msgs := streamInfo(t, stream).State.Msgs; msgs != 1 {
		t.Fatalf("stream message count after duplicate publish = %d, want 1", msgs)
	}
}

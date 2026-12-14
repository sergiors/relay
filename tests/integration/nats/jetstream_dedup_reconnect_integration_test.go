//go:build integration && nats

package nats_test

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/testutil"
)

// TestPublicationDedupPersistsAcrossNewClientConnection pins that publication
// deduplication is stream state, not client state: after the publishing
// client is gone, a brand-new connection republishing the same Nats-Msg-Id
// inside the window is still reported as a duplicate of the original
// sequence, while new message ids from that connection are stored normally.
func TestPublicationDedupPersistsAcrossNewClientConnection(t *testing.T) {
	ncA := requireNATS(t)
	jsA := requireJetStream(t, ncA)
	ncB := requireNATS(t)
	jsB := requireJetStream(t, ncB)

	name := uniqueName(t, "dedup-conn")
	subject := "relay.it." + name + ".events"
	messageID := uniqueName(t, "conn-msg-id")
	payload := []byte(`{"event":"dedup-conn"}`)

	// The stream handle is owned by client B so the scenario can close client
	// A (the first publisher) without stranding cleanup on a dead connection.
	stream := createStream(t, jsB, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Duplicates: time.Minute,
	})

	first := publish(t, jsA, subject, payload, jetstream.WithMsgID(messageID))
	if first.Duplicate {
		t.Fatal("first publish reported duplicate")
	}
	if first.Sequence != 1 {
		t.Fatalf("first publish sequence = %d, want 1", first.Sequence)
	}

	ncA.Close()

	second := publish(t, jsB, subject, payload, jetstream.WithMsgID(messageID))
	if !second.Duplicate {
		t.Fatal("republish from a new client connection was not reported as a duplicate")
	}
	if second.Sequence != first.Sequence {
		t.Fatalf("duplicate publish sequence = %d, want original %d",
			second.Sequence, first.Sequence)
	}
	if msgs := streamInfo(t, stream).State.Msgs; msgs != 1 {
		t.Fatalf("stream message count after cross-connection duplicate = %d, want 1", msgs)
	}

	other := publish(t, jsB, subject, payload,
		jetstream.WithMsgID(messageID+"-other"))
	if other.Duplicate {
		t.Fatal("new message id from the new client connection reported duplicate")
	}
	if other.Sequence != 2 {
		t.Fatalf("new message id publish sequence = %d, want 2", other.Sequence)
	}
	if msgs := streamInfo(t, stream).State.Msgs; msgs != 2 {
		t.Fatalf("stream message count after new id publish = %d, want 2", msgs)
	}
}

// TestPublicationDedupPersistsAcrossClientReconnect pins that a forced
// transport reconnect of the same client does not lose the dedup record: the
// republish after reconnecting is reported as a duplicate of the original
// sequence and no second message is stored.
func TestPublicationDedupPersistsAcrossClientReconnect(t *testing.T) {
	reconnected := make(chan struct{}, 1)
	nc := requireNATSReconnectingWithSignal(t, reconnected)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "dedup-reconnect")
	subject := "relay.it." + name + ".events"
	messageID := uniqueName(t, "reconnect-msg-id")
	payload := []byte(`{"event":"dedup-reconnect"}`)

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Duplicates: time.Minute,
	})

	first := publish(t, js, subject, payload, jetstream.WithMsgID(messageID))
	if first.Duplicate {
		t.Fatal("first publish reported duplicate")
	}
	if first.Sequence != 1 {
		t.Fatalf("first publish sequence = %d, want 1", first.Sequence)
	}

	if err := nc.ForceReconnect(); err != nil {
		t.Fatalf("force reconnect: %v", err)
	}
	select {
	case <-reconnected:
	case <-time.After(operationTimeout):
		t.Fatalf("client did not report a reconnect within %s", operationTimeout)
	}
	if status := nc.Status(); status != nats.CONNECTED {
		t.Fatalf("connection status after reconnect = %s, want CONNECTED", status)
	}

	second := publish(t, js, subject, payload, jetstream.WithMsgID(messageID))
	if !second.Duplicate {
		t.Fatal("republish after reconnect was not reported as a duplicate")
	}
	if second.Sequence != first.Sequence {
		t.Fatalf("duplicate publish sequence = %d, want original %d",
			second.Sequence, first.Sequence)
	}
	if msgs := streamInfo(t, stream).State.Msgs; msgs != 1 {
		t.Fatalf("stream message count after reconnect duplicate = %d, want 1", msgs)
	}
}

// TestShortDuplicateWindowExpiresAsStreamInfoReports pins the short
// duplicate-window expiry contract without waiting out a production horizon:
// StreamInfo must report exactly the configured window, dedup must hold
// inside it, and once the reported window has elapsed the same message id is
// stored again as new work.
func TestShortDuplicateWindowExpiresAsStreamInfoReports(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	const window = 2 * time.Second
	name := uniqueName(t, "dedup-window")
	subject := "relay.it." + name + ".events"
	messageID := uniqueName(t, "window-msg-id")
	payload := []byte(`{"event":"dedup-window"}`)

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Duplicates: window,
	})

	info := streamInfo(t, stream)
	if info.Config.Duplicates != window {
		t.Fatalf("stream duplicate window = %s, want exactly %s",
			info.Config.Duplicates, window)
	}

	first := publish(t, js, subject, payload, jetstream.WithMsgID(messageID))
	if first.Duplicate {
		t.Fatal("first publish reported duplicate")
	}
	if first.Sequence != 1 {
		t.Fatalf("first publish sequence = %d, want 1", first.Sequence)
	}
	second := publish(t, js, subject, payload, jetstream.WithMsgID(messageID))
	if !second.Duplicate {
		t.Fatal("republish inside the reported window was not reported as a duplicate")
	}
	if second.Sequence != first.Sequence {
		t.Fatalf("duplicate publish sequence = %d, want original %d",
			second.Sequence, first.Sequence)
	}
	if msgs := streamInfo(t, stream).State.Msgs; msgs != 1 {
		t.Fatalf("stream message count inside the window = %d, want 1", msgs)
	}

	// Wait past the reported window plus a margin so expiry cannot race the
	// assertion; the wait is bounded by the window itself, not a horizon.
	time.Sleep(window + 1500*time.Millisecond)

	third := publish(t, js, subject, payload, jetstream.WithMsgID(messageID))
	if third.Duplicate {
		t.Fatal("republish after the reported window expired reported duplicate")
	}
	if third.Sequence != 2 {
		t.Fatalf("post-window publish sequence = %d, want 2", third.Sequence)
	}
	if msgs := streamInfo(t, stream).State.Msgs; msgs != 2 {
		t.Fatalf("stream message count after window expiry = %d, want 2", msgs)
	}
}

// requireNATSReconnectingWithSignal opens a dedicated client that may
// reconnect and reports each completed reconnect on the returned channel. The
// suite's shared requireNATS helper disables reconnect, so the dedup
// reconnect experiment owns its connection.
func requireNATSReconnectingWithSignal(
	t *testing.T,
	reconnected chan<- struct{},
) *nats.Conn {
	t.Helper()
	uri := testutil.RequireEnv(t, "TEST_NATS_URI")
	nc, err := nats.Connect(uri,
		nats.Name("relay-nats-dedup-reconnect"),
		nats.Timeout(5*time.Second),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(50*time.Millisecond),
		nats.ReconnectHandler(func(*nats.Conn) {
			select {
			case reconnected <- struct{}{}:
			default:
			}
		}),
	)
	if err != nil {
		t.Fatalf(
			"nats reconnect experiment requires a reachable server at %s "+
				"(from TEST_NATS_URI): %s",
			natsEndpoint(uri), redactEndpointCredentials(err.Error()))
	}
	t.Cleanup(nc.Close)
	return nc
}

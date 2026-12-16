package nats

import (
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/testutil"
)

func TestConfigDefaults(t *testing.T) {
	cfg := Config{}.withDefaults()
	if cfg.AckWait != DefaultAckWait {
		t.Fatalf("AckWait = %s, want %s", cfg.AckWait, DefaultAckWait)
	}
	if cfg.FetchWait != DefaultFetchWait {
		t.Fatalf("FetchWait = %s, want %s", cfg.FetchWait, DefaultFetchWait)
	}
	if cfg.DuplicateWindow != DefaultDuplicateWindow {
		t.Fatalf("DuplicateWindow = %s, want %s", cfg.DuplicateWindow, DefaultDuplicateWindow)
	}
	if cfg.KVBucket != DefaultKVBucket {
		t.Fatalf("KVBucket = %q, want %q", cfg.KVBucket, DefaultKVBucket)
	}
}

func TestProvisioningConfigsUseSafeDefaults(t *testing.T) {
	cfg := Config{
		Stream:          "relay_events",
		Subject:         "relay.events",
		Consumer:        "relay_workers",
		KVBucket:        "relay_state",
		AckWait:         5 * time.Second,
		DuplicateWindow: time.Hour,
	}.withDefaults()

	stream := cfg.streamConfig()
	if stream.Name != cfg.Stream || len(stream.Subjects) != 1 || stream.Subjects[0] != cfg.Subject {
		t.Fatalf("stream identity = %q/%v, want %q/[%s]", stream.Name, stream.Subjects, cfg.Stream, cfg.Subject)
	}
	if stream.Retention != jetstream.WorkQueuePolicy ||
		stream.Storage != jetstream.FileStorage ||
		stream.Duplicates != cfg.DuplicateWindow ||
		stream.MaxMsgs != -1 ||
		stream.MaxBytes != -1 ||
		stream.MaxAge != 0 ||
		stream.MaxMsgsPerSubject != -1 ||
		stream.Discard != jetstream.DiscardNew {
		t.Fatalf("stream provisioning config is not the safe create-only default: %+v", stream)
	}

	consumer := cfg.consumerConfig()
	if consumer.Durable != cfg.Consumer ||
		consumer.AckPolicy != jetstream.AckExplicitPolicy ||
		consumer.AckWait != cfg.AckWait ||
		consumer.MaxDeliver != -1 ||
		consumer.MaxAckPending != DefaultMaxAckPending ||
		consumer.FilterSubject != cfg.Subject ||
		consumer.DeliverPolicy != jetstream.DeliverAllPolicy ||
		consumer.ReplayPolicy != jetstream.ReplayInstantPolicy {
		t.Fatalf("consumer provisioning config is not the safe create-only default: %+v", consumer)
	}

	kv := cfg.keyValueStreamConfig()
	if kv.Name != "KV_relay_state" ||
		len(kv.Subjects) != 1 ||
		kv.Subjects[0] != "$KV.relay_state.>" ||
		kv.Storage != jetstream.FileStorage ||
		kv.MaxMsgsPerSubject != int64(DefaultKVHistory) ||
		kv.MaxMsgs != -1 ||
		kv.MaxBytes != -1 ||
		kv.MaxAge != 0 ||
		kv.Discard != jetstream.DiscardNew {
		t.Fatalf("key-value provisioning config is not the safe create-only default: %+v", kv)
	}
}

func TestConfigValidation(t *testing.T) {
	valid := Config{
		URI:      "nats://localhost:4222",
		NodeID:   "relay-node-1",
		Stream:   "relay_events",
		Subject:  "relay.events",
		Consumer: "relay_workers",
	}
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{"valid", func(*Config) {}, ""},
		{"missing uri", func(c *Config) { c.URI = " " }, "URI is required"},
		{"missing node id", func(c *Config) { c.NodeID = "" }, "NodeID is required"},
		{"missing stream", func(c *Config) { c.Stream = "" }, "stream name is required"},
		{"dot in stream", func(c *Config) { c.Stream = "relay.events" }, "invalid stream name"},
		{"missing consumer", func(c *Config) { c.Consumer = "" }, "consumer name is required"},
		{"dot in consumer", func(c *Config) { c.Consumer = "relay.workers" }, "invalid consumer name"},
		{"dot in kv bucket", func(c *Config) { c.KVBucket = "relay.state" }, "invalid key-value bucket name"},
		{"missing subject", func(c *Config) { c.Subject = "" }, "subject is required"},
		{"wildcard subject", func(c *Config) { c.Subject = "relay.*" }, "must be concrete"},
		{"empty subject token", func(c *Config) { c.Subject = "relay..events" }, "empty token"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			tt.mutate(&cfg)
			cfg = cfg.withDefaults()
			err := cfg.validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("validate() error = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("validate() error = %v, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

func TestSubjectCovered(t *testing.T) {
	tests := []struct {
		filters []string
		subject string
		want    bool
	}{
		{[]string{"relay.events"}, "relay.events", true},
		{[]string{"relay.*"}, "relay.events", true},
		{[]string{"relay.>"}, "relay.events.created", true},
		{[]string{"relay.>"}, "relay.events", true},
		{[]string{"relay.>"}, "relay", false},
		{[]string{"other.>"}, "relay.events", false},
		{[]string{"relay.*"}, "relay.events.created", false},
		{[]string{"relay.events.*"}, "relay.events", false},
	}
	for _, tt := range tests {
		if got := subjectCovered(tt.filters, tt.subject); got != tt.want {
			t.Errorf("subjectCovered(%v, %q) = %v, want %v",
				tt.filters, tt.subject, got, tt.want)
		}
	}
}

func TestRedactCredentials(t *testing.T) {
	got := redactCredentials(
		"nats: connect failed for nats://relay:secret@example.test:4222 and tls://u:p@other:4222",
	)
	if strings.Contains(got, "secret") || strings.Contains(got, "u:p@") {
		t.Fatalf("redacted text still contains credentials: %q", got)
	}
	if !strings.Contains(got, "nats://example.test:4222") {
		t.Fatalf("redacted text lost the endpoint: %q", got)
	}
}

func TestNativeTrimmerIsNoop(t *testing.T) {
	trimmed, err := nativeTrimmer{}.TrimAcked(t.Context(), "stream", "0-0")
	if err != nil {
		t.Fatalf("TrimAcked error = %v, want nil", err)
	}
	if trimmed != 0 {
		t.Fatalf("TrimAcked = %d, want 0", trimmed)
	}
}

func TestOpenRejectsInvalidConfigBeforeConnecting(t *testing.T) {
	_, err := Open(Config{}, testutil.DiscardLogger())
	if err == nil || !strings.Contains(err.Error(), "URI is required") {
		t.Fatalf("Open() error = %v, want URI validation", err)
	}
}

func TestOpenRejectsNilLoggerBeforeConnecting(t *testing.T) {
	_, err := Open(Config{
		URI:      "nats://localhost:4222",
		NodeID:   "relay-node-1",
		Stream:   "relay_events",
		Subject:  "relay.events",
		Consumer: "relay_workers",
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "logger is required") {
		t.Fatalf("Open() error = %v, want logger validation", err)
	}
}

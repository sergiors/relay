//go:build integration && nats

package nats_test

import (
	"context"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/testutil"
)

const operationTimeout = 10 * time.Second

// requireNATS connects to the opt-in test server (TEST_NATS_URI, which must be
// set explicitly). A missing or unreachable server fails the test: these
// capability checks are meaningless without real JetStream state.
func requireNATS(t *testing.T) *nats.Conn {
	t.Helper()
	uri := testutil.RequireEnv(t, "TEST_NATS_URI")
	nc, err := nats.Connect(uri,
		nats.Name("relay-nats-capability-spike"),
		nats.Timeout(5*time.Second),
		nats.NoReconnect(),
	)
	if err != nil {
		t.Fatalf(
			"nats integration test requires a reachable server at %s "+
				"(from TEST_NATS_URI); start it with make ci-local-nats-test "+
				"(connect: %s)",
			natsEndpoint(uri),
			redactEndpointCredentials(err.Error()),
		)
	}
	t.Cleanup(nc.Close)
	return nc
}

func requireJetStream(t *testing.T, nc *nats.Conn) jetstream.JetStream {
	t.Helper()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream context: %s", redactEndpointCredentials(err.Error()))
	}
	ctx, cancel := operationContext(t)
	defer cancel()
	if _, err := js.AccountInfo(ctx); err != nil {
		t.Fatalf(
			"nats server %s does not expose JetStream (start it with "+
				"--jetstream): %s",
			nc.ConnectedUrlRedacted(),
			redactEndpointCredentials(err.Error()),
		)
	}
	return js
}

func operationContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(t.Context(), operationTimeout)
}

// natsEndpoint names the configured server without URL credentials.
func natsEndpoint(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		if strings.Contains(raw, "@") {
			return "the configured NATS server"
		}
		return raw
	}
	return u.Host
}

var endpointUserinfo = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^\s@]*@`)

// redactEndpointCredentials removes URL userinfo from diagnostic text without
// disturbing the rest of a driver error.
func redactEndpointCredentials(text string) string {
	return endpointUserinfo.ReplaceAllString(text, "$1")
}

// uniqueName is a per-run name safe for stream, consumer, and KV bucket names.
func uniqueName(t *testing.T, prefix string) string {
	t.Helper()
	return strings.ReplaceAll(testutil.UniqueName(t, prefix), ".", "_")
}

func createStream(t *testing.T, js jetstream.JetStream, cfg jetstream.StreamConfig) jetstream.Stream {
	t.Helper()
	ctx, cancel := operationContext(t)
	defer cancel()
	stream, err := js.CreateOrUpdateStream(ctx, cfg)
	if err != nil {
		t.Fatalf("add stream %s: %s", cfg.Name, redactEndpointCredentials(err.Error()))
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		if err := js.DeleteStream(ctx, cfg.Name); err != nil {
			t.Errorf("cleanup: delete stream %s: %v", cfg.Name, err)
		}
	})
	return stream
}

func getStream(t *testing.T, js jetstream.JetStream, name string) jetstream.Stream {
	t.Helper()
	ctx, cancel := operationContext(t)
	defer cancel()
	stream, err := js.Stream(ctx, name)
	if err != nil {
		t.Fatalf("stream %s: %v", name, err)
	}
	return stream
}

func addConsumer(t *testing.T, stream jetstream.Stream, cfg jetstream.ConsumerConfig) jetstream.Consumer {
	t.Helper()
	ctx, cancel := operationContext(t)
	defer cancel()
	consumer, err := stream.CreateOrUpdateConsumer(ctx, cfg)
	if err != nil {
		t.Fatalf("add consumer %s: %v", cfg.Durable, err)
	}
	return consumer
}

func getConsumer(t *testing.T, stream jetstream.Stream, durable string) jetstream.Consumer {
	t.Helper()
	ctx, cancel := operationContext(t)
	defer cancel()
	consumer, err := stream.Consumer(ctx, durable)
	if err != nil {
		t.Fatalf("consumer %s: %v", durable, err)
	}
	return consumer
}

func fetchOne(t *testing.T, consumer jetstream.Consumer, wait time.Duration) jetstream.Msg {
	t.Helper()
	batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(wait))
	if err != nil {
		t.Fatalf("fetch one: %v", err)
	}
	var msg jetstream.Msg
	for m := range batch.Messages() {
		msg = m
	}
	if err := batch.Error(); err != nil {
		t.Fatalf("fetch one: %v", err)
	}
	if msg == nil {
		t.Fatalf("fetch one: no message delivered within %s", wait)
	}
	return msg
}

func assertNoDelivery(t *testing.T, consumer jetstream.Consumer, wait time.Duration) {
	t.Helper()
	batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(wait))
	if err != nil {
		t.Fatalf("fetch none: %v", err)
	}
	delivered := 0
	for range batch.Messages() {
		delivered++
	}
	if err := batch.Error(); err != nil {
		t.Fatalf("fetch none: %v", err)
	}
	if delivered != 0 {
		t.Fatalf("fetch none: received %d messages within %s, want none", delivered, wait)
	}
}

func messageMetadata(t *testing.T, msg jetstream.Msg) *jetstream.MsgMetadata {
	t.Helper()
	meta, err := msg.Metadata()
	if err != nil {
		t.Fatalf("message metadata: %v", err)
	}
	return meta
}

func streamInfo(t *testing.T, stream jetstream.Stream) *jetstream.StreamInfo {
	t.Helper()
	ctx, cancel := operationContext(t)
	defer cancel()
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	return info
}

func consumerInfo(t *testing.T, consumer jetstream.Consumer) *jetstream.ConsumerInfo {
	t.Helper()
	ctx, cancel := operationContext(t)
	defer cancel()
	info, err := consumer.Info(ctx)
	if err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	return info
}

func publish(
	t *testing.T,
	js jetstream.JetStream,
	subject string,
	data []byte,
	opts ...jetstream.PublishOpt,
) *jetstream.PubAck {
	t.Helper()
	ctx, cancel := operationContext(t)
	defer cancel()
	ack, err := js.Publish(ctx, subject, data, opts...)
	if err != nil {
		t.Fatalf("publish %s: %v", subject, err)
	}
	return ack
}

func createBucket(t *testing.T, js jetstream.JetStream, bucket string) jetstream.KeyValue {
	t.Helper()
	ctx, cancel := operationContext(t)
	defer cancel()
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:  bucket,
		History: 5,
		Storage: jetstream.FileStorage,
	})
	if err != nil {
		t.Fatalf("create key-value bucket %s: %v", bucket, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		if err := js.DeleteKeyValue(ctx, bucket); err != nil {
			t.Errorf("cleanup: delete key-value bucket %s: %v", bucket, err)
		}
	})
	return kv
}

func keyValue(t *testing.T, js jetstream.JetStream, bucket string) jetstream.KeyValue {
	t.Helper()
	ctx, cancel := operationContext(t)
	defer cancel()
	kv, err := js.KeyValue(ctx, bucket)
	if err != nil {
		t.Fatalf("key-value bucket %s: %v", bucket, err)
	}
	return kv
}

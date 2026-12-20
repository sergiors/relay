package nats

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	// DefaultAckWait is the server-side redelivery window when Config.AckWait is
	// unset. It is deliberately short enough for integration tests and remains a
	// normal JetStream ack window.
	DefaultAckWait = 30 * time.Second
	// DefaultMaxAckPending bounds pending acknowledgments for the shared durable
	// consumer across all nodes.
	DefaultMaxAckPending = 1000
	// DefaultFetchWait bounds one pull request when Config.FetchWait is unset.
	DefaultFetchWait = time.Second
	// DefaultDuplicateWindow is the schedule-publication dedup window used when
	// Relay creates a missing stream. It matches the Redis backend's 14-day
	// occurrence marker lifetime.
	DefaultDuplicateWindow = 14 * 24 * time.Hour
	// DefaultKVBucket is the JetStream key-value bucket holding durable
	// invocation state. Relay creates it only beside a stream it creates in the
	// same startup and binds an existing one without reconfiguring it.
	DefaultKVBucket = "relay_state"
	// DefaultKVHistory is the per-key history of a bucket Relay creates. One
	// retains the current invocation-state record.
	DefaultKVHistory uint8 = 1
	// DefaultProvisioningGrace bounds how long startup waits for an
	// invocation-state bucket that a peer provisioner may still be creating
	// beside a stream that was created moments ago. It is a bounded wait, not a
	// fallback: Relay never creates the bucket for an existing stream, and a
	// bucket still missing after the grace fails startup closed.
	DefaultProvisioningGrace = 2 * time.Second
	// kvProvisioningPollInterval is how often the bounded wait re-checks for a
	// concurrently provisioned bucket.
	kvProvisioningPollInterval = 50 * time.Millisecond
	// DefaultInvocationRetention is the terminal invocation-state window used
	// when Config.InvocationRetention is nil. It mirrors the shared default, so
	// both brokers keep settled state long enough to be inspected after their
	// source delivery is gone and then expire it.
	DefaultInvocationRetention = 48 * time.Hour
	// DefaultDispatchTimeout is the component-level upper bound on how long one
	// dispatch may keep extending the server ack window with InProgress. It is the
	// supported maximum handler timeout: Consume is not worker-wired, so the
	// dispatch context is not guaranteed to carry the runner's per-invocation
	// deadline. An earlier context cancellation always wins, and an InProgress
	// failure stops extension sooner when the delivery has moved. After the bound
	// the keepalive stops, so a stuck worker eventually lets AckWait expire and
	// the delivery be redelivered instead of holding it indefinitely.
	DefaultDispatchTimeout = 15 * time.Minute
	// MaxDispatchTimeout is the hard ceiling on ConsumerConfig.DispatchTimeout.
	// Relay's maximum invocation wall horizon is the 15-minute handler cap plus
	// its bounded infrastructure preparation and teardown allowance (about
	// 17m10s), so a larger extension could only keep a stuck delivery alive past
	// any legitimate execution. The ceiling leaves bounded headroom and makes an
	// otherwise indefinite extension impossible.
	MaxDispatchTimeout = 20 * time.Minute
)

// Config identifies one NATS JetStream source. It is the explicit constructor
// input; the worker maps its validated NATS_* environment surface onto it.
type Config struct {
	// URI is the NATS server endpoint, including credentials when required. It
	// is never logged or echoed in an error.
	URI string
	// NodeID is the node's stable identity (NODE_ID) and the NATS connection
	// name. It is required with no fallback.
	NodeID string
	// Stream is the JetStream stream name. It cannot contain '.', '*', '>',
	// '/', '\', or whitespace.
	Stream string
	// Subject is the concrete subject Relay publishes to and filters on. It
	// cannot contain wildcards.
	Subject string
	// Consumer is the durable pull-consumer name and the Relay consumer identity.
	// It follows JetStream consumer naming rules.
	Consumer string
	// KVBucket is the JetStream key-value bucket used for durable invocation
	// state. Zero selects DefaultKVBucket. Relay creates a missing bucket only
	// beside a source stream it creates in the same startup, and binds an
	// existing one without reconfiguring it.
	KVBucket string
	// AckWait is the server redelivery window. Zero selects DefaultAckWait.
	AckWait time.Duration
	// FetchWait bounds one pull request. Zero selects DefaultFetchWait.
	FetchWait time.Duration
	// DuplicateWindow is the stream's message-id deduplication window. Zero
	// selects DefaultDuplicateWindow.
	DuplicateWindow time.Duration
	// InvocationRetention is how long a settled delivery's durable record is
	// retained before explicit cleanup may remove it. It is a pointer so an
	// explicit disable (0) is distinguishable from unconfigured. A nil value
	// selects DefaultInvocationRetention; zero or negative disables expiry.
	InvocationRetention *time.Duration
}

// invocationRetention resolves the terminal invocation-state window. Zero or
// negative disables expiry; nil falls back to the default.
func (c Config) invocationRetention() time.Duration {
	if c.InvocationRetention == nil {
		return DefaultInvocationRetention
	}
	return *c.InvocationRetention
}

// resolveDispatchTimeout bounds one dispatch's ack keepalive. Zero selects the
// default, and a configured value above the hard ceiling is clamped so a caller
// can never make extension indefinite.
func resolveDispatchTimeout(configured time.Duration) time.Duration {
	if configured <= 0 {
		return DefaultDispatchTimeout
	}
	if configured > MaxDispatchTimeout {
		return MaxDispatchTimeout
	}
	return configured
}

// withDefaults resolves the optional fields without mutating the caller's
// value.
func (c Config) withDefaults() Config {
	c.URI = strings.TrimSpace(c.URI)
	c.NodeID = strings.TrimSpace(c.NodeID)
	if c.KVBucket == "" {
		c.KVBucket = DefaultKVBucket
	}
	if c.AckWait <= 0 {
		c.AckWait = DefaultAckWait
	}
	if c.FetchWait <= 0 {
		c.FetchWait = DefaultFetchWait
	}
	if c.DuplicateWindow <= 0 {
		c.DuplicateWindow = DefaultDuplicateWindow
	}
	return c
}

// streamConfig is the create-only definition Relay uses when the configured
// stream is missing. WorkQueue retention with file storage, unlimited message
// limits, and DiscardNew prefer publish backpressure over evicting unresolved
// work.
func (c Config) streamConfig() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:              c.Stream,
		Subjects:          []string{c.Subject},
		Retention:         jetstream.WorkQueuePolicy,
		Storage:           jetstream.FileStorage,
		Duplicates:        c.DuplicateWindow,
		MaxMsgs:           -1,
		MaxBytes:          -1,
		MaxAge:            0,
		MaxMsgsPerSubject: -1,
		Discard:           jetstream.DiscardNew,
	}
}

// consumerConfig is the create-only definition Relay uses when the configured
// durable consumer is missing. It is shared across nodes and applies the
// configured ack window and the default pending-ack bound.
func (c Config) consumerConfig() jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:       c.Consumer,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       c.AckWait,
		MaxDeliver:    -1,
		MaxAckPending: DefaultMaxAckPending,
		FilterSubject: c.Subject,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		ReplayPolicy:  jetstream.ReplayInstantPolicy,
	}
}

// keyValueStreamConfig is the backing-stream definition Relay uses when the
// configured invocation-state bucket is missing. It mirrors the standard
// JetStream key-value layout with file storage, no expiry or eviction limits,
// and one retained revision per key.
func (c Config) keyValueStreamConfig() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:              "KV_" + c.KVBucket,
		Subjects:          []string{"$KV." + c.KVBucket + ".>"},
		MaxMsgsPerSubject: int64(DefaultKVHistory),
		MaxMsgs:           -1,
		MaxBytes:          -1,
		MaxMsgSize:        -1,
		MaxConsumers:      -1,
		MaxAge:            0,
		Storage:           jetstream.FileStorage,
		Replicas:          1,
		Discard:           jetstream.DiscardNew,
		Duplicates:        2 * time.Minute,
		AllowRollup:       true,
		DenyDelete:        true,
		AllowDirect:       true,
	}
}

// validate rejects configurations Relay cannot use. It runs before any network
// connection, so an invalid configuration never constructs a client.
func (c Config) validate() error {
	if strings.TrimSpace(c.URI) == "" {
		return fmt.Errorf("nats: URI is required")
	}
	if c.NodeID == "" {
		return fmt.Errorf("nats: NodeID is required")
	}
	if err := validateName("stream", c.Stream); err != nil {
		return err
	}
	if err := validateName("consumer", c.Consumer); err != nil {
		return err
	}
	if err := validateKVBucket(c.KVBucket); err != nil {
		return err
	}
	if err := validateSubject(c.Subject); err != nil {
		return err
	}
	return nil
}

// validateKVBucket enforces the JetStream key-value bucket grammar: non-empty
// alphanumerics, dashes, and underscores. Unlike stream names, bucket names
// cannot contain dots.
func validateKVBucket(name string) error {
	if name == "" {
		return fmt.Errorf("nats: key-value bucket name is required")
	}
	for _, r := range name {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') &&
			(r < '0' || r > '9') && r != '_' && r != '-' {
			return fmt.Errorf(
				"nats: invalid key-value bucket name %q: only alphanumerics, '_', and '-' are allowed",
				name,
			)
		}
	}
	return nil
}

// validateName enforces the JetStream stream/consumer name grammar: printable
// and non-empty, without '.', '*', '>', path separators, or whitespace.
func validateName(what, name string) error {
	if name == "" {
		return fmt.Errorf("nats: %s name is required", what)
	}
	if strings.ContainsAny(name, ".*>/\\ \t\r\n") {
		return fmt.Errorf(
			"nats: invalid %s name %q: '.', '*', '>', '/', '\\', and whitespace are not allowed",
			what, name,
		)
	}
	return nil
}

// validateSubject requires a concrete publish subject: non-empty dot-separated
// tokens without wildcards or whitespace.
func validateSubject(subject string) error {
	if subject == "" {
		return fmt.Errorf("nats: subject is required")
	}
	if strings.ContainsAny(subject, "*> \t\r\n") {
		return fmt.Errorf("nats: subject %q must be concrete (no wildcards or whitespace)", subject)
	}
	for _, token := range strings.Split(subject, ".") {
		if token == "" {
			return fmt.Errorf("nats: subject %q has an empty token", subject)
		}
	}
	return nil
}

// subjectCovered reports whether one stream subject filter covers subject.
func subjectCovered(filters []string, subject string) bool {
	for _, filter := range filters {
		if subjectMatches(filter, subject) {
			return true
		}
	}
	return false
}

func subjectMatches(filter, subject string) bool {
	filterTokens := strings.Split(filter, ".")
	subjectTokens := strings.Split(subject, ".")
	for i, token := range filterTokens {
		if token == ">" {
			// '>' matches one or more remaining tokens, never zero.
			return i < len(subjectTokens)
		}
		if i >= len(subjectTokens) {
			return false
		}
		if token != "*" && token != subjectTokens[i] {
			return false
		}
	}
	return len(filterTokens) == len(subjectTokens)
}

var credentialUserinfo = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^\s@/]*@`)

// redactCredentials removes URL userinfo from diagnostic text. NATS accepts
// credentials in the URI, so every connection error is redacted before it can
// reach a log or returned error chain.
func redactCredentials(text string) string {
	return credentialUserinfo.ReplaceAllString(text, "$1")
}

// redactedError wraps err with its credential-bearing text removed. It keeps
// the error non-nil for errors.Is checks only when there is no text to redact.
func redactedError(err error) error {
	if err == nil {
		return nil
	}
	redacted := redactCredentials(err.Error())
	if redacted == err.Error() {
		return err
	}
	return errors.New(redacted)
}

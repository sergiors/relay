package config

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"

	"relay/internal/bytesize"
)

// Config holds the worker's environment-resolved settings, assembled by Load at
// worker startup. The administrative CLI commands do not build a Config; they
// resolve only the values they need through the narrow LoadDatabaseURI and
// LoadSecretsConfig loaders.
// Most fields map to a single environment variable; the grouped Secrets
// configuration maps the SECRETS_PROVIDER and INFISICAL_* variables, and the
// always-generated per-process InstanceID maps to none (see below). Application
// code should consume resolved values instead of reading environment variables
// directly.
//
// The required fields name the Redis stream, group, and address the worker
// consumes, the PostgreSQL state DSN (DATABASE_URI), and the worker's stable
// node identity (NODE_ID, surfaced as NodeID); the address values (MetricsAddr,
// GitWebhookAddr) are empty when disabled, so gating on non-empty keeps them
// opt-in. Secrets selects the worker-wide secret resolver; only the selected
// provider's settings are populated.
type Config struct {
	// Broker selects the event transport (BROKER). Unset or empty defaults to
	// BrokerRedis. Relay currently operates only the Redis Streams backend:
	// BROKER=nats validates its NATS_* settings and then fails startup as not
	// implemented before any broker client is constructed; any other value is
	// invalid. The Redis settings below are read, required, and validated only
	// when Broker is BrokerRedis.
	Broker string
	// RedisURI, RedisStream, and RedisGroup configure the Redis backend and are
	// required only when Broker is BrokerRedis.
	RedisURI    string
	RedisStream string
	RedisGroup  string
	// NATS is the validated NATS transport surface (NATS_URI plus the approved
	// namespace defaults, see LoadNATSConfig). The worker maps it onto the
	// transport core when Broker is BrokerNATS; the Redis selection leaves it
	// zero. Load resolves it even though the operational gate then rejects the
	// selection, so this surface is defined and testable without making NATS
	// operational. Callers must still treat any Load error as fatal.
	NATS NATSConfig
	// DatabaseURI is the PostgreSQL DSN (DATABASE_URI) of the shared state
	// database. It is REQUIRED: Relay's operator state view, per-node stats
	// snapshots, and the durable schedule-publication outbox all live in
	// PostgreSQL, so the worker refuses to start without it. The value carries
	// credentials and is never logged. It is consumed by internal/state as the
	// sole connection identity.
	DatabaseURI string
	// NodeID is the worker's REQUIRED, STABLE node identity, resolved verbatim
	// from NODE_ID (trimmed) by ParseNodeID. It is the SAME identity used as
	// the Redis consumer name, the relay.node_id container-ownership label, and
	// the stats node key, so a restart reuses one identity across all three and
	// two nodes sharing a group, database, or daemon never alias. There is no
	// default or hostname fallback: a missing or malformed NODE_ID fails
	// startup. The value is a bounded token (maxNodeIDLen; ASCII letters,
	// digits, '.', '_', '-') because it becomes a stats row key, a Redis
	// consumer name, and a container label.
	NodeID string
	// InstanceID is the ALWAYS-FRESH process identity for this run
	// ("instance-<hex>"). It is regenerated on every Load (never configurable)
	// and stored alongside the owner in the stats row as a fencing value: a
	// stale process incarnation for the same NodeID cannot overwrite a newer
	// one's snapshots. It is internal coordination state, not operator
	// configuration.
	InstanceID string
	// StreamRetention is the source-stream retention window
	// (REDIS_STREAM_RETENTION, Redis backend only). Unset defaults to
	// DefaultStreamRetention (24h); an explicitly empty, zero, or negative value
	// disables main-stream retention (0), and a malformed value logs and disables
	// it. The worker trims the configured source stream with XTRIM ... ACKED, so
	// entries are removed only once every consumer group has acknowledged them.
	StreamRetention time.Duration
	// DLQRetention is the durable dead-letter retention window
	// (DLQ_RETENTION). Unset defaults to DefaultDLQRetention (7 days); an
	// explicitly empty, zero, or negative value disables DLQ retention (0), and
	// a malformed value logs and disables it. PostgreSQL is the sole DLQ
	// persistence: the worker deletes DLQ rows older than this window in
	// bounded batches. It is independent of the source-stream retention above.
	DLQRetention time.Duration
	// InvocationRetention is the TERMINAL invocation-state retention window
	// (REDIS_INVOCATION_RETENTION, Redis backend only). Unset defaults to
	// DefaultInvocationRetention (48h); an explicitly empty, zero, or negative
	// value disables terminal retention (0), and a malformed value logs and
	// disables it. Unlike StreamRetention/DLQRetention this does not trim a
	// stream: it is the TTL the stream layer applies to a message's
	// invocation-state hash ONLY after the message has left the PEL (a
	// successful XACK on the success/obsolete/DLQ path, or a cleared
	// missing-payload PEL reference). While the message is recoverable the hash
	// stays PERSISTENT regardless of this value. When disabled (0) the terminal
	// marker is still written atomically, so the hash stays persistent and
	// terminal/stale-transition guards are unchanged — only the expiry is
	// omitted.
	InvocationRetention time.Duration
	// StatsRetention is the STALE-OWNER retention window for the per-node
	// statistics rows (STATS_RETENTION). Unset defaults to
	// DefaultStatsRetention (7 days); an explicitly empty, zero, or negative
	// value DISABLES stale-owner compaction (0), and a malformed value logs and
	// disables it. It bounds the rows of DEAD workers: a stats/app_stats row
	// whose owner is not this worker and whose updated_at is older than the
	// window is periodically deleted. It is deliberately independent of the
	// Redis retentions: those trim streams, this compacts operator state. A live
	// worker's own row is never pruned (the owner is excluded), so disabling it
	// only risks unbounded growth from many short-lived random NodeIDs.
	StatsRetention time.Duration
	MetricsAddr    string
	// GitWebhookAddr is the address for the GitHub webhook server
	// (POST /github) that triggers an automatic git sync on matching pushes.
	// Like MetricsAddr it is opt-in via the GIT_WEBHOOK_ADDR environment
	// variable: empty (unset) disables the webhook server entirely, and a
	// non-empty value makes the worker bind it at startup (a bad address is a
	// fatal startup error, matching metrics). Sync still runs through the
	// separate git.Sync entry; the webhook server only schedules a sync through
	// the coalescing trigger in internal/git/webhook, never in the request path.
	GitWebhookAddr string
	// Secrets selects where the worker resolves template secret references
	// (SECRETS_PROVIDER): "local" (the default) reads the local files under
	// secrets.SecretsDir, while "infisical" resolves names through an
	// Infisical project using Universal Auth. It is resolved and validated
	// once by Load; an unknown value fails startup rather than falling back.
	// Only the selected provider's settings are populated.
	Secrets SecretsConfig
	// MaxConcurrentInvocations is the MAX_CONCURRENT_INVOCATIONS value (default
	// 8): the total number of app invocations executing concurrently in this
	// single Relay worker. Values below the default fall back in the runner (see
	// runner.SetMaxConcurrentInvocations); it is always positive after Load.
	MaxConcurrentInvocations int
	// MaxConcurrentBuilds is the MAX_CONCURRENT_BUILDS value (default 2): the
	// cap on dependency-image and app-image builds running concurrently in this
	// single Relay worker. It is held only while a build actually runs, so
	// non-build preparation (source selection and snapshot, dependency
	// snapshot, reuse probes) does not consume a slot; a preparation's
	// dependency and app sub-builds remain sequential within its own goroutine.
	// Startup preparation also uses this value as its worker-pool size, so it
	// never starts one goroutine per app.
	// It is INDEPENDENT of MaxConcurrentInvocations and of MAX_BUFFERED_EVENTS,
	// and it is not a host-wide resource quota: each worker enforces its own,
	// so a deployment of N workers can run up to N * MaxConcurrentBuilds
	// builds. It is always positive after Load.
	MaxConcurrentBuilds int
	// MaxWarmContainers is the MAX_WARM_CONTAINERS value (default 8): the hard
	// per-worker bound on warm EXECUTION containers this worker keeps across all
	// apps (idle + busy + in-flight creates), enforced globally rather than per
	// app. It is a count bound on the pooled execution-container population,
	// not an invocation-concurrency limit: when every warm container is busy and
	// none can be evicted, an invocation is left pending (backpressure) rather
	// than starting an extra container. Persistent service containers and
	// stale-version throwaway containers are outside this bound. It is
	// INDEPENDENT of MaxConcurrentInvocations and is startup configuration; each
	// worker enforces its own. It is always positive after Load.
	MaxWarmContainers int
	// MaxBufferedEvents is the MAX_BUFFERED_EVENTS value (default 16): the
	// number of events already read from Redis and still held locally by this
	// worker before they complete/ACK. It bounds the local buffer so the
	// backlog stays in Redis when full. It is always positive after Load.
	MaxBufferedEvents int
	// MaxEventBytes is the MAX_EVENT_BYTES value (default 256KiB, hard max
	// 1MiB): the maximum byte length of a message's raw `value` field. The
	// environment value accepts a human-readable binary size (B/KiB/MiB/GiB)
	// or a bare integer byte count for backwards compatibility (see
	// ParseMaxEventBytes). A message whose raw value exceeds it is
	// rejected before JSON decode, envelope classification, event matching,
	// and handler execution, and is routed to the DLQ with a bounded
	// diagnostic summary instead of the payload. It bounds the RAW value
	// only — not the whole Redis entry or its RESP/response overhead,
	// which Redis and go-redis have already materialized before Relay can
	// inspect it. It is always positive after Load: zero is rejected, never
	// read as "unlimited".
	MaxEventBytes int
	// Networks is the NETWORKS value: the ordered, de-duplicated global
	// workload network set. It applies to both execution containers and
	// persistent service containers this worker creates, as one
	// order-independent set. It is empty (nil) when NETWORKS is unset. The
	// names are parsed once at startup (see ParseNetworks) and are startup
	// configuration: changing them requires a worker restart. The networks are
	// infrastructure owned OUTSIDE Relay — Relay verifies they exist at startup
	// and never creates them.
	Networks []string
	// DiscoveryAddr is the optional DISCOVERY_ADDR value: the listen address of
	// the read-only HTTP discovery server (e.g. ":8082"). Empty disables the
	// server entirely, preserving a worker with no extra listener. The server
	// exposes GET /discovery/traefik for an external Traefik HTTP provider; it
	// has no authentication, so bind it to a private address or restrict access
	// at the network boundary. A bind failure is a fatal startup error.
	DiscoveryAddr string
	// RoutingHostOverride is the optional ROUTING_HOST_OVERRIDE value. It is
	// applied only when HotReload is true and the value is not blank: the
	// routing layer replaces each routed service's registrable domain (public
	// suffix plus one label) with this value while preserving leading subdomain
	// labels, so api.example.com becomes api.<value>. A host with no registrable
	// domain (an IP address or single-label name) is unchanged. Unset or
	// whitespace-only leaves declared hosts unchanged, and the value is ignored
	// entirely when HotReload is false. This field is passed through as-is; the
	// routing layer validates it only while it is active.
	RoutingHostOverride string
	// ServiceBindAddr is the optional static host IP (SERVICE_BIND_ADDR) on
	// which routed service containers publish their TCP port. Empty (unset)
	// disables host publication entirely, preserving the historical
	// internal-only service behavior. It must be a single static IPv4 or IPv6
	// address — never a hostname or a wildcard/unspecified address — because
	// Docker binds the exact interface and Relay never widens it. A configured
	// bind address is part of a service container's desired configuration, so
	// changing it replaces the affected containers during reconciliation.
	ServiceBindAddr string
	// ServiceAdvertiseAddr is the optional static IP (SERVICE_ADVERTISE_ADDR)
	// operators and clients should use to reach a published service. It
	// defaults to ServiceBindAddr when unset, empty, or whitespace-only. It is
	// discovery/presentation metadata: it never participates in container
	// creation or reconciliation, so changing it alone does not replace
	// containers, but it does change the backend addresses in the discovery
	// response. Setting it without SERVICE_BIND_ADDR is a configuration error
	// (nothing is published).
	ServiceAdvertiseAddr string
	// WarmContainerIdleTimeout is the WARM_CONTAINER_IDLE_TIMEOUT value: how
	// long a healthy idle warm execution container is kept before the runtime
	// evicts it. Unset/empty defaults to DefaultWarmContainerIdleTimeout (5m);
	// it must be a positive Go duration (e.g. "5m", "90s") — an invalid or
	// non-positive value is a fatal configuration error, matching
	// MAX_CONCURRENT_INVOCATIONS rather than REDIS_STREAM_RETENTION's log-and-disable
	// style (a typo in a container-warmth knob must not silently change runtime
	// behavior). It is always positive after Load.
	WarmContainerIdleTimeout time.Duration
	// RuntimeShutdownGrace is the RUNTIME_SHUTDOWN_GRACE_PERIOD value: how long
	// an idle warm execution container may take to finish its own cleanup after
	// Relay closes its authenticated execution channel. It applies ONLY to the
	// runtime Manager's final execution-container cache teardown; busy
	// containers keep the immediate interrupt, and persistent service
	// containers keep Docker's own stop grace. Unset/empty defaults to
	// DefaultShutdownGrace (30s); it must be a positive Go duration of at least
	// MinRuntimeShutdownGrace (1s). The configured value is a best-effort
	// opportunity, never a promise: the
	// worker's shutdown step budget and aggregate budget can leave less, so Go
	// remains the authoritative deadline and communicates the actual remaining
	// grace to a capable bootstrap over the authenticated channel. It is always
	// positive after Load.
	RuntimeShutdownGrace time.Duration
	// HotReload is the optional HOT_RELOAD value (default false): whether a
	// runtime whose dependency layout permits it (Python and Node) builds a
	// source-independent app image and bind-mounts the app's live source tree
	// read-only into execution and entrypoint-service containers, instead of
	// baking the source into the image. It is the public trigger for Relay's
	// internal source-mount mechanism. It is a plain boolean and is parsed with
	// strconv.ParseBool's accepted forms (see ParseBool); an unparseable value
	// is a returned configuration error naming HOT_RELOAD rather than being
	// silently coerced. It is consumed by the runtime layer; this package only
	// resolves and validates it. False (the default) preserves the historical
	// baked-source behavior exactly.
	HotReload bool
	// PythonZuvloop is the optional PYTHON_ZUVLOOP value (default false):
	// whether Python event and schedule handler invocations run on the zuvloop
	// event loop instead of the standard asyncio loop. It is a plain boolean and
	// is parsed with strconv.ParseBool's accepted forms (see ParseBool); an
	// unparseable value is a returned configuration error naming PYTHON_ZUVLOOP
	// rather than being silently coerced. It is GLOBAL and Python-only: it
	// applies to the invocation bootstrap of python3.14 apps that declare at
	// least one event or schedule handler, installs the pinned zuvloop package
	// into that app image only when it applies, and never changes a managed
	// service's command, startup, or event loop. False (the default) preserves
	// the standard asyncio behavior exactly and installs nothing extra.
	PythonZuvloop bool
	// PythonZuvloopSlowCallbackDuration is the optional
	// PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION value (default 0.1): the zuvloop
	// slow-callback threshold in seconds used by Python event and schedule
	// handler invocations. It is a finite positive number (not a Go duration),
	// and an invalid value is a returned configuration error naming the
	// variable. It is a worker-level baseline: an app can override it per
	// invocation with the same environment variable, and removing the app value
	// restores this baseline. It applies only when PythonZuvloop applies to the
	// image; it never affects services or non-zuvloop apps.
	PythonZuvloopSlowCallbackDuration float64
	// PythonZuvloopSlowCallbackCPU is the optional
	// PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME value (default false): whether
	// zuvloop records a thread CPU time on slow-callback spans in addition to
	// wall duration. It is parsed with Relay's ParseBool conventions (see
	// ParseBool), and an invalid value is a returned configuration error naming
	// the variable. Like the duration it is a per-process baseline that an app
	// can override per invocation with the same environment variable. It
	// applies only when PythonZuvloop applies to the image.
	PythonZuvloopSlowCallbackCPU bool
}

// Default max-concurrency, max-build-concurrency, and max-buffered-events
// values. The runner and runtime layers keep their own copies of these
// constants (a leaf package cannot import config); this package owns the
// env-facing defaults.
const (
	DefaultMaxConcurrentInvocations = 8
	// DefaultMaxConcurrentBuilds is the MAX_CONCURRENT_BUILDS value and
	// DefaultMaxWarmContainers the MAX_WARM_CONTAINERS value. The runtime
	// package keeps its own mirroring constants (a leaf package cannot import
	// config); this package owns the env-facing defaults.
	DefaultMaxConcurrentBuilds = 2
	DefaultMaxWarmContainers   = 8
	DefaultMaxBufferedEvents   = 16
	// DefaultPythonZuvloopSlowCallbackDuration is the zuvloop slow-callback
	// threshold applied when PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION is unset or
	// empty. It is the loop's own documented default, in seconds.
	DefaultPythonZuvloopSlowCallbackDuration = 0.1
	// DefaultMaxEventBytes is the byte cap applied to a message's raw `value`
	// when MAX_EVENT_BYTES is unset/empty. MaxEventBytesLimit is the hard
	// ceiling: a configured or default value above it is rejected, so the cap
	// can never be lifted into an unbounded read/parse.
	DefaultMaxEventBytes = 256 << 10
	MaxEventBytesLimit   = 1 << 20
	// DefaultWarmContainerIdleTimeout is the idle-eviction window applied when
	// WARM_CONTAINER_IDLE_TIMEOUT is unset/empty. The runtime package's own
	// default is only a fallback for direct NewManager callers; the worker
	// always passes config's resolved value.
	DefaultWarmContainerIdleTimeout = 5 * time.Minute
	// DefaultShutdownGrace is the graceful cleanup window applied to an idle
	// execution container when RUNTIME_SHUTDOWN_GRACE_PERIOD is unset/empty. The
	// runtime package keeps a mirroring default for direct NewManager callers;
	// the worker always passes config's resolved value.
	DefaultShutdownGrace = 30 * time.Second
	// MinRuntimeShutdownGrace is the smallest accepted
	// RUNTIME_SHUTDOWN_GRACE_PERIOD. A shorter window cannot cover a meaningful
	// bootstrap cleanup and would make the advertised grace indistinguishable
	// from an immediate kill, so startup rejects it instead of silently
	// clamping the operator's value.
	MinRuntimeShutdownGrace = time.Second
	// DefaultStreamRetention is the source-stream retention window applied when
	// REDIS_STREAM_RETENTION is UNSET. An explicitly empty value still disables
	// retention (see StreamRetention), preserving the historical opt-out. The
	// source trim uses XTRIM ... ACKED, so the default is safe on a shared
	// stream: an entry is removed only once every consumer group has
	// acknowledged it.
	DefaultStreamRetention = 24 * time.Hour
	// DefaultDLQRetention is the durable dead-letter retention window applied
	// when DLQ_RETENTION is UNSET; an explicitly empty value disables it. The
	// DLQ is stored in PostgreSQL, so retention is a bounded age-based delete,
	// never a broker stream trim. Seven days mirrors the schedule outbox's
	// retention. It is INDEPENDENT of the invocation-state terminal TTL below:
	// a DLQ row is durable operator data, a terminal invocation-state hash is
	// per-message Redis state.
	DefaultDLQRetention = 7 * 24 * time.Hour
	// DefaultInvocationRetention is the terminal invocation-state retention
	// window applied when REDIS_INVOCATION_RETENTION is UNSET; an explicitly
	// empty value disables it. It is the TTL applied to a message's
	// invocation-state hash only after the message has left the PEL. The
	// internal/broker/redis package cannot import config, so it keeps a mirroring
	// default (brokerredis.DefaultInvocationRetention), applied when a direct
	// NewConsumer/NewInvocationState caller supplies no explicit window; the
	// worker always passes config's resolved value (see ConsumerConfig).
	// Forty-eight hours is the historical terminal-bookkeeping window after
	// this change (it replaced a hard-coded 7 days).
	DefaultInvocationRetention = 48 * time.Hour
	// DefaultStatsRetention is the stale-owner retention window applied when
	// STATS_RETENTION is UNSET; an explicitly empty value disables compaction.
	// Seven days matches the DLQ and schedule-outbox windows: a dead worker's
	// stats row is retained long enough to cover a restart or a short outage,
	// then compacted so an unbounded stream of short-lived random NodeIDs
	// cannot grow the tables forever. A live worker's row is never pruned.
	DefaultStatsRetention = 7 * 24 * time.Hour
)

// Node identity constants. NODE_ID is REQUIRED and used verbatim (see
// ParseNodeID); the only generated identity is the per-process InstanceID, so
// its form is prefixed to tell it apart from an operator-supplied value, and the
// random suffix is 8 bytes of crypto/rand rendered as hex (collision-free for
// any realistic deployment). maxNodeIDLen bounds NODE_ID so it can never be
// used to smuggle unbounded data into a stats row key, a Redis consumer name, or
// a container label.
const (
	instanceIDPrefix = "instance-"
	maxNodeIDLen     = 128
)

// State-database pool defaults. Relay's state workload is low-frequency and
// short-transactional (reconciler status writes, a 5s stats flush, scheduler
// outbox writes, CLI reads), so a small bounded pool is correct and prevents a
// single worker from exhausting PostgreSQL connections when several replicas
// share one database. They are fixed internal defaults, not env knobs:
// PostgreSQL connection limits are an operator/deployment concern, and these
// values are deliberately conservative.
const (
	// DefaultDatabaseMaxOpenConns bounds each process's PostgreSQL connection
	// pool. Several Relay workers plus CLI commands may share one database, so
	// the per-process pool stays small.
	DefaultDatabaseMaxOpenConns = 8
	// DefaultDatabaseMaxIdleConns is the retained idle-connection count.
	DefaultDatabaseMaxIdleConns = 4
	// DefaultDatabaseConnMaxLifetime retires pooled connections periodically so
	// a database failover or restart is picked up without a process restart.
	DefaultDatabaseConnMaxLifetime = 30 * time.Minute
	// DefaultDatabaseConnMaxIdleTime closes connections idle in the pool.
	DefaultDatabaseConnMaxIdleTime = 5 * time.Minute
	// DefaultDatabaseConnectTimeout bounds the startup connectivity check.
	DefaultDatabaseConnectTimeout = 10 * time.Second
)

// Load reads the worker's configuration from the environment and returns a
// Config and the first configuration error, if any. Production calls it from
// worker.Run; administrative CLI commands use the narrow loaders below. A
// caller gets a Config value instead of reading environment variables directly.
//
// Every failure path RETURNS a clear, variable-naming error rather than logging
// and exiting, so Load never writes to a process boundary and never calls
// os.Exit: a missing required variable, an invalid NODE_ID, an
// invalid LOG_LEVEL, or an invalid positive integer/duration tuning knob is
// returned for worker startup to propagate. The process boundary — printing the
// error exactly once and choosing the exit code — stays in cmd/main.go.
//
// The broker is selected first: BROKER unset or empty defaults to redis; an
// explicit redis follows the same path. NATS is recognized: NATS_URI is
// required, NATS_STREAM and NATS_SUBJECT default to events, NATS_CONSUMER
// defaults to relay, and NATS_KV_BUCKET defaults to the reserved relay_state;
// the settings are validated and recorded on Config.NATS, then Load returns an
// explicit not-implemented error before any broker client or state resource is
// touched. Any other BROKER value is invalid. The three
// REDIS_* values are required only for the Redis backend. DATABASE_URI and
// NODE_ID are required
// independently of the broker selection: PostgreSQL backs the operator state
// view, per-node stats snapshots, and the durable schedule outbox, while NODE_ID
// is the node's stable identity. NODE_ID is additionally validated by
// ParseNodeID; there is NO hostname or generated fallback. InstanceID is always
// a fresh random "instance-<hex>" token unique to this process. The optional
// variables are read with os.Getenv and
// stay zero/empty when
// unset: the metrics, git-webhook, and discovery addresses (METRICS_ADDR,
// GIT_WEBHOOK_ADDR, DISCOVERY_ADDR) stay "" (no HTTP server), as do the
// NETWORKS list and the routing host override, preserving their opt-in
// semantics through the caller's non-empty guards. The retention windows are
// the exception to
// the "zero when unset" rule: for the Redis backend REDIS_STREAM_RETENTION
// defaults to DefaultStreamRetention (24h) and REDIS_INVOCATION_RETENTION to
// DefaultInvocationRetention (48h), while DLQ_RETENTION defaults to
// DefaultDLQRetention (7 days) and STATS_RETENTION to DefaultStatsRetention (7
// days) regardless of backend. An explicitly empty value disables the
// respective retention (0).
// MAX_CONCURRENT_INVOCATIONS and MAX_CONCURRENT_BUILDS default to 8 and 2, and
// MAX_BUFFERED_EVENTS to 16 (see ParsePositiveInt); MAX_EVENT_BYTES
// defaults to 256KiB with a hard ceiling of 1MiB and accepts a human-readable
// binary size or a bare integer byte count (see ParseMaxEventBytes);
// MAX_WARM_CONTAINERS defaults to 8; an invalid (zero, negative, non-integer,
// or above-limit) value is a returned configuration error. The retention
// windows instead log-and-disable rather than failing startup.
//
// RUNTIME_SHUTDOWN_GRACE_PERIOD defaults to DefaultShutdownGrace (30s) and must
// be a positive duration of at least MinRuntimeShutdownGrace (1s); it is the
// best-effort cleanup window for an idle execution container's bootstrap during
// runtime shutdown. It does not extend persistent service-container stop
// behavior, and the worker's authoritative shutdown budgets may reduce the
// effective remaining grace communicated to the bootstrap.
//
// SECRETS_PROVIDER defaults to "local". Selecting "infisical" additionally
// requires INFISICAL_PROJECT_ID, INFISICAL_ENVIRONMENT, INFISICAL_CLIENT_ID,
// and INFISICAL_CLIENT_SECRET; INFISICAL_SITE_URL defaults to the Infisical
// Cloud https origin and INFISICAL_SECRET_PATH to "/". The site URL must be
// https (Relay never disables certificate verification) and any missing
// required setting is a returned error naming the variable, never a fallback
// to local secret files.
func Load(logger *slog.Logger) (Config, error) {
	var cfg Config

	// Resolve the broker before any backend-specific setting, so each
	// selection reads only its own backend's requirements.
	selectedBroker, err := LoadBroker()
	if err != nil {
		return Config{}, err
	}
	cfg.Broker = selectedBroker

	// NATS is a recognized, approved configuration surface but not an
	// operational backend. Validate NATS_URI and the approved defaults, record
	// the resolved surface on the Config, then fail closed before any client,
	// database, or Docker resource is touched. This runs before DATABASE_URI so
	// an unimplemented selection never requires state or broker settings it
	// cannot use.
	if cfg.Broker == BrokerNATS {
		natsConfig, err := LoadNATSConfig()
		if err != nil {
			return Config{}, err
		}
		cfg.NATS = natsConfig
		cfg.InvocationRetention = natsConfig.InvocationRetention
		return cfg, errNATSNotImplemented()
	}

	// The state database DSN is required independently of the broker:
	// PostgreSQL backs the operator state view, the per-node stats snapshots,
	// and the durable schedule outbox. A missing value is a startup error naming
	// the variable, never a silent fallback.
	databaseURI, err := requiredEnv("DATABASE_URI")
	if err != nil {
		return Config{}, err
	}
	cfg.DatabaseURI = databaseURI

	// NODE_ID is REQUIRED: it is the node's single stable identity — the
	// Redis consumer name, the relay.node_id container-ownership label, and the
	// stats node key. A missing value is a startup error naming the variable; a
	// malformed one is rejected by ParseNodeID. There is no
	// hostname or generated fallback.
	nodeID, err := requiredEnv("NODE_ID")
	if err != nil {
		return Config{}, err
	}
	nodeID, err = ParseNodeID(nodeID)
	if err != nil {
		return Config{}, err
	}
	cfg.NodeID = nodeID

	// InstanceID is ALWAYS fresh so a stale process incarnation of the same
	// NodeID can never overwrite a newer one's stats snapshots.
	instanceID, err := newIdentityToken(instanceIDPrefix)
	if err != nil {
		return Config{}, err
	}
	cfg.InstanceID = instanceID

	// Redis settings are read, required, and validated only for the Redis
	// backend. The NATS gate above returns before this branch, so NATS never
	// inherits Redis requirements.
	if cfg.Broker == BrokerRedis {
		uri, err := requiredEnv("REDIS_URI")
		if err != nil {
			return Config{}, err
		}
		cfg.RedisURI = uri

		stream, err := requiredEnv("REDIS_STREAM")
		if err != nil {
			return Config{}, err
		}
		cfg.RedisStream = stream

		group, err := requiredEnv("REDIS_GROUP")
		if err != nil {
			return Config{}, err
		}
		cfg.RedisGroup = group

		cfg.StreamRetention = retentionEnv(logger, "REDIS_STREAM_RETENTION", DefaultStreamRetention)
		cfg.InvocationRetention = retentionEnv(logger, "REDIS_INVOCATION_RETENTION", DefaultInvocationRetention)
	}

	// Retention windows degrade rather than fail startup: a bad value logs and
	// disables the respective retention. The unset-vs-empty distinction is
	// deliberate — UNSET applies the documented default, while an explicitly
	// empty value keeps the historical opt-out (disabled).
	cfg.DLQRetention = retentionEnv(logger, "DLQ_RETENTION", DefaultDLQRetention)
	cfg.StatsRetention = retentionEnv(logger, "STATS_RETENTION", DefaultStatsRetention)
	cfg.MetricsAddr = getEnv("METRICS_ADDR", "")
	cfg.GitWebhookAddr = getEnv("GIT_WEBHOOK_ADDR", "")
	cfg.DiscoveryAddr = getEnv("DISCOVERY_ADDR", "")

	secretsCfg, err := LoadSecretsConfig()
	if err != nil {
		return Config{}, err
	}
	cfg.Secrets = secretsCfg

	if _, err := ParseLogLevel(getEnv("LOG_LEVEL", "INFO")); err != nil {
		return Config{}, err
	}

	maxInvocations, err := ParsePositiveInt(
		"MAX_CONCURRENT_INVOCATIONS",
		getEnv("MAX_CONCURRENT_INVOCATIONS", strconv.Itoa(DefaultMaxConcurrentInvocations)),
	)
	if err != nil {
		return Config{}, err
	}
	cfg.MaxConcurrentInvocations = maxInvocations

	maxBuilds, err := ParsePositiveInt(
		"MAX_CONCURRENT_BUILDS",
		getEnv("MAX_CONCURRENT_BUILDS", strconv.Itoa(DefaultMaxConcurrentBuilds)),
	)
	if err != nil {
		return Config{}, err
	}
	cfg.MaxConcurrentBuilds = maxBuilds

	maxWarm, err := ParsePositiveInt(
		"MAX_WARM_CONTAINERS",
		getEnv("MAX_WARM_CONTAINERS", strconv.Itoa(DefaultMaxWarmContainers)),
	)
	if err != nil {
		return Config{}, err
	}
	cfg.MaxWarmContainers = maxWarm

	maxBufferedEvents, err := ParsePositiveInt(
		"MAX_BUFFERED_EVENTS",
		getEnv("MAX_BUFFERED_EVENTS", strconv.Itoa(DefaultMaxBufferedEvents)),
	)
	if err != nil {
		return Config{}, err
	}
	cfg.MaxBufferedEvents = maxBufferedEvents

	maxEventBytes, err := ParseMaxEventBytes(
		"MAX_EVENT_BYTES",
		getEnv("MAX_EVENT_BYTES", bytesize.Format(DefaultMaxEventBytes)),
	)
	if err != nil {
		return Config{}, err
	}
	cfg.MaxEventBytes = maxEventBytes

	cfg.Networks = ParseNetworks(getEnv("NETWORKS", ""))

	cfg.RoutingHostOverride = getEnv("ROUTING_HOST_OVERRIDE", "")

	serviceBindAddr, serviceAdvertiseAddr, err := LoadServicePublication()
	if err != nil {
		return Config{}, err
	}
	cfg.ServiceBindAddr = serviceBindAddr
	cfg.ServiceAdvertiseAddr = serviceAdvertiseAddr

	warmTimeout, err := ParsePositiveDuration(
		"WARM_CONTAINER_IDLE_TIMEOUT",
		getEnv("WARM_CONTAINER_IDLE_TIMEOUT", DefaultWarmContainerIdleTimeout.String()),
	)
	if err != nil {
		return Config{}, err
	}
	cfg.WarmContainerIdleTimeout = warmTimeout

	shutdownGraceValue := getEnv(
		"RUNTIME_SHUTDOWN_GRACE_PERIOD", DefaultShutdownGrace.String(),
	)
	shutdownGrace, err := ParsePositiveDuration(
		"RUNTIME_SHUTDOWN_GRACE_PERIOD", shutdownGraceValue,
	)
	if err != nil {
		return Config{}, err
	}
	if shutdownGrace < MinRuntimeShutdownGrace {
		return Config{}, fmt.Errorf(
			"invalid RUNTIME_SHUTDOWN_GRACE_PERIOD %q: must be at least %s",
			shutdownGraceValue, MinRuntimeShutdownGrace,
		)
	}
	cfg.RuntimeShutdownGrace = shutdownGrace

	hotReload, err := ParseBool("HOT_RELOAD", getEnv("HOT_RELOAD", "false"))
	if err != nil {
		return Config{}, err
	}
	cfg.HotReload = hotReload

	pythonZuvloop, err := ParseBool("PYTHON_ZUVLOOP", getEnv("PYTHON_ZUVLOOP", "false"))
	if err != nil {
		return Config{}, err
	}
	cfg.PythonZuvloop = pythonZuvloop

	slowCallbackDuration, err := ParsePositiveSeconds(
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION",
		getEnv(
			"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION",
			strconv.FormatFloat(DefaultPythonZuvloopSlowCallbackDuration, 'g', -1, 64),
		),
	)
	if err != nil {
		return Config{}, err
	}
	cfg.PythonZuvloopSlowCallbackDuration = slowCallbackDuration

	slowCallbackCPU, err := ParseBool(
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME",
		getEnv("PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME", "false"),
	)
	if err != nil {
		return Config{}, err
	}
	cfg.PythonZuvloopSlowCallbackCPU = slowCallbackCPU

	return cfg, nil
}

// LoadDatabaseURI resolves just the state-database DSN from the environment.
// It exists for the administrative commands (`app ls`, `app inspect`, `stats`,
// `stats reset`) that need PostgreSQL but must work with no REDIS_URI,
// REDIS_STREAM, REDIS_GROUP, or Docker configured: those commands read/write the
// operator state view only. A missing DATABASE_URI returns a clear
// variable-naming error rather than a zero DSN, so an unconfigured CLI reports
// the real cause instead of a connection failure.
func LoadDatabaseURI() (string, error) {
	return requiredEnv("DATABASE_URI")
}

// LoadServicePublication resolves the optional service host-publication settings
// (SERVICE_BIND_ADDR and SERVICE_ADVERTISE_ADDR) for administrative commands
// that must know whether publication is configured without building the worker
// configuration. It applies the same validation and advertise defaulting as
// Load, so `relay app inspect` reports the same effective values the worker
// uses. Both values are empty when publication is disabled.
//
// SERVICE_ADVERTISE_ADDR defaults to SERVICE_BIND_ADDR whenever it is omitted,
// empty, or whitespace-only. SERVICE_BIND_ADDR treats an empty value as unset:
// publication is disabled.
func LoadServicePublication() (string, string, error) {
	return parseServicePublication(
		os.Getenv("SERVICE_BIND_ADDR"),
		os.Getenv("SERVICE_ADVERTISE_ADDR"),
	)
}

// parseServicePublication validates SERVICE_BIND_ADDR and
// SERVICE_ADVERTISE_ADDR and applies the advertise default. Both must be empty
// or a single static IP address; a non-empty advertise without bind is rejected
// because nothing would be published. The parsed addresses are canonicalized
// through netip so equivalent spellings compare equal. An empty or
// whitespace-only advertise inherits the bind address.
func parseServicePublication(bindValue, advertiseValue string) (string, string, error) {
	bind, err := ParseServiceAddress("SERVICE_BIND_ADDR", bindValue)
	if err != nil {
		return "", "", err
	}
	advertise, err := ParseServiceAddress(
		"SERVICE_ADVERTISE_ADDR", advertiseValue)
	if err != nil {
		return "", "", err
	}
	if advertise == "" {
		advertise = bind
	}
	if advertise != "" && bind == "" {
		return "", "", fmt.Errorf(
			"SERVICE_ADVERTISE_ADDR requires SERVICE_BIND_ADDR")
	}
	return bind, advertise, nil
}

// ParseServiceAddress parses one static host IP used for service publication.
// Empty is valid and means "not configured". Hostnames, wildcard/unspecified
// addresses (0.0.0.0, ::), multicast addresses, IPv4 broadcast
// (255.255.255.255), IPv4-mapped IPv6 addresses (::ffff:192.0.2.1), and
// zone-scoped IPv6 addresses are rejected: Relay binds exactly the configured
// interface and must never silently widen publication to every interface.
// Loopback and link-local unicast addresses are accepted because they are real
// host addresses, but they limit reachability to the local host or link.
//
// The address family is explicit in the literal (there is no interface or
// family selection and no DNS resolution), and both IPv4 and IPv6 are
// supported. The address is returned in netip's canonical form so configuration
// comparisons are spelling-invariant.
func ParseServiceAddress(name, value string) (string, error) {
	v := strings.TrimSpace(value)
	if v == "" {
		return "", nil
	}
	addr, err := netip.ParseAddr(v)
	if err != nil {
		return "", fmt.Errorf(
			"invalid %s %q: must be a static IPv4 or IPv6 address", name, value)
	}
	if addr.Is4In6() {
		return "", fmt.Errorf(
			"invalid %s %q: IPv4-mapped IPv6 addresses are not supported; use the IPv4 form", name, value)
	}
	if addr.Zone() != "" {
		return "", fmt.Errorf(
			"invalid %s %q: zone-scoped addresses are not supported", name, value)
	}
	if addr.IsUnspecified() {
		return "", fmt.Errorf(
			"invalid %s %q: wildcard addresses are not allowed", name, value)
	}
	if addr.IsMulticast() {
		return "", fmt.Errorf(
			"invalid %s %q: multicast addresses are not allowed", name, value)
	}
	if !addr.IsGlobalUnicast() && !addr.IsLoopback() && !addr.IsLinkLocalUnicast() {
		return "", fmt.Errorf(
			"invalid %s %q: must be a usable unicast host address", name, value)
	}
	return addr.String(), nil
}

// ParseBool parses a boolean environment value using strconv.ParseBool's
// accepted forms (1, t, T, TRUE, true, True, 0, f, F, FALSE, false, False);
// surrounding whitespace is trimmed first. Callers resolve any default at the
// getEnv call site. An empty or otherwise unparseable value is an error naming
// the variable, so a typo fatally fails startup rather than silently flipping a
// behavior (unlike the log-and-disable retention windows).
func ParseBool(name, value string) (bool, error) {
	v := strings.TrimSpace(value)
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("invalid %s %q: must be a boolean", name, value)
	}
	return b, nil
}

// ParseMaxEventBytes parses the MAX_EVENT_BYTES value: the maximum byte length
// of a message's raw `value` field. Callers resolve the default at the getEnv
// call site. It accepts a human-readable binary size (B, KiB, MiB, or GiB; e.g.
// "256KiB", "1MiB") or a bare positive integer byte count for backwards
// compatibility (e.g. "262144"), up to MaxEventBytesLimit (surrounding
// whitespace trimmed). It rejects empty, non-numeric, float, zero, negative,
// decimal units (KB/MB/GB), overflow, and above-limit values; the error names
// the variable, the required form, and the hard maximum. Zero is never read as
// "unlimited": the cap must always be a real bound. It is the ceiling analogue
// of ParsePositiveInt, so a typo fails startup instead of silently removing the
// oversized-message guard.
func ParseMaxEventBytes(name, value string) (int, error) {
	n, err := bytesize.ParseSize(value)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %v (hard maximum %s)", name, value, err, bytesize.Format(MaxEventBytesLimit))
	}
	if n > int64(MaxEventBytesLimit) {
		return 0, fmt.Errorf("invalid %s %q: must be no greater than %s", name, value, bytesize.Format(MaxEventBytesLimit))
	}
	return int(n), nil
}

// ParsePositiveInt parses a positive-integer environment value. Callers resolve
// any default at the getEnv call site, so the value here is the provided one. It
// accepts any parseable positive integer (surrounding whitespace is trimmed) and
// rejects empty, non-numeric, float, negative, zero, and overflow values. The
// error names the variable and the required form so callers (Load and tests)
// render a clear configuration error.
func ParsePositiveInt(name, value string) (int, error) {
	v := strings.TrimSpace(value)
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: must be a positive integer", name, value)
	}
	if n <= 0 {
		return 0, fmt.Errorf("invalid %s %q: must be a positive integer", name, value)
	}
	return n, nil
}

// ParsePositiveDuration parses a positive Go duration environment value.
// Callers resolve any default at the getEnv call site, so the value here is the
// provided one. It must parse via time.ParseDuration AND be strictly positive
// (e.g. "5m", "90s", "1h30m"); empty, zero, negative, and malformed values are
// errors naming the variable. It is the duration analogue of ParsePositiveInt,
// used for WARM_CONTAINER_IDLE_TIMEOUT so a typo fails startup instead of
// silently disabling container eviction.
func ParsePositiveDuration(name, value string) (time.Duration, error) {
	v := strings.TrimSpace(value)
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: must be a positive duration", name, value)
	}
	if d <= 0 {
		return 0, fmt.Errorf("invalid %s %q: must be a positive duration", name, value)
	}
	return d, nil
}

// ParsePositiveSeconds parses a positive number-of-seconds environment value.
// Callers resolve any default at the getEnv call site, so the value here is the
// provided one. It accepts a base-10 decimal number (surrounding whitespace is
// trimmed) and rejects empty, non-numeric, zero, negative, NaN, and infinite
// values. Unlike ParsePositiveDuration it takes a bare numeric seconds value
// rather than Go duration syntax because it feeds zuvloop's
// slow_callback_duration, which is expressed in seconds. The error names the
// variable and the required form so a typo fails startup instead of silently
// disabling or distorting slow-callback telemetry.
func ParsePositiveSeconds(name, value string) (float64, error) {
	v := strings.TrimSpace(value)
	seconds, err := strconv.ParseFloat(v, 64)
	if err != nil || math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds <= 0 {
		return 0, fmt.Errorf(
			"invalid %s %q: must be a finite positive number of seconds", name, value)
	}
	return seconds, nil
}

// ParseNetworks parses the NETWORKS value: a comma-separated list of Docker
// network names. Each entry is trimmed of surrounding whitespace, empty entries
// are ignored, duplicates are removed, and the DECLARATION order is preserved
// (unlike the former template-level normalization, which sorted). An unset or
// all-empty value yields nil, so "no networks" is the nil slice. It never
// fails: a network name is an operator-supplied Docker identifier, and an
// invalid one surfaces as a startup verification failure rather than a parse
// error. The value is startup configuration, parsed once by Load.
func ParseNetworks(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	seen := make(map[string]bool)
	var out []string
	for part := range strings.SplitSeq(value, ",") {
		name := strings.TrimSpace(part)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, name)
	}
	return out
}

// ParseNodeID validates a NODE_ID value into the stable node identity.
// NODE_ID is REQUIRED: callers resolve it with requiredEnv before validating,
// so an empty (or whitespace-only) value is an error rather than a generated
// fallback. The value is trimmed, must be at most maxNodeIDLen bytes, and may
// contain only ASCII letters, digits, '.', '_' and '-'. Any other value is an
// error naming NODE_ID (never silently coerced), so a missing or typo'd value
// fails startup rather than producing an unexpected consumer name or stats node key.
func ParseNodeID(value string) (string, error) {
	v := strings.TrimSpace(value)
	if v == "" {
		return "", fmt.Errorf("invalid NODE_ID %q: must not be empty", value)
	}
	if len(v) > maxNodeIDLen {
		return "", fmt.Errorf("invalid NODE_ID %q: must be at most %d characters", value, maxNodeIDLen)
	}
	for _, r := range v {
		if !isNodeIDChar(r) {
			return "", fmt.Errorf("invalid NODE_ID %q: only letters, digits, '.', '_' and '-' are allowed", value)
		}
	}
	return v, nil
}

// isNodeIDChar reports whether r is a permitted NODE_ID character. The set
// is deliberately conservative (ASCII letters, digits, '.', '_', '-'): the value
// becomes a stats row key and appears in logs, so whitespace-bearing, ambiguous,
// or non-ASCII values are rejected.
func isNodeIDChar(r rune) bool {
	switch {
	case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		return true
	case r == '.', r == '_', r == '-':
		return true
	default:
		return false
	}
}

// newIdentityToken returns prefix followed by 8 bytes of crypto/rand rendered as
// lowercase hex (e.g. "instance-1f3a..."). A rand failure is returned rather than
// falling back to a predictable value: an identity that silently repeats could
// alias another process's stats row.
func newIdentityToken(prefix string) (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate %s identity: %w", strings.TrimSuffix(prefix, "-"), err)
	}
	return prefix + hex.EncodeToString(b[:]), nil
}

// logLevelNames are the documented LOG_LEVEL values, in order of increasing
// verbosity, used to render a helpful error message on an invalid value.
var logLevelNames = []string{"DEBUG", "INFO", "WARN", "ERROR"}

// ParseLogLevel parses a LOG_LEVEL value into a slog.Level. It trims leading
// and trailing whitespace and is case-insensitive ("info"/"Info"/"INFO" all
// work), though the documented form is uppercase. The accepted values map
// 1:1 onto slog's built-in levels: DEBUG, INFO, WARN and ERROR. "WARNING" is
// NOT accepted — it is treated as an invalid value, not an alias for WARN. An
// empty value returns slog.LevelInfo (the default). Any other value returns an
// error listing the valid values so callers can render a clear configuration
// error rather than silently falling back.
func ParseLogLevel(value string) (slog.Level, error) {
	switch strings.ToUpper(strings.TrimSpace(value)) {
	case "":
		return slog.LevelInfo, nil
	case "DEBUG":
		return slog.LevelDebug, nil
	case "INFO":
		return slog.LevelInfo, nil
	case "WARN":
		return slog.LevelWarn, nil
	case "ERROR":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf(
			"invalid LOG_LEVEL %q: valid values are %s",
			value, strings.Join(logLevelNames, ", "),
		)
	}
}

// retentionEnv resolves a retention window from the environment variable name.
// Unlike getEnv it distinguishes UNSET from explicitly empty: UNSET returns
// defaultWindow (the documented default), while an explicitly set value — empty
// included — is parsed by parseRetention, where empty/zero/negative disables
// retention (0). This preserves the historical opt-out: setting the variable to
// an empty string still turns retention off, while leaving it unset keeps the
// default on by default.
func retentionEnv(logger *slog.Logger, name string, defaultWindow time.Duration) time.Duration {
	value, ok := os.LookupEnv(name)
	if !ok {
		return defaultWindow
	}
	return parseRetention(logger, name, value)
}

// parseRetention parses a stream-retention window from the environment variable
// name (passed as value). It returns 0 when value is empty or whitespace-only,
// which disables retention entirely (no goroutine, no trims). A malformed
// duration or a zero/negative value is logged (naming the variable) and
// retention is disabled (0): a bad retention value therefore logs and disables
// rather than failing startup. This is deliberate — a typo in one optional
// variable must not take down the worker; the operator sees the log line and
// the disabled behavior. The value carries no credentials, so echoing it in the
// log line is safe. The same helper serves REDIS_STREAM_RETENTION,
// DLQ_RETENTION, REDIS_INVOCATION_RETENTION, and STATS_RETENTION; only the
// caller's unset default differs.
func parseRetention(logger *slog.Logger, name, value string) time.Duration {
	if strings.TrimSpace(value) == "" {
		return 0
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		logger.Warn("invalid retention window; retention disabled", "variable", name, "value", value, "error", err)
		return 0
	}
	if d <= 0 {
		logger.Warn("retention window must be positive; retention disabled", "variable", name, "value", value)
		return 0
	}
	return d
}

// requiredEnv returns the value of the environment variable key, or a clear
// configuration error if it is empty. It returns rather than exiting so the
// caller (worker startup or a narrow loader) propagates the failure to
// cmd/main.go, which owns error printing and process exit.
func requiredEnv(key string) (string, error) {
	if value := os.Getenv(key); value != "" {
		return value, nil
	}
	return "", fmt.Errorf("required environment variable %s is not set", key)
}

// getEnv returns the value of the environment variable key, or defaultValue if
// it is empty.
func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

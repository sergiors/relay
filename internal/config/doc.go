// Package config resolves Relay's runtime settings from the environment at the
// executable boundary. worker.Run calls Load once at worker startup and passes
// the resulting Config value around; the administrative CLI commands instead
// call the narrow LoadDatabaseURI loader for just the values they need.
// Application code never reads environment variables directly.
//
// Most Config fields map 1:1 to environment variables; Secrets groups
// SECRETS_PROVIDER and provider-specific settings, and InstanceID is always
// generated per process. BROKER is required and selects the event backend:
// missing or empty is an error before backend-specific settings are read; NATS
// validates its settings (only NATS_URI is required;
// NATS_STREAM, NATS_SUBJECT, NATS_CONSUMER, and NATS_KV_BUCKET default to
// events, events, relay, and relay_state) and never reads Redis settings, and
// any other value is invalid. The NATS key-value bucket is created only when
// the same startup creates the source stream; otherwise it must already exist.
// The
// REDIS_* connection and retention settings are parsed only for the Redis
// backend, while DATABASE_URI and NODE_ID are required independently of the
// selected operational broker. The required worker
// variables and malformed non-retention tuning knobs are RETURNED as errors from
// Load, not fatal: the
// caller propagates them to
// cmd/main.go, the sole process boundary that prints the error and owns
// os.Exit. The optional addresses, routing host override, and the NETWORKS
// list stay zero/empty when unset. The retention windows default when unset
// (REDIS_STREAM_RETENTION 24h, DLQ_RETENTION 7d,
// REDIS_INVOCATION_RETENTION 48h, STATS_RETENTION 7d; NATS selects the shared
// 48h invocation default without reading Redis settings); an explicitly empty,
// zero, or negative value disables them, and a malformed value logs and
// disables instead of failing. SECRETS_PROVIDER defaults to the local file
// provider; selecting Infisical requires its project, environment, and
// Universal Auth credentials, and the site URL must be https. The parse
// helpers (ParsePositiveInt, ParsePositiveDuration,
// ParseLogLevel, ParseMaxEventBytes, ParseNetworks) are exported and pure so
// they are directly testable.
package config

// Package nats is the end-to-end host for Relay's operational NATS JetStream
// broker selection.
//
// The tests carry the "e2e" and "nats" build tags, so default E2E targets
// require neither NATS nor a NATS client. TEST_NATS_URI and TEST_DATABASE_URI
// must be set explicitly; there is no default endpoint. Docker must be reachable
// through client.FromEnv because the worker builds and runs the test app.
//
// The suite invokes the real worker entry point (worker.Run) with the production
// BROKER=nats selection against Compose-managed JetStream, PostgreSQL, and the
// Docker runtime; it never substitutes a fake backend or a second entry point.
// Most scenarios provision the stream, consumer, and key-value resources
// themselves; the startup scenario instead provisions nothing, because
// production Relay creates missing resources with safe defaults during
// startup and reuses them on a sequential restart without recreating them.
// That creation covers the bucket only alongside a stream Relay created
// in the same startup: a bucket missing beside an existing stream fails
// closed instead of being created (possible lost durable state).
//
// The opt-in clustered scenarios (TEST_NATS_CLUSTER, run through
// make ci-local-nats-cluster-e2e) provision their own disposable
// three-server file-backed JetStream cluster instead of TEST_NATS_URI
// and verify a real worker through stream-leader loss with quorum
// intact, quorum loss and recovery, dead-letter persistence before
// settlement, and schedule execution.
//
// Coverage pins missing-resource initialization and reuse, an unsafe or
// otherwise incompatible existing stream, a missing bucket beside an
// existing stream, and other incompatible existing startup resources,
// control-socket
// readiness, real Node and Python handlers that call back from built runtime
// containers, durable settlement evidence, event filtering and multi-handler
// matching, terminal-failure dead-letter persistence before acknowledgment, and
// schedule occurrence execution across a sequential worker restart. Linux-only
// scenarios also verify TCP interruption and recovery with a running worker
// process, a file-backed JetStream server restart while a real handler is
// running, and claim recovery after abrupt process termination.
//
// The worker uses Relay's fixed application and runtime paths (/apps and
// /run/relay), so the suite must run inside the scoped CI container as root,
// where it may create them. This is why it is an opt-in target, separate from
// the default E2E suite.
package nats

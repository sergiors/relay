// Package redis is the end-to-end host for Relay's operational Redis Streams
// broker selection.
//
// The tests carry the "e2e" and "redis" build tags, so default E2E targets
// require neither Redis nor a Redis client. TEST_REDIS_URI and
// TEST_DATABASE_URI must be set explicitly; there is no default endpoint.
// Docker must be reachable through client.FromEnv because the worker builds
// and runs the test app.
//
// The suite invokes the real worker entry point (worker.Run) with the
// production BROKER=redis selection against Compose-managed Redis Streams,
// PostgreSQL, and the Docker runtime; it never substitutes a fake backend or a
// second entry point. Every test provisions its own uniquely named stream,
// consumer group, application, node identity, and PostgreSQL schema: the
// worker's startup bootstrap creates the missing stream and group with safe
// defaults, and the test removes the resources it used afterwards.
//
// Coverage pins event-only recovery from a missing active app image: after the
// label-filtered app image is removed out of band, a published event must
// remain in the group PEL at attempt 0 — no callback, no dead-letter row, no
// acknowledgment — while the image is absent, and the worker's own image-hint
// recovery must rebuild the image and execute the handler exactly once at
// attempt 1 before the delivery settles with an empty PEL. The tests never
// prepare, reconcile, restart, or inject a hint themselves; recovery is driven
// solely by the event path. Deterministic synchronization barriers are the
// worker's fixed missing-image log lines: the event-path preflight skip and
// the reconciler's image-missing recovery success.
//
// The worker uses Relay's fixed application and runtime paths (/apps and
// /run/relay), so the suite must run inside the scoped CI container as root,
// where it may create them. This is why it is an opt-in target, separate from
// the default E2E suite; run it through make ci-local-e2e-redis.
package redis

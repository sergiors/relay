// Package redis is the opt-in end-to-end host for Relay's operational Redis
// worker.
//
// The tests carry the "e2e" and "redis" build tags and require explicit
// TEST_REDIS_URI and TEST_DATABASE_URI values. They invoke worker.Run with the
// production Redis broker and use Docker to build and run the test app.
//
// Relay uses fixed /apps and /run/relay paths. Run the suite as root inside the
// scoped CI container with make ci-local-redis-e2e, which supplies Compose Redis
// and PostgreSQL plus the nested Docker daemon. Host runs must provide those
// paths and reachable Redis, PostgreSQL, and Docker endpoints.
package redis

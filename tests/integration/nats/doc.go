// Package nats is the test-tree host for opt-in capability tests against a
// real NATS JetStream server.
//
// The tests themselves live in package nats_test and are additionally guarded
// by the "nats" build tag, so the regular integration targets never require
// NATS. The suite requires an explicit TEST_NATS_URI endpoint and has no
// default: run it through make ci-local-nats-test (Compose-local server), or
// set TEST_NATS_URI and invoke the make test-integration-nats /
// test-integration-nats-race targets (no PostgreSQL or Redis is required).
//
// The scenarios check JetStream primitives Relay may rely on; they do not
// exercise the broker-neutral invocation lifecycle contract.
package nats

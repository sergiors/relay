// Package brokertest provides reusable, behavior-focused conformance
// scenarios for Relay's broker-neutral contracts: the invocation lifecycle
// contract (invocation.State), the schedule-publication boundary
// (cron.Publisher's publish-if-new contract), and delivery settlement through
// the broker-neutral consumer and inspector contracts.
//
// The suites live in test-support code, never in a broker adapter: a backend
// fixture adapts its real durable storage to InvocationStateFixture,
// SchedulePublisherFixture, or SettlementFixture and runs the shared scenarios
// unchanged, so each broker backend proves the same mandatory semantics
// against its own storage. Provider-specific mechanics (Redis Lua atomicity,
// XPENDING/XAUTOCLAIM recovery, key grammar, retention trimming, publish-script
// rollback, NATS generation fencing and terminal expiry) stay in the adapter's own
// suites; this package never reaches below the neutral contracts and
// introduces no production interface of its own.
//
// # Fixture contract
//
// InvocationStateFixture binds one backend scope (unique per suite run) to a
// deterministic clock:
//
//   - NewState returns an invocation.State bound to msgID. Repeated calls
//     with the same msgID observe ONE shared durable state (a redelivery, or
//     another replica's view of the same message); different msgIDs are
//     isolated from each other. The returned State observes the fixture clock.
//   - The clock starts at an arbitrary instant and moves ONLY when Advance is
//     called; Advance is forward-only. Deadlines, protection horizons, and
//     retry backoffs are computed against this clock, so scenarios assert
//     exact boundaries without sleeping.
//   - The fixture is scoped to one RunInvocationStateConformance call and
//     owns cleanup of the state it creates.
//
// SettlementFixture binds one isolated backend namespace per subtest and
// drives the production consumer and inspector through the broker-neutral
// contracts:
//
//   - NewScope returns a SettlementScope owning one unique stream/group
//     namespace, a Publish callback that stores one raw event payload and
//     returns its logical source message ID, an Inspect callback backed by the
//     backend's production broker.Inspector, and a NewConsumer callback backed
//     by the backend's production broker.Consumer composition. The fixture
//     owns cleanup, and callbacks run on the test goroutine with the subtest T.
//   - The suite supplies its own in-memory dlq.Store, so it can observe the
//     exact rows and settlement marks the adapter performs without requiring
//     PostgreSQL; provider suites retain the real-PostgreSQL and
//     fault-injection coverage.
//
// SchedulePublisherFixture binds one run-unique occurrence-identity family
// and one isolated storage scope per subtest:
//
//   - UniqueApp returns an app-name component unique to the suite run, so
//     occurrence identities (and their backend dedup markers) never collide
//     across runs; the fixture owns cleanup of the whole family.
//   - NewScope returns a SchedulePublisherScope holding a factory for the
//     backend's EXISTING cron.Publisher instances bound to ONE fresh
//     isolated namespace (its own stream/storage) plus StoredEnvelopes, a
//     fail-closed observer over exactly the envelope bytes that namespace
//     persisted — an unreadable scope must surface an error, never an empty
//     slice, so exact-count assertions cannot pass on a read failure.
//     Distinct NewPublisher calls model distinct workers of one deployment
//     sharing that namespace; dedup is asserted only WITHIN one scope's
//     namespace (see Known limitations).
//
// # Scenarios
//
// RunInvocationStateConformance runs these subtests, in order:
//
//	claim_completes_to_terminal_ok
//	stale_claim_cannot_overwrite_newer_claim
//	exhausted_marker_never_downgraded_by_complete
//	running_marker_protects_until_deadline
//	retry_backoff_gates_then_reclaims_with_fresh_token
//	crash_mid_attempt_reclaims_as_next_attempt
//	try_start_never_writes_terminal_marker
//	invalid_claim_rejected_by_every_cas_transition
//	concurrent_claims_exclude_each_other
//	classification_claimed_exactly_once
//	schedule_descriptor_pins_on_first_admission
//	schedule_rejection_reserved_exactly_once
//	active_admission_beats_rejection
//	concurrent_schedule_admissions_single_winner
//	protected_skip_reports_wait_not_terminal
//	trace_lineage_recorded_and_read_back
//	distinct_invocations_on_one_delivery_progress_independently
//
// RunSchedulePublisherConformance runs these subtests, in order:
//
//	first_publish_stores_single_envelope
//	repeat_publish_is_clean_duplicate
//	stable_identity_deduplicates_across_publishers
//	concurrent_duplicate_publishes_store_once
//
// RunDeliverySettlementConformance runs these subtests, in order:
//
//	successful_delivery_settles_and_inspects_settled
//	retryable_failure_leaves_delivery_unsettled
//	exhausted_delivery_dead_letters_before_settlement
//	malformed_delivery_dead_letters_placeholder
//
// # Guarantee matrix
//
// Mandatory semantics covered by these suites (backend-neutral contracts):
//
//   - Atomic claim, attempt+token fencing: stale_claim_cannot_overwrite_
//     newer_claim, invalid_claim_rejected_by_every_cas_transition,
//     protected_skip_reports_wait_not_terminal.
//   - Concurrent exclusion across two racing replicas on one shared message
//     (channel barrier, no sleeps, deterministic fixture clock):
//     concurrent_claims_exclude_each_other (exactly one claim starts; the
//     loser reports the winner's live attempt with a positive wait),
//     concurrent_schedule_admissions_single_winner (exactly one proposal
//     pins and starts; the other adopts the winner's descriptor and stays
//     pending).
//   - Terminal monotonicity (terminal markers never re-open, success never
//     downgrades exhaustion, TryStart never writes a terminal marker):
//     claim_completes_to_terminal_ok,
//     exhausted_marker_never_downgraded_by_complete,
//     try_start_never_writes_terminal_marker.
//   - Bounded at-least-once recovery (protection horizon, exact eligibility
//     boundary, crash reclaim as next attempt with a fresh token, retry
//     backoff gating): running_marker_protects_until_deadline,
//     retry_backoff_gates_then_reclaims_with_fresh_token,
//     crash_mid_attempt_reclaims_as_next_attempt.
//   - Exactly-once logical classification: classification_claimed_exactly_once.
//   - Schedule occurrence identity (pin-once descriptor, exactly-once
//     rejection reservation, admission beats rejection):
//     schedule_descriptor_pins_on_first_admission,
//     schedule_rejection_reserved_exactly_once,
//     active_admission_beats_rejection.
//   - Best-effort durable trace lineage that never disturbs lifecycle:
//     trace_lineage_recorded_and_read_back.
//   - Schedule publication publish-if-new over the existing cron.Publisher:
//     first publish reports published and stores exactly one byte-exact
//     envelope, repeats (including from another worker's publisher
//     instance) are clean duplicates that store nothing new, occurrence
//     identity/envelope bytes are stable across re-derivations, and racing
//     publisher instances over ONE shared namespace store once:
//     first_publish_stores_single_envelope,
//     repeat_publish_is_clean_duplicate,
//     stable_identity_deduplicates_across_publishers,
//     concurrent_duplicate_publishes_store_once.
//   - Broker-neutral delivery settlement through the production consumer and
//     inspector: a successful event acknowledges and inspects settled with no
//     dead-letter rows or marks; a retryable failure leaves the delivery
//     unsettled with no rows or row-matching marks; an exhausted invocation
//     persists its stable exactly-attributed row and marks it settled only
//     after the inspector can prove settlement; and a malformed (pre-handler)
//     delivery persists and settles its placeholder row without running the
//     handler. Every dead-letter mark observes its row already persisted and
//     the delivery already Settled:
//     successful_delivery_settles_and_inspects_settled,
//     retryable_failure_leaves_delivery_unsettled,
//     exhausted_delivery_dead_letters_before_settlement,
//     malformed_delivery_dead_letters_placeholder.
//
// Guarantees deliberately NOT duplicated here, covered by existing tests:
//
//   - Redis script behavior under concurrency and transport faults:
//     internal/broker/redis/invocation_atomic_integration_test.go and the
//     other package-local provider suites.
//   - Publish-script rollback on XADD failure, dedup-marker TTL windows,
//     and trace-field sidecar writes: internal/broker/redis/
//     publisher_unit_test.go and tests/integration/schedule/
//     publisher_integration_test.go.
//   - Consumer-group loss/recovery, XPENDING/XAUTOCLAIM reclaim, retention
//     trimming, ACK ownership/generation fencing: internal/broker/redis
//     group/recovery/ack suites plus tests/integration/stream.
//   - Delivery settlement ordering (DLQ persisted before ACK, pending on any
//     unresolved outcome, Settled as the only control signal):
//     internal/processing unit tests (TestDeliverExhaustedHandlerDeadLetters
//     BeforeAnySettlement, TestDeliverDeadLetterWriteFailureIssuesNoSettlement,
//     TestDeliverUnsettledAcknowledgementStaysPending, and neighbors) plus the
//     provider persist-before-ACK suites (internal/broker/redis/dlq_flow_
//     integration_test.go with its private consumer-store swap,
//     tests/integration/stream with its fail-save DLQ store seam).
//   - Envelope decode/classification/oversized routing:
//     internal/processing and internal/envelope unit tests, provider
//     oversized/missing-payload suites.
//
// Known limitations (documented, not redesigned):
//
//   - The settlement suite covers the shared success, retryable-failure,
//     exhaustion, and malformed-placeholder paths through broker.Consumer and
//     broker.Inspector with an in-memory dlq.Store. Transport errors, forced
//     ACK failures, ambiguous acknowledgments, real PostgreSQL row persistence
//     and ordering, redelivery, and terminal expiry require provider
//     fault injection or real services and remain provider-specific suites.
//   - The invocation suite exercises invocation.State, the publication suite
//     exercises cron.Publisher, and the settlement suite exercises the shared
//     processing/consumer/inspector boundary; processing.Coordinator is already
//     broker-neutral and unit-tested in internal/processing.
//   - Schedule-publication dedup is asserted only WITHIN one logical backend
//     namespace (one deployment's stream/storage): distinct namespaces may
//     legitimately be distinct dedup domains for a future provider, so
//     cross-namespace or cross-deployment dedup is deliberately not claimed
//     by this suite. (The Redis adapter happens to key its dedup markers by
//     occurrence identity alone, but that is provider-specific mechanics,
//     covered by the provider suites.)
//
// # Execution
//
// The harness compiles under every build tag; the scenarios themselves run
// wherever a backend fixture invokes them. Current fixtures are the
// package-local white-box integration suites in internal/broker/redis
// (they need the private invocationStore and the real SchedulePublisher):
// conformance_integration_test.go,
// publisher_conformance_integration_test.go, and
// settlement_conformance_integration_test.go; the NATS fixtures live under
// tests/integration/nats (state_integration_test.go, publisher_conformance_
// test.go, and settlement_conformance_test.go, the last run under both
// WorkQueue and Limits retention).
//
//	# focused conformance against real Redis (TEST_REDIS_URI must be set
//	# explicitly; fails, never skips, when unreachable)
//	go test ./internal/broker/redis -tags=integration \
//	  -run '^TestInvocationStateConformance$' -count=1
//	go test ./internal/broker/redis -tags=integration \
//	  -run '^TestInvocationStateConformance$' -race -count=3
//	go test ./internal/broker/redis -tags=integration \
//	  -run '^TestSchedulePublisherConformance$' -count=1
//	go test ./internal/broker/redis -tags=integration \
//	  -run '^TestSchedulePublisherConformance$' -race -count=3
//	go test ./internal/broker/redis -tags=integration \
//	  -run '^TestDeliverySettlementConformance$' -count=1
//	go test ./internal/broker/redis -tags=integration \
//	  -run '^TestDeliverySettlementConformance$' -race -count=3
//
//	# all Redis conformance suites together
//	go test ./internal/broker/redis -tags=integration \
//	  -run 'Conformance$' -count=1 -v
//
//	# focused NATS conformance (TEST_NATS_URI must be set; TEST_DATABASE_URI
//	# is also required by the opt-in NATS package)
//	go test ./tests/integration/nats -tags='integration nats' \
//	  -run '^TestInvocationStateConformance$' -count=1
//	go test ./tests/integration/nats -tags='integration nats' \
//	  -run '^TestBackendSchedulePublisherConformance$' -count=1
//	go test ./tests/integration/nats -tags='integration nats' \
//	  -run '^TestDeliverySettlementConformance$' -count=1
//
//	# discovery: the Redis files sit in ./internal/broker/redis, already
//	# listed in the Makefile integration-packages, so the standard targets
//	# include them; the NATS suite is opt-in through the NATS targets:
//	make test-integration
//	make test-integration-race
//	make test-integration-nats
//	make test-integration-nats-race
//
// Isolated service runs use a unique compose project, for example:
//
//	CI_LOCAL_PROJECT=relay-conformance-<unique> make ci-local-integration
package brokertest

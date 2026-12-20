package brokertest

import (
	"context"
	"testing"
	"time"

	"relay/internal/cron"
	"relay/internal/schedule"
)

// publicationInstant is the fixed scheduled instant every publisher
// conformance scenario fires at; scenarios stay distinct through their
// schedule names under one run-unique app identity.
var publicationInstant = time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC)

// SchedulePublisherFixture adapts one broker backend's existing
// cron.Publisher implementation (and its storage observer) to the schedule
// publication conformance suite. See the package documentation for the full
// fixture contract: one isolated scope per subtest, one run-unique app
// identity family, and fail-closed envelope observation.
type SchedulePublisherFixture struct {
	// NewScope creates the isolated storage scope for ONE subtest: a fresh
	// backend namespace (its own stream/storage), a factory for independent
	// cron.Publisher instances over that ONE shared namespace, and an
	// observer over exactly what the namespace stored. The fixture owns
	// cleanup of the scope's resources. It must be called on the test
	// goroutine.
	NewScope func(t testing.TB) SchedulePublisherScope
	// UniqueApp returns an app-name component unique to this suite run so
	// occurrence identities — and their backend dedup markers — never
	// collide across runs. The fixture owns cleanup of the whole family.
	UniqueApp func(t testing.TB) string
}

// SchedulePublisherScope is one subtest's isolated publication scope: a
// single logical backend namespace (one deployment's stream/storage).
type SchedulePublisherScope struct {
	// NewPublisher returns an INDEPENDENT cron.Publisher bound to this
	// scope's one logical namespace. Each call models a different worker of
	// the same deployment: occurrence dedup is shared THROUGH the shared
	// namespace, so two instances contend on one publish-if-new. The suite
	// asserts dedup only within one scope's namespace — cross-namespace
	// (cross-deployment) dedup is NOT part of the contract and is never
	// claimed here.
	NewPublisher func() cron.Publisher
	// StoredEnvelopes returns every occurrence envelope stored in this
	// scope's namespace, in storage order — the exact stored bytes. The
	// count is the stored-entry count. A read failure must be returned as
	// an error, never as an empty slice standing in for "unreadable", so an
	// exact-count assertion cannot pass on an unreadable scope.
	StoredEnvelopes func(t testing.TB) ([]string, error)
}

// RunSchedulePublisherConformance runs the mandatory behavioral scenarios of
// the cron.Publisher publish-if-new contract against fx's backend: the first
// publication of a logical occurrence stores exactly one envelope, repeats
// (including from another worker's publisher instance) are clean
// duplicates, occurrence identity and envelope are stable, and racing
// publisher instances over one shared namespace store once.
func RunSchedulePublisherConformance(
	t *testing.T, fx SchedulePublisherFixture,
) {
	t.Helper()
	if fx.NewScope == nil {
		t.Fatal("SchedulePublisherFixture.NewScope is required")
	}
	if fx.UniqueApp == nil {
		t.Fatal("SchedulePublisherFixture.UniqueApp is required")
	}
	app := fx.UniqueApp(t)
	occ := func(scheduleName, handler string) schedule.Occurrence {
		return schedule.Occurrence{
			App:         app,
			Schedule:    scheduleName,
			Handler:     handler,
			ScheduledAt: publicationInstant,
		}
	}
	ctx := context.Background()

	t.Run("first_publish_stores_single_envelope", func(t *testing.T) {
		// Given a fresh isolated scope, When the first publication of a
		// logical occurrence succeeds, Then it reports published and the
		// namespace stores exactly ONE envelope whose bytes are the
		// occurrence's own envelope.
		scope := fx.NewScope(t)
		publisher := scope.NewPublisher()
		o := occ("publish-once", "jobs.run.handler")

		published, err := publisher.PublishOccurrence(ctx, o)
		if err != nil {
			t.Fatalf("PublishOccurrence: %v", err)
		}
		if !published {
			t.Fatal("first publish reported published=false")
		}

		envelopes, err := scope.StoredEnvelopes(t)
		if err != nil {
			t.Fatalf("StoredEnvelopes: %v", err)
		}
		if len(envelopes) != 1 {
			t.Fatalf("stored envelopes = %d, want exactly 1", len(envelopes))
		}
		want, err := o.Envelope()
		if err != nil {
			t.Fatalf("Envelope: %v", err)
		}
		if envelopes[0] != string(want) {
			t.Errorf(
				"stored envelope = %q, want the untouched occurrence "+
					"envelope %q",
				envelopes[0], want)
		}
	})

	t.Run("repeat_publish_is_clean_duplicate", func(t *testing.T) {
		// Given an occurrence already published to this namespace, When a
		// DIFFERENT worker's publisher instance repeats the publication (a
		// cron recovery retry on another replica), Then dedup is shared
		// through the namespace: it reports a duplicate without error and
		// stores nothing new — one entry, byte-identical envelope.
		scope := fx.NewScope(t)
		o := occ("repeat-dedup", "jobs.run.handler")

		first := scope.NewPublisher()
		if published, err := first.PublishOccurrence(ctx, o); err != nil ||
			!published {
			t.Fatalf("first publish = (%v, %v), want (true, nil)",
				published, err)
		}
		before, err := scope.StoredEnvelopes(t)
		if err != nil {
			t.Fatalf("StoredEnvelopes: %v", err)
		}
		if len(before) != 1 {
			t.Fatalf("stored envelopes before repeat = %d, want 1",
				len(before))
		}

		repeat := scope.NewPublisher()
		published, err := repeat.PublishOccurrence(ctx, o)
		if err != nil {
			t.Fatalf("repeat publish: %v", err)
		}
		if published {
			t.Error("repeat publish reported published=true")
		}
		after, err := scope.StoredEnvelopes(t)
		if err != nil {
			t.Fatalf("StoredEnvelopes after repeat: %v", err)
		}
		if len(after) != 1 {
			t.Fatalf("stored envelopes after repeat = %d, want 1 (no new entry)",
				len(after))
		}
		if after[0] != before[0] {
			t.Errorf(
				"stored envelope changed across the repeat: %q != %q",
				after[0], before[0])
		}
	})

	t.Run("stable_identity_deduplicates_across_publishers",
		func(t *testing.T) {
			// Given two independently constructed occurrences with the same
			// app/schedule/instant (two workers evaluating one cron tick),
			// Then identity and envelope bytes are stable; When each worker
			// publishes through its OWN publisher instance over the SAME
			// scope namespace, Then the first wins with one stored envelope
			// and the second is a clean duplicate that stores nothing — dedup
			// is shared across publisher instances within the namespace.
			scope := fx.NewScope(t)
			workerA, workerB := scope.NewPublisher(), scope.NewPublisher()
			derived := func() schedule.Occurrence {
				return occ("stable-identity", "jobs.run.handler")
			}
			first, second := derived(), derived()

			if first.ID() != second.ID() {
				t.Fatalf("occurrence IDs diverged: %q != %q",
					first.ID(), second.ID())
			}
			envA, err := first.Envelope()
			if err != nil {
				t.Fatalf("Envelope: %v", err)
			}
			envB, err := second.Envelope()
			if err != nil {
				t.Fatalf("Envelope (re-derived): %v", err)
			}
			if string(envA) != string(envB) {
				t.Fatalf("re-derived envelopes diverged: %q != %q",
					envA, envB)
			}

			publishedA, err := workerA.PublishOccurrence(ctx, first)
			if err != nil {
				t.Fatalf("publish (first worker): %v", err)
			}
			if !publishedA {
				t.Fatal("first worker's publish reported duplicate")
			}
			publishedB, err := workerB.PublishOccurrence(ctx, second)
			if err != nil {
				t.Fatalf("publish (second worker): %v", err)
			}
			if publishedB {
				t.Error(
					"second worker re-published the same identity: dedup " +
						"must be shared across publisher instances in one " +
						"namespace")
			}

			envelopes, err := scope.StoredEnvelopes(t)
			if err != nil {
				t.Fatalf("StoredEnvelopes: %v", err)
			}
			if len(envelopes) != 1 {
				t.Fatalf(
					"namespace stored %d envelopes after the duplicate, "+
						"want exactly 1",
					len(envelopes))
			}
			if envelopes[0] != string(envA) {
				t.Errorf(
					"stored envelope = %q, want the stable envelope %q",
					envelopes[0], envA)
			}
		})

	t.Run("concurrent_duplicate_publishes_store_once",
		func(t *testing.T) {
			// Given two workers' independent publisher instances racing the
			// SAME logical occurrence through one shared scope namespace
			// behind a barrier, Then exactly one publishes and the other
			// reports a clean duplicate (no errors), and the namespace
			// stores exactly ONE envelope — the occurrence's own bytes.
			scope := fx.NewScope(t)
			publisherA, publisherB := scope.NewPublisher(), scope.NewPublisher()
			o := occ("concurrent-duplicate", "jobs.run.handler")

			type publishOutcome struct {
				published bool
				err       error
			}
			var outcomes [2]publishOutcome
			raceBehindBarrier(
				func() {
					published, err :=
						publisherA.PublishOccurrence(ctx, o)
					outcomes[0] = publishOutcome{published, err}
				},
				func() {
					published, err :=
						publisherB.PublishOccurrence(ctx, o)
					outcomes[1] = publishOutcome{published, err}
				},
			)

			winners := 0
			for i, outcome := range outcomes {
				if outcome.err != nil {
					t.Fatalf("racing publish %d: %v", i, outcome.err)
				}
				if outcome.published {
					winners++
				}
			}
			if winners != 1 {
				t.Fatalf(
					"concurrent duplicate publishes: %d reported published, "+
						"want exactly 1",
					winners)
			}

			envelopes, err := scope.StoredEnvelopes(t)
			if err != nil {
				t.Fatalf("StoredEnvelopes: %v", err)
			}
			if len(envelopes) != 1 {
				t.Fatalf(
					"racing publishes stored %d envelopes, want exactly 1",
					len(envelopes))
			}
			want, err := o.Envelope()
			if err != nil {
				t.Fatalf("Envelope: %v", err)
			}
			if envelopes[0] != string(want) {
				t.Errorf(
					"stored envelope = %q, want the occurrence envelope %q",
					envelopes[0], want)
			}
		})
}

//go:build integration && nats

package nats_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

// TestKeyValueCASRevisionAndConcurrentConflict pins the optimistic-concurrency
// contract used by KV-backed state: Create is add-only, Update requires the
// current revision, stale revisions are rejected, and two independent clients
// updating the same base revision have exactly one winner.
func TestKeyValueCASRevisionAndConcurrentConflict(t *testing.T) {
	ncA := requireNATS(t)
	jsA := requireJetStream(t, ncA)
	ncB := requireNATS(t)
	jsB := requireJetStream(t, ncB)

	bucket := uniqueName(t, "kv")
	key := "state"
	kvA := createBucket(t, jsA, bucket)
	kvB := keyValue(t, jsB, bucket)

	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()

	rev1, err := kvA.Create(ctx, key, []byte("v1"))
	if err != nil {
		t.Fatalf("create key: %v", err)
	}
	if rev1 != 1 {
		t.Fatalf("create revision = %d, want 1", rev1)
	}

	if _, err := kvB.Create(ctx, key, []byte("duplicate")); !errors.Is(err, jetstream.ErrKeyExists) {
		t.Fatalf("create existing key via second client error = %v, want ErrKeyExists", err)
	}
	entry, err := kvB.Get(ctx, key)
	if err != nil {
		t.Fatalf("get after duplicate create: %v", err)
	}
	if entry.Revision() != 1 || string(entry.Value()) != "v1" {
		t.Fatalf("entry after duplicate create = revision %d value %q, want 1/%q",
			entry.Revision(), entry.Value(), "v1")
	}

	rev2, err := kvB.Update(ctx, key, []byte("v2"), rev1)
	if err != nil {
		t.Fatalf("update at revision %d via second client: %v", rev1, err)
	}
	if rev2 != 2 {
		t.Fatalf("update revision = %d, want 2", rev2)
	}

	if _, err := kvA.Update(ctx, key, []byte("stale"), rev1); !errors.Is(err, jetstream.ErrKeyRevisionMismatch) {
		t.Fatalf("stale update error = %v, want ErrKeyRevisionMismatch", err)
	}
	entry, err = kvA.Get(ctx, key)
	if err != nil {
		t.Fatalf("get after stale update: %v", err)
	}
	if entry.Revision() != 2 || string(entry.Value()) != "v2" {
		t.Fatalf("entry after stale update = revision %d value %q, want 2/%q",
			entry.Revision(), entry.Value(), "v2")
	}

	rev3, err := kvA.Update(ctx, key, []byte("v3"), rev2)
	if err != nil {
		t.Fatalf("update at revision %d: %v", rev2, err)
	}
	if rev3 != 3 {
		t.Fatalf("update revision = %d, want 3", rev3)
	}

	// History is retained by revision.
	historical, err := kvB.GetRevision(ctx, key, rev1)
	if err != nil {
		t.Fatalf("get revision %d: %v", rev1, err)
	}
	if historical.Revision() != rev1 || string(historical.Value()) != "v1" {
		t.Fatalf("historical entry = revision %d value %q, want %d/%q",
			historical.Revision(), historical.Value(), rev1, "v1")
	}

	type updateResult struct {
		client   string
		value    string
		revision uint64
		err      error
	}
	results := make(chan updateResult, 2)
	var ready sync.WaitGroup
	ready.Add(2)
	start := make(chan struct{})
	for _, updater := range []struct {
		client string
		kv     jetstream.KeyValue
		value  string
	}{
		{client: "A", kv: kvA, value: "winner-a"},
		{client: "B", kv: kvB, value: "winner-b"},
	} {
		go func(client string, kv jetstream.KeyValue, value string) {
			ready.Done()
			<-start
			revision, err := kv.Update(ctx, key, []byte(value), rev3)
			results <- updateResult{client: client, value: value, revision: revision, err: err}
		}(updater.client, updater.kv, updater.value)
	}
	ready.Wait()
	close(start)

	first, second := <-results, <-results
	switch {
	case first.err == nil && second.err == nil:
		t.Fatalf("both concurrent updates at revision %d succeeded (%s %q -> %d, %s %q -> %d)",
			rev3, first.client, first.value, first.revision, second.client, second.value, second.revision)
	case first.err != nil && second.err != nil:
		t.Fatalf("both concurrent updates at revision %d failed: %s: %v; %s: %v",
			rev3, first.client, first.err, second.client, second.err)
	}
	winner, loser := first, second
	if winner.err != nil {
		winner, loser = second, first
	}
	if !errors.Is(loser.err, jetstream.ErrKeyRevisionMismatch) {
		t.Fatalf("loser (%s) error = %v, want ErrKeyRevisionMismatch", loser.client, loser.err)
	}
	if winner.revision != rev3+1 {
		t.Fatalf("winner revision = %d, want %d", winner.revision, rev3+1)
	}
	entry, err = kvA.Get(ctx, key)
	if err != nil {
		t.Fatalf("get after concurrent update: %v", err)
	}
	if entry.Revision() != rev3+1 || string(entry.Value()) != winner.value {
		t.Fatalf("entry after concurrent update = revision %d value %q, want %d/%q",
			entry.Revision(), entry.Value(), rev3+1, winner.value)
	}
}

//go:build integration && nats

package nats_test

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TestKVDefaultBucketRetainsRecoverableStateWithoutTTL pins the retention
// contract of a default KV bucket: no TTL is configured, so a value written
// now is still readable later at its original revision with its full history.
func TestKVDefaultBucketRetainsRecoverableStateWithoutTTL(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	bucket := uniqueName(t, "kv-notl")
	kv := createBucket(t, js, bucket)

	ctx, cancel := operationContext(t)
	defer cancel()

	status, err := kv.Status(ctx)
	if err != nil {
		t.Fatalf("bucket status: %v", err)
	}
	if status.TTL() != 0 {
		t.Fatalf("default bucket TTL = %s, want no expiry (0)", status.TTL())
	}

	rev1, err := kv.Create(ctx, "state", []byte("v1"))
	if err != nil {
		t.Fatalf("create key: %v", err)
	}
	rev2, err := kv.Update(ctx, "state", []byte("v2"), rev1)
	if err != nil {
		t.Fatalf("update key: %v", err)
	}

	// A bounded wait: an accidental short bucket or per-key TTL would expire
	// the value here instead of at an explicit operation.
	time.Sleep(time.Second)

	entry, err := kv.Get(ctx, "state")
	if err != nil {
		t.Fatalf("get after bounded wait: %v", err)
	}
	if entry.Revision() != rev2 || string(entry.Value()) != "v2" {
		t.Fatalf("entry after bounded wait = revision %d value %q, want %d/%q",
			entry.Revision(), entry.Value(), rev2, "v2")
	}
	historical, err := kv.GetRevision(ctx, "state", rev1)
	if err != nil {
		t.Fatalf("get historical revision %d: %v", rev1, err)
	}
	if historical.Revision() != rev1 || string(historical.Value()) != "v1" {
		t.Fatalf("historical entry = revision %d value %q, want %d/%q",
			historical.Revision(), historical.Value(), rev1, "v1")
	}
	history, err := kv.History(ctx, "state")
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if len(history) != 2 {
		t.Fatalf("history length = %d, want 2", len(history))
	}
	for i, want := range []struct {
		revision uint64
		op       jetstream.KeyValueOp
		value    string
	}{{rev1, jetstream.KeyValuePut, "v1"}, {rev2, jetstream.KeyValuePut, "v2"}} {
		if history[i].Revision() != want.revision ||
			history[i].Operation() != want.op ||
			string(history[i].Value()) != want.value {
			t.Fatalf("history[%d] = revision %d op %s value %q, want %d/%s/%q",
				i, history[i].Revision(), history[i].Operation(),
				history[i].Value(), want.revision, want.op, want.value)
		}
	}
	status, err = kv.Status(ctx)
	if err != nil {
		t.Fatalf("bucket status after wait: %v", err)
	}
	if status.TTL() != 0 {
		t.Fatalf("bucket TTL after wait = %s, want no expiry (0)", status.TTL())
	}
}

// TestKVConditionalDeleteRejectsStaleRevisionAfterNewerWrite pins the
// optimistic-concurrency delete contract used by cleanup paths: a conditional
// delete presents the revision it read, a newer write invalidates that
// revision, and the stale delete is rejected while the newer value stays
// intact. Only a delete at the current revision succeeds.
func TestKVConditionalDeleteRejectsStaleRevisionAfterNewerWrite(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	bucket := uniqueName(t, "kv-cond-del")
	kv := createBucket(t, js, bucket)

	ctx, cancel := operationContext(t)
	defer cancel()

	rev1, err := kv.Create(ctx, "state", []byte("v1"))
	if err != nil {
		t.Fatalf("create key: %v", err)
	}
	rev2, err := kv.Update(ctx, "state", []byte("v2"), rev1)
	if err != nil {
		t.Fatalf("update key: %v", err)
	}

	if err := kv.Delete(ctx, "state", jetstream.LastRevision(rev1)); !errors.Is(
		err, jetstream.ErrKeyRevisionMismatch) {
		t.Fatalf("stale conditional delete at revision %d error = %v, want ErrKeyRevisionMismatch",
			rev1, err)
	}

	entry, err := kv.Get(ctx, "state")
	if err != nil {
		t.Fatalf("get after rejected stale delete: %v", err)
	}
	if entry.Revision() != rev2 || string(entry.Value()) != "v2" {
		t.Fatalf("entry after rejected stale delete = revision %d value %q, want %d/%q",
			entry.Revision(), entry.Value(), rev2, "v2")
	}
	history, err := kv.History(ctx, "state")
	if err != nil {
		t.Fatalf("history after rejected stale delete: %v", err)
	}
	if len(history) != 2 {
		t.Fatalf("history length after rejected stale delete = %d, want 2", len(history))
	}

	if err := kv.Delete(ctx, "state", jetstream.LastRevision(rev2)); err != nil {
		t.Fatalf("conditional delete at current revision %d: %v", rev2, err)
	}
	if _, err := kv.Get(ctx, "state"); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("get after accepted delete error = %v, want ErrKeyNotFound", err)
	}
	if keys, err := kv.Keys(ctx); !errors.Is(err, jetstream.ErrNoKeysFound) {
		t.Fatalf("keys after accepted delete = %v, %v; want ErrNoKeysFound",
			keys, err)
	}
}

// TestKVDeleteTombstoneKeepsHistoryAndRecreationContinuesRevisions pins the
// delete-tombstone contract: Delete is non-destructive (the tombstone is
// retained as history), the deleted key reads as absent, and recreating the
// key continues the monotonic revision sequence instead of restarting it, so
// old CAS handles stay invalid.
func TestKVDeleteTombstoneKeepsHistoryAndRecreationContinuesRevisions(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	bucket := uniqueName(t, "kv-tombstone")
	kv := createBucket(t, js, bucket)

	ctx, cancel := operationContext(t)
	defer cancel()

	rev1, err := kv.Create(ctx, "state", []byte("v1"))
	if err != nil {
		t.Fatalf("create key: %v", err)
	}
	rev2, err := kv.Update(ctx, "state", []byte("v2"), rev1)
	if err != nil {
		t.Fatalf("update key: %v", err)
	}
	if err := kv.Delete(ctx, "state", jetstream.LastRevision(rev2)); err != nil {
		t.Fatalf("conditional delete at revision %d: %v", rev2, err)
	}
	rev3 := rev2 + 1

	if _, err := kv.Get(ctx, "state"); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("get after delete error = %v, want ErrKeyNotFound", err)
	}

	history, err := kv.History(ctx, "state")
	if err != nil {
		t.Fatalf("history after delete: %v", err)
	}
	wantHistory := []struct {
		revision uint64
		op       jetstream.KeyValueOp
		value    string
	}{
		{rev1, jetstream.KeyValuePut, "v1"},
		{rev2, jetstream.KeyValuePut, "v2"},
		{rev3, jetstream.KeyValueDelete, ""},
	}
	if len(history) != len(wantHistory) {
		t.Fatalf("history length after delete = %d, want %d",
			len(history), len(wantHistory))
	}
	for i, want := range wantHistory {
		if history[i].Revision() != want.revision ||
			history[i].Operation() != want.op ||
			string(history[i].Value()) != want.value {
			t.Fatalf("history[%d] = revision %d op %s value %q, want %d/%s/%q",
				i, history[i].Revision(), history[i].Operation(),
				history[i].Value(), want.revision, want.op, want.value)
		}
	}
	// A tombstoned revision is not readable as a value: only History exposes
	// the delete marker, so stale revision handles cannot resurrect it.
	if _, err := kv.GetRevision(ctx, "state", rev3); !errors.Is(
		err, jetstream.ErrKeyNotFound) {
		t.Fatalf("get tombstone revision %d error = %v, want ErrKeyNotFound",
			rev3, err)
	}

	rev4, err := kv.Create(ctx, "state", []byte("again"))
	if err != nil {
		t.Fatalf("recreate key after delete: %v", err)
	}
	if rev4 != rev3+1 {
		t.Fatalf("recreation revision = %d, want %d (revisions must not restart)",
			rev4, rev3+1)
	}
	entry, err := kv.Get(ctx, "state")
	if err != nil {
		t.Fatalf("get after recreation: %v", err)
	}
	if entry.Revision() != rev4 || string(entry.Value()) != "again" {
		t.Fatalf("entry after recreation = revision %d value %q, want %d/%q",
			entry.Revision(), entry.Value(), rev4, "again")
	}
	history, err = kv.History(ctx, "state")
	if err != nil {
		t.Fatalf("history after recreation: %v", err)
	}
	last := history[len(history)-1]
	if len(history) != 4 || last.Revision() != rev4 ||
		last.Operation() != jetstream.KeyValuePut ||
		string(last.Value()) != "again" {
		t.Fatalf("history after recreation = %d entries ending revision %d op %s value %q, want 4/%d/%s/%q",
			len(history), last.Revision(), last.Operation(), last.Value(),
			rev4, jetstream.KeyValuePut, "again")
	}
}

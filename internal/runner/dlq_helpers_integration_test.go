//go:build integration

package runner

import (
	"context"

	"relay/internal/dlq"
)

// listDLQEntriesFor is the assertion seam over the durable rows: it fails the
// test on a store error and returns the rows for one source message ID in
// write order.
func listDLQEntriesFor(t interface {
	Helper()
	Fatalf(string, ...any)
}, store dlq.Store, msgID string) []dlq.Entry {
	t.Helper()
	entries, err := store.ListDLQEntries(context.Background())
	if err != nil {
		t.Fatalf("list DLQ entries: %v", err)
	}
	var out []dlq.Entry
	for _, entry := range entries {
		if entry.SourceMessageID == msgID {
			out = append(out, entry)
		}
	}
	return out
}

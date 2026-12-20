package nats

import (
	"context"
	"errors"
	"fmt"
	"strings"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	kvOperationHeader = "KV-Operation"
	kvDeleteOperation = "DEL"
	kvPurgeOperation  = "PURGE"
)

// jetStreamCleanupStore adapts the bound key-value bucket and its backing
// stream to cleanupStore. It reads the backing stream directly so cleanup can
// sweep revisions incrementally without creating a consumer, and purges only
// the exact subject of one deletion marker through its exclusive next sequence.
type jetStreamCleanupStore struct {
	jetStreamStateStore
	stream        jetstream.Stream
	subjectPrefix string
	subjectFilter string
}

func (s jetStreamCleanupStore) lastRevision(ctx context.Context) (uint64, error) {
	info, err := s.stream.Info(ctx)
	if err != nil {
		return 0, fmt.Errorf("nats: invocation state stream info: %w", redactedError(err))
	}
	return info.State.LastSeq, nil
}

func (s jetStreamCleanupStore) nextRevision(
	ctx context.Context, after uint64,
) (cleanupRevision, bool, error) {
	msg, err := s.stream.GetMsg(ctx, after+1,
		jetstream.WithGetMsgSubject(s.subjectFilter))
	if err != nil {
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return cleanupRevision{}, false, nil
		}
		return cleanupRevision{}, false, fmt.Errorf(
			"nats: invocation state revision scan: %w", redactedError(err))
	}
	key, ok := strings.CutPrefix(msg.Subject, s.subjectPrefix)
	if !ok || key == "" {
		return cleanupRevision{}, false, fmt.Errorf(
			"nats: invocation state revision %d has unexpected subject %q",
			msg.Sequence, msg.Subject)
	}
	return cleanupRevision{
		Key:          key,
		Revision:     msg.Sequence,
		DeleteMarker: isKVDeleteMarker(msg.Header),
	}, true, nil
}

// purgeMarker deletes messages of one exact key subject up to but not including
// markerRevision+1. The server therefore removes the marker and older revisions
// of that key, while any revision written after the marker survives.
func (s jetStreamCleanupStore) purgeMarker(
	ctx context.Context, key string, markerRevision uint64,
) error {
	if markerRevision == 0 {
		return errStateConflict
	}
	subject := s.subjectPrefix + key
	if err := s.stream.Purge(ctx,
		jetstream.WithPurgeSubject(subject),
		jetstream.WithPurgeSequence(markerRevision+1),
	); err != nil {
		return fmt.Errorf(
			"nats: purge invocation state marker %q: %w", key, redactedError(err))
	}
	return nil
}

func isKVDeleteMarker(header natsio.Header) bool {
	if header == nil {
		return false
	}
	switch header.Get(kvOperationHeader) {
	case kvDeleteOperation, kvPurgeOperation:
		return true
	}
	switch header.Get(jetstream.MarkerReasonHeader) {
	case "MaxAge", "Purge", "Remove":
		return true
	}
	return false
}

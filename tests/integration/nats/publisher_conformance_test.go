//go:build integration && nats

package nats_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	brokernats "relay/internal/broker/nats"
	"relay/internal/cron"
	"relay/internal/testutil"
	"relay/internal/testutil/brokertest"
)

// TestBackendSchedulePublisherConformance runs the shared publish-if-new
// contract against the real JetStream duplicate window.
func TestBackendSchedulePublisherConformance(t *testing.T) {
	adm := requireAdmin(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	brokertest.RunSchedulePublisherConformance(t, brokertest.SchedulePublisherFixture{
		UniqueApp: func(t testing.TB) string {
			return strings.ReplaceAll(testutil.Unique("app", t.Name()), ".", "_")
		},
		NewScope: func(t testing.TB) brokertest.SchedulePublisherScope {
			t.Helper()
			streamName := strings.ReplaceAll(testutil.Unique("relay_events", t.Name()), ".", "_")
			subject := strings.ReplaceAll(testutil.Unique("relay.events", t.Name()), ".", "_")

			ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
			defer cancel()
			if _, err := adm.js.CreateStream(ctx, jetstream.StreamConfig{
				Name:       streamName,
				Subjects:   []string{subject},
				Retention:  jetstream.WorkQueuePolicy,
				Storage:    jetstream.FileStorage,
				Duplicates: time.Hour,
			}); err != nil {
				t.Fatalf("create stream %s: %v", streamName, err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
				defer cancel()
				_ = adm.js.DeleteStream(ctx, streamName)
			})

			return brokertest.SchedulePublisherScope{
				NewPublisher: func() cron.Publisher {
					return brokernats.NewPublisher(adm.js, subject, log, nil)
				},
				StoredEnvelopes: func(t testing.TB) ([]string, error) {
					return storedEnvelopes(t, adm.js, streamName)
				},
			}
		},
	})
}

// storedEnvelopes returns every stored occurrence envelope in sequence order.
// A read failure is returned as an error, never as an empty slice.
func storedEnvelopes(
	t testing.TB, js jetstream.JetStream, streamName string,
) ([]string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	stream, err := js.Stream(ctx, streamName)
	if err != nil {
		return nil, err
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, info.State.Msgs)
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
		msg, err := stream.GetMsg(ctx, seq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, string(msg.Data))
	}
	return out, nil
}

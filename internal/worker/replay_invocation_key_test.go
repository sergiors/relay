//go:build !integration && !e2e

package worker

import (
	"context"
	"sync"
	"testing"

	"relay/internal/runner"
)

// The production replayer the worker installs via SetReplayer must satisfy the
// keyed replay seam, so a DLQ entry's persisted InvocationKey can never be
// silently dropped between the socket and the runner.
var _ InvocationKeyReplayer = (*runner.Runner)(nil)

// keyedReplayProbe records which replay seam the socket dispatched to.
type keyedReplayProbe struct {
	mu            sync.Mutex
	legacyCalls   int
	keyedCalls    int
	name          string
	handler       string
	invocationKey string
}

func (p *keyedReplayProbe) ReplayDLQ(
	_ context.Context, name, handler string, _ []byte, _, _ string,
) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.legacyCalls++
	p.name = name
	p.handler = handler
	return nil
}

func (p *keyedReplayProbe) ReplayDLQWithInvocationKey(
	_ context.Context, name, handler, invocationKey string, _ []byte, _, _ string,
) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keyedCalls++
	p.name = name
	p.handler = handler
	p.invocationKey = invocationKey
	return nil
}

func (p *keyedReplayProbe) snapshot() (legacy, keyed int, name, handler, key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.legacyCalls, p.keyedCalls, p.name, p.handler, p.invocationKey
}

// TestRuntimeSocketReplayDLQForwardsInvocationKey proves the replay_dlq wire
// frame carries the entry's persisted InvocationKey and the server dispatches
// it to the keyed seam — never the legacy app/handler path.
func TestRuntimeSocketReplayDLQForwardsInvocationKey(t *testing.T) {
	path := testSocketPath(t)
	probe := &keyedReplayProbe{}
	startTestSocketWithReplayer(t, path, probe)

	const invocationKey = "fn/event:handler:5:first"
	if err := ReplayDLQ(
		context.Background(), path, "fn", "index.track",
		[]byte(`{"type":"user"}`), "", "", invocationKey,
	); err != nil {
		t.Fatalf("ReplayDLQ: %v", err)
	}
	legacy, keyed, name, handler, key := probe.snapshot()
	if legacy != 0 || keyed != 1 {
		t.Fatalf("replay dispatch = legacy %d / keyed %d, want the keyed seam exactly once",
			legacy, keyed)
	}
	if name != "fn" || handler != "index.track" || key != invocationKey {
		t.Fatalf("keyed replay args = (%q, %q, %q), want (%q, %q, %q)",
			name, handler, key, "fn", "index.track", invocationKey)
	}
}

// TestRuntimeSocketReplayDLQWithoutInvocationKeyUsesLegacySeam proves a
// legacy entry (no persisted key, e.g. a schedule or pre-key row) keeps the
// historical app/handler replay contract: the server must not route it through
// the keyed seam.
func TestRuntimeSocketReplayDLQWithoutInvocationKeyUsesLegacySeam(t *testing.T) {
	path := testSocketPath(t)
	probe := &keyedReplayProbe{}
	startTestSocketWithReplayer(t, path, probe)

	if err := ReplayDLQ(
		context.Background(), path, "fn", "index.track",
		[]byte(`{"type":"user"}`), "", "",
	); err != nil {
		t.Fatalf("ReplayDLQ: %v", err)
	}
	legacy, keyed, name, handler, key := probe.snapshot()
	if legacy != 1 || keyed != 0 {
		t.Fatalf("replay dispatch = legacy %d / keyed %d, want the legacy seam exactly once",
			legacy, keyed)
	}
	if name != "fn" || handler != "index.track" || key != "" {
		t.Fatalf("legacy replay args = (%q, %q, %q), want (%q, %q, empty key)",
			name, handler, key, "fn", "index.track")
	}
}

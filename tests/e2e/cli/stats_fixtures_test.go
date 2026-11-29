//go:build e2e

// Stats-command fixtures for the black-box CLI E2E suite: node-scoped seeding
// through the public state API, the NODE_ID identity helpers, and the fake
// worker-socket resetter the `relay stats reset` tests race against. The pool
// socket reuses health_e2e_test.go's snapshotter (same package).
package cli_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"

	"relay/internal/cli"
	"relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
	"relay/internal/worker"
)

// statsObservedAtMs is the seeded backlog observation instant: the aggregate
// only surfaces gauge pairs that carry a successful-observation timestamp, so
// seeded gauges must carry one too.
const statsObservedAtMs = int64(1767225600000)

// fakeStatsResetter counts the node-scoped and global socket reset commands
// separately, so a CLI test can prove WHICH command reached the worker. Its
// nodeID is the identity the socket's local reset verifies against the CLI's
// NODE_ID before resetting anything.
type fakeStatsResetter struct {
	mu         sync.Mutex
	nodeID     string
	localCalls int
	allCalls   int
	err        error
}

var _ worker.NodeStatsResetter = (*fakeStatsResetter)(nil)
var _ worker.GlobalStatsResetter = (*fakeStatsResetter)(nil)

func (f *fakeStatsResetter) ResetStats() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.localCalls++
	return f.err
}

func (f *fakeStatsResetter) ResetAllStats() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.allCalls++
	return f.err
}

func (f *fakeStatsResetter) NodeID() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nodeID
}

func (f *fakeStatsResetter) counts() (local, all int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.localCalls, f.allCalls
}

// localNodeID returns the NODE_ID the seed fixtures set for this test — the
// identity a local-socket resetter must echo back to pass the worker's
// expected-target check. It fails loudly when the fixture did not seed one,
// rather than silently exercising the empty-target rejection instead.
func localNodeID(t *testing.T) string {
	t.Helper()
	nodeID := os.Getenv("NODE_ID")
	if nodeID == "" {
		t.Fatal("NODE_ID not set; seed the stats state before starting a local socket")
	}
	return nodeID
}

// startStatsSocket starts a worker query socket at path backed by no pools and
// the given stats resetter, so the CLI's running-worker reset path is exercised
// against a real socket.
func startStatsSocket(t *testing.T, path string, resetter worker.StatsResetter) {
	t.Helper()
	s, err := worker.NewSocketServer(
		path,
		fakePoolSnapshotter{pools: map[string]runtime.PoolSnapshot{}},
		resetter,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
}

// statsLocalNode returns the per-test node identity `relay stats` reads by
// default (NODE_ID). It is unique per test because a node-identity handle takes
// a PostgreSQL session advisory lock, which is database-wide — per-test schemas
// do not namespace it, and other packages' tests share the server.
func statsLocalNode(t *testing.T) string {
	t.Helper()
	return testutil.UniqueName(t, "stats-local")
}

// recordNodeStats writes one node's snapshot through a node-scoped handle —
// exactly the way that node's worker flushes it, since stats rows are keyed by
// node identity — and closes the handle immediately so the per-node lock is
// released for later handles.
func recordNodeStats(t *testing.T, dsn, nodeID string, stats state.Stats, apps ...state.AppStats) {
	t.Helper()
	st, err := state.Open(context.Background(), state.Options{
		DSN:      dsn,
		NodeID:   nodeID,
		Instance: "inst-" + nodeID,
	})
	if err != nil {
		t.Fatalf("open node state (%s): %v", nodeID, err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			t.Errorf("close node state (%s): %v", nodeID, err)
		}
	}()
	st.RecordStats(stats)
	for _, app := range apps {
		st.RecordAppStats(app)
	}
}

// seedNodeStatsState creates a temp state DB, seeds nodeID's stats row (and
// any app rows) as that node's worker would, and points NODE_ID at nodeID so
// the default `relay stats` / `relay stats reset` select this node. It returns
// an identity-free admin handle for assertions, the deps whose OpenState reads
// the same schema, and the DSN so a test can seed further nodes.
func seedNodeStatsState(
	t *testing.T, nodeID string, stats state.Stats, apps ...state.AppStats,
) (*state.State, cli.Dependencies, string) {
	t.Helper()
	t.Setenv("NODE_ID", nodeID)
	deps, dsn := stateTestDepsWithDSN(t)
	recordNodeStats(t, dsn, nodeID, stats, apps...)

	st, cleanup, err := deps.OpenState(context.Background())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(cleanup)
	return st, deps, dsn
}

// seedStatsState seeds the DEFAULT local node with a known snapshot: the
// cumulative counters, the backlog gauges, and their observation instant (which
// is what lets an aggregate read surface the gauges at all).
func seedStatsState(t *testing.T, apps ...state.AppStats) (*state.State, cli.Dependencies, string) {
	t.Helper()
	return seedNodeStatsState(t, statsLocalNode(t), state.Stats{
		EventsReceivedTotal:     153000,
		EventsMatchedTotal:      152934,
		EventsUnmatchedTotal:    66,
		HandlerSuccessTotal:     152801,
		HandlerFailureTotal:     133,
		RetryTotal:              82,
		DLQTotal:                4,
		PendingEntries:          17,
		OldestPendingAgeSeconds: 134,
		PendingObservedAtUnixMs: statsObservedAtMs,
	}, apps...)
}

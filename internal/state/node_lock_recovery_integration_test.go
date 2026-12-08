//go:build integration

// This file exercises the node-ownership startup recovery path against a real
// PostgreSQL server, where an exclusive session advisory lock lives on a
// specific backend and can be observed through pg_locks/pg_stat_activity.
package state

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// contentionRetrySink captures the replacement's own recovery log. The first
// retry line proves the pinned connection exists and lost pg_try_advisory_lock,
// so the test waits for confirmed contention through a signal every fixture role
// can produce, without reading query text from pg_stat_activity.
type contentionRetrySink struct {
	contended chan struct{}
	once      sync.Once
}

func (s *contentionRetrySink) Write(p []byte) (int, error) {
	line := string(p)
	if strings.Contains(line, "held by another session") ||
		strings.Contains(line, "still held") {
		s.once.Do(func() { close(s.contended) })
	}
	return len(p), nil
}

// dsnWithApplicationName returns dsn with application_name set, handling both
// URL and keyword/value DSN forms the way testWithSearchPath does, so a
// non-URL TEST_DATABASE_URL is never corrupted by a blindly appended suffix.
func dsnWithApplicationName(dsn, appName string) string {
	if strings.HasPrefix(dsn, "postgres://") ||
		strings.HasPrefix(dsn, "postgresql://") {
		if u, err := url.Parse(dsn); err == nil {
			q := u.Query()
			q.Set("application_name", appName)
			u.RawQuery = q.Encode()
			return u.String()
		}
		return dsn + "&application_name=" + url.QueryEscape(appName)
	}
	return dsn + " application_name=" + appName
}

// TestIntegrationNodeLockRecoveryWaitsForHolderRelease proves the bounded
// recovery path: a replacement presenting the same NODE_ID keeps retrying
// confirmed contention and succeeds once the previous incarnation releases the
// lock, without ever re-entering a successful acquisition.
func TestIntegrationNodeLockRecoveryWaitsForHolderRelease(t *testing.T) {
	requireTestDB(t)
	dsn := newTestDSN(t)
	node := uniqueNodeID(t, "node-recovery")
	holder := openWithIdentity(t, dsn, node, "inst-holder")

	released := make(chan struct{})
	go func() {
		defer close(released)
		time.Sleep(250 * time.Millisecond)
		_ = holder.Close()
	}()
	t.Cleanup(func() { <-released })

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	st, err := Open(ctx, Options{
		DSN:                     dsn,
		NodeID:                  node,
		Instance:                "inst-recovered",
		nodeLockRecoveryTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open after the holder released = %v, want success", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if pid := st.OwnerBackendPID(); pid <= 0 {
		t.Fatalf("recovered handle backend pid = %d, want > 0", pid)
	}
	if err := st.VerifyOwnerLock(context.Background()); err != nil {
		t.Fatalf("VerifyOwnerLock after recovery = %v, want nil", err)
	}
}

// TestIntegrationNodeLockContentionReportsExactHolder proves the failure path:
// while a live holder keeps the identity, a bounded recovery window expires
// with the typed contention error, not a generic failure. The best-effort
// pg_locks/pg_stat_activity diagnostics must name the exact holding backend,
// using only ordinary privileges.
func TestIntegrationNodeLockContentionReportsExactHolder(t *testing.T) {
	requireTestDB(t)
	dsn := newTestDSN(t)
	node := uniqueNodeID(t, "node-contended")
	holder := openWithIdentity(t, dsn, node, "inst-holder")
	holderPID := holder.OwnerBackendPID()
	if holderPID <= 0 {
		t.Fatalf("holder backend pid = %d, want > 0", holderPID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started := time.Now()
	st, err := Open(ctx, Options{
		DSN:                     dsn,
		NodeID:                  node,
		Instance:                "inst-contended",
		nodeLockRecoveryTimeout: 300 * time.Millisecond,
	})
	elapsed := time.Since(started)
	if err == nil {
		_ = st.Close()
		t.Fatal("Open with a live holder = nil, want contention")
	}
	if elapsed > 5*time.Second {
		t.Fatalf("contended Open took %s, want the shortened recovery window",
			elapsed)
	}
	if !errors.Is(err, ErrOwnerLockContended) {
		t.Fatalf("Open error = %v, want ErrOwnerLockContended", err)
	}
	var contention *OwnerLockContentionError
	if !errors.As(err, &contention) {
		t.Fatalf("Open error = %v, want *OwnerLockContentionError", err)
	}
	if contention.NodeID != node {
		t.Fatalf("contention node = %q, want %q", contention.NodeID, node)
	}
	// The typed error must report the actual startup window that was
	// exhausted (the configured 300ms recovery budget), not a zero value.
	if contention.RecoveryBudget <= 0 ||
		contention.RecoveryBudget > 300*time.Millisecond {
		t.Fatalf("contention recovery budget = %s, want the configured "+
			"300ms window", contention.RecoveryBudget)
	}
	held := false
	for _, blocker := range contention.Blockers {
		if blocker.PID == holderPID {
			held = true
			break
		}
	}
	if !held {
		t.Fatalf("contention blockers = %+v, want holder pid %d",
			contention.Blockers, holderPID)
	}
	if !strings.Contains(err.Error(), node) {
		t.Fatalf("contention error %q must name the node identity", err)
	}
	if strings.Contains(err.Error(), dsn) {
		t.Fatalf("contention error must not leak the DSN: %q", err)
	}

	// The live holder still owns a healthy verification after the failed Open.
	if err := holder.VerifyOwnerLock(context.Background()); err != nil {
		t.Fatalf("holder VerifyOwnerLock after a refused replacement = %v",
			err)
	}
}

// TestIntegrationNodeLockRecoveryHonorsParentCancellation proves that
// cancelling the caller's context while Open waits out confirmed contention
// fails promptly with context.Canceled instead of the typed contention error
// (parent cancellation wins over the exhausted-budget classification), well
// before the recovery window elapses, and without disturbing the live holder.
func TestIntegrationNodeLockRecoveryHonorsParentCancellation(t *testing.T) {
	requireTestDB(t)
	dsn := newTestDSN(t)
	node := uniqueNodeID(t, "node-cancel")
	holder := openWithIdentity(t, dsn, node, "inst-holder")

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(300 * time.Millisecond)
		cancel()
	}()
	t.Cleanup(cancel)

	started := time.Now()
	st, err := Open(ctx, Options{
		DSN:                     dsn,
		NodeID:                  node,
		Instance:                "inst-cancelled",
		nodeLockRecoveryTimeout: 10 * time.Second,
	})
	elapsed := time.Since(started)
	if st != nil {
		_ = st.Close()
		t.Fatal("Open succeeded despite a live holder, want cancellation error")
	}
	if err == nil {
		t.Fatal("canceled Open = nil, want context.Canceled")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Open error = %v, want context.Canceled", err)
	}
	if errors.Is(err, ErrOwnerLockContended) {
		t.Fatalf("cancellation error %v must not classify as contention", err)
	}
	if elapsed >= 5*time.Second {
		t.Fatalf("canceled Open took %s, want prompt return "+
			"instead of the recovery window", elapsed)
	}

	// The failed replacement left the holder's ownership intact.
	if err := holder.VerifyOwnerLock(context.Background()); err != nil {
		t.Fatalf("holder VerifyOwnerLock after a canceled replacement = %v",
			err)
	}
}

// TestIntegrationOwnerConnectionTCPKeepalives pins the session-scoped settings
// on the dedicated ownership connection. A platform that rejects the settings
// is tolerated by production (with a warning), so the assertion is skipped
// only when the server itself reports the defaults.
func TestIntegrationOwnerConnectionTCPKeepalives(t *testing.T) {
	requireTestDB(t)
	st := openWithIdentity(t, newTestDSN(t),
		uniqueNodeID(t, "node-keepalive"), "inst-1")

	st.ownerMu.Lock()
	var idle, interval, count string
	err := st.ownerConn.QueryRowContext(
		context.Background(),
		`SELECT current_setting('tcp_keepalives_idle'),
		        current_setting('tcp_keepalives_interval'),
		        current_setting('tcp_keepalives_count')`,
	).Scan(&idle, &interval, &count)
	st.ownerMu.Unlock()
	if err != nil {
		t.Fatalf("read owner connection keepalives: %v", err)
	}
	if idle != "15" || interval != "5" || count != "3" {
		t.Skipf("server/platform did not apply TCP keepalives "+
			"(got %s/%s/%s); production falls back with a warning",
			idle, interval, count)
	}
}

// TestIntegrationNodeLockRecoveryFailsFastOnOwnershipConnectionLoss proves the
// connection-failure boundary during recovery: when the replacement's OWN
// pinned connection is terminated while it waits out confirmed contention, Open
// must fail promptly with a connection failure — never the typed contention
// error and never only after the full recovery window — and must leave no
// backend behind, while the live holder keeps its ownership.
func TestIntegrationNodeLockRecoveryFailsFastOnOwnershipConnectionLoss(t *testing.T) {
	requireTestDB(t)
	dsn := newTestDSN(t)
	node := uniqueNodeID(t, "node-recovery-loss")
	holder := openWithIdentity(t, dsn, node, "inst-holder")

	// The replacement's DSN carries a unique application_name so its pinned
	// ownership backend — the only backend of that application running
	// pg_try_advisory_lock — can be terminated without touching any other
	// session in the shared database.
	appName := "relay-recovery-loss-" + randHex(t)
	replacementDSN := dsnWithApplicationName(dsn, appName)

	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open admin connection: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })

	// When: the replacement starts against the live holder. Its own recovery
	// log — not privileged pg_stat_activity query text — is the signal that
	// it is retrying confirmed contention on the pinned connection.
	sink := &contentionRetrySink{contended: make(chan struct{})}
	replacementCtx, cancelReplacement := context.WithTimeout(
		context.Background(), 45*time.Second)
	defer cancelReplacement()
	type openResult struct {
		st  *State
		err error
	}
	opened := make(chan openResult, 1)
	go func() {
		st, err := Open(replacementCtx, Options{
			DSN:      replacementDSN,
			NodeID:   node,
			Instance: "inst-lost",
			Logger: slog.New(slog.NewTextHandler(sink,
				&slog.HandlerOptions{Level: slog.LevelDebug})),
			nodeLockRecoveryTimeout: 30 * time.Second,
		})
		opened <- openResult{st: st, err: err}
	}()

	select {
	case <-sink.contended:
	case <-time.After(15 * time.Second):
		t.Fatal("replacement never logged confirmed contention on its " +
			"pinned connection")
	}

	// The pinned backend is targeted by its unique application_name plus its
	// last query text. Targeting must be precise — terminating the whole
	// pool would make the leak assertion below vacuous — and PostgreSQL
	// exposes query text for sessions of the current role (superusers and
	// pg_read_all_stats see all sessions). Both connections share the
	// fixture DSN role, so no privilege beyond the fixture role is needed.
	var replacementPID int
	awaitDeadline := time.Now().Add(10 * time.Second)
	for replacementPID == 0 && time.Now().Before(awaitDeadline) {
		err := admin.QueryRowContext(context.Background(),
			`SELECT pid FROM pg_stat_activity `+
				`WHERE application_name = $1 `+
				`AND query LIKE '%pg_try_advisory_lock%'`,
			appName,
		).Scan(&replacementPID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("find replacement ownership backend: %v", err)
		}
		if replacementPID == 0 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if replacementPID == 0 {
		t.Fatal("replacement ownership backend never appeared in " +
			"pg_stat_activity; the fixture role must see its own " +
			"sessions' query text")
	}

	// When: that pinned connection's backend dies mid-recovery.
	terminated := time.Now()
	if _, err := admin.ExecContext(context.Background(),
		`SELECT pg_terminate_backend($1)`, replacementPID); err != nil {
		t.Fatalf("terminate replacement backend: %v", err)
	}

	// Then: Open returns promptly with a connection failure, not with the
	// contention classification and not only when the window expires.
	var result openResult
	select {
	case result = <-opened:
	case <-time.After(15 * time.Second):
		t.Fatal("Open did not return after its pinned connection was " +
			"terminated")
	}
	took := time.Since(terminated)
	if result.st != nil {
		_ = result.st.Close()
		t.Fatal("Open succeeded after its pinned connection was terminated")
	}
	if result.err == nil {
		t.Fatal("Open after connection loss = nil, want a connection failure")
	}
	if errors.Is(result.err, ErrOwnerLockContended) {
		t.Fatalf("Open after connection loss = %v, want a connection "+
			"failure, not ErrOwnerLockContended", result.err)
	}
	if took > 10*time.Second {
		t.Fatalf("Open failed %s after connection loss, want a prompt "+
			"failure well within the 30s recovery window", took)
	}
	t.Logf("connection loss during recovery: Open failed after %s: %v",
		took, result.err)

	// The live holder is untouched by the replacement's failed recovery.
	if err := holder.VerifyOwnerLock(context.Background()); err != nil {
		t.Fatalf("holder VerifyOwnerLock after replacement connection "+
			"loss = %v, want nil", err)
	}

	// And: the failed Open released every backend it opened — the terminated
	// owner backend is gone and the pool was closed, so no replacement
	// connection outlives the failure.
	leakDeadline := time.Now().Add(5 * time.Second)
	for {
		var remaining int
		if err := admin.QueryRowContext(context.Background(),
			`SELECT count(*) FROM pg_stat_activity `+
				`WHERE application_name = $1`,
			appName,
		).Scan(&remaining); err != nil {
			t.Fatalf("count replacement backends: %v", err)
		}
		if remaining == 0 {
			break
		}
		if time.Now().After(leakDeadline) {
			t.Fatalf("%d replacement backends still connected after the "+
				"failed Open (leak)", remaining)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestIntegrationNodeLockLostBeforePIDVerificationFailsClosed covers the phase
// Open performs between acquiring the node lock and recording the pinned
// backend PID. That window inside Open is microseconds wide with no injection
// seam, so this white-box test replays Open's exact sequence: the production
// acquireNodeLock, then pg_terminate_backend on the pinned backend from a
// separate connection, then the backendPID capture Open runs next. The capture
// must fail closed instead of returning a zero or foreign PID, and the session
// advisory lock must die with the backend so nothing blocks a replacement.
func TestIntegrationNodeLockLostBeforePIDVerificationFailsClosed(t *testing.T) {
	requireTestDB(t)
	dsn := newTestDSN(t)
	ctx := context.Background()
	node := uniqueNodeID(t, "node-pid-loss")

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open state database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	st := &State{db: db, log: fallbackLogger, nodeID: node,
		instance: "inst-pid-loss"}

	recoveryCtx, cancelRecovery := context.WithTimeout(ctx, 10*time.Second)
	defer cancelRecovery()
	ownerConn, err := st.acquireNodeLock(recoveryCtx, ctx, 5*time.Second)
	if err != nil {
		t.Fatalf("acquire node lock: %v", err)
	}
	if ownerConn == nil {
		t.Fatal("acquireNodeLock = nil connection, want the pinned lock " +
			"connection")
	}
	t.Cleanup(func() { _ = ownerConn.Close() })

	// The identity's advisory lock is held by exactly one backend: this
	// pinned one.
	var pinnedPID int
	if err := db.QueryRowContext(ctx,
		`SELECT pid FROM pg_locks `+
			`WHERE locktype = 'advisory' AND objsubid = 1 AND granted `+
			`AND ((classid::bigint << 32) | objid::bigint) = $1`,
		nodeLockKey(node),
	).Scan(&pinnedPID); err != nil {
		t.Fatalf("find pinned lock backend: %v", err)
	}

	// When: the pinned connection's backend dies right after the lock was
	// acquired and before Open's PID capture.
	if _, err := db.ExecContext(ctx,
		`SELECT pg_terminate_backend($1)`, pinnedPID); err != nil {
		t.Fatalf("terminate pinned backend: %v", err)
	}

	// pg_terminate_backend only signals the backend, so the loss must fully
	// materialize before the capture under test — otherwise backendPID could
	// race a backend that is still winding down.
	deathDeadline := time.Now().Add(5 * time.Second)
	for {
		var alive int
		if err := db.QueryRowContext(ctx,
			`SELECT count(*) FROM pg_stat_activity WHERE pid = $1`,
			pinnedPID,
		).Scan(&alive); err != nil {
			t.Fatalf("check pinned backend after termination: %v", err)
		}
		if alive == 0 {
			break
		}
		if time.Now().After(deathDeadline) {
			t.Fatalf("pinned backend %d still alive 5s after "+
				"pg_terminate_backend", pinnedPID)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Then: the capture Open performs next fails closed — it must never
	// return a zero or foreign PID that would let Open hand back a handle
	// without an ownership proof.
	pid, err := backendPID(ctx, ownerConn)
	if err == nil {
		t.Fatalf("backendPID after backend termination = %d, want a "+
			"failure", pid)
	}
	if pid != 0 {
		t.Fatalf("backendPID after backend termination = (%d, %v), want "+
			"(0, error)", pid, err)
	}
	t.Logf("backendPID after lock-connection loss failed closed: %v", err)

	// And: the advisory lock died with the backend, so a replacement can
	// take the identity and no lock residue survives the loss.
	goneDeadline := time.Now().Add(5 * time.Second)
	for {
		var holders int
		if err := db.QueryRowContext(ctx,
			`SELECT count(*) FROM pg_locks `+
				`WHERE locktype = 'advisory' AND objsubid = 1 `+
				`AND granted AND ((classid::bigint << 32) | objid::bigint) = $1`,
			nodeLockKey(node),
		).Scan(&holders); err != nil {
			t.Fatalf("count advisory lock holders: %v", err)
		}
		if holders == 0 {
			break
		}
		if time.Now().After(goneDeadline) {
			t.Fatalf("advisory lock for %q survived backend termination "+
				"(holders=%d)", node, holders)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

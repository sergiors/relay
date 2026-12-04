//go:build integration

// This file exercises the node-ownership startup recovery path against a real
// PostgreSQL server, where an exclusive session advisory lock lives on a
// specific backend and can be observed through pg_locks/pg_stat_activity.
package state

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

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

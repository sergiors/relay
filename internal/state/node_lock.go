package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"
)

// Node-lock recovery defaults. A previous incarnation may still be shutting
// down and releasing the identity when a replacement starts, so an immediate
// refusal would turn every overlapping restart into a failure. Only a
// CONFIRMED advisory-lock conflict is retried; connection, schema, and
// verification failures keep their own shorter bounds and fail immediately.
const (
	// defaultNodeLockRecoveryTimeout bounds how long Open waits out confirmed
	// contention on the node identity's exclusive advisory lock.
	defaultNodeLockRecoveryTimeout = 2 * time.Minute

	// ownerLockRetryBaseDelay and ownerLockRetryMaxDelay define the capped
	// exponential retry schedule: 1s, 2s, 4s, then 5s.
	ownerLockRetryBaseDelay = time.Second
	ownerLockRetryMaxDelay  = 5 * time.Second

	// ownerLockDiagnosticTimeout bounds the best-effort pg_locks and
	// pg_stat_activity lookup so an unreadable diagnostic view cannot delay a
	// retry.
	ownerLockDiagnosticTimeout = 2 * time.Second
)

// ErrOwnerLockContended reports that another live PostgreSQL session held this
// node identity's exclusive session advisory lock for the whole bounded
// recovery window. It is a CONFIRMED conflict, not an ownership loss: the
// previous holder never released the identity. Open retries this condition
// only; connection, schema, and unverified failures surface immediately.
var ErrOwnerLockContended = errors.New("node ownership lock contended")

// OwnerLockBlocker describes one PostgreSQL session observed holding the node
// identity's exact advisory lock. The fields are informational and may be
// empty when the connected role cannot see them; no elevated privilege is
// required or requested.
type OwnerLockBlocker struct {
	PID             int    // PostgreSQL backend process id
	User            string // login role
	ApplicationName string // reported application_name, if any
	ClientAddr      string // client host address, if any
	Database        string // database name
	State           string // pg_stat_activity state, if visible
	BackendStarted  string // backend start timestamp, if visible
}

// String formats a blocker for the contention error and structured logs.
func (b OwnerLockBlocker) String() string {
	parts := []string{fmt.Sprintf("pid %d", b.PID)}
	if b.User != "" {
		parts = append(parts, fmt.Sprintf("user %q", b.User))
	}
	if b.ApplicationName != "" {
		parts = append(parts, fmt.Sprintf("application %q", b.ApplicationName))
	}
	if b.Database != "" {
		parts = append(parts, fmt.Sprintf("database %q", b.Database))
	}
	if b.ClientAddr != "" {
		parts = append(parts, "client "+b.ClientAddr)
	}
	if b.State != "" {
		parts = append(parts, "state "+b.State)
	}
	if b.BackendStarted != "" {
		parts = append(parts, "backend_start "+b.BackendStarted)
	}
	return strings.Join(parts, " ")
}

// OwnerLockContentionError is the typed failure Open returns when the node
// identity stays locked for the entire recovery window. It always wraps
// ErrOwnerLockContended so callers can classify it without matching error
// text. Blockers is a BEST-EFFORT snapshot of the exact advisory-lock holder;
// DiagnosticErr records why that snapshot was unavailable.
type OwnerLockContentionError struct {
	// NodeID is the identity whose lock stayed contended.
	NodeID string
	// Blockers is the best-effort exact holder snapshot.
	Blockers []OwnerLockBlocker
	// DiagnosticErr records why Blockers could not be read.
	DiagnosticErr error
	// Attempts counts pg_try_advisory_lock calls that confirmed contention.
	Attempts int
	// RecoveryBudget is the startup window that was exhausted.
	RecoveryBudget time.Duration
}

// Unwrap exposes the stable contention sentinel.
func (e *OwnerLockContentionError) Unwrap() error {
	return ErrOwnerLockContended
}

// Error names the identity, the best-effort holder, and the exhausted budget.
// It never includes the database DSN.
func (e *OwnerLockContentionError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b,
		"node identity %q is already in use by another running instance",
		e.NodeID,
	)
	if len(e.Blockers) > 0 {
		b.WriteString(" (held by ")
		for i, blocker := range e.Blockers {
			if i > 0 {
				b.WriteString("; ")
			}
			b.WriteString(blocker.String())
		}
		b.WriteString(")")
	} else if e.DiagnosticErr != nil {
		fmt.Fprintf(&b, " (lock-holder diagnostics unavailable: %v)",
			e.DiagnosticErr)
	}
	if e.Attempts > 0 {
		fmt.Fprintf(&b, "; recovery budget %s exhausted after %d attempt",
			e.RecoveryBudget, e.Attempts)
		if e.Attempts != 1 {
			b.WriteString("s")
		}
	}
	b.WriteString("; each concurrent node must set a distinct NODE_ID")
	return b.String()
}

// ownerLockDiagnosticQuery resolves the EXACT single-bigint advisory lock to
// the sessions holding it. The single-bigint form stores the high 32 bits in
// classid and the low 32 in objid, with objsubid = 1. pg_locks and
// pg_stat_activity are readable without elevated privileges; fields the role
// cannot see come back NULL and are reported as empty.
const ownerLockDiagnosticQuery = `
	SELECT l.pid,
	       COALESCE(a.usename, ''),
	       COALESCE(a.application_name, ''),
	       COALESCE(host(a.client_addr), ''),
	       COALESCE(a.datname, ''),
	       COALESCE(a.state, ''),
	       COALESCE(a.backend_start::text, '')
	  FROM pg_locks l
	  LEFT JOIN pg_stat_activity a ON a.pid = l.pid
	 WHERE l.locktype = 'advisory'
	   AND l.objsubid = 1
	   AND l.granted
	   AND ((l.classid::bigint << 32) | l.objid::bigint) = $1
	 ORDER BY l.pid`

// ownerLockBlockers returns the best-effort exact holder(s) of key. A failure
// is diagnostic only: contention is already confirmed by
// pg_try_advisory_lock, so callers keep the contention classification.
//
// It queries the ordinary pool, never the pinned ownership connection: a
// canceled or timed-out diagnostic must not make pgx discard the session whose
// lock acquisition is still being retried.
func ownerLockBlockers(
	ctx context.Context, db *sql.DB, key int64,
) ([]OwnerLockBlocker, error) {
	diagCtx, cancel := context.WithTimeout(ctx, ownerLockDiagnosticTimeout)
	defer cancel()
	rows, err := db.QueryContext(diagCtx, ownerLockDiagnosticQuery, key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var blockers []OwnerLockBlocker
	for rows.Next() {
		var blocker OwnerLockBlocker
		if err := rows.Scan(
			&blocker.PID,
			&blocker.User,
			&blocker.ApplicationName,
			&blocker.ClientAddr,
			&blocker.Database,
			&blocker.State,
			&blocker.BackendStarted,
		); err != nil {
			return blockers, err
		}
		blockers = append(blockers, blocker)
	}
	return blockers, rows.Err()
}

// ownerConnectionKeepalives keeps a long, mostly idle ownership wait from
// hiding a dead peer. They are ordinary USERSET session parameters, applied to
// the dedicated connection only.
var ownerConnectionKeepalives = []struct {
	name  string
	value string
}{
	{name: "tcp_keepalives_idle", value: "15"},
	{name: "tcp_keepalives_interval", value: "5"},
	{name: "tcp_keepalives_count", value: "3"},
}

// configureOwnerConnectionKeepalives applies the keepalive settings to the
// dedicated ownership connection. A platform or role that rejects a setting
// is tolerated with a warning, because the periodic ownership query still
// detects a dead connection. Cancellation, a PostgreSQL/network connection
// failure, or any unclassified error makes the session state uncertain, so it
// fails closed instead of attempting to acquire the lock on that session.
func configureOwnerConnectionKeepalives(
	ctx context.Context, conn *sql.Conn, logger *slog.Logger,
) error {
	for _, setting := range ownerConnectionKeepalives {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("configure node lock connection: %w", err)
		}
		// setting is a fixed internal name/value pair; no caller input reaches
		// this statement.
		if _, err := conn.ExecContext(
			ctx, "SET "+setting.name+" = "+setting.value,
		); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return fmt.Errorf(
					"configure node lock connection %s: %w",
					setting.name, ctxErr,
				)
			}
			if isOwnerLockConnectionError(err) {
				return fmt.Errorf(
					"configure node lock connection %s: %w",
					setting.name, err,
				)
			}
			if isOwnerKeepaliveFallbackError(err) {
				if logger != nil {
					logger.Warn(
						"Node ownership: TCP keepalive setting not applied; continuing",
						"setting", setting.name,
						"error", err,
					)
				}
				continue
			}
			return fmt.Errorf(
				"configure node lock connection %s: %w",
				setting.name, err,
			)
		}
	}
	return nil
}

// isOwnerKeepaliveFallbackError reports whether a SET failed because the
// server/platform does not support the parameter (SQLSTATE 0A000) or the role
// may not change it (42501). Only those two compatibility/permission cases
// fall back; everything else keeps the session outcome uncertain.
func isOwnerKeepaliveFallbackError(err error) bool {
	if err == nil {
		return false
	}
	var sqlState interface{ SQLState() string }
	if !errors.As(err, &sqlState) {
		return false
	}
	switch sqlState.SQLState() {
	case "0A000", "42501":
		return true
	default:
		return false
	}
}

// ownerLockRetryJitter spreads retries so replicas observing the same holder
// do not hammer PostgreSQL in lockstep.
var ownerLockRetryJitter = func(delay time.Duration) time.Duration {
	return time.Duration(float64(delay) * (0.8 + 0.4*rand.Float64()))
}

// ownerLockRetryDelay returns the jittered delay after a confirmed contention
// attempt. attempt starts at 1: 1s, 2s, 4s, then the 5s cap. The cap is applied
// after jitter so the wait never exceeds the documented maximum.
func ownerLockRetryDelay(
	attempt int, jitter func(time.Duration) time.Duration,
) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := ownerLockRetryBaseDelay
	for i := 1; i < attempt && delay < ownerLockRetryMaxDelay; i++ {
		delay *= 2
	}
	if delay > ownerLockRetryMaxDelay {
		delay = ownerLockRetryMaxDelay
	}
	if jitter != nil {
		delay = jitter(delay)
	}
	if delay > ownerLockRetryMaxDelay {
		delay = ownerLockRetryMaxDelay
	}
	if delay < 0 {
		return 0
	}
	return delay
}

// logOwnerLockRetry reports confirmed contention. The first attempt warns with
// the exact holder (when available); later attempts stay at Debug so a long
// release delay does not flood the log.
func logOwnerLockRetry(
	logger *slog.Logger,
	nodeID string,
	attempt int,
	delay time.Duration,
	blockers []OwnerLockBlocker,
	diagErr error,
) {
	if logger == nil {
		return
	}
	attrs := []any{
		"node_id", nodeID,
		"attempt", attempt,
		"retry_in", delay,
	}
	if len(blockers) > 0 {
		holders := make([]string, len(blockers))
		for i, blocker := range blockers {
			holders[i] = blocker.String()
		}
		attrs = append(attrs, "holders", strings.Join(holders, "; "))
	}
	if diagErr != nil {
		attrs = append(attrs, "diagnostic_error", diagErr)
	}
	if attempt == 1 {
		logger.Warn(
			"Node ownership: NODE_ID is held by another session; retrying",
			attrs...,
		)
		return
	}
	logger.Debug(
		"Node ownership: NODE_ID is still held; retrying",
		attrs...,
	)
}

// acquireNodeLock takes the exclusive session advisory lock for this handle's
// node identity on one dedicated connection, pinned for the State handle's
// lifetime (see Close). It returns (nil, nil) for an ownerless CLI/admin
// handle, which never takes the lock and is never blocked by a running worker.
//
// The dedicated connection is configured with TCP keepalives before the first
// attempt. Only a CONFIRMED conflict (pg_try_advisory_lock returns false) is
// retried, within recoveryCtx's window and with a cancellable jittered
// backoff. Every other failure — connection, server, or an unverified query
// error — returns immediately and closes the connection. Once the lock is
// acquired the connection is returned and never re-acquired, so a successful
// attempt is not re-entered. parentCtx distinguishes an ordinary shutdown from
// an exhausted recovery window: a parent cancellation wins over the typed
// contention error.
func (st *State) acquireNodeLock(
	recoveryCtx, parentCtx context.Context, connectTimeout time.Duration,
) (*sql.Conn, error) {
	if st.nodeID == "" {
		return nil, nil
	}
	budget := time.Duration(0)
	if deadline, ok := recoveryCtx.Deadline(); ok {
		var budget = time.Until(deadline)
		if budget < 0 {
			budget = 0
		}
	}

	connectCtx, cancel := context.WithTimeout(recoveryCtx, connectTimeout)
	ownerConn, err := st.db.Conn(connectCtx)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("acquire node lock: %w", err)
	}
	acquired := false
	defer func() {
		if !acquired {
			_ = ownerConn.Close()
		}
	}()

	keepaliveCtx, cancel := context.WithTimeout(recoveryCtx, connectTimeout)
	err = configureOwnerConnectionKeepalives(keepaliveCtx, ownerConn, st.log)
	cancel()
	if err != nil {
		return nil, err
	}

	key := nodeLockKey(st.nodeID)
	var (
		blockers  []OwnerLockBlocker
		diagErr   error
		confirmed bool
	)
	contentionErr := func(attempts int) error {
		return fmt.Errorf("open state: %w", &OwnerLockContentionError{
			NodeID:         st.nodeID,
			Blockers:       blockers,
			DiagnosticErr:  diagErr,
			Attempts:       attempts,
			RecoveryBudget: budget,
		})
	}
	for attempt := 1; ; attempt++ {
		if parentErr := parentCtx.Err(); parentErr != nil {
			return nil, parentErr
		}
		attemptCtx, cancel := context.WithTimeout(recoveryCtx, connectTimeout)
		var locked bool
		err := ownerConn.QueryRowContext(
			attemptCtx,
			`SELECT pg_try_advisory_lock($1)`,
			key,
		).Scan(&locked)
		cancel()
		if err != nil {
			if parentErr := parentCtx.Err(); parentErr != nil {
				return nil, parentErr
			}
			if recoveryCtx.Err() != nil {
				if confirmed {
					return nil, contentionErr(attempt)
				}
				return nil, fmt.Errorf(
					"open state: node lock recovery for %q did not "+
						"complete: %w",
					st.nodeID, recoveryCtx.Err(),
				)
			}
			return nil, fmt.Errorf("acquire node lock: %w", err)
		}
		if locked {
			acquired = true
			return ownerConn, nil
		}
		confirmed = true

		// CONFIRMED contention only. pg_try_advisory_lock answered false, so
		// another session holds the exact key; every ambiguous failure returned
		// above.
		if updated, updatedErr := ownerLockBlockers(
			recoveryCtx, st.db, key,
		); len(updated) > 0 {
			blockers, diagErr = updated, updatedErr
		} else if diagErr == nil {
			diagErr = updatedErr
		}

		delay := ownerLockRetryDelay(attempt, ownerLockRetryJitter)
		if delay <= 0 {
			delay = time.Millisecond
		}
		logOwnerLockRetry(
			st.log, st.nodeID, attempt, delay, blockers, diagErr,
		)

		timer := time.NewTimer(delay)
		select {
		case <-parentCtx.Done():
			timer.Stop()
			return nil, parentCtx.Err()
		case <-recoveryCtx.Done():
			timer.Stop()
			if parentErr := parentCtx.Err(); parentErr != nil {
				return nil, parentErr
			}
			return nil, contentionErr(attempt)
		case <-timer.C:
		}
	}
}

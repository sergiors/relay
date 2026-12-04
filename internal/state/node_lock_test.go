//go:build !integration && !e2e

package state

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestNodeLockRecoveryDefaultIsTwoMinutes pins the conservative default
// recovery window; tests shorten it through the unexported Options field.
func TestNodeLockRecoveryDefaultIsTwoMinutes(t *testing.T) {
	if defaultNodeLockRecoveryTimeout != 2*time.Minute {
		t.Fatalf("defaultNodeLockRecoveryTimeout = %s, want 2m",
			defaultNodeLockRecoveryTimeout)
	}
}

// TestOwnerLockRetryDelayExponentialCapped pins the bounded schedule and the
// post-jitter cap: 1s, 2s, 4s, then 5s, and never above the documented maximum.
func TestOwnerLockRetryDelayExponentialCapped(t *testing.T) {
	identity := func(delay time.Duration) time.Duration { return delay }
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 0, want: time.Second},
		{attempt: 1, want: time.Second},
		{attempt: 2, want: 2 * time.Second},
		{attempt: 3, want: 4 * time.Second},
		{attempt: 4, want: 5 * time.Second},
		{attempt: 8, want: 5 * time.Second},
	}
	for _, tc := range cases {
		if got := ownerLockRetryDelay(tc.attempt, identity); got != tc.want {
			t.Fatalf("ownerLockRetryDelay(%d) = %s, want %s",
				tc.attempt, got, tc.want)
		}
	}

	oversized := func(time.Duration) time.Duration { return time.Hour }
	if got := ownerLockRetryDelay(8, oversized); got != ownerLockRetryMaxDelay {
		t.Fatalf("post-jitter delay = %s, want the %s cap",
			got, ownerLockRetryMaxDelay)
	}
}

// TestIsOwnerKeepaliveFallbackError pins the compatibility/permission
// classification. Only unsupported-platform (0A000) and insufficient-privilege
// (42501) failures fall back; connection failures and unclassified errors keep
// the session uncertain and must fail the acquisition.
func TestIsOwnerKeepaliveFallbackError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{
			name: "feature not supported",
			err:  fakeSQLStateError{sqlState: "0A000", msg: "not supported"},
			want: true,
		},
		{
			name: "insufficient privilege",
			err:  fakeSQLStateError{sqlState: "42501", msg: "permission denied"},
			want: true,
		},
		{
			name: "connection exception",
			err:  fakeSQLStateError{sqlState: "08006", msg: "connection failure"},
			want: false,
		},
		{
			name: "unclassified server error",
			err:  fakeSQLStateError{sqlState: "22023", msg: "invalid value"},
			want: false,
		},
		{name: "plain error", err: errors.New("boom"), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isOwnerKeepaliveFallbackError(tc.err); got != tc.want {
				t.Fatalf("isOwnerKeepaliveFallbackError(%v) = %v, want %v",
					tc.err, got, tc.want)
			}
		})
	}
}

// TestOwnerLockContentionErrorDiagnosticFallbackMessage pins the degraded
// message shapes: when no exact holder is visible the error still classifies
// as contention, reports why diagnostics were unavailable, and uses a singular
// "attempt" for one attempt. Zero attempts (budget exhausted before any
// confirmed query) must omit the recovery-budget clause entirely.
func TestOwnerLockContentionErrorDiagnosticFallbackMessage(t *testing.T) {
	diagnostic := &OwnerLockContentionError{
		NodeID:         "worker-b",
		DiagnosticErr:  errors.New("permission denied for pg_locks"),
		Attempts:       1,
		RecoveryBudget: 30 * time.Second,
	}
	err := fmt.Errorf("open state: %w", diagnostic)
	if !errors.Is(err, ErrOwnerLockContended) {
		t.Fatalf("error %v must wrap ErrOwnerLockContended", err)
	}
	text := err.Error()
	for _, want := range []string{
		"worker-b",
		"lock-holder diagnostics unavailable: permission denied for pg_locks",
		"recovery budget 30s exhausted after 1 attempt",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("contention error %q must contain %q", text, want)
		}
	}
	if strings.Contains(text, "attempts") {
		t.Errorf("single-attempt message %q must use the singular form", text)
	}

	noAttempts := (&OwnerLockContentionError{
		NodeID:        "worker-b",
		DiagnosticErr: errors.New("timeout"),
	}).Error()
	if strings.Contains(noAttempts, "recovery budget") {
		t.Errorf("zero-attempt message %q must omit the budget clause",
			noAttempts)
	}
}

// TestOwnerLockContentionErrorIsTypedAndActionable pins the typed contention
// contract: errors.Is reaches the stable sentinel, errors.As reaches the
// structured error, and the message names the identity and the exact holder
// without leaking the DSN.
func TestOwnerLockContentionErrorIsTypedAndActionable(t *testing.T) {
	contention := &OwnerLockContentionError{
		NodeID: "worker-a",
		Blockers: []OwnerLockBlocker{{
			PID:             4242,
			User:            "relay",
			ApplicationName: "relay-prod",
			ClientAddr:      "10.0.0.5",
			Database:        "relay",
			State:           "active",
		}},
		Attempts:       3,
		RecoveryBudget: 2 * time.Minute,
	}
	err := fmt.Errorf("open state: %w", contention)

	if !errors.Is(err, ErrOwnerLockContended) {
		t.Fatalf("error %v must wrap ErrOwnerLockContended", err)
	}
	var got *OwnerLockContentionError
	if !errors.As(err, &got) {
		t.Fatalf("error %v must expose *OwnerLockContentionError", err)
	}
	if got.NodeID != "worker-a" || len(got.Blockers) != 1 ||
		got.Blockers[0].PID != 4242 {
		t.Fatalf("structured contention = %+v, want the node and holder",
			got)
	}

	text := err.Error()
	for _, want := range []string{
		"worker-a",
		"pid 4242",
		"relay-prod",
		"2m0s",
		"3 attempts",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("contention error %q must contain %q", text, want)
		}
	}
}

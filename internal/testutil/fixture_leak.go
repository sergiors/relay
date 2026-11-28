// Fixture-build leak-check helpers shared by the runtime and runner suites.
// This consolidates the previously duplicated fail-closed helpers: the
// bounded-poll verdict is daemon-independent (its container reads are behind a
// lister seam), so its contract is unit-tested without a daemon in this
// package, while the client wrapper carries the real read for each
// integration-tagged no-leak contract test. Being a regular test-only package
// it compiles into every build (unit, integration, and E2E) without tags.
package testutil

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/moby/moby/client"
)

// AwaitNoFixtureIntermediate polls (bounded) until an IN-WINDOW successful
// daemon read resolves whether any container whose command carries nonce
// exists, returning the observed matches and, when the window closed without
// a single successful read, a fail-closed error for the caller to fail on. It
// is the leak check behind the runtime and runner no-leak fixture-build tests;
// interval is the caller's retry cadence between failed reads (each suite
// preserves its historical poll cadence).
//
// Verdict semantics are fail-closed:
//
//   - a successful read with matches returns them immediately: nonce matches
//     are terminal state (the nonce is unique per build and nothing removes a
//     just-built leak), so a regression fails fast instead of paying the
//     window;
//   - a successful read with no matches returns (nil, nil) — the only verdict
//     that lets a caller pass. "No leak" is a positive observation, never an
//     inference from unreadable silence;
//   - container-read failures never satisfy the wait: they are retried until
//     the window elapses, so a daemon that cannot be read errors the test
//     instead of passing or failing it misleadingly;
//   - every read is issued with a context bounded by min(parent deadline,
//     this window) and canceled after the attempt. The read is synchronous
//     and MUST honor its context — the real ContainerList does. WithDeadline
//     signals cancellation at the bound but cannot preempt a read that
//     ignores it; the guard is that any result such a read still returns is
//     gated once it returns on the same effective bound (the window, or an
//     earlier parent deadline) AND on parent termination, and anything
//     obtained after either is rejected — so a late read can never deliver a
//     passing verdict, though only a context-honoring read is prevented from
//     holding the check open past the stated timeout.
func AwaitNoFixtureIntermediate(ctx context.Context, cli *client.Client, nonce string, timeout, interval time.Duration) ([]string, error) {
	return AwaitFixtureListVerdict(ctx, timeout, interval, func(readCtx context.Context) ([]string, error) {
		list, err := cli.ContainerList(readCtx, client.ContainerListOptions{All: true})
		if err != nil {
			return nil, err
		}
		var matched []string
		for _, c := range list.Items {
			if strings.Contains(c.Command, nonce) {
				matched = append(matched, fmt.Sprintf("id=%s command=%q", c.ID[:12], c.Command))
			}
		}
		return matched, nil
	})
}

// FixtureWindowClosed is the leak-check window's single boundary predicate:
// a read result is unobservable-in-window (rejected) exactly when the window
// deadline has been reached, inclusive — now == deadline is closed, anything
// strictly before is an in-window observation. Being a pure comparison, both
// inclusive-boundary sides are unit-testable without wall-clock or sleeps.
func FixtureWindowClosed(now, deadline time.Time) bool {
	return !now.Before(deadline)
}

// AwaitFixtureListVerdict is the daemon-independent core of the leak check:
// it polls read until it yields a successful IN-WINDOW verdict or the window
// elapses. A nil error is always a verdict — non-nil matches fail the caller,
// nil matches pass it — and verdicts are only ever read from the window's
// inside:
//
//   - each read is issued with a context whose deadline IS the window edge
//     via WithDeadline(parent, window deadline) — the earlier of the two when
//     the parent has one — and canceled as soon as the attempt returns. The
//     read is synchronous and MUST honor its context (the real Docker
//     ContainerList does): WithDeadline signals cancellation at the window
//     edge but cannot preempt a read that ignores it — the guard against such
//     a read is the late-result rejection below, which applies once it
//     returns;
//   - any result is rejected once it arrives outside the EFFECTIVE bound —
//     the window edge or an earlier parent deadline — or after the parent
//     context ended: a read that went past its bounded context must not
//     deliver a passing verdict by outliving either. Matches — and any read
//     error — stay visible through the returned error;
//   - a read error is never a verdict: the poll retries it with context-aware
//     waits (the caller's interval), and only when the window closes without
//     a single in-window successful read does it surface that for the caller
//     to fail closed on.
//
// The read runs on the calling goroutine only.
func AwaitFixtureListVerdict(parent context.Context, timeout, interval time.Duration, read func(context.Context) ([]string, error)) ([]string, error) {
	const windowClosed = "no in-window container read: the fixture leak-check window elapsed"
	deadline := time.Now().Add(timeout)
	// The binding bound is the EFFECTIVE deadline: the earlier of this window
	// and any parent deadline — exactly what the read context carries — and
	// the parent ending (canceled or past its own deadline) ends the check as
	// well. WithDeadline applies the bound to every read's context, and every
	// RESULT is gated on the same effective bound identically, so a
	// successful-looking result can never be accepted from outside it.
	effective := deadline
	if pDeadline, ok := parent.Deadline(); ok && pDeadline.Before(deadline) {
		effective = pDeadline
	}
	var lastReadErr error // most recent in-window read failure, folded into the final window error
	for {
		if FixtureWindowClosed(time.Now(), effective) {
			if lastReadErr != nil {
				return nil, fmt.Errorf("%s (last read error: %w)", windowClosed, lastReadErr)
			}
			return nil, errors.New(windowClosed)
		}

		// WithDeadline(parent, deadline) is the helper window edge itself —
		// no sampled-remaining step to drift it — and automatically keeps an
		// earlier parent deadline when one exists. The cancel is
		// unconditional so an abandoned read's context never outlives its
		// attempt.
		readCtx, cancel := context.WithDeadline(parent, deadline)
		matched, err := read(readCtx)
		cancel()

		// Gate the just-obtained result against the SAME effective bound the
		// read context carries, and against parent termination (canceled or
		// past its own deadline): a read that went past its bounded context
		// and returned afterward gets its result rejected here — never a
		// passing verdict; matches — and any read error — stay visible
		// through the returned error.
		if parentErr := parent.Err(); parentErr != nil || FixtureWindowClosed(time.Now(), effective) {
			if len(matched) > 0 {
				if err != nil {
					return nil, fmt.Errorf("read result rejected as unobservable-in-window, reporting %d matching container(s) (last read error: %w): %v", len(matched), err, matched)
				}
				return nil, fmt.Errorf("read result rejected as unobservable-in-window, reporting %d matching container(s): %v", len(matched), matched)
			}
			if parentErr != nil {
				return nil, fmt.Errorf("no in-window container read before the parent context ended: %w", parentErr)
			}
			if err != nil {
				return nil, fmt.Errorf("%s (last read error: %w)", windowClosed, err)
			}
			return nil, errors.New(windowClosed)
		}
		if err == nil {
			return matched, nil
		}
		lastReadErr = err

		// An in-window read failure is not a verdict: retry until the window
		// closes. The pre-read remaining window is stale here — this read
		// consumed part of it — so recompute; the gate above guarantees time
		// is left, and stopping explicitly when none remains keeps the retry
		// from sleeping past the window edge.
		remaining := time.Until(effective)
		if remaining <= 0 {
			return nil, fmt.Errorf("%s (last read error: %w)", windowClosed, lastReadErr)
		}
		wait := interval
		if remaining < wait {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		select {
		case <-parent.Done():
			timer.Stop()
			return nil, fmt.Errorf("container list interrupted: %w", parent.Err())
		case <-timer.C:
		}
	}
}

//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"relay/internal/runtime"
)

// TestRetireImageLogsRemovalCompletion pins the previously silent successful
// app-image cleanup call at one Info event with bounded structured fields. A
// nil RemoveImage result is reported as completion only: it does not prove the
// image was freshly removed rather than already absent.
func TestRetireImageLogsRemovalCompletion(t *testing.T) {
	exec := &blockingExecutor{}
	logger, buf := debugBufferLogger()
	r := newRetirementRunner(t, exec, logger)
	w := newAttemptWatcher(r, 1)

	r.RetireImage(retiredImage)
	w.wait(t, 1)

	if got := exec.removedImages(); len(got) != 1 || got[0] != retiredImage {
		t.Fatalf("removed = %v, want [%s]", got, retiredImage)
	}
	logged := buf.String()
	for _, want := range []string{
		`level=INFO msg="Image cleanup: retired image removal completed"`,
		"image=" + retiredImage,
		"operation=remove_app_image",
		"outcome=completed",
	} {
		if !strings.Contains(logged, want) {
			t.Fatalf("removal log missing %q:\n%s", want, logged)
		}
	}
	if strings.Contains(logged, "already absent") {
		t.Fatalf("cleanup log must not claim an unproven already-absent outcome:\n%s", logged)
	}
}

// outcomeCleaner implements both ImageCleaner and the optional outcome
// capability so the runner uses the concrete Manager-style outcome path.
type outcomeCleaner struct {
	*blockingExecutor
	mu           sync.Mutex
	removed      bool
	err          error
	outcomeCalls int
}

func (c *outcomeCleaner) RemoveImageOutcome(_ context.Context, _ string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.outcomeCalls++
	if c.err != nil {
		return false, c.err
	}
	return c.removed, nil
}

func (c *outcomeCleaner) outcomeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.outcomeCalls
}

// TestRetireImageLogsConcreteRemovalResult pins that when the cleaner exposes
// the optional outcome capability, the completion log distinguishes
// result=removed from result=already_absent without overstating Docker-level
// operations.
func TestRetireImageLogsConcreteRemovalResult(t *testing.T) {
	for _, tc := range []struct {
		name    string
		removed bool
		want    string
	}{
		{name: "removed", removed: true, want: "result=removed"},
		{name: "already absent", removed: false, want: "result=already_absent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &outcomeCleaner{blockingExecutor: &blockingExecutor{}, removed: tc.removed}
			logger, buf := debugBufferLogger()
			r := newRetirementRunner(t, exec, logger)
			w := newAttemptWatcher(r, 1)

			r.RetireImage(retiredImage)
			w.wait(t, 1)

			if exec.outcomeCount() != 1 {
				t.Fatalf("RemoveImageOutcome calls = %d, want 1", exec.outcomeCount())
			}
			logged := buf.String()
			for _, want := range []string{
				`level=INFO msg="Image cleanup: retired image removal completed"`,
				"image=" + retiredImage,
				"operation=remove_app_image",
				"outcome=completed",
				tc.want,
			} {
				if !strings.Contains(logged, want) {
					t.Fatalf("removal log missing %q:\n%s", want, logged)
				}
			}
			for _, forbidden := range []string{"deleted", "untagged"} {
				if strings.Contains(logged, forbidden) {
					t.Fatalf("removal log must not claim Docker-level %q:\n%s", forbidden, logged)
				}
			}
		})
	}
}

// TestRetireImageOutcomeErrorsPreserveDispositions pins that outcome-capability
// errors still flow through the deferred/shutdown/failed branches and never log
// a completed result.
func TestRetireImageOutcomeErrorsPreserveDispositions(t *testing.T) {
	t.Run("failed", func(t *testing.T) {
		exec := &outcomeCleaner{
			blockingExecutor: &blockingExecutor{},
			err:              errors.New("remove boom"),
		}
		logger, buf := debugBufferLogger()
		r := newRetirementRunner(t, exec, logger)
		w := newAttemptWatcher(r, 1)

		r.RetireImage(retiredImage)
		w.wait(t, 1)

		logged := buf.String()
		for _, want := range []string{
			`level=WARN msg="Image cleanup: remove retired failed"`,
			"outcome=failed",
			`reason="remove failed"`,
		} {
			if !strings.Contains(logged, want) {
				t.Fatalf("failed-removal log missing %q:\n%s", want, logged)
			}
		}
		if strings.Contains(logged, "result=") || strings.Contains(logged, "outcome=completed") {
			t.Fatalf("failed removal must not log a completed result:\n%s", logged)
		}
	})

	t.Run("shutdown deferred", func(t *testing.T) {
		exec := &outcomeCleaner{
			blockingExecutor: &blockingExecutor{},
			err:              runtime.ErrManagerShuttingDown,
		}
		logger, buf := debugBufferLogger()
		r := newRetirementRunner(t, exec, logger)
		w := newAttemptWatcher(r, 1)

		r.RetireImage(retiredImage)
		w.wait(t, 1)

		logged := buf.String()
		for _, want := range []string{
			"outcome=deferred",
			`reason="manager shutting down"`,
		} {
			if !strings.Contains(logged, want) {
				t.Fatalf("shutdown-deferral log missing %q:\n%s", want, logged)
			}
		}
		if strings.Contains(logged, "result=") || strings.Contains(logged, "outcome=completed") {
			t.Fatalf("shutdown deferral must not log a completed result:\n%s", logged)
		}
	})
}

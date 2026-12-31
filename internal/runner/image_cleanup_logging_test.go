//go:build !integration && !e2e

package runner

import (
	"strings"
	"testing"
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

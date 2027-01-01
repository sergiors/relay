//go:build !integration && !e2e

package reconciler

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"relay/internal/testutil"
)

func captureImageHintLogs(t *testing.T, r *Reconciler) *testutil.SyncBuffer {
	t.Helper()
	var logs testutil.SyncBuffer
	r.log = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))
	return &logs
}

func waitForLog(t *testing.T, logs *testutil.SyncBuffer, want string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logs.String(), want) {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("log %q not observed:\n%s", want, logs.String())
}

// TestImageNotFoundRecoveryLogsStartedAndRecovered pins the exact-generation
// recovery observability: one start event when the hint is consumed and one
// success event after a replacement generation is published, with bounded
// structured fields and no failed outcome.
func TestImageNotFoundRecoveryLogsStartedAndRecovered(t *testing.T) {
	r, _, b, pf := seededImageReconciler(t, 0)
	logs := captureImageHintLogs(t, r)
	launchSkeletonPump(t, r)

	r.HintImageNotFound(imageHintApp, pf.Prepared())
	waitForPrepare(t, b, 1)
	waitForLog(t, logs, `"msg":"App: image-missing recovery succeeded"`)

	logged := logs.String()
	if got := strings.Count(logged, `"msg":"App: image-missing recovery started"`); got != 1 {
		t.Fatalf("recovery start events = %d, want 1:\n%s", got, logged)
	}
	if got := strings.Count(logged, `"msg":"App: image-missing recovery succeeded"`); got != 1 {
		t.Fatalf("recovery success events = %d, want 1:\n%s", got, logged)
	}
	if strings.Contains(logged, "image-missing recovery failed") {
		t.Fatalf("successful recovery must not log a failure:\n%s", logged)
	}
	for _, want := range []string{
		`"app":"` + imageHintApp + `"`,
		`"image":"` + pf.Prepared().Image + `"`,
		`"outcome":"recovering"`,
		`"outcome":"recovered"`,
		`"attempt":1`,
	} {
		if !strings.Contains(logged, want) {
			t.Fatalf("recovery logs missing %q:\n%s", want, logged)
		}
	}
}

// TestImageNotFoundRecoveryLogsFailureWithoutDuplicateSpam pins the failure
// outcome and the anti-spam boundary: repeated hints during a pending retry
// window do not emit duplicate start/failure events, while the paced retry
// still logs its eventual success.
func TestImageNotFoundRecoveryLogsFailureWithoutDuplicateSpam(t *testing.T) {
	r, _, b, pf := seededImageReconciler(t, 0)
	published := pf.Prepared()
	logs := captureImageHintLogs(t, r)
	b.mu.Lock()
	b.fail = true
	b.mu.Unlock()
	launchSkeletonPump(t, r)

	r.HintImageNotFound(imageHintApp, published)
	waitForPrepare(t, b, 1)
	waitForLog(t, logs, `"msg":"App: image-missing recovery failed"`)

	deadline := time.Now().Add(150 * time.Millisecond)
	for time.Now().Before(deadline) {
		r.HintImageNotFound(imageHintApp, published)
		time.Sleep(10 * time.Millisecond)
	}
	logged := logs.String()
	if got := strings.Count(logged, `"msg":"App: image-missing recovery started"`); got != 1 {
		t.Fatalf("start events during pending retry = %d, want 1:\n%s", got, logged)
	}
	if got := strings.Count(logged, `"msg":"App: image-missing recovery failed"`); got != 1 {
		t.Fatalf("failure events during pending retry = %d, want 1:\n%s", got, logged)
	}
	if !strings.Contains(logged, `"outcome":"failed"`) {
		t.Fatalf("failure event missing outcome:\n%s", logged)
	}

	b.mu.Lock()
	b.fail = false
	b.mu.Unlock()
	waitForPrepare(t, b, 2)
	waitForLog(t, logs, `"msg":"App: image-missing recovery succeeded"`)
}

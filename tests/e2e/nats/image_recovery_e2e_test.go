//go:build e2e && nats

package nats_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/client"
	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/state"
	"relay/internal/testutil"
)

// Fixed production log lines used as deterministic synchronization barriers
// for event-only image recovery: the event path leaving the delivery pending
// without claiming an attempt, the reconciler's own image-hint recovery
// rebuilding the image with no test intervention, and the runner's confirmed
// attempt-1 claim logged before dispatch (retries: 0 makes attempt 1 the only
// claim a successful execution can carry).
const (
	pendingWithoutAttemptLog = "App handler: app image missing before claim; leaving pending without claiming an attempt"
	recoverySucceededLog     = "App: image-missing recovery succeeded"
	handlerAttemptOneLog     = "handler_attempt=1"
)

// TestWorkerNATSRecoversMissingActiveImageFromEvent proves event-only
// recovery: with the app's active image removed out of band, a published
// event must remain pending at attempt 0 — no callback, no dead-letter row, no
// acknowledgment — while the image is absent, and the worker's own image-hint
// recovery must rebuild the image and run the handler exactly once at attempt
// 1 before the delivery settles with an empty PEL. The test never prepares,
// reconciles, restarts, or injects a hint itself.
func TestWorkerNATSRecoversMissingActiveImageFromEvent(t *testing.T) {
	requireWorkerPaths(t)
	_ = testutil.RequireDocker(t)
	adm := requireAdmin(t)
	res := provision(t, adm)
	sink, callbackBase := newCallbackServer(t)
	appName := writeTemplateApp(t, fmt.Sprintf(`runtime: nodejs24.x
env:
  CALLBACK_URL: %q
events:
  - handler: handler.handle
    retries: 0
    pattern:
      recordType: [INSERT]
      tableName: [users]
`, callbackBase+"/event"), map[string]string{"handler.js": `export async function handle(event) {
  const response = await fetch(process.env.CALLBACK_URL, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email: event.newImage.email }),
  });
  if (!response.ok) throw new Error("callback failed: " + response.status);
}
`})
	dsn := testutil.NewStateDSN(t)
	st := testutil.OpenState(t, dsn)
	cli, err := client.New(client.FromEnv)
	if err != nil {
		t.Fatalf("docker client: %v", err)
	}
	t.Cleanup(func() {
		_ = cli.Close()
	})
	image := ""
	t.Cleanup(func() {
		if image == "" {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		if _, err := cli.ImageRemove(ctx, image, client.ImageRemoveOptions{Force: true}); err != nil &&
			!cerrdefs.IsNotFound(err) {
			t.Logf("remove test app image %s: %v", image, err)
		}
	})
	proc := startWorker(t, workerEnv(t, res, dsn, uniqueName(t, "e2e_image_recovery_node")))
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("worker logs:\n%s", proc.logs.String())
		}
	})
	waitReady(t, proc)

	// Given: the built active image for the test app is present.
	image = activeAppImage(t, cli, appName)

	// When: that exact tagged image is removed out of band (verified with a
	// typed Docker not-found, the same classification the runtime uses to
	// recognize image loss) and one matching event is published.
	removeActiveImage(t, cli, image)
	email := publish(t, adm, res.subject)

	// Then: the event path read the delivery and left it pending WITHOUT
	// claiming an attempt — barrier on the runner's preflight skip before
	// asserting broker state, so the assertions below are deterministic (a
	// redelivery cannot precede the server's 30s AckWait window).
	waitForWorkerLog(t, proc, pendingWithoutAttemptLog)
	testutil.WaitFor(t, operationTimeout, "event to remain pending with the active image absent", func() bool {
		return ackPending(t, adm, res) > 0
	})
	select {
	case got := <-sink.calls:
		t.Fatalf("handler called back while image %s was absent: %+v", image, got)
	case <-time.After(5 * time.Second):
	}
	assertNoAttempts(t, res.kv)
	assertNoDLQ(t, st)
	if ackPending(t, adm, res) == 0 {
		t.Fatal("delivery was acknowledged while the active image was absent")
	}

	// Then: with no test intervention, the worker's own image-hint recovery
	// rebuilt the image; only now can the redelivered delivery execute the
	// handler.
	waitForWorkerLog(t, proc, recoverySucceededLog)

	select {
	case got := <-sink.calls:
		if got.tag != "event" || got.email != email {
			t.Fatalf("handler callback tag %q email %q, want event/%q", got.tag, got.email, email)
		}
	case <-time.After(settleTimeout):
		t.Fatalf("event-only image recovery did not execute handler\n%s", proc.logs.String())
	}
	waitForWorkerLog(t, proc, handlerAttemptOneLog)
	settled := waitForHandlerSettlement(t, res.kv)
	if !settled.SettlementAuthorized {
		t.Fatalf("recovered invocation settled without authorization: %+v", settled)
	}
	invocationID := appName + "/handler.handle"
	invocation, ok := settled.Invocations[invocationID]
	if !ok {
		t.Fatalf("settled state has no invocation %s: %+v", invocationID, settled)
	}
	// The terminal complete marker carries no attempt counter — MarkComplete
	// retires attempt and token exactly like Redis's terminal "ok" marker — so
	// completion at attempt 1 is established by the pre-recovery attempt-0
	// observation, the exactly-once callback, and the attempt-1 dispatch log
	// barrier above, never by the settled record's attempt field.
	if invocation.Phase != "complete" {
		t.Fatalf("recovered invocation %s = phase %q, want complete; state: %+v",
			invocationID, invocation.Phase, settled)
	}
	testutil.WaitFor(t, operationTimeout, "the recovered delivery acknowledgment", func() bool {
		return ackPending(t, adm, res) == 0
	})
	assertNoDLQ(t, st)

	// Then: the worker stops gracefully after cancellation.
	if err := proc.stop(t); err != nil {
		t.Fatalf("worker.Run returned %v after cancellation\n%s", err, proc.logs.String())
	}
	if !strings.Contains(proc.logs.String(), "Shutdown complete") {
		t.Fatalf("worker did not complete its shutdown path\n%s", proc.logs.String())
	}
}

// waitForWorkerLog waits for a fixed production log line in the live worker's
// output. It is this scenario's deterministic synchronization barrier: each
// phase of event-only image recovery announces itself in the log before the
// test asserts on broker state.
func waitForWorkerLog(t *testing.T, p *workerProcess, fragment string) {
	t.Helper()
	testutil.WaitFor(t, settleTimeout, fmt.Sprintf("worker log line %q", fragment), func() bool {
		return strings.Contains(p.logs.String(), fragment)
	})
}

// activeAppImage waits for the label-filtered active image of the test app:
// startup preparation builds and publishes it, and polling absorbs any
// publication/visibility ordering around readiness.
func activeAppImage(t *testing.T, cli *client.Client, appName string) string {
	t.Helper()
	image := ""
	testutil.WaitFor(t, settleTimeout, "the built active image for test app "+appName, func() bool {
		filters := make(client.Filters).Add("label", "relay.type=app").Add("label", "relay.app="+appName)
		list, err := cli.ImageList(t.Context(), client.ImageListOptions{Filters: filters})
		if err != nil {
			t.Fatalf("list test app image: %v", err)
		}
		for _, candidate := range list.Items {
			if candidate.Labels["relay.type"] != "app" || candidate.Labels["relay.app"] != appName {
				continue
			}
			for _, tag := range candidate.RepoTags {
				if tag != "<none>:<none>" {
					image = tag
					return true
				}
			}
		}
		return false
	})
	return image
}

// removeActiveImage deletes the exact tagged app image and verifies typed
// absence: the daemon must answer with a not-found for that reference (the
// same classification production uses to recognize image loss), never with a
// generic error or a surviving image.
func removeActiveImage(t *testing.T, cli *client.Client, image string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := cli.ImageRemove(ctx, image, client.ImageRemoveOptions{Force: true}); err != nil &&
		!cerrdefs.IsNotFound(err) {
		t.Fatalf("remove active test app image %s: %v", image, err)
	}
	if _, err := cli.ImageInspect(ctx, image); err == nil {
		t.Fatalf("test app image %s still exists after removal", image)
	} else if !cerrdefs.IsNotFound(err) {
		t.Fatalf("test app image %s absence must be a typed Docker not-found, got: %v", image, err)
	}
}

// assertNoAttempts proves no invocation ever advanced past attempt 0: every
// state record scanned is still pre-execution. A bucket with no records at
// all is likewise proof that nothing was attempted.
func assertNoAttempts(t *testing.T, kv jetstream.KeyValue) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	keys, err := kv.Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return
		}
		t.Fatalf("list invocation state: %v", err)
	}
	for _, key := range keys {
		entry, err := kv.Get(ctx, key)
		if err != nil {
			t.Fatalf("read invocation state key %s: %v", key, err)
		}
		var doc struct {
			Invocations map[string]struct {
				Attempt int    `json:"attempt"`
				Phase   string `json:"phase"`
			} `json:"invocations"`
		}
		if err := json.Unmarshal(entry.Value(), &doc); err != nil {
			t.Fatalf("decode invocation state: %v", err)
		}
		for name, invocation := range doc.Invocations {
			if invocation.Attempt != 0 || invocation.Phase != "" {
				t.Fatalf("invocation %s advanced while image was absent: %+v", name, invocation)
			}
		}
	}
}

// assertNoDLQ proves no dead-letter row exists in this test's isolated
// PostgreSQL schema.
func assertNoDLQ(t *testing.T, st *state.State) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	entries, err := st.ListDLQEntries(ctx)
	if err != nil {
		t.Fatalf("list DLQ entries: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("unexpected DLQ entries: %+v", entries)
	}
}

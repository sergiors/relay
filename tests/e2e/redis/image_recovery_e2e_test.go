//go:build e2e && redis

package redis_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/client"

	"relay/internal/testutil"
)

// TestWorkerRedisRecoversMissingActiveImageFromEvent proves event-only
// recovery on the operational Redis backend: with the app's active image
// removed out of band, a published event must stay in the group PEL at
// attempt 0 — no callback, no dead-letter row, no acknowledgment — while the
// image is absent, and the worker's own image-hint recovery must rebuild the
// image and run the handler exactly once at attempt 1 before the delivery
// settles with an empty PEL. The test never prepares, reconciles, restarts, or
// injects a hint itself.
func TestWorkerRedisRecoversMissingActiveImageFromEvent(t *testing.T) {
	requireWorkerPaths(t)
	rdb := testutil.RequireRedis(t)
	_ = testutil.RequireDocker(t)
	res := provision(t, rdb)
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
	t.Cleanup(func() { _ = cli.Close() })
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
	proc := startWorker(t, workerEnv(t, res, dsn, testutil.UniqueName(t, "e2e_image_recovery_node")))
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("worker logs:\n%s", proc.logs.String())
		}
	})
	waitReady(t, proc)

	// Given: the built active image for the test app is present.
	image = waitForActiveAppImage(t, cli, appName)

	// When: that exact tagged image is removed out of band (verified with a
	// typed Docker not-found, the same classification the runtime uses to
	// recognize image loss) and one matching event is published.
	removeActiveImage(t, cli, image)
	email, msgID := publish(t, rdb, res)

	// Then: the event path read the delivery and left it pending WITHOUT
	// claiming an attempt — barrier on the runner's preflight skip before
	// asserting broker state, so the assertions below are deterministic (a
	// redelivery cannot precede the reclaim loop's one-minute floor).
	waitForWorkerLog(t, proc, pendingWithoutAttemptLog)
	testutil.WaitFor(t, operationTimeout, "the event delivery to enter the group PEL", func() bool {
		return pendingCount(t, rdb, res) > 0
	})
	select {
	case got := <-sink.calls:
		t.Fatalf("handler called back while image %s was absent: %+v", image, got)
	case <-time.After(5 * time.Second):
	}
	assertNoAttemptSpent(t, rdb, res, msgID)
	assertNoDLQ(t, st)
	if pendingCount(t, rdb, res) == 0 {
		t.Fatal("delivery was acknowledged while the active image was absent")
	}

	// Then: with no test intervention, the worker's own image-hint recovery
	// rebuilt the image, the redelivered event executed the handler exactly
	// once, and the delivery settled durably.
	waitForWorkerLog(t, proc, recoverySucceededLog)
	select {
	case got := <-sink.calls:
		if got.tag != "event" || got.email != email {
			t.Fatalf("handler callback tag %q email %q, want event/%q", got.tag, got.email, email)
		}
	case <-time.After(settleTimeout):
		t.Fatalf("event-only image recovery did not execute handler\n%s", proc.logs.String())
	}
	waitForInvocationCompletion(t, rdb, res, msgID, appName+"/handler.handle")
	testutil.WaitFor(t, operationTimeout, "the recovered delivery acknowledgment", func() bool {
		return pendingCount(t, rdb, res) == 0
	})
	// The message has left the PEL, so no further redelivery is possible; a
	// second callback within this window would prove a duplicate execution.
	select {
	case got := <-sink.calls:
		t.Fatalf("handler called back more than once for one delivery: %+v", got)
	case <-time.After(5 * time.Second):
	}
	assertNoDLQ(t, st)

	// Then: the worker stops gracefully after cancellation.
	if err := proc.stop(t); err != nil {
		t.Fatalf("worker.Run returned %v after cancellation\n%s", err, proc.logs.String())
	}
	if !strings.Contains(proc.logs.String(), "Shutdown complete") {
		t.Fatalf("worker did not complete its shutdown path\n%s", proc.logs.String())
	}
}

// waitForActiveAppImage waits for the label-filtered active image of the test
// app: startup preparation builds and publishes it, and polling absorbs any
// publication/visibility ordering around readiness.
func waitForActiveAppImage(t *testing.T, cli *client.Client, appName string) string {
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

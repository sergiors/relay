//go:build e2e && nats

package nats_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/moby/moby/client"
	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/state"
	"relay/internal/testutil"
)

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
		if _, err := cli.ImageRemove(ctx, image, client.ImageRemoveOptions{Force: true}); err != nil {
			t.Logf("remove test app image %s: %v", image, err)
		}
	})
	proc := startWorker(t, workerEnv(t, res, dsn, uniqueName(t, "e2e_image_recovery_node")))
	waitReady(t, proc)

	image = activeAppImage(t, cli, appName)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	_, err = cli.ImageRemove(ctx, image, client.ImageRemoveOptions{Force: true})
	cancel()
	if err != nil {
		t.Fatalf("remove active test app image %s: %v", image, err)
	}
	if _, err := cli.ImageInspect(t.Context(), image); err == nil {
		t.Fatalf("test app image %s still exists after removal", image)
	}

	email := publish(t, adm, res.subject)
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

	select {
	case got := <-sink.calls:
		if got.tag != "event" || got.email != email {
			t.Fatalf("handler callback tag %q email %q, want event/%q", got.tag, got.email, email)
		}
	case <-time.After(settleTimeout):
		t.Fatalf("event-only image recovery did not execute handler\n%s", proc.logs.String())
	}
	settled := waitForHandlerSettlement(t, res.kv)
	if !settled.SettlementAuthorized {
		t.Fatalf("recovered invocation settled without authorization: %+v", settled)
	}
	invocationID := appName + "/handler.handle"
	invocation, ok := settled.Invocations[invocationID]
	if !ok {
		t.Fatalf("settled state has no invocation %s: %+v", invocationID, settled)
	}
	if invocation.Attempt != 1 || invocation.Phase != "complete" {
		t.Fatalf("recovered invocation %s = phase %q attempt %d, want complete/1; state: %+v",
			invocationID, invocation.Phase, invocation.Attempt, settled)
	}
	testutil.WaitFor(t, operationTimeout, "the recovered delivery acknowledgment", func() bool {
		return ackPending(t, adm, res) == 0
	})
	assertNoDLQ(t, st)
	if err := proc.stop(t); err != nil {
		t.Fatalf("worker.Run returned %v after cancellation\n%s", err, proc.logs.String())
	}
}

func activeAppImage(t *testing.T, cli *client.Client, appName string) string {
	t.Helper()
	filters := make(client.Filters).Add("label", "relay.type=app").Add("label", "relay.app="+appName)
	list, err := cli.ImageList(t.Context(), client.ImageListOptions{Filters: filters})
	if err != nil {
		t.Fatalf("list test app image: %v", err)
	}
	for _, image := range list.Items {
		if image.Labels["relay.type"] != "app" || image.Labels["relay.app"] != appName {
			continue
		}
		for _, tag := range image.RepoTags {
			if tag != "<none>:<none>" {
				return tag
			}
		}
	}
	t.Fatalf("no tagged active image found for test app %s", appName)
	return ""
}

func assertNoAttempts(t *testing.T, kv jetstream.KeyValue) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	keys, err := kv.Keys(ctx)
	if err != nil {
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

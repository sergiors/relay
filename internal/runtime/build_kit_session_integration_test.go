//go:build integration

// Package-local BuildKit session tests: both drive the unexported runImageBuild
// / connectBuildSession plumbing (the session-attaching stream path) and one
// builds a Manager with private fields, so they stay beside the implementation.
// Prepare-driven build artifact behavior is covered black-box in
// tests/integration/runtime.
package runtime

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/client"

	"relay/internal/testutil"
)

// TestIntegrationBuildKitResolvesRemoteBaseThroughSession covers the
// "failed to resolve source metadata: no active sessions" regression against a
// real daemon. Relay forces the BuildKit build path, which resolves a base
// image's metadata through the client session named by
// ImageBuildOptions.SessionID. Daemons whose BuildKit predates tolerating an
// absent session fail that resolution; this test removes the base locally so
// the metadata must come from the registry, then builds through the same
// session-attaching path production uses. On a newer daemon the session-less
// build also succeeds, so the negative case is not observable here; the
// session-carrying request itself is pinned by
// TestRunImageBuildNamesBuildKitSession.
func TestIntegrationBuildKitResolvesRemoteBaseThroughSession(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	const base = "busybox:1.36.1"
	if _, err := cli.ImageRemove(ctx, base, client.ImageRemoveOptions{Force: true}); err != nil && !cerrdefs.IsNotFound(err) {
		t.Fatalf("remove cached base %s: %v", base, err)
	}
	if imageExistsInDaemon(cli, ctx, base) {
		t.Fatalf("base %s still exists locally; the metadata-resolution assertion would be vacuous", base)
	}

	// Re-run the affected request without a session first. Older BuildKit
	// daemons reproduce the regression here; newer daemons tolerate the missing
	// session, so accept success only as a daemon-version difference. In either
	// case, remove the image again before the session-attached assertion below.
	ctxDir := t.TempDir()
	writeFile(t, ctxDir, "Dockerfile", "FROM "+base+"\nRUN true\n")
	withoutSessionRef := fmt.Sprintf("relay-buildkit-no-session-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		cleanupImage(cli, cleanupCtx, withoutSessionRef)
	})
	if err := runImageBuild(ctx, cli, "buildkit-no-session", ctxDir, withoutSessionRef, nil, nil, ""); err != nil {
		if !strings.Contains(strings.ToLower(err.Error()), "no active sessions") {
			t.Fatalf("session-less BuildKit build failed for an unexpected reason: %v", err)
		}
		t.Logf("reproduced session-less BuildKit failure: %v", err)
	} else {
		t.Log("daemon tolerated a BuildKit build without a session")
	}
	if _, err := cli.ImageRemove(ctx, base, client.ImageRemoveOptions{Force: true}); err != nil && !cerrdefs.IsNotFound(err) {
		t.Fatalf("remove base %s after session-less build: %v", base, err)
	}
	if imageExistsInDaemon(cli, ctx, base) {
		t.Fatalf("base %s is still local after the session-less build", base)
	}

	ref := fmt.Sprintf("relay-buildkit-session-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		cleanupImage(cli, cleanupCtx, ref)
	})

	// A directly constructed Manager suffices: buildWithSession only needs the
	// client and the session hook NewManager installs in production.
	m := &Manager{cli: cli, startBuildSessionFn: connectBuildSession}
	var sessionID string
	err := m.buildWithSession(ctx, "buildkit-session", func(buildCtx context.Context, id string) error {
		sessionID = id
		return runImageBuild(buildCtx, cli, "buildkit-session", ctxDir, ref, nil, nil, id)
	})
	if err != nil {
		t.Fatalf("BuildKit build with an attached session must resolve the remote base %s: %v", base, err)
	}
	if sessionID == "" {
		t.Fatal("the production build path did not attach a BuildKit session")
	}
	if !imageExistsInDaemon(cli, ctx, ref) {
		t.Fatalf("image %s should exist after the BuildKit build", ref)
	}
}

// TestIntegrationBuildKitStreamsUnknownLengthContext verifies the streamed
// ImageBuild request does not stall when BuildKit starts its response before a
// larger context has been fully uploaded. Moby uses chunked transfer for the
// io.PipeReader context; the production Docker client sends the standard
// Expect: 100-continue header to avoid the observed HTTP/1 request/response
// stall.
func TestIntegrationBuildKitStreamsUnknownLengthContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	m, err := NewManager(
		testutil.DiscardLogger(), nil, "test-host", WithLifecycleContext(ctx),
	)
	if err != nil {
		t.Fatalf("new runtime manager: %v", err)
	}
	image := fmt.Sprintf("relay-buildkit-stream:%d", time.Now().UnixNano())
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		cleanupImage(m.cli, cleanupCtx, image)
		_ = m.Close()
	}()

	ctxDir := t.TempDir()
	writeFile(t, ctxDir, "Dockerfile", "FROM scratch\nCOPY payload.bin /payload.bin\n")
	payload, err := os.Create(filepath.Join(ctxDir, "payload.bin"))
	if err != nil {
		t.Fatalf("create build-context file: %v", err)
	}
	if err := payload.Truncate(1 << 20); err != nil {
		_ = payload.Close()
		t.Fatalf("size build-context file: %v", err)
	}
	if err := payload.Close(); err != nil {
		t.Fatalf("close build-context file: %v", err)
	}

	_, err = m.runImageBuild(ctx, "buildkit-stream", image, func(buildCtx context.Context, sessionID string) error {
		return runImageBuild(buildCtx, m.cli, "buildkit-stream", ctxDir, image, nil, nil, sessionID)
	})
	if err != nil {
		t.Fatalf("streamed BuildKit context should build successfully: %v", err)
	}
	if !imageExistsInDaemon(m.cli, ctx, image) {
		t.Fatalf("image %s should exist after the BuildKit build", image)
	}
}

//go:build !integration && !e2e

package runtime

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"relay/internal/app"
	"relay/internal/testutil"
)

// TestResolveExecutionImageTransfersToSameInvocationExecute pins the F2
// contract: a successful pre-claim resolution is reused by Execute for the
// exact same Manager and Prepared generation, so the invocation performs one
// inspection (the pre-claim one) instead of repeating it. Direct callers without
// a transfer still inspect, and the transferred identity creates the container
// from the resolved content ID and warms the same generation.
func TestResolveExecutionImageTransfersToSameInvocationExecute(t *testing.T) {
	h := newAbsentImageHarness(t,
		dockerRoute{
			method: http.MethodGet,
			path:   "/images/relay-app-a:ok/json",
			body:   `{"Id":"sha256:a","Config":{"Labels":{"relay.fingerprint":"label-fp"}}}`,
		},
	)
	prepared := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}

	res, err := h.manager.ResolveExecutionImage(context.Background(), prepared)
	if err != nil {
		t.Fatalf("ResolveExecutionImage: %v", err)
	}
	if !res.Valid() {
		t.Fatal("ResolveExecutionImage returned an invalid resolution")
	}
	if err := h.manager.Execute(
		WithExecutionImageResolution(context.Background(), res),
		prepared, "h", []byte(`{}`), nil,
	); err != nil {
		t.Fatalf("Execute with transferred resolution: %v", err)
	}
	if got := h.inspects["/images/relay-app-a:ok/json"]; got != 1 {
		t.Fatalf("image inspect calls = %d, want 1 (preflight only; Execute reuses resolution)", got)
	}
	if h.createCount() != 1 {
		t.Fatalf("container starts = %d, want 1", h.createCount())
	}
	if got := h.started[0].createImage(); got != "sha256:a" {
		t.Fatalf("create image = %q, want resolved content id sha256:a", got)
	}

	// A second invocation preflights again and transfers its own result: one
	// inspection per invocation, while the warm container is reused (no new
	// successful inspection and no new create).
	res2, err := h.manager.ResolveExecutionImage(context.Background(), prepared)
	if err != nil {
		t.Fatalf("second ResolveExecutionImage: %v", err)
	}
	if err := h.manager.Execute(
		WithExecutionImageResolution(context.Background(), res2),
		prepared, "h", []byte(`{}`), nil,
	); err != nil {
		t.Fatalf("second Execute with transferred resolution: %v", err)
	}
	if got := h.inspects["/images/relay-app-a:ok/json"]; got != 2 {
		t.Fatalf("image inspect calls after two invocations = %d, want 2 (one per preflight)", got)
	}
	if h.createCount() != 1 {
		t.Fatalf("container starts after warm reuse = %d, want 1", h.createCount())
	}
	if got := h.built[0].calls(); got != 2 {
		t.Fatalf("warm container invocations = %d, want 2", got)
	}

	// Direct callers without a transfer still inspect on every Execute.
	if err := h.manager.Execute(context.Background(), prepared, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("direct Execute: %v", err)
	}
	if got := h.inspects["/images/relay-app-a:ok/json"]; got != 3 {
		t.Fatalf("image inspect calls after direct Execute = %d, want 3", got)
	}
}

// TestExecutionImageResolutionIsScopedToExactManagerAndPrepared pins that a
// transferred resolution is never cached or applied across managers or Prepared
// generations: a different Prepared handle or Manager performs its own
// inspection instead of trusting the stale transfer.
func TestExecutionImageResolutionIsScopedToExactManagerAndPrepared(t *testing.T) {
	var inspects atomic.Int32
	cli := newScriptedDockerClient(t,
		dockerRoute{
			method: http.MethodGet,
			path:   "/images/relay-app-a:ok/json",
			body:   `{"Id":"sha256:a","Config":{}}`,
			onMatch: func() {
				inspects.Add(1)
			},
		},
	)
	makeManager := func() *Manager {
		m := &Manager{
			cli:                      cli,
			log:                      testutil.DiscardLogger(),
			maxConcurrentInvocations: 4,
			containers:               newContainerCache(),
		}
		setWarm(m.containers, 1)
		m.startContainerFn = func(
			_ context.Context, _ string, _ resolvedImage,
			_ []string, _ app.ResourceLimits, _ RunMeta,
		) (reusableContainer, error) {
			return &fakeContainer{}, nil
		}
		t.Cleanup(func() { _ = m.Close() })
		return m
	}
	m1 := makeManager()
	m2 := makeManager()

	preparedA := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}
	preparedB := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}

	res, err := m1.ResolveExecutionImage(context.Background(), preparedA)
	if err != nil || !res.Valid() {
		t.Fatalf("ResolveExecutionImage = (%+v, %v), want valid", res, err)
	}
	if got := inspects.Load(); got != 1 {
		t.Fatalf("inspects after preflight = %d, want 1", got)
	}

	// Different Prepared handle (even with the same fields) must inspect.
	if err := m1.Execute(
		WithExecutionImageResolution(context.Background(), res),
		preparedB, "h", []byte(`{}`), nil,
	); err != nil {
		t.Fatalf("Execute different Prepared: %v", err)
	}
	if got := inspects.Load(); got != 2 {
		t.Fatalf("inspects after different Prepared = %d, want 2", got)
	}

	// Different Manager must inspect even for the original Prepared handle.
	if err := m2.Execute(
		WithExecutionImageResolution(context.Background(), res),
		preparedA, "h", []byte(`{}`), nil,
	); err != nil {
		t.Fatalf("Execute different Manager: %v", err)
	}
	if got := inspects.Load(); got != 3 {
		t.Fatalf("inspects after different Manager = %d, want 3", got)
	}

	// Same Manager and same Prepared: the transferred resolution is honored
	// (no additional inspect).
	if err := m1.Execute(
		WithExecutionImageResolution(context.Background(), res),
		preparedA, "h", []byte(`{}`), nil,
	); err != nil {
		t.Fatalf("Execute same Manager/Prepared: %v", err)
	}
	if got := inspects.Load(); got != 3 {
		t.Fatalf("inspects after exact transfer = %d, want 3 (reused, not re-inspected)", got)
	}
}

// TestTransferredResolutionPreservesRetagDetection pins that because the
// transfer is invocation-scoped (never cached on the Manager), a tag moved to
// new content between invocations still rotates the warm generation: the second
// pre-claim resolution returns the new immutable ID and Execute creates from it.
func TestTransferredResolutionPreservesRetagDetection(t *testing.T) {
	var currentID atomic.Value
	currentID.Store("sha256:v1")
	var inspects atomic.Int32
	cli := newScriptedDockerClient(t,
		dockerRoute{
			method: http.MethodGet,
			path:   "/images/relay-app-fn:tag/json",
			serve: func(_ *http.Request) (int, string) {
				inspects.Add(1)
				id := currentID.Load().(string)
				return http.StatusOK, `{"Id":"` + id + `","Config":{}}`
			},
		},
	)
	var started []resolvedImage
	var built []*fakeContainer
	m := &Manager{
		cli:                      cli,
		log:                      testutil.DiscardLogger(),
		maxConcurrentInvocations: 4,
		containers:               newContainerCache(),
	}
	setWarm(m.containers, 1)
	m.startContainerFn = func(
		_ context.Context, _ string, img resolvedImage,
		_ []string, _ app.ResourceLimits, _ RunMeta,
	) (reusableContainer, error) {
		started = append(started, img)
		c := &fakeContainer{}
		built = append(built, c)
		return c, nil
	}
	t.Cleanup(func() { _ = m.Close() })
	prepared := &Prepared{Name: "fn", Image: "relay-app-fn:tag", Fingerprint: "fp", Concurrency: 1}

	run := func() {
		t.Helper()
		res, err := m.ResolveExecutionImage(context.Background(), prepared)
		if err != nil || !res.Valid() {
			t.Fatalf("ResolveExecutionImage = (%+v, %v), want valid", res, err)
		}
		if err := m.Execute(
			WithExecutionImageResolution(context.Background(), res),
			prepared, "h", []byte(`{}`), nil,
		); err != nil {
			t.Fatalf("Execute: %v", err)
		}
	}

	run()
	if len(started) != 1 || started[0].createImage() != "sha256:v1" {
		t.Fatalf("first create = %+v, want content id sha256:v1", started)
	}
	run()
	if len(started) != 1 || built[0].calls() != 2 {
		t.Fatalf("unchanged content must warm-reuse: starts=%d calls=%d", len(started), built[0].calls())
	}

	currentID.Store("sha256:v2")
	run()
	if len(started) != 2 || started[1].createImage() != "sha256:v2" {
		t.Fatalf("moved-tag create = %+v, want content id sha256:v2", started)
	}
	if got := built[0].reasons(); len(got) != 1 || got[0] != reasonImageChanged {
		t.Fatalf("superseded container discards = %v, want [%s]", got, reasonImageChanged)
	}
	if got := inspects.Load(); got != 3 {
		t.Fatalf("inspects = %d, want 3 (one per invocation preflight)", got)
	}
}

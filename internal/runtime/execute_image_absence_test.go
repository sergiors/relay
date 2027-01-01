//go:build !integration && !e2e

package runtime

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"relay/internal/app"
	"relay/internal/testutil"
)

type absentImageHarness struct {
	manager  *Manager
	built    []*fakeContainer
	started  []resolvedImage
	inspects map[string]int
}

func newAbsentImageHarness(t *testing.T, routes ...dockerRoute) *absentImageHarness {
	t.Helper()
	h := &absentImageHarness{inspects: map[string]int{}}
	for i := range routes {
		rt := routes[i]
		if rt.onMatch == nil && rt.method == http.MethodGet && rt.path != "" {
			rt.onMatch = func() { h.inspects[rt.path]++ }
			routes[i] = rt
		}
	}
	h.manager = &Manager{
		cli:                      newScriptedDockerClient(t, routes...),
		log:                      testutil.DiscardLogger(),
		maxConcurrentInvocations: 4,
		containers:               newContainerCache(),
	}
	setWarm(h.manager.containers, 1)
	h.manager.startContainerFn = func(
		_ context.Context, _ string, img resolvedImage,
		_ []string, _ app.ResourceLimits, _ RunMeta,
	) (reusableContainer, error) {
		h.started = append(h.started, img)
		c := &fakeContainer{}
		h.built = append(h.built, c)
		return c, nil
	}
	t.Cleanup(func() { _ = h.manager.Close() })
	return h
}

func (h *absentImageHarness) createCount() int {
	return len(h.built)
}

func TestExecuteConfirmedMissingImageFailsBeforeWarmAcquireAndEviction(t *testing.T) {
	h := newAbsentImageHarness(t,
		dockerRoute{
			method: http.MethodGet,
			path:   "/images/relay-app-a:ok/json",
			body:   `{"Id":"sha256:a","Config":{}}`,
		},
		dockerRoute{
			method: http.MethodGet,
			path:   "/images/relay-app-b:missing/json",
			status: http.StatusNotFound,
			body:   `{"message":"No such image: relay-app-b:missing"}`,
		},
	)
	preparedA := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}
	preparedB := &Prepared{Name: "app-b", Image: "relay-app-b:missing", Fingerprint: "fp-b", Concurrency: 1}

	if err := h.manager.Execute(context.Background(), preparedA, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("seed app-a execute: %v", err)
	}
	if h.createCount() != 1 {
		t.Fatalf("seed starts = %d, want 1", h.createCount())
	}
	if got := warmCount(h.manager.containers); got != 1 {
		t.Fatalf("warmCount after seed = %d, want 1", got)
	}
	containerA := h.built[0]

	permit, err := h.manager.AcquireWarmPermitFor(
		context.Background(), WarmRequest{App: preparedB.Name, Image: preparedB.Image},
	)
	if err != nil || permit == nil {
		t.Fatalf("app-b candidate admission = (%v, %v), want a candidate permit", permit, err)
	}
	defer permit.Release()
	poolA := h.manager.containers.poolFor(preparedA.Name, 1)
	pcA := mustIdle(t, poolA, containerA)
	if got := pcReservedBy(poolA, pcA); got != permit {
		t.Fatalf("app-a container reservedBy = %p, want app-b permit %p", got, permit)
	}

	err = h.manager.Execute(
		WithWarmPermit(context.Background(), permit),
		preparedB, "h", []byte(`{}`), nil,
	)
	if !errors.Is(err, ErrImageNotFound) {
		t.Fatalf("app-b execute error = %v, want ErrImageNotFound", err)
	}
	if got := h.createCount(); got != 1 {
		t.Fatalf("container starts after confirmed absence = %d, want 1 (no app-b create)", got)
	}
	if got := containerA.reasons(); len(got) != 0 {
		t.Fatalf("healthy app-a container was discarded: %v", got)
	}
	if got := warmCount(h.manager.containers); got != 1 {
		t.Fatalf("warmCount after confirmed absence = %d, want 1", got)
	}
	if got := pcReservedBy(poolA, pcA); got != nil {
		t.Fatalf("app-a reservation after confirmed absence = %p, want released", got)
	}

	if err := h.manager.Execute(context.Background(), preparedA, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("reuse app-a execute: %v", err)
	}
	if got := h.createCount(); got != 1 {
		t.Fatalf("container starts after app-a reuse = %d, want 1", got)
	}
	if got := containerA.calls(); got != 2 {
		t.Fatalf("app-a container invocations = %d, want 2 (seed + reuse)", got)
	}
	if got := warmCount(h.manager.containers); got != 1 {
		t.Fatalf("warmCount after app-a reuse = %d, want 1", got)
	}
}

func TestExecuteConfirmedMissingImageDoesNotEvictDirectCallerWarmContainer(t *testing.T) {
	h := newAbsentImageHarness(t,
		dockerRoute{
			method: http.MethodGet,
			path:   "/images/relay-app-a:ok/json",
			body:   `{"Id":"sha256:a","Config":{}}`,
		},
		dockerRoute{
			method: http.MethodGet,
			path:   "/images/relay-app-b:missing/json",
			status: http.StatusNotFound,
			body:   `{"message":"No such image: relay-app-b:missing"}`,
		},
	)
	preparedA := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}
	preparedB := &Prepared{Name: "app-b", Image: "relay-app-b:missing", Fingerprint: "fp-b", Concurrency: 1}

	if err := h.manager.Execute(context.Background(), preparedA, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("seed app-a execute: %v", err)
	}
	containerA := h.built[0]

	err := h.manager.Execute(context.Background(), preparedB, "h", []byte(`{}`), nil)
	if !errors.Is(err, ErrImageNotFound) {
		t.Fatalf("app-b execute error = %v, want ErrImageNotFound", err)
	}
	if got := h.createCount(); got != 1 {
		t.Fatalf("container starts after confirmed absence = %d, want 1", got)
	}
	if got := containerA.reasons(); len(got) != 0 {
		t.Fatalf("healthy app-a container was evicted: %v", got)
	}
	if got := warmCount(h.manager.containers); got != 1 {
		t.Fatalf("warmCount after confirmed absence = %d, want 1", got)
	}

	if err := h.manager.Execute(context.Background(), preparedA, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("reuse app-a execute: %v", err)
	}
	if got := h.createCount(); got != 1 {
		t.Fatalf("container starts after app-a reuse = %d, want 1", got)
	}
	if got := containerA.calls(); got != 2 {
		t.Fatalf("app-a container invocations = %d, want 2 (seed + reuse)", got)
	}
}

func TestExecuteUnrelatedImageInspectErrorStillDegradesAndCreates(t *testing.T) {
	h := newAbsentImageHarness(t,
		dockerRoute{
			method: http.MethodGet,
			path:   "/images/relay-app-a:ok/json",
			status: http.StatusInternalServerError,
			body:   `{"message":"daemon unavailable"}`,
		},
	)
	prepared := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}

	if err := h.manager.Execute(context.Background(), prepared, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("execute with unrelated inspect error: %v", err)
	}
	if got := h.createCount(); got != 1 {
		t.Fatalf("container starts = %d, want 1", got)
	}
	if got := h.started[0].createImage(); got != prepared.Image {
		t.Fatalf("create image = %q, want reference fallback %q", got, prepared.Image)
	}
	if got := h.inspects["/images/relay-app-a:ok/json"]; got != 1 {
		t.Fatalf("image inspect calls = %d, want 1", got)
	}
}

func TestExecuteSuccessfulImageResolutionUsesSingleInspect(t *testing.T) {
	h := newAbsentImageHarness(t,
		dockerRoute{
			method: http.MethodGet,
			path:   "/images/relay-app-a:ok/json",
			body:   `{"Id":"sha256:a","Config":{"Labels":{"relay.fingerprint":"label-fp"}}}`,
		},
	)
	prepared := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}

	if err := h.manager.Execute(context.Background(), prepared, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if got := h.createCount(); got != 1 {
		t.Fatalf("container starts = %d, want 1", got)
	}
	img := h.started[0]
	if img.id != "sha256:a" || img.fingerprint != "label-fp" || img.createImage() != "sha256:a" {
		t.Fatalf("resolved image = %+v, want content id and relay.fingerprint label", img)
	}
	if got := h.inspects["/images/relay-app-a:ok/json"]; got != 1 {
		t.Fatalf("image inspect calls = %d, want 1 (no extra successful-path inspect)", got)
	}
}

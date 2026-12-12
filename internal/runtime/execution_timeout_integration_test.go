//go:build integration

package runtime

import (
	"context"
	"errors"
	"testing"
	"time"

	"relay/internal/app"
)

func TestIntegrationColdStartDoesNotConsumeHandlerTimeout(t *testing.T) {
	m, _ := newManager(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.quick
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir, "index.js", `
export function quick() {
  return "ready";
}
`)
	fn := app.App{
		Name:     "cold-start-timeout",
		Dir:      dir,
		Template: &app.Template{Runtime: "nodejs24.x"},
	}
	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}

	const (
		handlerTimeout = time.Second
		startDelay     = handlerTimeout + 300*time.Millisecond
	)
	originalStart := m.startContainerFn
	m.startContainerFn = func(
		ctx context.Context,
		fnName string,
		img resolvedImage,
		env []string,
		limits app.ResourceLimits,
		meta RunMeta,
	) (reusableContainer, error) {
		m.startContainerFn = originalStart
		timer := time.NewTimer(startDelay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
		return m.startContainer(ctx, fnName, img, env, limits, meta)
	}

	invokeCtx := WithExecutionTimeout(
		WithRunMeta(context.Background(), RunMeta{
			NodeID:  "test-host",
			App:     fn.Name,
			Handler: "index.quick",
			Image:   prepared.Image,
		}),
		handlerTimeout,
	)
	started := time.Now()
	_, err = m.Execute(
		invokeCtx, prepared, "index.quick",
		[]byte(`{"event_name":"INSERT"}`), nil, false)
	elapsed := time.Since(started)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("cold start consumed handler timeout: %v", err)
		}
		t.Fatalf("execute after delayed cold start: %v", err)
	}
	if elapsed <= handlerTimeout {
		t.Fatalf("total duration = %s, want it to exceed handler timeout %s",
			elapsed, handlerTimeout)
	}
}

//go:build !integration && !e2e

package runtime

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"relay/internal/app"
	"relay/internal/testutil"
)

func TestExecuteConfirmedMissingImageBeforeExecutionIsTyped(t *testing.T) {
	h := newAbsentImageHarness(t,
		dockerRoute{
			method: http.MethodGet,
			path:   "/images/relay-app-a:missing/json",
			status: http.StatusNotFound,
			body:   `{"message":"No such image: relay-app-a:missing"}`,
		},
	)
	prepared := &Prepared{Name: "app-a", Image: "relay-app-a:missing", Fingerprint: "fp-a", Concurrency: 1}

	err := h.manager.Execute(context.Background(), prepared, "h", []byte(`{}`), nil)
	if !errors.Is(err, ErrImageAbsentBeforeExecution) {
		t.Fatalf("Execute error = %v, want ErrImageAbsentBeforeExecution", err)
	}
	if !errors.Is(err, ErrImageNotFound) {
		t.Fatalf("Execute error = %v, want ErrImageNotFound preserved", err)
	}
	if h.createCount() != 0 {
		t.Fatalf("container starts = %d, want 0", h.createCount())
	}
}

func TestExecuteAmbiguousCreateFailureConfirmsAbsentImageAfterFailure(t *testing.T) {
	t.Run("ambiguous failure with confirmed absent image", func(t *testing.T) {
		var inspects int
		cli := newScriptedDockerClient(t,
			dockerRoute{
				method: http.MethodGet,
				path:   "/images/relay-app-a:ok/json",
				status: http.StatusNotFound,
				body:   `{"message":"No such image: relay-app-a:ok"}`,
				onMatch: func() {
					inspects++
				},
			},
		)
		starts := 0
		m := &Manager{
			cli:                      cli,
			log:                      testutil.DiscardLogger(),
			maxConcurrentInvocations: 4,
			containers:               newContainerCache(),
		}
		setWarm(m.containers, 1)
		m.resolveImageIdentityFn = func(_ context.Context, ref, fp string) (resolvedImage, error) {
			return resolvedImage{ref: ref, id: "sha256:a", fingerprint: fp}, nil
		}
		m.startContainerFn = func(
			_ context.Context, _ string, _ resolvedImage,
			_ []string, _ app.ResourceLimits, _ RunMeta,
		) (reusableContainer, error) {
			starts++
			return nil, &InfrastructureError{
				Phase: PhaseCreate,
				Err:   errors.New("create container: daemon unavailable"),
			}
		}
		t.Cleanup(func() { _ = m.Close() })
		prepared := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}

		err := m.Execute(context.Background(), prepared, "h", []byte(`{}`), nil)
		if !errors.Is(err, ErrImageAbsentBeforeExecution) {
			t.Fatalf("Execute error = %v, want confirmed absent-before-execution", err)
		}
		if !errors.Is(err, ErrImageNotFound) {
			t.Fatalf("Execute error = %v, want ErrImageNotFound for the recovery hint", err)
		}
		if !strings.Contains(err.Error(), "daemon unavailable") {
			t.Fatalf("Execute error %q must preserve the original failure", err)
		}
		if starts != 1 {
			t.Fatalf("starts = %d, want 1", starts)
		}
		if inspects != 1 {
			t.Fatalf("confirmation inspects = %d, want 1 (failure-only)", inspects)
		}
	})

	t.Run("ambiguous failure with image present stays a normal failure", func(t *testing.T) {
		var inspects int
		cli := newScriptedDockerClient(t,
			dockerRoute{
				method: http.MethodGet,
				path:   "/images/relay-app-a:ok/json",
				body:   `{"Id":"sha256:a","Config":{}}`,
				onMatch: func() {
					inspects++
				},
			},
		)
		m := &Manager{
			cli:                      cli,
			log:                      testutil.DiscardLogger(),
			maxConcurrentInvocations: 4,
			containers:               newContainerCache(),
		}
		setWarm(m.containers, 1)
		m.resolveImageIdentityFn = func(_ context.Context, ref, fp string) (resolvedImage, error) {
			return resolvedImage{ref: ref, id: "sha256:a", fingerprint: fp}, nil
		}
		m.startContainerFn = func(
			_ context.Context, _ string, _ resolvedImage,
			_ []string, _ app.ResourceLimits, _ RunMeta,
		) (reusableContainer, error) {
			return nil, &InfrastructureError{
				Phase: PhaseCreate,
				Err:   errors.New("create container: daemon unavailable"),
			}
		}
		t.Cleanup(func() { _ = m.Close() })
		prepared := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}

		err := m.Execute(context.Background(), prepared, "h", []byte(`{}`), nil)
		if err == nil {
			t.Fatal("expected ambiguous create failure")
		}
		if errors.Is(err, ErrImageAbsentBeforeExecution) || errors.Is(err, ErrImageNotFound) {
			t.Fatalf("Execute error = %v, must not be classified as image absence", err)
		}
		if inspects != 1 {
			t.Fatalf("confirmation inspects = %d, want 1", inspects)
		}
	})

	t.Run("success does not inspect for confirmation", func(t *testing.T) {
		var inspects int
		cli := newScriptedDockerClient(t,
			dockerRoute{
				method: http.MethodGet,
				path:   "/images/relay-app-a:ok/json",
				body:   `{"Id":"sha256:a","Config":{}}`,
				onMatch: func() {
					inspects++
				},
			},
		)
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
		prepared := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}

		if err := m.Execute(context.Background(), prepared, "h", []byte(`{}`), nil); err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if inspects != 1 {
			t.Fatalf("successful Execute inspects = %d, want 1 (resolution only, no confirmation)", inspects)
		}
	})
}

func TestExecuteHandlerFailureIsNotReclassifiedAsMissingImage(t *testing.T) {
	var inspects int
	cli := newScriptedDockerClient(t,
		dockerRoute{
			method: http.MethodGet,
			path:   "/images/relay-app-a:ok/json",
			body:   `{"Id":"sha256:a","Config":{}}`,
			onMatch: func() {
				inspects++
			},
		},
	)
	handlerErr := errors.New("handler failed")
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
		return &fakeContainer{err: handlerErr}, nil
	}
	t.Cleanup(func() { _ = m.Close() })
	prepared := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}

	err := m.Execute(context.Background(), prepared, "h", []byte(`{}`), nil)
	if !errors.Is(err, handlerErr) {
		t.Fatalf("Execute error = %v, want the handler failure preserved", err)
	}
	if errors.Is(err, ErrImageAbsentBeforeExecution) {
		t.Fatalf("handler failure must not be reclassified as image absence: %v", err)
	}
	if inspects != 1 {
		t.Fatalf("inspects = %d, want 1 (resolution only; no failure-only confirmation after handler code started)", inspects)
	}
}

func TestExecutePhaseStartFailureNeverReclassifiedByLaterImageAbsence(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{
			name: "ambiguous start error",
			err: &InfrastructureError{
				Phase: PhaseStart,
				Err:   errors.New("start: daemon unavailable"),
			},
		},
		{
			name: "start error mentioning image not found",
			err: &InfrastructureError{
				Phase: PhaseStart,
				Err:   fmt.Errorf("start: %w", ErrImageNotFound),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var inspects int
			cli := newScriptedDockerClient(t,
				dockerRoute{
					method: http.MethodGet,
					path:   "/images/relay-app-a:ok/json",
					status: http.StatusNotFound,
					body:   `{"message":"No such image: relay-app-a:ok"}`,
					onMatch: func() {
						inspects++
					},
				},
			)
			m := &Manager{
				cli:                      cli,
				log:                      testutil.DiscardLogger(),
				maxConcurrentInvocations: 4,
				containers:               newContainerCache(),
			}
			setWarm(m.containers, 1)
			m.resolveImageIdentityFn = func(_ context.Context, ref, fp string) (resolvedImage, error) {
				return resolvedImage{ref: ref, id: "sha256:a", fingerprint: fp}, nil
			}
			startErr := tc.err
			m.startContainerFn = func(
				_ context.Context, _ string, _ resolvedImage,
				_ []string, _ app.ResourceLimits, _ RunMeta,
			) (reusableContainer, error) {
				return nil, startErr
			}
			t.Cleanup(func() { _ = m.Close() })
			prepared := &Prepared{Name: "app-a", Image: "relay-app-a:ok", Fingerprint: "fp-a", Concurrency: 1}

			err := m.Execute(context.Background(), prepared, "h", []byte(`{}`), nil)
			if err == nil {
				t.Fatal("expected the start failure")
			}
			if errors.Is(err, ErrImageAbsentBeforeExecution) {
				t.Fatalf("PhaseStart failure = %v, must not be confirmed pre-execution absence", err)
			}
			if inspects != 0 {
				t.Fatalf("confirmation inspects = %d, want 0 (start-phase failure is never confirmed by a later inspect)", inspects)
			}
		})
	}
}

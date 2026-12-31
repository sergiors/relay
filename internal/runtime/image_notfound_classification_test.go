//go:build !integration && !e2e

package runtime

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	cerrdefs "github.com/containerd/errdefs"
)

// TestImageInspectNotFoundCarriesTypedSentinel pins the classification the
// runner's recovery hint depends on: the wrapper applied to an ImageInspect
// not-found for the exact app image carries ErrImageNotFound while preserving
// the original inspect message and unwrap chain, and the sentinel survives the
// production wrap layers (fmt context plus the preparation-phase error).
func TestImageInspectNotFoundCarriesTypedSentinel(t *testing.T) {
	// Given a Docker ImageInspect not-found as the daemon reports it.
	inspectErr := errors.New(`No such image: relay-app-orders:abc`)

	// When the classifier wraps it (the exact production wrap).
	classified := &imageInspectNotFoundError{err: inspectErr}

	// Then the typed sentinel is recognized through the wrapper...
	if !errors.Is(classified, ErrImageNotFound) {
		t.Fatal("classified inspect error must satisfy errors.Is(_, ErrImageNotFound)")
	}
	// ...the original message and unwrap chain are preserved...
	if classified.Error() != inspectErr.Error() {
		t.Fatalf("message = %q, want the original %q", classified.Error(), inspectErr.Error())
	}
	if errors.Unwrap(classified) != inspectErr {
		t.Fatal("classified inspect error must unwrap to the original error")
	}
	// ...and the sentinel survives the production wrap layers.
	wrapped := infrastructureError(PhaseCreate,
		fmt.Errorf("inspect image %q: %w", "relay-app-orders:abc", classified))
	if !errors.Is(wrapped, ErrImageNotFound) {
		t.Fatal("ErrImageNotFound must survive the fmt and InfrastructureError wraps")
	}
	if !strings.Contains(wrapped.Error(), "No such image") {
		t.Fatalf("wrapped message %q must preserve the original inspect text", wrapped.Error())
	}
}

// TestUnrelatedDockerNotFoundIsNotImageLoss pins the narrowness of the
// classification: a generic cerrdefs not-found from the same phase (a missing
// control network, a vanished container) is a real Docker not-found yet must
// NOT satisfy ErrImageNotFound, so it can never trigger image-loss recovery.
func TestUnrelatedDockerNotFoundIsNotImageLoss(t *testing.T) {
	// Given an unrelated create-phase Docker not-found.
	networkErr := infrastructureError(PhaseCreate,
		fmt.Errorf("create container: %w: network not found", cerrdefs.ErrNotFound))

	// Then it is a generic not-found...
	if !cerrdefs.IsNotFound(networkErr) {
		t.Fatal("sanity: the wrapped error is a generic Docker not-found")
	}
	// ...but never the typed image-missing classification.
	if errors.Is(networkErr, ErrImageNotFound) {
		t.Fatal("an unrelated Docker not-found must not satisfy ErrImageNotFound")
	}
}

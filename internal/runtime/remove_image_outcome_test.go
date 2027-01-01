//go:build !integration && !e2e

package runtime

import (
	"context"
	"net/http"
	"testing"
)

// TestRemoveImageOutcomeExposesRemovedBool pins the optional concrete Manager
// outcome method: it exposes retireOwned's removed bool (true when Docker
// accepted a removal request for a present image, false for an already-absent
// no-op) while RemoveImage keeps its error-only signature and error
// classifications.
func TestRemoveImageOutcomeExposesRemovedBool(t *testing.T) {
	t.Run("present image removed", func(t *testing.T) {
		dels := 0
		m := newRetireManager(t,
			dockerRoute{method: http.MethodGet, path: "/containers/json", body: `[]`},
			dockerRoute{method: http.MethodDelete, path: "/images/", body: `[]`, onMatch: func() { dels++ }},
		)
		removed, err := m.RemoveImageOutcome(context.Background(), "relay-app-a:v1")
		if err != nil || !removed {
			t.Fatalf("RemoveImageOutcome(present) = (%v, %v), want (true, nil)", removed, err)
		}
		if dels != 1 {
			t.Fatalf("DELETE calls = %d, want 1", dels)
		}
	})

	t.Run("already absent image success is false", func(t *testing.T) {
		m := newRetireManager(t,
			dockerRoute{method: http.MethodGet, path: "/containers/json", body: `[]`},
			dockerRoute{
				method: http.MethodDelete, path: "/images/",
				status: http.StatusNotFound,
				body:   `{"message":"No such image: relay-app-a:v1"}`,
			},
		)
		removed, err := m.RemoveImageOutcome(context.Background(), "relay-app-a:v1")
		if err != nil || removed {
			t.Fatalf("RemoveImageOutcome(absent) = (%v, %v), want (false, nil)", removed, err)
		}
		// The preserved RemoveImage signature keeps the same success contract.
		if err := m.RemoveImage(context.Background(), "relay-app-a:v1"); err != nil {
			t.Fatalf("RemoveImage(absent) = %v, want nil", err)
		}
	})

	t.Run("empty image no-op", func(t *testing.T) {
		m := &Manager{}
		removed, err := m.RemoveImageOutcome(context.Background(), "")
		if err != nil || removed {
			t.Fatalf("RemoveImageOutcome(empty) = (%v, %v), want (false, nil)", removed, err)
		}
	})

	t.Run("failure preserved", func(t *testing.T) {
		m := newRetireManager(t,
			dockerRoute{method: http.MethodGet, path: "/containers/json", body: `[]`},
			dockerRoute{
				method: http.MethodDelete, path: "/images/",
				status: http.StatusInternalServerError,
				body:   `{"message":"boom"}`,
			},
		)
		removed, err := m.RemoveImageOutcome(context.Background(), "relay-app-a:v1")
		if err == nil || removed {
			t.Fatalf("RemoveImageOutcome(failure) = (%v, %v), want (false, non-nil error)", removed, err)
		}
	})
}

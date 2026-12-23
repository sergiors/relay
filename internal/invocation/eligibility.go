package invocation

import (
	"context"
	"slices"
	"strings"
	"sync"
)

// MatchingEligibility is the runner's authoritative view of which invocation
// identities currently match one event delivery. It is produced from a single
// registry snapshot (including active, unavailable, and pending-desired rules)
// and consumed by each broker adapter at its final settlement boundary.
//
// Complete false means the runner could not prove the full matching set (no
// matching evaluation occurred, or an app's rules were unavailable), so absence
// from Matched never proves removal. An incomplete snapshot must not retire
// durable invocation markers.
//
// DeploymentGeneration is the deployment generation of the registry view that
// produced this snapshot (0 for local/standalone mode). It is carried to any
// new invocation claim so the durable marker records the generation that
// admitted it. DeploymentAttested reports that the matching view fully reflects
// the current authorized deployment generation; a registry view being converged
// clears it, and settlement must not retire markers from an unattested view.
// A snapshot may retire only markers admitted by the same or an older
// generation: an older node can never retire a marker admitted by a newer
// generation, and an unknown (0) marker generation is not trusted in a
// deployed generation.
type MatchingEligibility struct {
	Complete             bool
	Matched              []string
	DeploymentEnabled    bool
	DeploymentGeneration int64
	DeploymentAttested   bool
}

// RetirementAuthorized reports whether the snapshot is complete and attested
// strongly enough to retire matching-absent markers. A standalone/local
// snapshot (no deployment participation and generation 0) needs no generation
// attestation; any deployed or generation-bearing snapshot must be attested.
func (m MatchingEligibility) RetirementAuthorized() bool {
	if !m.Complete {
		return false
	}
	if m.DeploymentEnabled || m.DeploymentGeneration > 0 {
		return m.DeploymentAttested && m.DeploymentGeneration > 0
	}
	return true
}

// AllowsMarkerGeneration reports whether a marker admitted under markerGen may
// be retired from this snapshot's generation. Local (generation 0) snapshots
// only retire legacy generation-0 markers; a deployed snapshot retires markers
// from the same or an older generation and fails closed on unknown markers.
func (m MatchingEligibility) AllowsMarkerGeneration(markerGen int64) bool {
	if m.DeploymentGeneration <= 0 {
		if m.DeploymentEnabled {
			return false
		}
		return markerGen == 0
	}
	if markerGen <= 0 {
		return false
	}
	return markerGen <= m.DeploymentGeneration
}

// Normalized returns a sorted, deduplicated copy. If a matched identity is not
// canonical, Complete is cleared so the snapshot can never retire marker state
// based on malformed input.
func (m MatchingEligibility) Normalized() MatchingEligibility {
	out := MatchingEligibility{
		Complete:             m.Complete,
		Matched:              append([]string(nil), m.Matched...),
		DeploymentEnabled:    m.DeploymentEnabled,
		DeploymentGeneration: m.DeploymentGeneration,
		DeploymentAttested:   m.DeploymentAttested,
	}
	if out.DeploymentGeneration < 0 {
		out.DeploymentGeneration = 0
		out.Complete = false
	}
	for _, id := range out.Matched {
		if !validInvocationIdentity(id) {
			out.Complete = false
		}
	}
	slices.Sort(out.Matched)
	out.Matched = slices.Compact(out.Matched)
	return out
}

// Contains reports whether invocation is in the snapshot's matched set.
func (m MatchingEligibility) Contains(invocation string) bool {
	return slices.Contains(m.Matched, invocation)
}

// validInvocationIdentity mirrors the durable field-identity grammar: a
// non-empty "<app>/<handler>" with neither component empty and no reserved
// leading "__" namespace.
func validInvocationIdentity(id string) bool {
	if id == "" || strings.HasPrefix(id, "__") {
		return false
	}
	app, handler, ok := strings.Cut(id, "/")
	return ok && app != "" && handler != ""
}

type matchingScope struct {
	mu          sync.Mutex
	eligibility MatchingEligibility
	recorded    bool
}

type matchingScopeKey struct{}

// WithMatchingScope returns a child context carrying a mutable slot the runner
// records the delivery's matching snapshot into. The processor installs one per
// event delivery so the recorded snapshot reaches every later settlement call.
func WithMatchingScope(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, matchingScopeKey{}, &matchingScope{})
}

// WithMatchingEligibility returns a child context whose scope already holds
// snapshot. It is the preset form for callers and tests that supply the
// matching view directly rather than through a runner.
func WithMatchingEligibility(ctx context.Context, snapshot MatchingEligibility) context.Context {
	ctx = WithMatchingScope(ctx)
	RecordMatchingEligibility(ctx, snapshot)
	return ctx
}

// RecordMatchingEligibility records the current matching snapshot for the
// delivery scope carried by ctx. It is a no-op when no scope is present (direct
// runner callers and tests), never panicking or failing a delivery.
func RecordMatchingEligibility(ctx context.Context, snapshot MatchingEligibility) {
	scope, _ := ctx.Value(matchingScopeKey{}).(*matchingScope)
	if scope == nil {
		return
	}
	normalized := snapshot.Normalized()
	scope.mu.Lock()
	scope.eligibility = normalized
	scope.recorded = true
	scope.mu.Unlock()
}

// MatchingEligibilityFrom returns the snapshot recorded for this delivery. The
// second result is false when no snapshot was recorded (including an early
// return before matching), so callers treat it as incomplete and retire nothing.
func MatchingEligibilityFrom(ctx context.Context) (MatchingEligibility, bool) {
	if ctx == nil {
		return MatchingEligibility{}, false
	}
	scope, _ := ctx.Value(matchingScopeKey{}).(*matchingScope)
	if scope == nil {
		return MatchingEligibility{}, false
	}
	scope.mu.Lock()
	defer scope.mu.Unlock()
	if !scope.recorded {
		return MatchingEligibility{}, false
	}
	out := scope.eligibility
	out.Matched = append([]string(nil), scope.eligibility.Matched...)
	return out, true
}

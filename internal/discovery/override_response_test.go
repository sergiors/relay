//go:build !integration && !e2e

package discovery

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"relay/internal/state"
	"relay/internal/testutil"
)

// Given registry rows exactly as the worker publishes them under an active
// routing override (registrable domains replaced, leading labels preserved),
// when the discovery handler is polled, then the served configuration carries
// each effective host verbatim in its Host rules: nested labels survive into
// the response, separate services keep distinct hosts, replicas of one service
// group behind one load balancer, declared paths keep PathPrefix/StripPrefix,
// and a transformed-host route genuinely claimed by two identities is omitted
// while the uncontested routes are still served.
func TestTraefikEndpointServesTransformedEffectiveHosts(t *testing.T) {
	rows := []state.ServiceRegistryEndpoint{
		registryEndpoint("alpha", "api",
			"api.issuer.portal.test", "/v2", "192.0.2.10", 8080),
		registryEndpoint("alpha", "api",
			"api.issuer.portal.test", "/v2", "192.0.2.11", 8081),
		registryEndpoint("beta", "api", "web.portal.test", "", "192.0.2.12", 8082),
		registryEndpoint("alpha", "web", "shared.portal.test", "", "192.0.2.13", 8083),
		registryEndpoint("beta", "web", "shared.portal.test", "", "192.0.2.14", 8084),
	}
	s := newTestServer(t, readerFunc(func(
		context.Context, state.ServiceRegistryFilter,
	) ([]state.ServiceRegistryEndpoint, error) {
		return rows, nil
	}), testutil.DiscardLogger())

	rec := pollTraefik(t, s)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET = %d, want 200", rec.Code)
	}
	var cfg traefikConfig
	if err := json.Unmarshal(rec.Body.Bytes(), &cfg); err != nil {
		t.Fatalf("response is not a Traefik configuration: %v", err)
	}

	if len(cfg.HTTP.Routers) != 2 {
		t.Fatalf("routers = %v, want 2 (the contested transformed host emits "+
			"no route)", cfg.HTTP.Routers)
	}

	// The nested effective host and the declared path survive into the served
	// rule, and both replicas group behind one load balancer.
	grouped := routerForRule(t, cfg,
		"Host(`api.issuer.portal.test`) && PathPrefix(`/v2`)")
	if len(grouped.Middlewares) != 1 {
		t.Fatalf("middlewares = %v, want the StripPrefix middleware for /v2",
			grouped.Middlewares)
	}
	mw, ok := cfg.HTTP.Middlewares[grouped.Middlewares[0]]
	if !ok || mw.StripPrefix == nil {
		t.Fatalf("middleware %q missing or not a StripPrefix: %+v",
			grouped.Middlewares[0], cfg.HTTP.Middlewares)
	}
	if !slices.Equal(mw.StripPrefix.Prefixes, []string{"/v2"}) {
		t.Fatalf("strip prefixes = %v, want the declared path [/v2] unchanged",
			mw.StripPrefix.Prefixes)
	}
	groupedService, ok := cfg.HTTP.Services[grouped.Service]
	if !ok {
		t.Fatalf("router service %q missing from services", grouped.Service)
	}
	wantURLs := []string{"http://192.0.2.10:8080", "http://192.0.2.11:8081"}
	if got := serverURLs(groupedService); !slices.Equal(got, wantURLs) {
		t.Fatalf("servers = %v, want %v (same-service replicas grouped)",
			got, wantURLs)
	}

	// The other service keeps its own distinct transformed host, host-only.
	distinct := routerForRule(t, cfg, "Host(`web.portal.test`)")
	if len(distinct.Middlewares) != 0 {
		t.Fatalf("middlewares = %v, want none for a host-only route",
			distinct.Middlewares)
	}
	distinctService, ok := cfg.HTTP.Services[distinct.Service]
	if !ok {
		t.Fatalf("router service %q missing from services", distinct.Service)
	}
	if got := serverURLs(distinctService); !slices.Equal(got,
		[]string{"http://192.0.2.12:8082"}) {
		t.Fatalf("servers = %v, want [http://192.0.2.12:8082]", got)
	}

	// A genuine conflict at a transformed host stays omitted: no router rule
	// may mention the contested hostname at all.
	for _, router := range cfg.HTTP.Routers {
		if strings.Contains(router.Rule, "shared.portal.test") {
			t.Fatalf("contested transformed route was emitted: %q", router.Rule)
		}
	}
}

//go:build integration

package discovery_test

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"relay/internal/discovery"
	"relay/internal/state"
	"relay/internal/testutil"
)

// traefikPath is the provider route discovery.NewServer documents as its only
// registered path.
const traefikPath = "/discovery/traefik"

// advertiseAddr is the node lease's advertised address every served backend
// URL is built from.
const advertiseAddr = "192.0.2.55"

// servedConfig and its companions mirror the response shape this test asserts.
// The production response structs stay private to discovery, so the black-box
// test decodes its own minimal view of the documented JSON.
type servedConfig struct {
	HTTP servedHTTP `json:"http"`
}

type servedHTTP struct {
	Routers     map[string]servedRouter     `json:"routers"`
	Services    map[string]servedService    `json:"services"`
	Middlewares map[string]servedMiddleware `json:"middlewares"`
}

type servedRouter struct {
	Rule        string   `json:"rule"`
	Service     string   `json:"service"`
	Middlewares []string `json:"middlewares"`
}

type servedService struct {
	LoadBalancer struct {
		Servers []struct {
			URL string `json:"url"`
		} `json:"servers"`
	} `json:"loadBalancer"`
}

type servedMiddleware struct {
	StripPrefix *struct {
		Prefixes []string `json:"prefixes"`
	} `json:"stripPrefix"`
}

// publishEndpoint builds a registry-valid effective-host endpoint row, exactly
// the shape the worker's endpoint publisher emits under an active routing
// override: Host already carries the rewritten hostname.
func publishEndpoint(
	appName, service, container string, replica int,
	host, path string, hostPort int,
) state.ServiceRegistryEndpoint {
	return state.ServiceRegistryEndpoint{
		App: appName, Service: service, Replica: replica,
		Host: host, Path: path, HostPort: hostPort,
		ContainerID: container, HostIP: "10.0.0.1",
		InternalPort: 8080, Generation: "gen-" + container,
	}
}

// openDiscoveryFixture claims this test's node lease against an isolated
// schema database (testutil fails — never skips — when PostgreSQL at
// TEST_DATABASE_URL is unreachable).
func openDiscoveryFixture(t *testing.T) (*state.State, state.NodeLease) {
	t.Helper()
	testutil.RequireStateDatabase(t)
	st := testutil.NewState(t, state.Options{
		NodeID:   testutil.UniqueName(t, "node"),
		Instance: testutil.UniqueName(t, "inst"),
		Logger:   testutil.DiscardLogger(),
	})
	lease, err := st.ClaimNodeLease(context.Background(),
		state.NodeLeaseMetadata{
			BindAddr:      "127.0.0.1",
			AdvertiseAddr: advertiseAddr,
		}, time.Minute)
	if err != nil {
		t.Fatalf("claim node lease: %v", err)
	}
	return st, lease
}

// serveDiscovery starts the public discovery server on a reserved loopback
// port and returns the base URL of its HTTP endpoint. NewServer exposes no
// bound address, so the test reserves the port before binding and retries if
// the port is taken in between.
func serveDiscovery(t *testing.T, st *state.State) string {
	t.Helper()
	for attempt := 1; ; attempt++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve loopback port: %v", err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()

		s := discovery.NewServer(addr, st, testutil.DiscardLogger())
		if err := s.Start(); err != nil {
			if attempt == 3 {
				t.Fatalf("start discovery server on %s: %v", addr, err)
			}
			continue
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := s.Stop(ctx); err != nil {
				t.Errorf("stop discovery server: %v", err)
			}
		})
		return "http://" + addr
	}
}

// pollTraefik issues one GET through the discovery server's HTTP endpoint and
// returns the status code with the full body.
func pollTraefik(t *testing.T, baseURL string) (int, string) {
	t.Helper()
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(baseURL + traefikPath)
	if err != nil {
		t.Fatalf("GET %s: %v", traefikPath, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read discovery response: %v", err)
	}
	return resp.StatusCode, string(body)
}

// routerForRule returns the unique router carrying the exact rule.
func routerForRule(t *testing.T, cfg servedConfig, rule string) servedRouter {
	t.Helper()
	var found servedRouter
	matches := 0
	for _, router := range cfg.HTTP.Routers {
		if router.Rule == rule {
			found = router
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("routers with rule %q = %d, want exactly 1 (have %v)",
			rule, matches, cfg.HTTP.Routers)
	}
	return found
}

func serverURLs(svc servedService) []string {
	urls := make([]string, len(svc.LoadBalancer.Servers))
	for i, server := range svc.LoadBalancer.Servers {
		urls[i] = server.URL
	}
	return urls
}

// Given effective-host endpoint rows exactly as the worker publishes them
// under an active routing override, when the real discovery server is polled
// through its HTTP endpoint against a real state database, then the served
// configuration carries the rewritten hostnames verbatim: a nested effective
// host renders the expected Traefik Host rule with the declared path intact,
// both replicas of one service group behind a single load balancer, an
// independent effective route survives untouched, and a genuine conflict —
// two identities collapsed onto one transformed host+path — is omitted while
// the uncontested routes are still served.
func TestDiscoveryServesEffectiveHostRoutes(t *testing.T) {
	ctx := context.Background()
	st, lease := openDiscoveryFixture(t)

	rows := []state.ServiceRegistryEndpoint{
		// One service's replica set under a nested effective host with its
		// declared path: both replicas must group behind one router.
		publishEndpoint("alpha", "api", "ctr-api-1", 0,
			"api.issuer.portal.test", "/v2", 41000),
		publishEndpoint("alpha", "api", "ctr-api-2", 1,
			"api.issuer.portal.test", "/v2", 41001),
		// An independent effective route that must survive untouched.
		publishEndpoint("beta", "api", "ctr-beta-1", 0,
			"api.portal.test", "", 41002),
		// A genuine conflict: two identities claiming one transformed
		// host+path (web.example.com and web.test both rewrite to
		// web.portal.test). Every route at that key must be omitted.
		publishEndpoint("alpha", "web", "ctr-web-a", 0,
			"web.portal.test", "", 41003),
		publishEndpoint("beta", "web", "ctr-web-b", 0,
			"web.portal.test", "", 41004),
	}
	if err := st.PublishServiceRegistryEndpoints(ctx, lease, rows); err != nil {
		t.Fatalf("publish endpoints: %v", err)
	}

	baseURL := serveDiscovery(t, st)
	code, body := pollTraefik(t, baseURL)
	if code != http.StatusOK {
		t.Fatalf("GET = %d, want 200", code)
	}
	var cfg servedConfig
	if err := json.Unmarshal([]byte(body), &cfg); err != nil {
		t.Fatalf("response is not a Traefik configuration: %v", err)
	}

	if len(cfg.HTTP.Routers) != 2 {
		t.Fatalf("routers = %v, want 2 (the conflicted transformed host emits "+
			"no route; the two independent routes are served)", cfg.HTTP.Routers)
	}

	// The nested effective host and the declared path survive into the served
	// Host rule, with StripPrefix carrying the unchanged declared path.
	nested := routerForRule(t, cfg,
		"Host(`api.issuer.portal.test`) && PathPrefix(`/v2`)")
	if len(nested.Middlewares) != 1 {
		t.Fatalf("middlewares = %v, want the StripPrefix middleware for /v2",
			nested.Middlewares)
	}
	mw, ok := cfg.HTTP.Middlewares[nested.Middlewares[0]]
	if !ok || mw.StripPrefix == nil {
		t.Fatalf("middleware %q missing or not a StripPrefix: %+v",
			nested.Middlewares[0], cfg.HTTP.Middlewares)
	}
	if !slices.Equal(mw.StripPrefix.Prefixes, []string{"/v2"}) {
		t.Fatalf("strip prefixes = %v, want the declared path [/v2] unchanged",
			mw.StripPrefix.Prefixes)
	}
	nestedService, ok := cfg.HTTP.Services[nested.Service]
	if !ok {
		t.Fatalf("router service %q missing from services", nested.Service)
	}
	wantURLs := []string{
		"http://192.0.2.55:41000",
		"http://192.0.2.55:41001",
	}
	if got := serverURLs(nestedService); !slices.Equal(got, wantURLs) {
		t.Fatalf("servers = %v, want %v (same-service replicas grouped behind "+
			"the lease-advertised address)", got, wantURLs)
	}

	// The independent effective route survives, host-only with no middleware.
	independent := routerForRule(t, cfg, "Host(`api.portal.test`)")
	if len(independent.Middlewares) != 0 {
		t.Fatalf("middlewares = %v, want none for a host-only route",
			independent.Middlewares)
	}
	independentService, ok := cfg.HTTP.Services[independent.Service]
	if !ok {
		t.Fatalf("router service %q missing from services", independent.Service)
	}
	if got := serverURLs(independentService); !slices.Equal(got,
		[]string{"http://192.0.2.55:41002"}) {
		t.Fatalf("servers = %v, want [http://192.0.2.55:41002]", got)
	}

	// The genuine conflict at a transformed host stays omitted: no router
	// rule may mention the contested hostname at all.
	for _, router := range cfg.HTTP.Routers {
		if strings.Contains(router.Rule, "web.portal.test") {
			t.Fatalf("contested transformed route was emitted: %q", router.Rule)
		}
	}
}

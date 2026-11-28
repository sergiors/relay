//go:build e2e

package discovery_test

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"slices"
	"testing"
	"time"

	"relay/internal/discovery"
	"relay/internal/state"
	"relay/internal/testutil"
)

// traefikPath is the provider route discovery.NewServer documents as its only
// registered path.
const traefikPath = "/discovery/traefik"

// servedConfig and its companions mirror the response shape this test asserts.
// The production response structs stay private to discovery, so the black-box
// test decodes its own minimal view of the documented JSON.
type servedConfig struct {
	HTTP servedHTTP `json:"http"`
}

type servedHTTP struct {
	Routers  map[string]servedRouter  `json:"routers"`
	Services map[string]servedService `json:"services"`
}

type servedRouter struct {
	Rule    string `json:"rule"`
	Service string `json:"service"`
}

type servedService struct {
	LoadBalancer struct {
		Servers []servedServer `json:"servers"`
	} `json:"loadBalancer"`
}

type servedServer struct {
	URL string `json:"url"`
}

// publishFixture returns a registry-valid endpoint for publication; the
// advertised address a reader sees comes from the node lease metadata, not
// from the published row itself.
func publishFixture(
	app, service, container, host, path string, hostPort int,
) state.ServiceRegistryEndpoint {
	return state.ServiceRegistryEndpoint{
		App: app, Service: service, Host: host, Path: path,
		HostPort:    hostPort,
		ContainerID: container, HostIP: "10.0.0.1",
		InternalPort: 8080, Generation: "gen-" + container,
	}
}

// openDiscoveryFixture claims this test's node lease against an isolated
// schema database (testutil fails — never skips — when PostgreSQL at
// TEST_DATABASE_URL is unreachable).
func openDiscoveryFixture(
	t *testing.T, ttl time.Duration,
) (*state.State, state.NodeLease) {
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
			AdvertiseAddr: "192.0.2.55",
		}, ttl)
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

// onlyRouter returns the sole router and its identifier.
func onlyRouter(t *testing.T, cfg servedConfig) (string, servedRouter) {
	t.Helper()
	if len(cfg.HTTP.Routers) != 1 {
		t.Fatalf("routers = %v, want exactly one", cfg.HTTP.Routers)
	}
	for id, router := range cfg.HTTP.Routers {
		return id, router
	}
	t.Fatal("unreachable: no routers but one was iterated")
	return "", servedRouter{}
}

func serverURLs(svc servedService) []string {
	urls := make([]string, len(svc.LoadBalancer.Servers))
	for i, server := range svc.LoadBalancer.Servers {
		urls[i] = server.URL
	}
	return urls
}

// Given a real state database holding one published, eligible endpoint, when
// the discovery handler polls, then the served configuration routes the
// published host/path to the node's advertised address end-to-end (registry →
// projection → Traefik transform); after the graceful lease release the same
// poll serves an empty configuration.
func TestDiscoveryServesPublishedRegistryRoutes(t *testing.T) {
	ctx := context.Background()
	st, lease := openDiscoveryFixture(t, time.Minute)

	if err := st.PublishServiceRegistryEndpoints(ctx, lease,
		[]state.ServiceRegistryEndpoint{
			publishFixture("alpha", "web", "ctr-1", "api.example.com", "/v2", 41000),
		}); err != nil {
		t.Fatalf("publish endpoints: %v", err)
	}

	baseURL := serveDiscovery(t, st)
	code, body := pollTraefik(t, baseURL)
	if code != http.StatusOK {
		t.Fatalf("GET after publish = %d, want 200", code)
	}
	var cfg servedConfig
	if err := json.Unmarshal([]byte(body), &cfg); err != nil {
		t.Fatalf("response is not a Traefik configuration: %v", err)
	}
	_, router := onlyRouter(t, cfg)
	if router.Rule != "Host(`api.example.com`) && PathPrefix(`/v2`)" {
		t.Fatalf("rule = %q, want the published host/path", router.Rule)
	}
	service, ok := cfg.HTTP.Services[router.Service]
	if !ok {
		t.Fatalf("router service %q missing from services", router.Service)
	}
	want := []string{"http://192.0.2.55:41000"}
	if got := serverURLs(service); !slices.Equal(got, want) {
		t.Fatalf("servers = %v, want %v (lease-advertised address + published port)",
			got, want)
	}

	// Graceful withdrawal: releasing the lease removes this incarnation's
	// endpoints, so the next poll serves an empty configuration.
	if err := st.ReleaseNodeLease(ctx, lease); err != nil {
		t.Fatalf("release node lease: %v", err)
	}
	code, body = pollTraefik(t, baseURL)
	if code != http.StatusOK {
		t.Fatalf("GET after release = %d, want 200", code)
	}
	if body != `{"http":{}}` {
		t.Fatalf("body after release = %s, want an empty configuration", body)
	}
}

// Given a published endpoint whose node lease and rows expire on the database
// clock, when the discovery handler polls past that expiry, then the served
// configuration is empty. Only the discovery-visible effect is asserted here;
// the fencing and expiry mechanics are covered by internal/state's integration
// suite.
func TestDiscoveryEmptyAfterRegistryLeaseExpiry(t *testing.T) {
	const ttl = 2 * time.Second
	st, lease := openDiscoveryFixture(t, ttl)

	if err := st.PublishServiceRegistryEndpoints(context.Background(), lease,
		[]state.ServiceRegistryEndpoint{
			publishFixture("alpha", "web", "ctr-1", "api.example.com", "", 41000),
		}); err != nil {
		t.Fatalf("publish endpoints: %v", err)
	}

	baseURL := serveDiscovery(t, st)
	code, body := pollTraefik(t, baseURL)
	if code != http.StatusOK {
		t.Fatalf("GET before expiry = %d, want 200", code)
	}
	if body == `{"http":{}}` {
		t.Fatal("published endpoint was never visible before its lease expired")
	}

	deadline := time.Now().Add(15 * time.Second)
	for {
		code, body := pollTraefik(t, baseURL)
		if code != http.StatusOK {
			t.Fatalf("GET after publish = %d, want 200", code)
		}
		if body == `{"http":{}}` {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("route still served past a %v lease (waited %v): %s",
				ttl, time.Since(deadline), body)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

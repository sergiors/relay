package discovery

import (
	"net/http"
	"net/http/httptest"
	"relay/internal/state"
	"testing"
)

// registryEndpoint builds a state registry row carrying both the routing facts
// and the persistence-only details that must never reach a response body.
func registryEndpoint(
	app, service, host, path, addr string, hostPort int,
) state.ServiceRegistryEndpoint {
	return state.ServiceRegistryEndpoint{
		App: app, Service: service, Host: host, Path: path,
		AdvertiseAddr: addr, HostPort: hostPort,
	}
}

// pollTraefik issues one GET through the assembled handler.
func pollTraefik(t *testing.T, s *Server) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, traefikPath, nil)
	s.handler.ServeHTTP(rec, req)
	return rec
}

const traefikPath = "/discovery/traefik"

// onlyRouter returns the sole router and its identifier.
func onlyRouter(t *testing.T, cfg traefikConfig) (string, traefikRouter) {
	t.Helper()
	if len(cfg.HTTP.Routers) != 1 {
		t.Fatalf("routers = %v, want exactly one", cfg.HTTP.Routers)
	}
	for id, router := range cfg.HTTP.Routers {
		return id, router
	}
	t.Fatal("unreachable: no routers but one was iterated")
	return "", traefikRouter{}
}

func serverURLs(svc traefikService) []string {
	urls := make([]string, len(svc.LoadBalancer.Servers))
	for i, server := range svc.LoadBalancer.Servers {
		urls[i] = server.URL
	}
	return urls
}

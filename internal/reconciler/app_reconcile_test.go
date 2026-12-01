//go:build !integration && !e2e

package reconciler

import (
	"testing"

	"relay/internal/app"
)

// TestServiceDesiredConfigurationChanged pins that an ephemeral-only service
// edit is detected as a desired-configuration change. Ephemeral destinations
// are deliberately excluded from the image fingerprint, so this comparison is
// the only coordinator-level signal that such an edit must supersede pending
// state instead of being coalesced as a redundant observation.
func TestServiceDesiredConfigurationChanged(t *testing.T) {
	service := func(ephemeral ...string) app.Service {
		svc := app.Service{
			Name: "cache", Entrypoint: "service.js", Port: 8080, Replicas: 1,
		}
		if len(ephemeral) > 0 {
			svc.Ephemeral = ephemeral
		}
		return svc
	}
	base := serviceTemplate("nodejs24.x", service("/run/cache"))

	for _, tc := range []struct {
		name string
		next *app.Template
		want bool
	}{
		{
			name: "unchanged ephemeral is not a change",
			next: serviceTemplate("nodejs24.x", service("/run/cache")),
			want: false,
		},
		{
			name: "changed ephemeral destination is a change",
			next: serviceTemplate("nodejs24.x", service("/var/cache/nginx")),
			want: true,
		},
		{
			name: "added ephemeral destination is a change",
			next: serviceTemplate("nodejs24.x",
				service("/run/cache", "/var/cache/nginx")),
			want: true,
		},
		{
			name: "removed ephemeral list is a change",
			next: serviceTemplate("nodejs24.x", service()),
			want: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := serviceDesiredConfigurationChanged(base, tc.next); got != tc.want {
				t.Fatalf("serviceDesiredConfigurationChanged = %v, want %v",
					got, tc.want)
			}
		})
	}
}

// TestServiceDesiredConfigurationChangedHealthcheckHeaders pins the equality
// contract for probe request headers, mirroring the canonical probe identity
// (runtime.ServiceHealthcheckLabel): nil and empty headers are equivalent,
// header names are case- and order-insensitive, and every addition, value
// change, and removal is a significant desired-configuration change that must
// supersede pending coordinator state instead of being coalesced as an
// observation of the old configuration.
func TestServiceDesiredConfigurationChangedHealthcheckHeaders(t *testing.T) {
	probe := func(headers map[string]string) *app.Template {
		return serviceTemplate("nodejs24.x", app.Service{
			Name: "cache", Entrypoint: "service.js", Port: 8080, Replicas: 1,
			Healthcheck: &app.ServiceHealthcheck{Path: "/health", Headers: headers},
		})
	}
	twoHeaders := func() map[string]string {
		return map[string]string{"Host": "api.internal", "X-Trace-Id": "trace-42"}
	}

	for _, tc := range []struct {
		name string
		prev *app.Template
		next *app.Template
		want bool
	}{
		{
			name: "both probes headerless",
			prev: probe(nil),
			next: probe(nil),
			want: false,
		},
		{
			name: "nil probe versus configured probe",
			prev: serviceTemplate("nodejs24.x", app.Service{
				Name: "cache", Entrypoint: "service.js", Port: 8080, Replicas: 1,
			}),
			next: probe(nil),
			want: true,
		},
		{
			name: "nil and empty headers are equivalent",
			prev: probe(nil),
			next: probe(map[string]string{}),
			want: false,
		},
		{
			name: "header order and name casing are irrelevant",
			prev: probe(twoHeaders()),
			next: probe(map[string]string{
				"x-trace-id": "trace-42", "host": "api.internal",
			}),
			want: false,
		},
		{
			name: "adding a header is significant",
			prev: probe(twoHeaders()),
			next: probe(map[string]string{
				"Host": "api.internal", "X-Trace-Id": "trace-42", "X-Extra": "1",
			}),
			want: true,
		},
		{
			name: "changing a header value is significant",
			prev: probe(twoHeaders()),
			next: probe(map[string]string{
				"Host": "api.internal", "X-Trace-Id": "trace-43",
			}),
			want: true,
		},
		{
			name: "removing a header is significant",
			prev: probe(twoHeaders()),
			next: probe(map[string]string{"Host": "api.internal"}),
			want: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := serviceDesiredConfigurationChanged(tc.prev, tc.next); got != tc.want {
				t.Fatalf("serviceDesiredConfigurationChanged = %v, want %v",
					got, tc.want)
			}
		})
	}
}

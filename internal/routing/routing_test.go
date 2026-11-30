package routing

import (
	"strings"
	"testing"
)

// Validate validates the override only when HOT_RELOAD makes it active:
// malformed and overlong values are rejected with an error naming
// ROUTING_HOST_OVERRIDE, while unset/whitespace-only values and every value
// under disabled HOT_RELOAD are valid by omission.
func TestHostOverrideValidate(t *testing.T) {
	validValues := []string{
		"localhost", "a.test", "123.io", "sub.domain.example.com", "MiXeD.CaSe.test",
	}
	for _, valid := range validValues {
		if err := NewHostOverride(valid, true).Validate(); err != nil {
			t.Errorf("active Validate(%q) = %v, want nil", valid, err)
		}
	}
	for _, invalid := range []string{"-bad", "bad-", "a..b", "a_b", "a b", "bad/name", "a.", ".a"} {
		err := NewHostOverride(invalid, true).Validate()
		if err == nil {
			t.Errorf("active Validate(%q) = nil, want an error", invalid)
			continue
		}
		if !strings.Contains(err.Error(), "ROUTING_HOST_OVERRIDE") {
			t.Errorf("active Validate(%q) error %v does not name ROUTING_HOST_OVERRIDE",
				invalid, err)
		}
	}
	// Unset and whitespace-only both mean "no override" and are valid.
	if err := NewHostOverride("", true).Validate(); err != nil {
		t.Fatalf("active Validate(\"\") = %v, want nil", err)
	}
	if err := NewHostOverride("   \t", true).Validate(); err != nil {
		t.Fatalf("active Validate(whitespace) = %v, want nil", err)
	}
	// The active override itself must fit the 253-character hostname limit.
	err := NewHostOverride(strings.Repeat("a", 254), true).Validate()
	if err == nil {
		t.Fatal("active Validate(254 chars) = nil, want the length error")
	}
	if !strings.Contains(err.Error(), "253-character hostname limit") ||
		!strings.Contains(err.Error(), "ROUTING_HOST_OVERRIDE") {
		t.Fatalf("long-override error = %v, want the 253-character error naming "+
			"ROUTING_HOST_OVERRIDE", err)
	}

	// HOT_RELOAD disabled makes every override value inactive and valid, even
	// values that would be rejected while active.
	for _, ignored := range []string{"-bad", "bad/name", strings.Repeat("a", 254)} {
		if err := NewHostOverride(ignored, false).Validate(); err != nil {
			t.Errorf("inactive Validate(%q) = %v, want nil", ignored, err)
		}
	}
}

// HostOverride.Active: only HOT_RELOAD plus a non-blank value activates it.
func TestHostOverrideActive(t *testing.T) {
	for _, tt := range []struct {
		value     string
		hotReload bool
		want      bool
	}{
		{"", true, false},
		{"   ", true, false},
		{"\t\n ", true, false},
		{"localhost", true, true},
		{" portal.test ", true, true},
		{"", false, false},
		{"localhost", false, false},
		{"-bad", false, false},
	} {
		if got := NewHostOverride(tt.value, tt.hotReload).Active(); got != tt.want {
			t.Errorf("NewHostOverride(%q, %t).Active() = %t, want %t",
				tt.value, tt.hotReload, got, tt.want)
		}
	}
}

// EffectiveHost replaces only the registrable domain of an active override,
// preserving every leading subdomain label. Inactive overrides and hosts with
// no registrable domain are passthroughs.
func TestEffectiveHost(t *testing.T) {
	for _, tt := range []struct {
		name      string
		host      string
		override  string
		hotReload bool
		want      string
	}{
		{"disabled hot reload keeps the declared host",
			"issuer.example.com", "portal.internal.test", false, "issuer.example.com"},
		{"disabled hot reload ignores an invalid override",
			"issuer.example.com", "-bad", false, "issuer.example.com"},
		{"disabled hot reload without an override keeps the declared host",
			"issuer.example.com", "", false, "issuer.example.com"},
		{"unset override keeps the declared host",
			"issuer.example.com", "", true, "issuer.example.com"},
		{"whitespace-only override keeps the declared host",
			"issuer.example.com", "   ", true, "issuer.example.com"},
		{"registrable domain is replaced",
			"issuer.example.com", "localhost", true, "issuer.localhost"},
		{"every leading subdomain label is preserved",
			"api.issuer.example.com", "localhost", true, "api.issuer.localhost"},
		{"multi-label public suffix keeps the full prefix",
			"api.issuer.example.co.uk", "localhost", true, "api.issuer.localhost"},
		{"com.br multi-label public suffix keeps the full prefix",
			"api.issuer.example.com.br", "localhost", true, "api.issuer.localhost"},
		{"mixed-case declared host keeps its labels",
			"Issuer.Example.com", "localhost", true, "Issuer.localhost"},
		{"multi-label override replaces only the registrable domain",
			"issuer.example.com", "portal.internal.test", true,
			"issuer.portal.internal.test"},
		{"a registrable host with no leading label becomes the override",
			"example.com", "localhost", true, "localhost"},
		{"single-label declared host is preserved",
			"issuer", "localhost", true, "issuer"},
		{"IP declared host is preserved",
			"192.0.2.10", "localhost", true, "192.0.2.10"},
		{"IPv6 declared host is preserved",
			"2001:db8::1", "localhost", true, "2001:db8::1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewHostOverride(tt.override, tt.hotReload).EffectiveHost(tt.host)
			if err != nil {
				t.Fatalf("EffectiveHost(%q, %q) error = %v, want nil",
					tt.host, tt.override, err)
			}
			if got != tt.want {
				t.Fatalf("EffectiveHost(%q, %q) = %q, want %q",
					tt.host, tt.override, got, tt.want)
			}
		})
	}
}

// An active invalid override is rejected before any rewrite, and a valid
// override that makes the resulting hostname too long is rejected too.
func TestEffectiveHostValidation(t *testing.T) {
	_, err := NewHostOverride("-bad", true).EffectiveHost("issuer.example.com")
	if err == nil || !strings.Contains(err.Error(), "ROUTING_HOST_OVERRIDE") {
		t.Fatalf("invalid override error = %v, want an error naming ROUTING_HOST_OVERRIDE", err)
	}

	// The declared host is a valid 245-character hostname, but preserving its
	// 233-character prefix and appending the 20-character override exceeds the
	// hostname limit.
	label := strings.Repeat("a", 60)
	host := strings.Join([]string{label, label, label, strings.Repeat("a", 50)}, ".") +
		".example.com"
	resolved, err := NewHostOverride("portal.internal.test", true).EffectiveHost(host)
	if err == nil {
		t.Fatalf("EffectiveHost(%q, override) = %q, want the resulting length error",
			host, resolved)
	}
	if !strings.Contains(err.Error(), "ROUTING_HOST_OVERRIDE") ||
		!strings.Contains(err.Error(), "253-character hostname limit") {
		t.Fatalf("resulting-host error = %v, want ROUTING_HOST_OVERRIDE and the "+
			"253-character limit", err)
	}
}

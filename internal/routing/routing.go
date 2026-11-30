// Package routing holds Relay's provider-neutral route-host policy: the
// development-only worker-wide effective-host override and the hostname
// contract used by both service reconciliation and registry publication. The
// override is active only under HOT_RELOAD and replaces each declared host's
// registrable domain while preserving its leading subdomain labels. Routing
// itself is provided by an external proxy reading Relay's discovery API; Relay
// does not generate proxy-specific container labels or participate in proxy
// configuration.
package routing

import (
	"fmt"
	"regexp"
	"strings"

	"golang.org/x/net/publicsuffix"
)

// hostnamePattern mirrors the service `host` hostname rule in
// internal/app (RFC-1123-style labels): case-insensitive alphanumeric labels
// separated by dots, each label 1-63 chars and not hyphen-bounded. It is
// duplicated here rather than importing internal/app: routing is a
// template-unaware leaf, and app already depends on the source layer, so the
// reverse import would invert the dependency direction for one regexp.
var hostnamePattern = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(\.[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$`)

// validateHostname reports whether host is a valid hostname, using the same
// rules as the service `host` validation in internal/app: non-empty, at most
// 253 characters, no whitespace, and matching hostnamePattern. Empty is NOT
// valid here — callers that allow the "no host" (unrouted) case exclude it
// first. This helper is the shared rule for the worker-wide override value and
// for an explicitly supplied effective host.
func validateHostname(host string) error {
	if host == "" {
		return fmt.Errorf("host is empty")
	}
	if len(host) > 253 {
		return fmt.Errorf("host %q exceeds the 253-character hostname limit", host)
	}
	if strings.ContainsAny(host, " \t\r\n") {
		return fmt.Errorf("host %q contains whitespace", host)
	}
	if !hostnamePattern.MatchString(host) {
		return fmt.Errorf("host %q is not a valid hostname", host)
	}
	return nil
}

// HostOverride is the worker-wide ROUTING_HOST_OVERRIDE policy. The zero value
// is inactive and leaves every declared host unchanged. An active override is
// valid only when HOT_RELOAD is enabled and the configured value is not blank;
// when inactive, no override value is validated, rejected, or warned about.
type HostOverride struct {
	value  string
	active bool
}

// NewHostOverride builds the effective-host policy from the configured override
// value and HOT_RELOAD. The override has no effect when HOT_RELOAD is false, or
// when the value is empty or whitespace-only.
func NewHostOverride(value string, hotReload bool) HostOverride {
	return HostOverride{
		value:  value,
		active: hotReload && strings.TrimSpace(value) != "",
	}
}

// Active reports whether the override will affect route hosts. Inactive
// overrides are ignored entirely, regardless of the configured value.
func (o HostOverride) Active() bool { return o.active }

// Value returns the configured override value. Callers should expose it only
// when Active reports true.
func (o HostOverride) Value() string { return o.value }

// Validate validates the override when active. It is always nil for an inactive
// policy, so a malformed value under disabled HOT_RELOAD is never rejected.
func (o HostOverride) Validate() error {
	if !o.active {
		return nil
	}
	if err := validateHostname(o.value); err != nil {
		return fmt.Errorf("invalid ROUTING_HOST_OVERRIDE: %w", err)
	}
	return nil
}

// EffectiveHost returns the routing hostname for a service under this policy.
//
// An inactive override returns the declared host unchanged. An active override
// replaces the host's registrable domain (the public suffix plus one label,
// derived with publicsuffix.EffectiveTLDPlusOne) with the configured value,
// preserving every leading subdomain label: api.example.com becomes
// api.<override>. A host with no registrable domain, such as an IP address or a
// single-label name, is returned unchanged. The declared host is never mutated,
// and the resolved hostname is validated before it can reach a container action.
func (o HostOverride) EffectiveHost(host string) (string, error) {
	if !o.active {
		return host, nil
	}
	if err := o.Validate(); err != nil {
		return "", err
	}
	registrable, err := publicsuffix.EffectiveTLDPlusOne(host)
	if err != nil {
		return host, nil
	}
	prefix := strings.TrimSuffix(strings.TrimSuffix(host, registrable), ".")
	resolved := o.value
	if prefix != "" {
		resolved = prefix + "." + o.value
	}
	if err := validateHostname(resolved); err != nil {
		return "", fmt.Errorf(
			"invalid effective host for %q with ROUTING_HOST_OVERRIDE: %w", host, err)
	}
	return resolved, nil
}

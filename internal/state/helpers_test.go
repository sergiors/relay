package state

import (
	"net"
	"net/url"
	"strconv"
	"strings"
)

// databaseEndpointFallback is the non-secret description used when the DSN is
// not a well-formed postgres URL. Keyword/value DSNs carry credentials inline
// (password=...), so the raw input must never be echoed.
const databaseEndpointFallback = "the configured PostgreSQL server"

// safeDatabaseEndpoint renders the configured server for diagnostics without
// credentials. Only a valid postgres:// or postgresql:// URL contributes a
// host:port; keyword/value and malformed inputs get a generic label.
func safeDatabaseEndpoint(dsn string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return databaseEndpointFallback
	}
	switch strings.ToLower(u.Scheme) {
	case "postgres", "postgresql":
	default:
		return databaseEndpointFallback
	}
	host := u.Hostname()
	if host == "" {
		return databaseEndpointFallback
	}
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return databaseEndpointFallback
	}
	return net.JoinHostPort(host, port)
}

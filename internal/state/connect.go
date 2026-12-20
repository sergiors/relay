package state

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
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

// safeDatabaseError strips the driver detail from a pgx parse failure, which
// quotes the connection string and only best-effort redacts passwords. A
// malformed keyword/value DSN such as "password = secret" is not recognized by
// that redaction, so the text cannot be surfaced. Other failures (DNS, refused,
// authentication, TLS) are returned unchanged: their detail is what makes the
// startup error actionable, and it does not quote the connection string.
func safeDatabaseError(dsn string, err error) error {
	var parseErr *pgconn.ParseConfigError
	if errors.As(err, &parseErr) {
		return fmt.Errorf(
			"invalid DATABASE_URI for %s (credentials not shown)",
			safeDatabaseEndpoint(dsn),
		)
	}
	return err
}

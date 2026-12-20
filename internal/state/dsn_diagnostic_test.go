//go:build !integration && !e2e

package state

import (
	"context"
	"strings"
	"testing"
	"time"
)

// TestSafeDatabaseEndpoint pins that diagnostics identify a valid server
// without ever echoing credentials or the raw DSN, including for keyword/value
// DSNs that have no URL structure.
func TestSafeDatabaseEndpoint(t *testing.T) {
	cases := []struct {
		name string
		dsn  string
		want string
	}{
		{
			name: "postgres URL",
			dsn:  "postgres://relay:s3cret@db.example.com:5433/relay?sslmode=disable",
			want: "db.example.com:5433",
		},
		{
			name: "postgresql URL with default port",
			dsn:  "postgresql://relay:s3cret@[2001:db8::1]/relay",
			want: "[2001:db8::1]:5432",
		},
		{
			name: "keyword/value DSN",
			dsn:  "host=db.example.com port=5433 user=relay password=s3cret dbname=relay",
			want: databaseEndpointFallback,
		},
		{
			name: "malformed URL",
			dsn:  "postgres://relay:s3cret@db.example.com:not-a-port/relay",
			want: databaseEndpointFallback,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := safeDatabaseEndpoint(tc.dsn)
			if got != tc.want {
				t.Fatalf("safeDatabaseEndpoint = %q, want %q", got, tc.want)
			}
			if strings.Contains(got, tc.dsn) {
				t.Fatalf("safeDatabaseEndpoint echoed the raw DSN: %q", got)
			}
			for _, secret := range []string{"s3cret", "password=", "@"} {
				if strings.Contains(got, secret) {
					t.Fatalf("safeDatabaseEndpoint leaked %q in %q", secret, got)
				}
			}
		})
	}
}

// TestOpenRejectsMalformedDatabaseURICredentials pins that a startup failure
// never echoes the raw DATABASE_URI or its password. pgx quotes the connection
// string in parse errors and only best-effort redacts passwords, so inputs
// such as a keyword/value password with spaces around "=" previously leaked.
func TestOpenRejectsMalformedDatabaseURICredentials(t *testing.T) {
	const password = "s3cret"
	cases := []struct {
		name string
		dsn  string
	}{
		{
			name: "keyword value password with spaces around equals",
			dsn:  "host=db.example.com user=relay password = " + password + " port=abc",
		},
		{
			name: "quoted keyword value password with spaces around equals",
			dsn:  "host=db.example.com user=relay password ='" + password + "' port=abc",
		},
		{
			name: "tab separated keyword value password",
			dsn:  "host=db.example.com user=relay password\t=\t" + password + " port=abc",
		},
		{
			name: "malformed URL password and port",
			dsn:  "postgres://relay:" + password + "@db.example.com:not-a-port/relay",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st, err := Open(context.Background(), Options{DSN: tc.dsn, ConnectTimeout: time.Second})
			if err == nil {
				_ = st.Close()
				t.Fatal("Open accepted a malformed DATABASE_URI")
			}
			got := err.Error()
			if strings.Contains(got, tc.dsn) {
				t.Fatalf("Open error echoed the raw DSN: %q", got)
			}
			if strings.Contains(got, password) {
				t.Fatalf("Open error leaked the password: %q", got)
			}
			if !strings.Contains(got, "connect to PostgreSQL failed") {
				t.Fatalf("Open error lost its actionable context: %q", got)
			}
			if !strings.Contains(got, "invalid DATABASE_URI") || !strings.Contains(got, databaseEndpointFallback) {
				t.Fatalf("Open error does not identify the invalid DSN safely: %q", got)
			}
		})
	}
}

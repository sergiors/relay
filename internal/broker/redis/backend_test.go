package redis

import (
	"strings"
	"testing"

	"relay/internal/testutil"
)

// TestOptions covers the two accepted REDIS_URI forms: a plain host:port address
// (backward compatible) and a redis(s):// DSN. DSNs are parsed with
// redis.ParseURL, so the resulting options carry the parsed username, password,
// and (for rediss) TLS config.
func TestOptions(t *testing.T) {
	tests := []struct {
		name     string
		addr     string
		wantAddr string
		wantUser string
		wantPass string
		wantTLS  bool
		wantErr  bool
	}{
		{"plain redis:6379", "redis:6379", "redis:6379", "", "", false, false},
		{"plain localhost:6379", "localhost:6379", "localhost:6379", "", "", false, false},
		{"redis dsn", "redis://default:password@host:6379", "host:6379", "default", "password", false, false},
		{"rediss dsn tls", "rediss://default:password@host:6379", "host:6379", "default", "password", true, false},
		{"invalid dsn", "redis://[::1", "", "", "", false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts, err := options(tt.addr)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("options(%q) = nil error, want error", tt.addr)
				}
				return
			}
			if err != nil {
				t.Fatalf("options(%q) error: %v", tt.addr, err)
			}
			if opts.Addr != tt.wantAddr {
				t.Errorf("Addr = %q, want %q", opts.Addr, tt.wantAddr)
			}
			if opts.Username != tt.wantUser {
				t.Errorf("Username = %q, want %q", opts.Username, tt.wantUser)
			}
			if opts.Password != tt.wantPass {
				t.Errorf("Password = %q, want %q", opts.Password, tt.wantPass)
			}
			if (opts.TLSConfig != nil) != tt.wantTLS {
				t.Errorf("TLSConfig non-nil = %v, want %v", opts.TLSConfig != nil, tt.wantTLS)
			}
		})
	}
}

// TestOptionsErrorRedactsCredentials pins that a malformed DSN error never leaks
// the password. redis.ParseURL's own error text echoes the full URL (including
// userinfo), so options must return a redacted message.
func TestOptionsErrorRedactsCredentials(t *testing.T) {
	_, err := options("redis://default:s3cr3t-pw@:63799x")
	if err == nil {
		t.Fatal("options() = nil error, want error")
	}
	if strings.Contains(err.Error(), "s3cr3t-pw") {
		t.Fatalf("error leaks password: %q", err.Error())
	}
}

// TestOpenWrapsClient proves the backend carries its configured source identity
// and owns the client it constructs. Open performs no network I/O.
func TestOpenWrapsClient(t *testing.T) {
	backend, err := Open(Config{
		Address: "localhost:6379",
		Stream:  "events",
		Group:   "relay",
	}, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	if backend.Stream() != "events" {
		t.Fatalf("Stream() = %q, want events", backend.Stream())
	}
	if backend.Group() != "relay" {
		t.Fatalf("Group() = %q, want relay", backend.Group())
	}
}

// TestOpenRequiresLogger proves the backend constructor requires an explicit
// logger instead of selecting a process-global fallback.
func TestOpenRequiresLogger(t *testing.T) {
	_, err := Open(Config{
		Address: "localhost:6379",
		Stream:  "events",
		Group:   "relay",
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "logger is required") {
		t.Fatalf("Open(nil logger) error = %v, want logger validation", err)
	}
}

// TestOpenRedactsInvalidDSN proves an invalid configured DSN fails construction
// before any client exists, without echoing credentials.
func TestOpenRedactsInvalidDSN(t *testing.T) {
	_, err := Open(Config{
		Address: "redis://default:s3cr3t-pw@:63799x",
		Stream:  "events",
		Group:   "relay",
	}, testutil.DiscardLogger())
	if err == nil {
		t.Fatal("Open() = nil error, want error")
	}
	if strings.Contains(err.Error(), "s3cr3t-pw") {
		t.Fatalf("error leaks password: %q", err.Error())
	}
}

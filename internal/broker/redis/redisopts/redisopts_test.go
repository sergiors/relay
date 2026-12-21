package redisopts

import (
	"strings"
	"testing"
)

// TestParse covers the two accepted address forms: a plain host:port address and
// a redis(s):// URL parsed by go-redis.
func TestParse(t *testing.T) {
	tests := []struct {
		name     string
		address  string
		wantAddr string
		wantUser string
		wantPass string
		wantTLS  bool
	}{
		{"plain host:port", "localhost:6379", "localhost:6379", "", "", false},
		{"redis URL", "redis://default:password@host:6379", "host:6379", "default", "password", false},
		{"rediss URL", "rediss://default:password@host:6379", "host:6379", "default", "password", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts, err := Parse(tt.address, "REDIS_URI")
			if err != nil {
				t.Fatalf("Parse(%q) error: %v", tt.address, err)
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

// TestParseRedactsMalformedURL proves a malformed URL is reported with the
// caller's variable name and without the credentials redis.ParseURL would echo.
func TestParseRedactsMalformedURL(t *testing.T) {
	_, err := Parse("redis://default:s3cr3t-pw@:63799x", "TEST_REDIS_URI")
	if err == nil {
		t.Fatal("Parse() = nil error, want error")
	}
	if strings.Contains(err.Error(), "s3cr3t-pw") {
		t.Fatalf("error leaks password: %q", err.Error())
	}
	if !strings.Contains(err.Error(), "TEST_REDIS_URI") {
		t.Fatalf("error = %q, want it to name TEST_REDIS_URI", err.Error())
	}
}

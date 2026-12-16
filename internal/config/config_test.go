package config

import (
	"bytes"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// setRequiredEnv sets the required variables (the three REDIS_* plus
// DATABASE_URI and NODE_ID) to sentinel values. It is a helper so individual
// Load tests only override the variable they are exercising (and clear it where
// a missing-required-var case is under test).
func setRequiredEnv(t *testing.T) {
	t.Helper()
	t.Setenv("BROKER", "redis")
	t.Setenv("REDIS_URI", "redis:6379")
	t.Setenv("REDIS_STREAM", "stream")
	t.Setenv("REDIS_GROUP", "group")
	t.Setenv("DATABASE_URI", "postgres://relay:relay@localhost:5432/relay?sslmode=disable")
	t.Setenv("NODE_ID", "test-worker")
}

const (
	testNATSURI      = "nats://nats:4222"
	testNATSStream   = "nats_stream"
	testNATSSubject  = "events.created"
	testNATSConsumer = "nats_consumer"
	testNATSKVBucket = "nats_state"
)

// setNATSEnv sets the five NATS settings to sentinel values. Legacy NATS_GROUP
// is cleared because it is not part of the contract.
func setNATSEnv(t *testing.T) {
	t.Helper()
	t.Setenv("NATS_URI", testNATSURI)
	t.Setenv("NATS_STREAM", testNATSStream)
	t.Setenv("NATS_SUBJECT", testNATSSubject)
	t.Setenv("NATS_CONSUMER", testNATSConsumer)
	t.Setenv("NATS_KV_BUCKET", testNATSKVBucket)
	t.Setenv("NATS_GROUP", "")
}

// testLogger returns a logger writing into an in-memory buffer so tests can
// assert on what Load/parseRetention logs without polluting stderr. The buffer
// is returned for assertions on the logged text.
func testLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, nil)), &buf
}

// discardLogger returns a logger writing to io.Discard, for Load calls where
// the specific log output is irrelevant. It stays local (rather than using
// testutil.DiscardLogger) because testutil imports config, so a config test
// importing testutil would be an import cycle.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// mustLoad loads configuration with a discard logger and fails the test if Load
// returns an error. Tests that assert on a returned configuration error call
// Load directly instead.
func mustLoad(t *testing.T) Config {
	t.Helper()
	cfg, err := Load(discardLogger())
	if err != nil {
		t.Fatalf("Load returned unexpected error: %v", err)
	}
	return cfg
}

// TestParseNetworks pins the NETWORKS parser contract: unset/empty/whitespace
// yields nil, entries are trimmed, empty entries ignored, duplicates removed,
// and declaration order preserved.
func TestParseNetworks(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  []string
	}{
		{"unset", "", nil},
		{"whitespace only", "   ", nil},
		{"single", "backend", []string{"backend"}},
		{"ordered, trimmed", " backend , frontend ", []string{"backend", "frontend"}},
		{"duplicates removed, order kept", "b,a,b,a", []string{"b", "a"}},
		{"empty entries ignored", "a,,b,", []string{"a", "b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ParseNetworks(tt.value)
			if len(got) != len(tt.want) {
				t.Fatalf("ParseNetworks(%q) = %v, want %v", tt.value, got, tt.want)
			}
			for i := range tt.want {
				if got[i] != tt.want[i] {
					t.Fatalf("ParseNetworks(%q) = %v, want %v", tt.value, got, tt.want)
				}
			}
		})
	}
}

// TestLoadNetworks pins that NETWORKS resolves through Load exactly as
// ParseNetworks parses it, and stays nil when unset.
func TestLoadNetworks(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("NETWORKS", "")
	if got := mustLoad(t).Networks; got != nil {
		t.Fatalf("Networks = %v, want nil when unset", got)
	}

	t.Setenv("NETWORKS", "backend, frontend ,backend")
	got := mustLoad(t).Networks
	if len(got) != 2 || got[0] != "backend" || got[1] != "frontend" {
		t.Fatalf("Networks = %v, want [backend frontend]", got)
	}
}

// TestLoadResolvesFields proves Load() resolves every Config field from the
// environment: the required Redis settings pass through, the required NODE_ID
// becomes the node identity, the optional retention window parses, and the
// optional metrics address stays opt-in (empty when unset, passed through when
// set).
func TestLoadResolvesFields(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("REDIS_STREAM_RETENTION", "6h")
	t.Setenv("METRICS_ADDR", ":9090")

	cfg := mustLoad(t)
	if cfg.RedisURI != "redis:6379" || cfg.RedisStream != "stream" || cfg.RedisGroup != "group" {
		t.Fatalf("redis fields = %+v, want address/stream/group sentinels", cfg)
	}
	if cfg.DatabaseURI != "postgres://relay:relay@localhost:5432/relay?sslmode=disable" {
		t.Fatalf("DatabaseURI = %q, want the DATABASE_URI sentinel", cfg.DatabaseURI)
	}
	if cfg.StreamRetention != 6*time.Hour {
		t.Fatalf("StreamRetention = %v, want 6h", cfg.StreamRetention)
	}
	if cfg.MetricsAddr != ":9090" {
		t.Fatalf("MetricsAddr = %q, want %q", cfg.MetricsAddr, ":9090")
	}
	if cfg.NodeID != "test-worker" {
		t.Fatalf("NodeID = %q, want the NODE_ID sentinel", cfg.NodeID)
	}
}

// TestLoadMetricsAddrOptIn pins that METRICS_ADDR stays empty when unset, so the
// metrics HTTP server remains opt-in (a non-empty guard in the worker decides).
func TestLoadMetricsAddrOptIn(t *testing.T) {
	setRequiredEnv(t)
	cfg := mustLoad(t)
	if cfg.MetricsAddr != "" {
		t.Fatalf("MetricsAddr = %q, want empty (opt-in)", cfg.MetricsAddr)
	}
}

// TestMetricsAddrPassthrough pins that METRICS_ADDR is passed through as-is when
// set, so a configured metrics address reaches the Config exactly.
func TestMetricsAddrPassthrough(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("METRICS_ADDR", ":9091")
	cfg := mustLoad(t)
	if cfg.MetricsAddr != ":9091" {
		t.Fatalf("MetricsAddr = %q, want %q", cfg.MetricsAddr, ":9091")
	}
}

// TestLoadGitWebhookAddrOptIn pins that GIT_WEBHOOK_ADDR stays empty when
// unset, so the GitHub webhook server remains opt-in (a non-empty guard in the
// worker decides whether to bind it).
func TestLoadGitWebhookAddrOptIn(t *testing.T) {
	setRequiredEnv(t)
	cfg := mustLoad(t)
	if cfg.GitWebhookAddr != "" {
		t.Fatalf("GitWebhookAddr = %q, want empty (opt-in)", cfg.GitWebhookAddr)
	}
}

// TestLoadGitWebhookAddrPassthrough pins that GIT_WEBHOOK_ADDR is passed
// through as-is when set, so a configured webhook address reaches the Config
// exactly.
func TestLoadGitWebhookAddrPassthrough(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("GIT_WEBHOOK_ADDR", ":8080")
	cfg := mustLoad(t)
	if cfg.GitWebhookAddr != ":8080" {
		t.Fatalf("GitWebhookAddr = %q, want %q", cfg.GitWebhookAddr, ":8080")
	}
}

// TestStreamRetention covers the retention parsing contract via the pure
// parseRetention helper (shared by REDIS_STREAM_RETENTION and
// DLQ_RETENTION): retention is log-and-disable: empty/whitespace disables
// retention (0, no log); a valid duration parses; an invalid duration and a
// zero/negative value log a line naming the variable and return 0 (disabled). A
// bad value therefore never fails startup.
func TestStreamRetention(t *testing.T) {
	tests := []struct {
		name       string
		value      string
		want       time.Duration
		wantLogged bool
	}{
		{"empty disables, no log", "", 0, false},
		{"whitespace disables, no log", "   ", 0, false},
		{"valid 6h", "6h", 6 * time.Hour, false},
		{"valid 30m", "30m", 30 * time.Minute, false},
		{"invalid duration logs and disables", "bogus", 0, true},
		{"zero logs and disables", "0", 0, true},
		{"negative logs and disables", "-5m", 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, buf := testLogger()
			got := parseRetention(logger, "REDIS_STREAM_RETENTION", tt.value)
			if got != tt.want {
				t.Fatalf("parseRetention(%q) = %v, want %v", tt.value, got, tt.want)
			}
			gotLogged := strings.Contains(buf.String(), "REDIS_STREAM_RETENTION")
			if gotLogged != tt.wantLogged {
				t.Fatalf("parseRetention(%q) logged REDIS_STREAM_RETENTION = %v, want %v; log: %q",
					tt.value, gotLogged, tt.wantLogged, buf.String())
			}
		})
	}
}

// TestRetentionEnvUnsetVsEmpty pins the UNSET-vs-explicitly-empty distinction:
// UNSET applies the caller's default window, while an explicitly empty value
// parses to 0 (disabled), preserving the historical opt-out.
func TestRetentionEnvUnsetVsEmpty(t *testing.T) {
	t.Run("unset applies default", func(t *testing.T) {
		t.Setenv("REDIS_STREAM_RETENTION", "")
		os.Unsetenv("REDIS_STREAM_RETENTION")
		logger, buf := testLogger()
		got := retentionEnv(logger, "REDIS_STREAM_RETENTION", DefaultStreamRetention)
		if got != DefaultStreamRetention {
			t.Fatalf("retentionEnv(unset) = %v, want default %v", got, DefaultStreamRetention)
		}
		if buf.Len() != 0 {
			t.Fatalf("retentionEnv(unset) logged %q; want no log", buf.String())
		}
	})

	t.Run("explicitly empty disables", func(t *testing.T) {
		t.Setenv("REDIS_STREAM_RETENTION", "")
		logger, buf := testLogger()
		got := retentionEnv(logger, "REDIS_STREAM_RETENTION", DefaultStreamRetention)
		if got != 0 {
			t.Fatalf("retentionEnv(empty) = %v, want 0 (disabled)", got)
		}
		if buf.Len() != 0 {
			t.Fatalf("retentionEnv(empty) logged %q; want no log", buf.String())
		}
	})
}

// TestLoadRetentionDefaults pins that the retention windows default to 24h
// (source), 7 days (DLQ), and 48h (terminal invocation state) when their
// variables are UNSET, and that the defaults are the documented constants.
func TestLoadRetentionDefaults(t *testing.T) {
	setRequiredEnv(t)
	// t.Setenv registers the ambient value for restoration; the following
	// Unsetenv then makes the variable truly UNSET so the default path (not the
	// explicitly-empty disable path) is exercised, without leaking to other
	// tests.
	t.Setenv("REDIS_STREAM_RETENTION", "")
	os.Unsetenv("REDIS_STREAM_RETENTION")
	t.Setenv("DLQ_RETENTION", "")
	os.Unsetenv("DLQ_RETENTION")
	t.Setenv("REDIS_INVOCATION_RETENTION", "")
	os.Unsetenv("REDIS_INVOCATION_RETENTION")
	t.Setenv("STATS_RETENTION", "")
	os.Unsetenv("STATS_RETENTION")

	cfg := mustLoad(t)
	if cfg.StreamRetention != 24*time.Hour {
		t.Fatalf("StreamRetention = %v, want 24h default", cfg.StreamRetention)
	}
	if cfg.DLQRetention != 7*24*time.Hour {
		t.Fatalf("DLQRetention = %v, want 7d default", cfg.DLQRetention)
	}
	if cfg.InvocationRetention != 48*time.Hour {
		t.Fatalf("InvocationRetention = %v, want 48h default", cfg.InvocationRetention)
	}
	if cfg.StatsRetention != 7*24*time.Hour {
		t.Fatalf("StatsRetention = %v, want 7d default", cfg.StatsRetention)
	}
	if DefaultStreamRetention != 24*time.Hour {
		t.Fatalf("DefaultStreamRetention = %v, want 24h", DefaultStreamRetention)
	}
	if DefaultDLQRetention != 7*24*time.Hour {
		t.Fatalf("DefaultDLQRetention = %v, want 7d", DefaultDLQRetention)
	}
	if DefaultInvocationRetention != 48*time.Hour {
		t.Fatalf("DefaultInvocationRetention = %v, want 48h", DefaultInvocationRetention)
	}
	if DefaultStatsRetention != 7*24*time.Hour {
		t.Fatalf("DefaultStatsRetention = %v, want 7d", DefaultStatsRetention)
	}
}

// TestLoadRetentionExplicitValues pins that explicit Go durations are honored
// exactly for all three retention variables, including the 168h (7-day) DLQ
// override, the legacy 24h main-stream value, and a 12h terminal invocation
// window.
func TestLoadRetentionExplicitValues(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("REDIS_STREAM_RETENTION", "24h")
	t.Setenv("DLQ_RETENTION", "168h")
	t.Setenv("REDIS_INVOCATION_RETENTION", "12h")
	cfg := mustLoad(t)
	if cfg.StreamRetention != 24*time.Hour {
		t.Fatalf("StreamRetention = %v, want 24h", cfg.StreamRetention)
	}
	if cfg.DLQRetention != 168*time.Hour {
		t.Fatalf("DLQRetention = %v, want 168h", cfg.DLQRetention)
	}
	if cfg.InvocationRetention != 12*time.Hour {
		t.Fatalf("InvocationRetention = %v, want 12h", cfg.InvocationRetention)
	}

	t.Setenv("REDIS_STREAM_RETENTION", "90m")
	t.Setenv("DLQ_RETENTION", "90m")
	t.Setenv("REDIS_INVOCATION_RETENTION", "90m")
	cfg = mustLoad(t)
	if cfg.StreamRetention != 90*time.Minute || cfg.DLQRetention != 90*time.Minute || cfg.InvocationRetention != 90*time.Minute {
		t.Fatalf("retention windows = %v/%v/%v, want 90m/90m/90m", cfg.StreamRetention, cfg.DLQRetention, cfg.InvocationRetention)
	}
}

// TestLoadRetentionExplicitDisable pins that an explicitly empty or zero value
// disables the respective retention (0) rather than falling back to the default.
// This covers the terminal invocation retention too: an explicit
// REDIS_INVOCATION_RETENTION=0 must remain 0 (disabled) and never become 48h.
func TestLoadRetentionExplicitDisable(t *testing.T) {
	for _, value := range []string{"", "0"} {
		t.Run("stream="+value, func(t *testing.T) {
			setRequiredEnv(t)
			unsetRetentionEnv(t, "DLQ_RETENTION", "REDIS_INVOCATION_RETENTION")
			t.Setenv("REDIS_STREAM_RETENTION", value)
			cfg := mustLoad(t)
			if cfg.StreamRetention != 0 {
				t.Fatalf("StreamRetention = %v, want 0 (disabled) for %q", cfg.StreamRetention, value)
			}
			if cfg.DLQRetention != DefaultDLQRetention {
				t.Fatalf("DLQRetention = %v, want default %v (unset)", cfg.DLQRetention, DefaultDLQRetention)
			}
			if cfg.InvocationRetention != DefaultInvocationRetention {
				t.Fatalf("InvocationRetention = %v, want default %v (unset)", cfg.InvocationRetention, DefaultInvocationRetention)
			}
		})
		t.Run("dlq="+value, func(t *testing.T) {
			setRequiredEnv(t)
			unsetRetentionEnv(t, "REDIS_STREAM_RETENTION", "REDIS_INVOCATION_RETENTION")
			t.Setenv("DLQ_RETENTION", value)
			cfg := mustLoad(t)
			if cfg.DLQRetention != 0 {
				t.Fatalf("DLQRetention = %v, want 0 (disabled) for %q", cfg.DLQRetention, value)
			}
			if cfg.StreamRetention != DefaultStreamRetention {
				t.Fatalf("StreamRetention = %v, want default %v (unset)", cfg.StreamRetention, DefaultStreamRetention)
			}
			if cfg.InvocationRetention != DefaultInvocationRetention {
				t.Fatalf("InvocationRetention = %v, want default %v (unset)", cfg.InvocationRetention, DefaultInvocationRetention)
			}
		})
		t.Run("invocation="+value, func(t *testing.T) {
			setRequiredEnv(t)
			unsetRetentionEnv(t, "REDIS_STREAM_RETENTION", "DLQ_RETENTION")
			t.Setenv("REDIS_INVOCATION_RETENTION", value)
			cfg := mustLoad(t)
			if cfg.InvocationRetention != 0 {
				t.Fatalf("InvocationRetention = %v, want 0 (disabled) for %q", cfg.InvocationRetention, value)
			}
			if cfg.StreamRetention != DefaultStreamRetention {
				t.Fatalf("StreamRetention = %v, want default %v (unset)", cfg.StreamRetention, DefaultStreamRetention)
			}
			if cfg.DLQRetention != DefaultDLQRetention {
				t.Fatalf("DLQRetention = %v, want default %v (unset)", cfg.DLQRetention, DefaultDLQRetention)
			}
		})
	}
}

// unsetRetentionEnv makes each named variable truly UNSET (restoring the ambient
// value afterwards), so the default path — not the explicitly-empty disable path
// — is exercised without leaking to other tests.
func unsetRetentionEnv(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		t.Setenv(name, "")
		os.Unsetenv(name)
	}
}

// TestLoadRetentionMalformedLogsAndDisables pins that a malformed or negative
// value for any retention variable logs a line naming the variable, disables
// that retention (0), and never fails Load.
func TestLoadRetentionMalformedLogsAndDisables(t *testing.T) {
	for _, variable := range []string{"REDIS_STREAM_RETENTION", "DLQ_RETENTION", "REDIS_INVOCATION_RETENTION"} {
		for _, value := range []string{"bogus", "-5m", "7d"} {
			t.Run(variable+"="+value, func(t *testing.T) {
				setRequiredEnv(t)
				t.Setenv(variable, value)

				logger, buf := testLogger()
				cfg, err := Load(logger)
				if err != nil {
					t.Fatalf("Load returned error %v, want nil (retention is log-and-disable)", err)
				}
				if cfg.StreamRetention != 0 && variable == "REDIS_STREAM_RETENTION" {
					t.Fatalf("StreamRetention = %v, want 0 (disabled)", cfg.StreamRetention)
				}
				if cfg.DLQRetention != 0 && variable == "DLQ_RETENTION" {
					t.Fatalf("DLQRetention = %v, want 0 (disabled)", cfg.DLQRetention)
				}
				if cfg.InvocationRetention != 0 && variable == "REDIS_INVOCATION_RETENTION" {
					t.Fatalf("InvocationRetention = %v, want 0 (disabled)", cfg.InvocationRetention)
				}
				if !strings.Contains(buf.String(), variable) {
					t.Fatalf("Load log does not mention %s: %q", variable, buf.String())
				}
			})
		}
	}
}

// TestLoadRetentionErrorMentionsVariable pins that a malformed
// REDIS_STREAM_RETENTION is logged rather than fatal: Load returns nil error and
// a Config with retention disabled (0), and the captured log mentions the
// offending variable so an operator can find the misconfiguration. A bad
// retention must not fail startup.
func TestLoadRetentionErrorMentionsVariable(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("REDIS_STREAM_RETENTION", "bogus")

	logger, buf := testLogger()
	cfg, err := Load(logger)
	if err != nil {
		t.Fatalf("Load returned error %v, want nil (retention is log-and-disable)", err)
	}
	if cfg.StreamRetention != 0 {
		t.Fatalf("StreamRetention = %v, want 0 (disabled) on malformed value", cfg.StreamRetention)
	}
	if !strings.Contains(buf.String(), "REDIS_STREAM_RETENTION") {
		t.Fatalf("Load log does not mention REDIS_STREAM_RETENTION: %q", buf.String())
	}
}

// TestLoadReturnsErrorOnMissingVariable pins the required-variable contract:
// Load RETURNS an error naming the missing required variable (rather than exiting
// the process), the returned Config is zero, and nothing is logged — config
// failures are surfaced once through the returned error at the process boundary,
// not duplicated as a fatal slog line.
func TestLoadReturnsErrorOnMissingVariable(t *testing.T) {
	for _, missEnv := range []string{"BROKER", "REDIS_URI", "REDIS_STREAM", "REDIS_GROUP", "DATABASE_URI", "NODE_ID"} {
		t.Run(missEnv, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(missEnv, "")

			logger, buf := testLogger()
			cfg, err := Load(logger)
			if err == nil {
				t.Fatalf("Load returned nil error for missing %s; want an error", missEnv)
			}
			if !strings.Contains(err.Error(), missEnv) {
				t.Fatalf("error %q does not name %s", err, missEnv)
			}
			if !strings.Contains(err.Error(), "not set") {
				t.Fatalf("error %q missing 'not set'", err)
			}
			if cfg.RedisURI != "" || cfg.RedisStream != "" || cfg.RedisGroup != "" {
				t.Fatalf("Config = %+v, want zero value on error", cfg)
			}
			if buf.Len() != 0 {
				t.Fatalf("Load logged %q for a returned config error; want no fatal log", buf.String())
			}
		})
	}
}

// TestParseLogLevel pins the direct LOG_LEVEL parser contract (following the
// TestParseBool/TestParsePositiveInt pattern for exported Parsers). LogLevel is
// no longer a Config field, so this parser is where the behavior lives: both
// Load (via getEnv("LOG_LEVEL", "INFO") validation) and cmd/main.go (via the raw
// os.Getenv value, unset arriving as empty) depend on it. An empty or
// whitespace-only value returns the documented INFO default; DEBUG, INFO, WARN,
// and ERROR map 1:1 onto slog's built-in levels, case-insensitively with
// surrounding whitespace trimmed; and any other value is an error naming
// LOG_LEVEL, quoting the offending value, and listing every valid value.
// "WARNING" is NOT an alias for WARN — it is rejected like any unknown value.
func TestParseLogLevel(t *testing.T) {
	for _, tc := range []struct {
		name      string
		value     string
		want      slog.Level
		wantError bool
	}{
		{"empty is the INFO default", "", slog.LevelInfo, false},
		{"whitespace only is the INFO default", "  \t\n ", slog.LevelInfo, false},
		{"lower debug", "debug", slog.LevelDebug, false},
		{"upper DEBUG", "DEBUG", slog.LevelDebug, false},
		{"mixed Debug", "Debug", slog.LevelDebug, false},
		{"lower info", "info", slog.LevelInfo, false},
		{"upper INFO", "INFO", slog.LevelInfo, false},
		{"mixed Info", "Info", slog.LevelInfo, false},
		{"lower warn", "warn", slog.LevelWarn, false},
		{"upper WARN", "WARN", slog.LevelWarn, false},
		{"mixed Warn", "Warn", slog.LevelWarn, false},
		{"lower error", "error", slog.LevelError, false},
		{"upper ERROR", "ERROR", slog.LevelError, false},
		{"mixed Error", "Error", slog.LevelError, false},
		{"trimmed INFO", " INFO ", slog.LevelInfo, false},
		{"trimmed debug with tabs and newline", "\tdebug\n", slog.LevelDebug, false},
		{"bogus rejected", "bogus", slog.LevelInfo, true},
		{"verbose rejected", "verbose", slog.LevelInfo, true},
		{"warning is not an alias for WARN", "warning", slog.LevelInfo, true},
		{"WARNING is not an alias for WARN", "WARNING", slog.LevelInfo, true},
		{"numeric rejected", "1", slog.LevelInfo, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseLogLevel(tc.value)
			if tc.wantError {
				if err == nil {
					t.Fatalf("ParseLogLevel(%q) = %v, nil; want an error", tc.value, got)
				}
				// Exact error semantics: the variable name, the quoted offending
				// value, and each valid value must appear so the caller (Load or
				// cmd/main.go) renders a clear configuration error. The returned
				// level on an error is incidental and intentionally unasserted:
				// callers discard it.
				for _, want := range []string{"LOG_LEVEL", strconv.Quote(tc.value), "DEBUG", "INFO", "WARN", "ERROR"} {
					if !strings.Contains(err.Error(), want) {
						t.Fatalf("error %q does not mention %s", err, want)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseLogLevel(%q) error: %v", tc.value, err)
			}
			if got != tc.want {
				t.Fatalf("ParseLogLevel(%q) = %v, want %v", tc.value, got, tc.want)
			}
		})
	}
}

// TestLoadAcceptsValidLogLevel pins the Load-boundary companion to the direct
// ParseLogLevel tests: Load still validates LOG_LEVEL at startup but no longer
// reports the resolved level on Config, so what Load proves here is that every
// supported value (case-insensitive, whitespace-trimmed) and the empty/unset
// default are accepted without error, while invalid values fail via
// TestLoadInvalidLogLevelReturnsError.
func TestLoadAcceptsValidLogLevel(t *testing.T) {
	for _, value := range []string{"", "info", "INFO", "debug", "DEBUG", " WARN ", " error "} {
		t.Run(value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("LOG_LEVEL", value)
			// The empty value exercises getEnv's "INFO" fallback (Load's unset
			// default); mustLoad fails the test if Load rejects any of these.
			mustLoad(t)
		})
	}
}

// TestLoadInvalidLogLevelReturnsError pins the invalid-LOG_LEVEL contract: Load
// RETURNS an error naming the variable and the valid values (rather than exiting
// the process) and logs nothing.
func TestLoadInvalidLogLevelReturnsError(t *testing.T) {
	for _, value := range []string{"bogus", "verbose", "warning"} {
		t.Run(value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("LOG_LEVEL", value)

			logger, buf := testLogger()
			_, err := Load(logger)
			if err == nil {
				t.Fatalf("Load returned nil error for invalid LOG_LEVEL %q; want an error", value)
			}
			for _, want := range []string{"LOG_LEVEL", "DEBUG", "INFO", "WARN", "ERROR"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not mention %s", err, want)
				}
			}
			if buf.Len() != 0 {
				t.Fatalf("Load logged %q for a returned config error; want no fatal log", buf.String())
			}
		})
	}
}

// TestLoadConcurrencyDefaults pins that unset MAX_CONCURRENT_INVOCATIONS,
// MAX_CONCURRENT_BUILDS, MAX_BUFFERED_EVENTS, and MAX_WARM_CONTAINERS resolve
// to their documented defaults (8, 2, 16, and 8). Load needs the required
// REDIS_* vars set (setRequiredEnv).
func TestLoadConcurrencyDefaults(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("MAX_CONCURRENT_INVOCATIONS", "")
	t.Setenv("MAX_CONCURRENT_BUILDS", "")
	t.Setenv("MAX_BUFFERED_EVENTS", "")
	t.Setenv("MAX_WARM_CONTAINERS", "")
	cfg := mustLoad(t)
	if cfg.MaxConcurrentInvocations != DefaultMaxConcurrentInvocations {
		t.Fatalf("MaxConcurrentInvocations = %d, want default %d", cfg.MaxConcurrentInvocations, DefaultMaxConcurrentInvocations)
	}
	if cfg.MaxConcurrentBuilds != DefaultMaxConcurrentBuilds {
		t.Fatalf("MaxConcurrentBuilds = %d, want default %d", cfg.MaxConcurrentBuilds, DefaultMaxConcurrentBuilds)
	}
	if cfg.MaxBufferedEvents != DefaultMaxBufferedEvents {
		t.Fatalf("MaxBufferedEvents = %d, want default %d", cfg.MaxBufferedEvents, DefaultMaxBufferedEvents)
	}
	if cfg.MaxWarmContainers != DefaultMaxWarmContainers {
		t.Fatalf("MaxWarmContainers = %d, want default %d", cfg.MaxWarmContainers, DefaultMaxWarmContainers)
	}
}

// TestLoadConcurrencyExplicitValues pins that explicit positive values are
// honored.
func TestLoadConcurrencyExplicitValues(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("MAX_CONCURRENT_INVOCATIONS", "4")
	t.Setenv("MAX_CONCURRENT_BUILDS", "5")
	t.Setenv("MAX_BUFFERED_EVENTS", "32")
	t.Setenv("MAX_WARM_CONTAINERS", "3")
	cfg := mustLoad(t)
	if cfg.MaxConcurrentInvocations != 4 {
		t.Fatalf("MaxConcurrentInvocations = %d, want 4", cfg.MaxConcurrentInvocations)
	}
	if cfg.MaxConcurrentBuilds != 5 {
		t.Fatalf("MaxConcurrentBuilds = %d, want 5", cfg.MaxConcurrentBuilds)
	}
	if cfg.MaxBufferedEvents != 32 {
		t.Fatalf("MaxBufferedEvents = %d, want 32", cfg.MaxBufferedEvents)
	}
	if cfg.MaxWarmContainers != 3 {
		t.Fatalf("MaxWarmContainers = %d, want 3", cfg.MaxWarmContainers)
	}
}

// TestLoadNoLegacyConcurrencyAlias pins that the pre-rename environment name is
// NOT a compatibility alias: setting MAX_CONCURRENCY alone leaves the new
// fields at their documented defaults, so the old variable has no effect
// whatsoever. This is the no-alias contract the rename requires.
func TestLoadNoLegacyConcurrencyAlias(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("MAX_CONCURRENCY", "3")
	cfg := mustLoad(t)
	if cfg.MaxConcurrentInvocations != DefaultMaxConcurrentInvocations {
		t.Fatalf("MaxConcurrentInvocations = %d after setting only MAX_CONCURRENCY; want default %d (no alias)",
			cfg.MaxConcurrentInvocations, DefaultMaxConcurrentInvocations)
	}
	if cfg.MaxConcurrentBuilds != DefaultMaxConcurrentBuilds {
		t.Fatalf("MaxConcurrentBuilds = %d with only MAX_CONCURRENCY set; want default %d",
			cfg.MaxConcurrentBuilds, DefaultMaxConcurrentBuilds)
	}
}

// TestLoadDiscoveryAddr pins the optional discovery address: empty when unset
// (no HTTP server) and passed through verbatim when configured.
func TestLoadDiscoveryAddr(t *testing.T) {
	setRequiredEnv(t)
	cfg := mustLoad(t)
	if cfg.DiscoveryAddr != "" {
		t.Fatalf("DiscoveryAddr = %q, want empty when unset", cfg.DiscoveryAddr)
	}

	t.Setenv("DISCOVERY_ADDR", ":8082")
	cfg = mustLoad(t)
	if cfg.DiscoveryAddr != ":8082" {
		t.Fatalf("DiscoveryAddr = %q, want :8082", cfg.DiscoveryAddr)
	}
}

// TestLoadRoutingHostOverride pins the optional ROUTING_HOST_OVERRIDE value:
// empty when unset (no override, prior behavior) and passed through verbatim
// when set — including a whitespace-only value, which the routing layer treats
// as "no override". The value is only active when HOT_RELOAD is also enabled;
// config is a hostname-dumb passthrough and validates neither value. There is
// NO alias: this value loads only from ROUTING_HOST_OVERRIDE.
func TestLoadRoutingHostOverride(t *testing.T) {
	setRequiredEnv(t)
	cfg := mustLoad(t)
	if cfg.RoutingHostOverride != "" {
		t.Fatalf("RoutingHostOverride = %q, want empty when unset", cfg.RoutingHostOverride)
	}

	t.Setenv("ROUTING_HOST_OVERRIDE", "portal.internal.test")
	cfg = mustLoad(t)
	if cfg.RoutingHostOverride != "portal.internal.test" {
		t.Fatalf("RoutingHostOverride = %q, want portal.internal.test verbatim",
			cfg.RoutingHostOverride)
	}

	// Whitespace-only loads verbatim; the routing layer (not config) decides it
	// means "no override".
	t.Setenv("ROUTING_HOST_OVERRIDE", "   ")
	cfg = mustLoad(t)
	if cfg.RoutingHostOverride != "   " {
		t.Fatalf("RoutingHostOverride = %q, want the verbatim whitespace value",
			cfg.RoutingHostOverride)
	}
}

// TestParsePositiveInt exercises the shared positive-integer parser directly.
// Defaults are resolved at the getEnv call site (see Load), so an empty value is
// a parse error here; whitespace-trimmed positive ints parse; and empty, zero,
// negative, non-numeric, float, and overflow values error. Load surfaces that
// error unchanged (no os.Exit); ParsePositiveInt is where the validation logic
// lives.
func TestParsePositiveInt(t *testing.T) {
	tests := []struct {
		name      string
		value     string
		want      int
		wantError bool
	}{
		{"empty rejected", "", 0, true},
		{"whitespace rejected", "  ", 0, true},
		{"positive", "8", 8, false},
		{"trimmed positive", " 8 ", 8, false},
		{"explicit buffers", "32", 32, false},
		{"zero rejected", "0", 0, true},
		{"negative rejected", "-1", 0, true},
		{"non-numeric rejected", "abc", 0, true},
		{"float rejected", "1.5", 0, true},
		{"overflow rejected", "999999999999999999999", 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParsePositiveInt("MAX_CONCURRENT_INVOCATIONS", tt.value)
			if tt.wantError {
				if err == nil {
					t.Fatalf("ParsePositiveInt(%q) = %d, nil; want error", tt.value, got)
				}
				if !strings.Contains(err.Error(), "MAX_CONCURRENT_INVOCATIONS") {
					t.Fatalf("error should name the variable: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParsePositiveInt(%q) error: %v", tt.value, err)
			}
			if got != tt.want {
				t.Fatalf("ParsePositiveInt(%q) = %d, want %d", tt.value, got, tt.want)
			}
		})
	}
}

// TestLoadInvalidConcurrencyReturnsError pins the invalid tuning-knob contract:
// Load RETURNS an error naming the variable and its positive-integer
// requirement, and logs nothing.
func TestLoadInvalidConcurrencyReturnsError(t *testing.T) {
	for _, tt := range []struct {
		env, value, wantVar string
	}{
		{"MAX_CONCURRENT_INVOCATIONS", "0", "MAX_CONCURRENT_INVOCATIONS"},
		{"MAX_CONCURRENT_INVOCATIONS", "abc", "MAX_CONCURRENT_INVOCATIONS"},
		{"MAX_CONCURRENT_BUILDS", "0", "MAX_CONCURRENT_BUILDS"},
		{"MAX_CONCURRENT_BUILDS", "-1", "MAX_CONCURRENT_BUILDS"},
		{"MAX_CONCURRENT_BUILDS", "two", "MAX_CONCURRENT_BUILDS"},
		{"MAX_BUFFERED_EVENTS", "-1", "MAX_BUFFERED_EVENTS"},
		{"MAX_WARM_CONTAINERS", "0", "MAX_WARM_CONTAINERS"},
		{"MAX_WARM_CONTAINERS", "-1", "MAX_WARM_CONTAINERS"},
		{"MAX_WARM_CONTAINERS", "abc", "MAX_WARM_CONTAINERS"},
	} {
		t.Run(tt.env+"="+tt.value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(tt.env, tt.value)

			logger, buf := testLogger()
			_, err := Load(logger)
			if err == nil {
				t.Fatalf("Load returned nil error for invalid %s=%s; want an error", tt.env, tt.value)
			}
			for _, want := range []string{tt.wantVar, "positive integer"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not mention %q", err, want)
				}
			}
			if buf.Len() != 0 {
				t.Fatalf("Load logged %q for a returned config error; want no fatal log", buf.String())
			}
		})
	}
}

// TestParsePositiveDuration exercises the shared positive-duration parser.
// Defaults are resolved at the getEnv call site (see Load), so an empty value is
// a parse error here; valid Go durations parse (trimmed); and empty, zero,
// negative, and malformed values error naming the variable. Load surfaces that
// error unchanged (no os.Exit); ParsePositiveDuration is where the validation
// logic lives.
func TestParsePositiveDuration(t *testing.T) {
	tests := []struct {
		name      string
		value     string
		want      time.Duration
		wantError bool
	}{
		{"empty rejected", "", 0, true},
		{"whitespace rejected", "  ", 0, true},
		{"whitespace only rejected", "\t\n ", 0, true},
		{"valid 5m", "5m", 5 * time.Minute, false},
		{"valid 90s", "90s", 90 * time.Second, false},
		{"valid compound", "1h30m", 90 * time.Minute, false},
		{"trimmed valid", " 30s ", 30 * time.Second, false},
		{"zero rejected", "0", 0, true},
		{"zero duration rejected", "0s", 0, true},
		{"negative rejected", "-5m", 0, true},
		{"malformed rejected", "bogus", 0, true},
		{"bare number rejected", "300", 0, true},
		{"fractional valid", "1.5s", 1500 * time.Millisecond, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParsePositiveDuration("WARM_CONTAINER_IDLE_TIMEOUT", tt.value)
			if tt.wantError {
				if err == nil {
					t.Fatalf("ParsePositiveDuration(%q) = %v, nil; want error", tt.value, got)
				}
				if !strings.Contains(err.Error(), "WARM_CONTAINER_IDLE_TIMEOUT") {
					t.Fatalf("error should name the variable: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParsePositiveDuration(%q) error: %v", tt.value, err)
			}
			if got != tt.want {
				t.Fatalf("ParsePositiveDuration(%q) = %v, want %v", tt.value, got, tt.want)
			}
		})
	}
}

// TestLoadWarmContainerIdleTimeoutDefault pins that an unset
// WARM_CONTAINER_IDLE_TIMEOUT resolves to the documented 5m default.
func TestLoadWarmContainerIdleTimeoutDefault(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("WARM_CONTAINER_IDLE_TIMEOUT", "")
	cfg := mustLoad(t)
	if cfg.WarmContainerIdleTimeout != DefaultWarmContainerIdleTimeout {
		t.Fatalf("WarmContainerIdleTimeout = %v, want default %v",
			cfg.WarmContainerIdleTimeout, DefaultWarmContainerIdleTimeout)
	}
	if DefaultWarmContainerIdleTimeout != 5*time.Minute {
		t.Fatalf("DefaultWarmContainerIdleTimeout = %v, want 5m", DefaultWarmContainerIdleTimeout)
	}
}

// TestLoadWarmContainerIdleTimeoutExplicit pins that an explicit Go duration is
// honored exactly.
func TestLoadWarmContainerIdleTimeoutExplicit(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("WARM_CONTAINER_IDLE_TIMEOUT", "90s")
	cfg := mustLoad(t)
	if cfg.WarmContainerIdleTimeout != 90*time.Second {
		t.Fatalf("WarmContainerIdleTimeout = %v, want 90s", cfg.WarmContainerIdleTimeout)
	}
}

// TestLoadInvalidWarmContainerIdleTimeoutReturnsError pins the invalid
// WARM_CONTAINER_IDLE_TIMEOUT contract: Load RETURNS an error naming the
// variable and its positive-duration requirement, and logs nothing. A malformed
// or non-positive duration is a configuration error that fails startup (unlike
// REDIS_STREAM_RETENTION's log-and-disable).
func TestLoadInvalidWarmContainerIdleTimeoutReturnsError(t *testing.T) {
	for _, value := range []string{"0", "-5m", "bogus", "300"} {
		t.Run(value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("WARM_CONTAINER_IDLE_TIMEOUT", value)

			logger, buf := testLogger()
			_, err := Load(logger)
			if err == nil {
				t.Fatalf("Load returned nil error for invalid WARM_CONTAINER_IDLE_TIMEOUT=%q; want an error", value)
			}
			for _, want := range []string{"WARM_CONTAINER_IDLE_TIMEOUT", "positive duration"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not mention %q", err, want)
				}
			}
			if buf.Len() != 0 {
				t.Fatalf("Load logged %q for a returned config error; want no fatal log", buf.String())
			}
		})
	}
}

// TestLoadRuntimeShutdownGraceDefault pins that an unset/empty
// RUNTIME_SHUTDOWN_GRACE_PERIOD resolves to the documented 30s default.
func TestLoadRuntimeShutdownGraceDefault(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("RUNTIME_SHUTDOWN_GRACE_PERIOD", "")
	cfg := mustLoad(t)
	if cfg.RuntimeShutdownGrace != DefaultShutdownGrace {
		t.Fatalf("RuntimeShutdownGrace = %v, want default %v",
			cfg.RuntimeShutdownGrace, DefaultShutdownGrace)
	}
	if DefaultShutdownGrace != 30*time.Second {
		t.Fatalf("DefaultShutdownGrace = %v, want 30s", DefaultShutdownGrace)
	}
}

// TestLoadRuntimeShutdownGraceExplicit pins that an explicit Go duration is
// honored exactly, including compound forms.
func TestLoadRuntimeShutdownGraceExplicit(t *testing.T) {
	for value, want := range map[string]time.Duration{
		"45s":   45 * time.Second,
		"1m30s": 90 * time.Second,
	} {
		t.Run(value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("RUNTIME_SHUTDOWN_GRACE_PERIOD", value)
			cfg := mustLoad(t)
			if cfg.RuntimeShutdownGrace != want {
				t.Fatalf("RuntimeShutdownGrace = %v, want %v",
					cfg.RuntimeShutdownGrace, want)
			}
		})
	}
}

// TestLoadRuntimeShutdownGraceAcceptsMinimum pins the documented lower bound: a
// 1s window is meaningful enough to load, while anything shorter is rejected
// rather than silently clamped.
func TestLoadRuntimeShutdownGraceAcceptsMinimum(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("RUNTIME_SHUTDOWN_GRACE_PERIOD", MinRuntimeShutdownGrace.String())
	cfg := mustLoad(t)
	if cfg.RuntimeShutdownGrace != MinRuntimeShutdownGrace {
		t.Fatalf("RuntimeShutdownGrace = %v, want the %v minimum",
			cfg.RuntimeShutdownGrace, MinRuntimeShutdownGrace)
	}
}

// TestLoadInvalidRuntimeShutdownGraceReturnsError pins the invalid contract:
// Load returns an error naming the variable and logs nothing. Malformed,
// zero, negative, bare-number, and too-small values all fail startup instead of
// silently disabling or clamping the cleanup window.
func TestLoadInvalidRuntimeShutdownGraceReturnsError(t *testing.T) {
	tests := []struct {
		value string
		want  string
	}{
		{"0", "positive duration"},
		{"0s", "positive duration"},
		{"-5s", "positive duration"},
		{"bogus", "positive duration"},
		{"30", "positive duration"},
		{"1ns", "at least " + MinRuntimeShutdownGrace.String()},
		{"500ms", "at least " + MinRuntimeShutdownGrace.String()},
	}
	for _, tc := range tests {
		t.Run(tc.value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("RUNTIME_SHUTDOWN_GRACE_PERIOD", tc.value)

			logger, buf := testLogger()
			_, err := Load(logger)
			if err == nil {
				t.Fatalf("Load returned nil error for invalid RUNTIME_SHUTDOWN_GRACE_PERIOD=%q; want an error", tc.value)
			}
			for _, want := range []string{"RUNTIME_SHUTDOWN_GRACE_PERIOD", tc.want} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not mention %q", err, want)
				}
			}
			if buf.Len() != 0 {
				t.Fatalf("Load logged %q for a returned config error; want no fatal log", buf.String())
			}
		})
	}
}

// TestLoadMaxEventBytesDefault pins that an unset/empty MAX_EVENT_BYTES
// resolves to the documented 256 KiB default, and that the hard limit is the
// documented 1 MiB.
func TestLoadMaxEventBytesDefault(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("MAX_EVENT_BYTES", "")
	cfg := mustLoad(t)
	if cfg.MaxEventBytes != DefaultMaxEventBytes {
		t.Fatalf("MaxEventBytes = %d, want default %d", cfg.MaxEventBytes, DefaultMaxEventBytes)
	}
	if DefaultMaxEventBytes != 256<<10 {
		t.Fatalf("DefaultMaxEventBytes = %d, want 256 KiB", DefaultMaxEventBytes)
	}
	if MaxEventBytesLimit != 1<<20 {
		t.Fatalf("MaxEventBytesLimit = %d, want 1 MiB", MaxEventBytesLimit)
	}
}

// TestLoadMaxEventBytesExplicit pins the accepted boundary values: a small size
// in bytes, the default-size value in both notations, and the hard maximum in
// both notations all load verbatim. Values above the cap are rejected.
func TestLoadMaxEventBytesExplicit(t *testing.T) {
	tests := []struct {
		value string
		want  int
	}{
		{"1", 1},
		{"256B", 256},
		{"256KiB", 256 << 10},
		{"262144", 256 << 10}, // legacy bare-integer bytes
		{"1MiB", 1 << 20},
		{"1048576", 1 << 20}, // legacy bare-integer bytes at the cap
	}
	for _, tt := range tests {
		t.Run(tt.value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("MAX_EVENT_BYTES", tt.value)
			cfg := mustLoad(t)
			if cfg.MaxEventBytes != tt.want {
				t.Fatalf("MaxEventBytes = %d, want %d", cfg.MaxEventBytes, tt.want)
			}
		})
	}
}

// TestParseMaxEventBytes exercises the parser contract directly: human-readable
// binary sizes and legacy bare byte counts up to and including the hard maximum
// parse; empty, zero, negative, non-integer, float, decimal units, overflow,
// and above-limit values are errors naming the variable.
func TestParseMaxEventBytes(t *testing.T) {
	tests := []struct {
		name      string
		value     string
		want      int
		wantError bool
	}{
		{"bytes suffix", "256B", 256, false},
		{"kib suffix", "256KiB", 256 << 10, false},
		{"mib suffix at cap", "1MiB", 1 << 20, false},
		{"mib suffix above cap", "2MiB", 0, true},
		{"bare bytes legacy", "1024", 1024, false},
		{"trimmed size", " 256KiB ", 256 << 10, false},
		{"default size legacy", strconv.Itoa(DefaultMaxEventBytes), DefaultMaxEventBytes, false},
		{"hard max accepted legacy", strconv.Itoa(MaxEventBytesLimit), MaxEventBytesLimit, false},
		{"empty rejected", "", 0, true},
		{"whitespace rejected", "  ", 0, true},
		{"zero rejected", "0", 0, true},
		{"zero bytes rejected", "0B", 0, true},
		{"negative rejected", "-1", 0, true},
		{"non-numeric rejected", "abc", 0, true},
		{"float rejected", "1.5", 0, true},
		{"float with unit rejected", "1.5MiB", 0, true},
		{"decimal kib rejected", "256KB", 0, true},
		{"decimal mib rejected", "1MB", 0, true},
		{"bare unit rejected", "B", 0, true},
		{"unit only rejected", "MiB", 0, true},
		{"space between value and unit rejected", "256 KiB", 0, true},
		{"above hard max rejected", strconv.Itoa(MaxEventBytesLimit + 1), 0, true},
		{"overflow rejected", "9223372036854775807GiB", 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseMaxEventBytes("MAX_EVENT_BYTES", tt.value)
			if tt.wantError {
				if err == nil {
					t.Fatalf("ParseMaxEventBytes(%q) = %d, nil; want error", tt.value, got)
				}
				if !strings.Contains(err.Error(), "MAX_EVENT_BYTES") {
					t.Fatalf("error should name the variable: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseMaxEventBytes(%q) error: %v", tt.value, err)
			}
			if got != tt.want {
				t.Fatalf("ParseMaxEventBytes(%q) = %d, want %d", tt.value, got, tt.want)
			}
		})
	}
}

// TestLoadInvalidMaxEventBytesReturnsError pins the invalid MAX_EVENT_BYTES
// contract: Load RETURNS an error naming the variable and its bound, logs
// nothing, and never treats zero as unlimited. Decimal units and an oversized
// human-readable size are rejected just like their numeric equivalents.
func TestLoadInvalidMaxEventBytesReturnsError(t *testing.T) {
	for _, value := range []string{"0", "0B", "-1", "abc", "1.5", "256KB", "2MiB", "1048577"} {
		t.Run(value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("MAX_EVENT_BYTES", value)

			logger, buf := testLogger()
			_, err := Load(logger)
			if err == nil {
				t.Fatalf("Load returned nil error for invalid MAX_EVENT_BYTES=%q; want an error", value)
			}
			if !strings.Contains(err.Error(), "MAX_EVENT_BYTES") {
				t.Fatalf("error %q does not name MAX_EVENT_BYTES", err)
			}
			if buf.Len() != 0 {
				t.Fatalf("Load logged %q for a returned config error; want no fatal log", buf.String())
			}
		})
	}
}

// TestLoadHotReloadDefault pins that HOT_RELOAD is opt-out by default: the
// variable truly UNSET and an explicitly EMPTY value both resolve to false.
func TestLoadHotReloadDefault(t *testing.T) {
	setRequiredEnv(t)

	t.Setenv("HOT_RELOAD", "")
	os.Unsetenv("HOT_RELOAD")
	if cfg := mustLoad(t); cfg.HotReload {
		t.Fatalf("HotReload = true, want false when unset")
	}

	t.Setenv("HOT_RELOAD", "")
	if cfg := mustLoad(t); cfg.HotReload {
		t.Fatalf("HotReload = true, want false when empty")
	}
}

// TestLoadHotReloadExplicit pins that HOT_RELOAD resolves through Load for
// every strconv.ParseBool accepted form, including the compose-style "1".
func TestLoadHotReloadExplicit(t *testing.T) {
	tests := []struct {
		value string
		want  bool
	}{
		{"1", true},
		{"0", false},
		{"t", true},
		{"T", true},
		{"TRUE", true},
		{"true", true},
		{"True", true},
		{"f", false},
		{"F", false},
		{"FALSE", false},
		{"false", false},
		{"False", false},
	}
	for _, tt := range tests {
		t.Run(tt.value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("HOT_RELOAD", tt.value)
			cfg := mustLoad(t)
			if cfg.HotReload != tt.want {
				t.Fatalf("HotReload = %v, want %v for %q", cfg.HotReload, tt.want, tt.value)
			}
		})
	}
}

// TestParseBool exercises the shared boolean parser directly. It accepts every
// strconv.ParseBool form (trimmed); empty, non-boolean, and numeric-adjacent
// values error naming the variable. Load surfaces that error unchanged.
func TestParseBool(t *testing.T) {
	tests := []struct {
		name      string
		value     string
		want      bool
		wantError bool
	}{
		{"one", "1", true, false},
		{"zero", "0", false, false},
		{"lower true", "true", true, false},
		{"title true", "True", true, false},
		{"upper true", "TRUE", true, false},
		{"lower false", "false", false, false},
		{"trimmed true", " 1 ", true, false},
		{"empty rejected", "", false, true},
		{"whitespace rejected", "  ", false, true},
		{"non-boolean rejected", "yes", false, true},
		{"numeric two rejected", "2", false, true},
		{"negative rejected", "-1", false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseBool("HOT_RELOAD", tt.value)
			if tt.wantError {
				if err == nil {
					t.Fatalf("ParseBool(%q) = %v, nil; want error", tt.value, got)
				}
				if !strings.Contains(err.Error(), "HOT_RELOAD") {
					t.Fatalf("error should name the variable: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseBool(%q) error: %v", tt.value, err)
			}
			if got != tt.want {
				t.Fatalf("ParseBool(%q) = %v, want %v", tt.value, got, tt.want)
			}
		})
	}
}

// TestLoadInvalidHotReloadReturnsError pins the invalid HOT_RELOAD contract:
// Load RETURNS an error naming the variable and its boolean requirement, and
// logs nothing, so a typo fails startup instead of silently coercing.
func TestLoadInvalidHotReloadReturnsError(t *testing.T) {
	for _, value := range []string{"yes", "2", "-1", "on", "off"} {
		t.Run(value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("HOT_RELOAD", value)

			logger, buf := testLogger()
			_, err := Load(logger)
			if err == nil {
				t.Fatalf("Load returned nil error for invalid HOT_RELOAD=%q; want an error", value)
			}
			for _, want := range []string{"HOT_RELOAD", "boolean"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not mention %q", err, want)
				}
			}
			if buf.Len() != 0 {
				t.Fatalf("Load logged %q for a returned config error; want no fatal log", buf.String())
			}
		})
	}
}

// TestLoadDatabaseURI pins the narrow DB-only loader the administrative CLI
// commands use: it returns DATABASE_URI's value and fails with a clear,
// variable-naming error when it is missing (without requiring any REDIS_*).
func TestLoadDatabaseURI(t *testing.T) {
	t.Setenv("DATABASE_URI", "postgres://relay:relay@localhost:5432/relay?sslmode=disable")
	dsn, err := LoadDatabaseURI()
	if err != nil || dsn != "postgres://relay:relay@localhost:5432/relay?sslmode=disable" {
		t.Fatalf("LoadDatabaseURI = (%q, %v), want the configured DSN", dsn, err)
	}

	t.Setenv("DATABASE_URI", "")
	if _, err := LoadDatabaseURI(); err == nil || !strings.Contains(err.Error(), "DATABASE_URI") {
		t.Fatalf("LoadDatabaseURI with no DATABASE_URI = %v, want an error naming DATABASE_URI", err)
	}
}

// TestLoadRejectsLegacyDatabaseURLWhenDatabaseURIUnset pins the URI migration
// boundary: a legacy DATABASE_URL value does not satisfy Load's required
// DATABASE_URI. With every other required variable present, DATABASE_URI empty,
// and DATABASE_URL populated, Load must return the required-variable error
// naming DATABASE_URI — it never resolves, parses, or echoes the legacy alias.
func TestLoadRejectsLegacyDatabaseURLWhenDatabaseURIUnset(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("DATABASE_URI", "")
	const legacy = "postgres://legacy:legacy@db.example.com:5432/relay?sslmode=disable"
	t.Setenv("DATABASE_URL", legacy)

	logger, buf := testLogger()
	cfg, err := Load(logger)
	if err == nil {
		t.Fatal("Load with only legacy DATABASE_URL set = nil error; want an error naming DATABASE_URI")
	}
	if !strings.Contains(err.Error(), "DATABASE_URI") {
		t.Fatalf("error %q does not name DATABASE_URI", err)
	}
	if !strings.Contains(err.Error(), "not set") {
		t.Fatalf("error %q missing 'not set'", err)
	}
	if strings.Contains(err.Error(), legacy) || strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("error %q echoes the legacy DATABASE_URL; the required-variable path must name only DATABASE_URI", err)
	}
	if cfg.DatabaseURI != "" {
		t.Fatalf("DatabaseURI = %q; Load must not resolve the legacy DATABASE_URL alias", cfg.DatabaseURI)
	}
	if buf.Len() != 0 {
		t.Fatalf("Load logged %q for a returned config error; want no fatal log", buf.String())
	}
}

// TestLoadPreservesDatabaseURIVerbatim pins that Load only RESOLVES the
// required variable and never parses, normalizes, or rewrites the DSN: both
// supported PostgreSQL forms — the postgres:// URL and the pgx keyword/value
// DSN (quoting and inner spaces included) — reach Config.DatabaseURI
// byte-for-byte for state.Open to hand to the pgx driver unchanged.
func TestLoadPreservesDatabaseURIVerbatim(t *testing.T) {
	cases := []struct {
		name string
		uri  string
	}{
		{
			name: "postgres URL",
			uri:  "postgres://relay:s3cret@db.example.com:5433/relay?sslmode=require&application_name=relay",
		},
		{
			name: "pgx keyword value DSN",
			uri:  "host=db.example.com port=5433 dbname=relay user=relay password='s3 cr3t/with:specials' sslmode=require",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("DATABASE_URI", tc.uri)

			cfg := mustLoad(t)
			if cfg.DatabaseURI != tc.uri {
				t.Fatalf("DatabaseURI = %q, want verbatim %q", cfg.DatabaseURI, tc.uri)
			}
		})
	}
}

// TestLoadPythonZuvloopDefault pins that PYTHON_ZUVLOOP is opt-in by default
// (the standard asyncio loop): the variable truly UNSET and an explicitly
// EMPTY value both resolve to false, so no image installs an extra package.
func TestLoadPythonZuvloopDefault(t *testing.T) {
	setRequiredEnv(t)

	t.Setenv("PYTHON_ZUVLOOP", "")
	os.Unsetenv("PYTHON_ZUVLOOP")
	if cfg := mustLoad(t); cfg.PythonZuvloop {
		t.Fatalf("PythonZuvloop = true, want false when unset")
	}

	t.Setenv("PYTHON_ZUVLOOP", "")
	if cfg := mustLoad(t); cfg.PythonZuvloop {
		t.Fatalf("PythonZuvloop = true, want false when empty")
	}
}

// TestLoadPythonZuvloopExplicit pins that PYTHON_ZUVLOOP resolves through Load
// for every strconv.ParseBool accepted form, including the compose-style "1"
// and the case variants of true/false, matching the documented boolean row.
func TestLoadPythonZuvloopExplicit(t *testing.T) {
	tests := []struct {
		value string
		want  bool
	}{
		{"1", true},
		{"0", false},
		{"t", true},
		{"T", true},
		{"TRUE", true},
		{"true", true},
		{"True", true},
		{"f", false},
		{"F", false},
		{"FALSE", false},
		{"false", false},
		{"False", false},
		{" 1 ", true},
	}
	for _, tt := range tests {
		t.Run(tt.value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("PYTHON_ZUVLOOP", tt.value)
			cfg := mustLoad(t)
			if cfg.PythonZuvloop != tt.want {
				t.Fatalf("PythonZuvloop = %v, want %v for %q", cfg.PythonZuvloop, tt.want, tt.value)
			}
		})
	}
}

// TestLoadInvalidPythonZuvloopReturnsError pins the invalid PYTHON_ZUVLOOP
// contract: Load RETURNS an error naming the variable and its boolean
// requirement, and logs nothing, so a typo fails startup instead of silently
// coercing.
func TestLoadInvalidPythonZuvloopReturnsError(t *testing.T) {
	for _, value := range []string{"yes", "2", "-1", "on", "off"} {
		t.Run(value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("PYTHON_ZUVLOOP", value)

			logger, buf := testLogger()
			_, err := Load(logger)
			if err == nil {
				t.Fatalf("Load returned nil error for invalid PYTHON_ZUVLOOP=%q; want an error", value)
			}
			for _, want := range []string{"PYTHON_ZUVLOOP", "boolean"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not mention %q", err, want)
				}
			}
			if buf.Len() != 0 {
				t.Fatalf("Load logged %q for a returned config error; want no fatal log", buf.String())
			}
		})
	}
}

// TestParsePositiveSeconds exercises the shared positive-seconds parser used
// for the zuvloop slow-callback threshold. It accepts a trimmed finite decimal
// number and rejects empty, zero, negative, NaN, infinite, and malformed
// values, naming the variable in every error.
func TestParsePositiveSeconds(t *testing.T) {
	tests := []struct {
		name      string
		value     string
		want      float64
		wantError bool
	}{
		{"empty rejected", "", 0, true},
		{"whitespace rejected", "  ", 0, true},
		{"valid default", "0.1", 0.1, false},
		{"valid integer", "2", 2, false},
		{"valid fraction", "0.05", 0.05, false},
		{"trimmed valid", " 1.5 ", 1.5, false},
		{"exponent valid", "1e-3", 0.001, false},
		{"zero rejected", "0", 0, true},
		{"negative rejected", "-0.1", 0, true},
		{"NaN rejected", "NaN", 0, true},
		{"positive infinity rejected", "Inf", 0, true},
		{"negative infinity rejected", "-Inf", 0, true},
		{"malformed rejected", "bogus", 0, true},
		{"duration syntax rejected", "100ms", 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParsePositiveSeconds("PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION", tt.value)
			if tt.wantError {
				if err == nil {
					t.Fatalf("ParsePositiveSeconds(%q) = %v, nil; want error", tt.value, got)
				}
				if !strings.Contains(err.Error(), "PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION") {
					t.Fatalf("error should name the variable: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParsePositiveSeconds(%q) error: %v", tt.value, err)
			}
			if got != tt.want {
				t.Fatalf("ParsePositiveSeconds(%q) = %v, want %v", tt.value, got, tt.want)
			}
		})
	}
}

// TestLoadPythonZuvloopSlowCallbackDefaults pins the zuvloop slow-callback
// baseline defaults: an unset or empty duration is 0.1 seconds and the CPU
// time flag is off. These defaults are validated/resolved even when
// PYTHON_ZUVLOOP is disabled, but only an eligible invocation image receives
// them.
func TestLoadPythonZuvloopSlowCallbackDefaults(t *testing.T) {
	setRequiredEnv(t)

	unsetConfigEnvForTest(t, "PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION")
	unsetConfigEnvForTest(t, "PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME")
	cfg := mustLoad(t)
	if cfg.PythonZuvloopSlowCallbackDuration != DefaultPythonZuvloopSlowCallbackDuration {
		t.Fatalf("duration = %v, want %v", cfg.PythonZuvloopSlowCallbackDuration, DefaultPythonZuvloopSlowCallbackDuration)
	}
	if cfg.PythonZuvloopSlowCallbackCPU {
		t.Fatal("CPU time = true, want false when unset")
	}

	t.Setenv("PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION", "")
	t.Setenv("PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME", "")
	cfg = mustLoad(t)
	if cfg.PythonZuvloopSlowCallbackDuration != DefaultPythonZuvloopSlowCallbackDuration {
		t.Fatalf("duration with empty env = %v, want %v", cfg.PythonZuvloopSlowCallbackDuration, DefaultPythonZuvloopSlowCallbackDuration)
	}
	if cfg.PythonZuvloopSlowCallbackCPU {
		t.Fatal("CPU time with empty env = true, want false")
	}
}

// TestLoadPythonZuvloopSlowCallbackExplicit pins explicit values through Load,
// including every ParseBool form for the CPU flag.
func TestLoadPythonZuvloopSlowCallbackExplicit(t *testing.T) {
	for _, tt := range []struct {
		name  string
		value string
		want  bool
	}{
		{"compose true", "1", true},
		{"compose false", "0", false},
		{"lower true", "true", true},
		{"lower false", "false", false},
		{"upper true", "TRUE", true},
		{"upper false", "FALSE", false},
		{"mixed true", "True", true},
		{"trimmed true", " 1 ", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION", "0.05")
			t.Setenv("PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME", tt.value)
			cfg := mustLoad(t)
			if cfg.PythonZuvloopSlowCallbackDuration != 0.05 {
				t.Errorf("duration = %v, want 0.05", cfg.PythonZuvloopSlowCallbackDuration)
			}
			if cfg.PythonZuvloopSlowCallbackCPU != tt.want {
				t.Errorf("CPU time = %v, want %v for %q", cfg.PythonZuvloopSlowCallbackCPU, tt.want, tt.value)
			}
		})
	}
}

// TestLoadInvalidPythonZuvloopSlowCallbackReturnsError pins that invalid
// worker-level values fail startup with an error naming the variable and its
// accepted form; Load logs nothing for a returned configuration error.
func TestLoadInvalidPythonZuvloopSlowCallbackReturnsError(t *testing.T) {
	// The slow-callback values are validated at startup even when zuvloop is
	// disabled, so a typo fails loudly instead of lingering unseen.
	t.Setenv("PYTHON_ZUVLOOP", "false")

	for _, value := range []string{"bogus", "0", "-0.1", "NaN", "Inf", "-Inf", "100ms"} {
		t.Run("duration="+value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION", value)

			logger, buf := testLogger()
			_, err := Load(logger)
			if err == nil {
				t.Fatalf("Load returned nil error for invalid duration %q", value)
			}
			for _, want := range []string{"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION", "finite positive"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not mention %q", err, want)
				}
			}
			if buf.Len() != 0 {
				t.Fatalf("Load logged %q for a returned config error; want no fatal log", buf.String())
			}
		})
	}

	for _, value := range []string{"yes", "2", "on", "off"} {
		t.Run("cpu="+value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME", value)

			logger, buf := testLogger()
			_, err := Load(logger)
			if err == nil {
				t.Fatalf("Load returned nil error for invalid CPU flag %q", value)
			}
			for _, want := range []string{"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME", "boolean"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not mention %q", err, want)
				}
			}
			if buf.Len() != 0 {
				t.Fatalf("Load logged %q for a returned config error; want no fatal log", buf.String())
			}
		})
	}
}

// unsetEnv unsets key for the duration of the test and restores its previous
// value (or absence) on cleanup. t.Setenv cannot model an OMITTED variable
// because it always sets one, so this helper keeps omitted and empty
// environment values distinguishable in tests.
func unsetConfigEnvForTest(t *testing.T, key string) {
	t.Helper()
	prev, existed := os.LookupEnv(key)
	if err := os.Unsetenv(key); err != nil {
		t.Fatalf("unset %s: %v", key, err)
	}
	t.Cleanup(func() {
		if existed {
			_ = os.Setenv(key, prev)
			return
		}
		_ = os.Unsetenv(key)
	})
}

func TestParseServiceAddress(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    string
		wantErr string
	}{
		{name: "empty disables", value: "", want: ""},
		{name: "whitespace disables", value: "  ", want: ""},
		{name: "ipv4 canonical", value: "10.0.0.1", want: "10.0.0.1"},
		{name: "ipv4 loopback", value: "127.0.0.1", want: "127.0.0.1"},
		{name: "ipv6 canonical", value: "2001:0db8::1", want: "2001:db8::1"},
		{name: "ipv6 loopback", value: "::1", want: "::1"},
		{name: "link local ipv4", value: "169.254.10.1", want: "169.254.10.1"},
		{name: "hostname rejected", value: "relay.example.com", wantErr: "IPv4 or IPv6"},
		{name: "ipv4 wildcard rejected", value: "0.0.0.0", wantErr: "wildcard"},
		{name: "ipv6 wildcard rejected", value: "::", wantErr: "wildcard"},
		{name: "multicast rejected", value: "224.0.0.1", wantErr: "multicast"},
		{name: "ipv4 broadcast rejected", value: "255.255.255.255", wantErr: "unicast"},
		{name: "mapped ipv6 rejected", value: "::ffff:10.0.0.1", wantErr: "IPv4-mapped"},
		{name: "zone rejected", value: "fe80::1%eth0", wantErr: "zone-scoped"},
		{name: "port rejected", value: "10.0.0.1:80", wantErr: "IPv4 or IPv6"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseServiceAddress("SERVICE_BIND_ADDR", tc.value)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("ParseServiceAddress(%q) error = %v, want containing %q",
						tc.value, err, tc.wantErr)
				}
				for _, want := range []string{"SERVICE_BIND_ADDR", tc.value} {
					if !strings.Contains(err.Error(), want) {
						t.Fatalf("error %q does not name %q", err, want)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseServiceAddress(%q): %v", tc.value, err)
			}
			if got != tc.want {
				t.Fatalf("ParseServiceAddress(%q) = %q, want %q", tc.value, got, tc.want)
			}
		})
	}
}

func TestParseServicePublicationDefaultsAndValidation(t *testing.T) {
	tests := []struct {
		name      string
		bind      string
		advertise string
		wantBind  string
		wantAdv   string
		wantErr   string
	}{
		{
			name: "both omitted disables publication",
		},
		{
			name:     "bind only defaults advertise",
			bind:     "10.0.0.1",
			wantBind: "10.0.0.1",
			wantAdv:  "10.0.0.1",
		},
		{
			name:      "explicit advertise",
			bind:      "10.0.0.1",
			advertise: "203.0.113.7",
			wantBind:  "10.0.0.1",
			wantAdv:   "203.0.113.7",
		},
		{
			name:     "empty advertise inherits bind",
			bind:     "10.0.0.1",
			wantBind: "10.0.0.1",
			wantAdv:  "10.0.0.1",
		},
		{
			name:      "whitespace advertise inherits bind",
			bind:      "10.0.0.1",
			advertise: "   ",
			wantBind:  "10.0.0.1",
			wantAdv:   "10.0.0.1",
		},
		{
			name:      "advertise without bind rejected",
			advertise: "10.0.0.1",
			wantErr:   "requires SERVICE_BIND_ADDR",
		},
		{
			name: "empty advertise without bind is allowed",
		},
		{
			name:      "whitespace advertise without bind is allowed",
			advertise: "  ",
		},
		{
			name:    "invalid bind rejected",
			bind:    "0.0.0.0",
			wantErr: "wildcard",
		},
		{
			name:      "invalid advertise rejected",
			bind:      "10.0.0.1",
			advertise: "relay.example.com",
			wantErr:   "IPv4 or IPv6",
		},
		{
			name:     "ipv6 values canonicalized",
			bind:     "2001:0db8::1",
			wantBind: "2001:db8::1",
			wantAdv:  "2001:db8::1",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bind, advertise, err := parseServicePublication(
				tc.bind, tc.advertise)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %v, want containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseServicePublication: %v", err)
			}
			if bind != tc.wantBind || advertise != tc.wantAdv {
				t.Fatalf("got bind=%q advertise=%q, want %q/%q",
					bind, advertise, tc.wantBind, tc.wantAdv)
			}
		})
	}
}

func TestLoadServicePublicationDefaultsAdvertiseToBind(t *testing.T) {
	unsetConfigEnvForTest(t, "SERVICE_BIND_ADDR")
	unsetConfigEnvForTest(t, "SERVICE_ADVERTISE_ADDR")

	bind, advertise, err := LoadServicePublication()
	if err != nil || bind != "" || advertise != "" {
		t.Fatalf("disabled publication = %q/%q/%v, want empty/empty/nil", bind, advertise, err)
	}

	t.Setenv("SERVICE_BIND_ADDR", "127.0.0.1")
	bind, advertise, err = LoadServicePublication()
	if err != nil || bind != "127.0.0.1" || advertise != "127.0.0.1" {
		t.Fatalf("omitted advertise = %q/%q/%v, want 127.0.0.1 twice", bind, advertise, err)
	}

	t.Setenv("SERVICE_ADVERTISE_ADDR", "")
	bind, advertise, err = LoadServicePublication()
	if err != nil || bind != "127.0.0.1" || advertise != "127.0.0.1" {
		t.Fatalf("explicit empty advertise = %q/%q/%v, want bind twice", bind, advertise, err)
	}

	t.Setenv("SERVICE_ADVERTISE_ADDR", "   ")
	bind, advertise, err = LoadServicePublication()
	if err != nil || bind != "127.0.0.1" || advertise != "127.0.0.1" {
		t.Fatalf("whitespace advertise = %q/%q/%v, want bind twice", bind, advertise, err)
	}

	t.Setenv("SERVICE_ADVERTISE_ADDR", "10.0.0.9")
	bind, advertise, err = LoadServicePublication()
	if err != nil || bind != "127.0.0.1" || advertise != "10.0.0.9" {
		t.Fatalf("explicit advertise = %q/%q/%v", bind, advertise, err)
	}
}

// TestLoadResolvesServicePublication pins how publication settings reach the
// worker Config: unset or explicitly empty SERVICE_BIND_ADDR disables
// publication entirely, and an omitted, empty, or whitespace-only advertise
// address defaults to the bind address.
func TestLoadResolvesServicePublication(t *testing.T) {
	setRequiredEnv(t)
	unsetConfigEnvForTest(t, "SERVICE_BIND_ADDR")
	unsetConfigEnvForTest(t, "SERVICE_ADVERTISE_ADDR")

	cfg := mustLoad(t)
	if cfg.ServiceBindAddr != "" || cfg.ServiceAdvertiseAddr != "" {
		t.Fatalf("omitted publication = %q/%q, want empty/empty",
			cfg.ServiceBindAddr, cfg.ServiceAdvertiseAddr)
	}

	t.Setenv("SERVICE_BIND_ADDR", "")
	cfg = mustLoad(t)
	if cfg.ServiceBindAddr != "" || cfg.ServiceAdvertiseAddr != "" {
		t.Fatalf("explicit empty bind = %q/%q, want publication disabled",
			cfg.ServiceBindAddr, cfg.ServiceAdvertiseAddr)
	}

	t.Setenv("SERVICE_BIND_ADDR", "127.0.0.1")
	cfg = mustLoad(t)
	if cfg.ServiceBindAddr != "127.0.0.1" || cfg.ServiceAdvertiseAddr != "127.0.0.1" {
		t.Fatalf("omitted advertise = %q/%q, want 127.0.0.1 twice",
			cfg.ServiceBindAddr, cfg.ServiceAdvertiseAddr)
	}

	t.Setenv("SERVICE_ADVERTISE_ADDR", "")
	cfg = mustLoad(t)
	if cfg.ServiceBindAddr != "127.0.0.1" || cfg.ServiceAdvertiseAddr != "127.0.0.1" {
		t.Fatalf("explicit empty advertise = %q/%q, want bind twice",
			cfg.ServiceBindAddr, cfg.ServiceAdvertiseAddr)
	}

	t.Setenv("SERVICE_ADVERTISE_ADDR", "   ")
	cfg = mustLoad(t)
	if cfg.ServiceBindAddr != "127.0.0.1" || cfg.ServiceAdvertiseAddr != "127.0.0.1" {
		t.Fatalf("whitespace advertise = %q/%q, want bind twice",
			cfg.ServiceBindAddr, cfg.ServiceAdvertiseAddr)
	}

	t.Setenv("SERVICE_ADVERTISE_ADDR", "2001:0db8::9")
	cfg = mustLoad(t)
	if cfg.ServiceAdvertiseAddr != "2001:db8::9" {
		t.Fatalf("advertise = %q, want the canonical IPv6 address", cfg.ServiceAdvertiseAddr)
	}
}

// TestLoadRejectsInvalidServicePublication pins startup failing closed on an
// unusable publication configuration: a wildcard or hostname bind must never
// widen publication, and an advertise address without a bind would advertise
// nothing reachable.
func TestLoadRejectsInvalidServicePublication(t *testing.T) {
	tests := []struct {
		name      string
		bind      string
		advertise string
		wantErr   string
	}{
		{name: "wildcard bind", bind: "0.0.0.0", wantErr: "SERVICE_BIND_ADDR"},
		{name: "ipv6 wildcard bind", bind: "::", wantErr: "SERVICE_BIND_ADDR"},
		{name: "hostname bind", bind: "relay.example.com", wantErr: "SERVICE_BIND_ADDR"},
		{name: "advertise without bind", advertise: "10.0.0.1", wantErr: "SERVICE_ADVERTISE_ADDR"},
		{
			name: "invalid advertise", bind: "10.0.0.1", advertise: "0.0.0.0",
			wantErr: "SERVICE_ADVERTISE_ADDR",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			setRequiredEnv(t)
			unsetConfigEnvForTest(t, "SERVICE_BIND_ADDR")
			unsetConfigEnvForTest(t, "SERVICE_ADVERTISE_ADDR")
			t.Setenv("SERVICE_BIND_ADDR", tc.bind)
			if tc.advertise != "" {
				t.Setenv("SERVICE_ADVERTISE_ADDR", tc.advertise)
			}
			_, err := Load(discardLogger())
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Load error = %v, want one naming %s", err, tc.wantErr)
			}
		})
	}
}

// TestLoadServicePublicationRejectsInvalidEnvironment covers the
// administrative loader behind `relay app inspect`: unusable environment values
// must surface as errors, never as effective configuration to render.
func TestLoadServicePublicationRejectsInvalidEnvironment(t *testing.T) {
	unsetConfigEnvForTest(t, "SERVICE_ADVERTISE_ADDR")

	t.Setenv("SERVICE_BIND_ADDR", "0.0.0.0")
	if _, _, err := LoadServicePublication(); err == nil ||
		!strings.Contains(err.Error(), "SERVICE_BIND_ADDR") {
		t.Fatalf("LoadServicePublication with wildcard bind error = %v, want one naming SERVICE_BIND_ADDR", err)
	}

	t.Setenv("SERVICE_BIND_ADDR", "127.0.0.1")
	t.Setenv("SERVICE_ADVERTISE_ADDR", "relay.example.com")
	if _, _, err := LoadServicePublication(); err == nil ||
		!strings.Contains(err.Error(), "SERVICE_ADVERTISE_ADDR") {
		t.Fatalf("LoadServicePublication with hostname advertise error = %v, want one naming SERVICE_ADVERTISE_ADDR", err)
	}
}

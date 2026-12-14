package testutil

import (
	"context"
	"errors"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/client"
	"github.com/redis/go-redis/v9"
)

// TestRedisURI returns the Redis URI the integration suites use, from
// TEST_REDIS_URI. The variable must be set explicitly; there is no default
// endpoint. The test environments use the URL form (redis://host:port).
func TestRedisURI(t *testing.T) string {
	t.Helper()
	return RequireEnv(t, "TEST_REDIS_URI")
}

// RequireRedisOptions resolves TEST_REDIS_URI into go-redis options, failing
// the test when it is malformed instead of handing an unparsed URI to a client.
// Fixtures that need the options themselves (to open short-lived connections
// beside a long-lived one) use it instead of RequireRedis, which owns a single
// client. Diagnostics name only the server, never URL credentials.
func RequireRedisOptions(t *testing.T) *redis.Options {
	t.Helper()
	addr := TestRedisURI(t)
	opts, err := ParseRedisOptions(addr)
	if err != nil {
		t.Fatalf(
			"redis integration test requires a valid Redis URI at %s "+
				"(from TEST_REDIS_URI): %v",
			redisEndpoint(addr),
			err,
		)
	}
	return opts
}

// ParseRedisOptions parses a test Redis URI into go-redis options. The test
// environments use the URL form, while the plain host:port form stays accepted.
// A malformed DSN is reported without echoing credentials.
func ParseRedisOptions(uri string) (*redis.Options, error) {
	if strings.HasPrefix(uri, "redis://") || strings.HasPrefix(uri, "rediss://") {
		opts, err := redis.ParseURL(uri)
		if err != nil {
			return nil, errors.New("redis: invalid TEST_REDIS_URI DSN (credentials not shown)")
		}
		return opts, nil
	}
	return &redis.Options{Addr: uri}, nil
}

// RequireRedis fails the test when the test Redis (TEST_REDIS_URI) is not
// reachable, instead of skipping: the integration suites that use it are
// meaningless without real Redis state. TEST_REDIS_URI must be set explicitly;
// it accepts a host:port address or a redis:// / rediss:// URL, and the test
// environments use the URL form. Diagnostics name only the server, never URL
// credentials. The client is closed via t.Cleanup.
func RequireRedis(t *testing.T) *redis.Client {
	t.Helper()
	opts := RequireRedisOptions(t)
	cli := redis.NewClient(opts)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cli.Ping(ctx).Err(); err != nil {
		_ = cli.Close()
		t.Fatalf(
			"redis integration test requires a reachable Redis at %s "+
				"(from TEST_REDIS_URI); start Redis and point "+
				"TEST_REDIS_URI at it (ping: %s)",
			redisEndpoint(opts.Addr),
			redactEndpointCredentials(err.Error()),
		)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// redisEndpoint names the configured Redis server without URL credentials. A
// plain host:port is shown as-is; redis:// and rediss:// forms report only the
// host. The test environments use the URL form.
func redisEndpoint(addr string) string {
	if !strings.HasPrefix(addr, "redis://") &&
		!strings.HasPrefix(addr, "rediss://") {
		// A malformed plain address with userinfo would otherwise put the
		// credentials in the failure message; it is not a supported form.
		if strings.Contains(addr, "@") {
			return "the configured Redis server"
		}
		return addr
	}
	u, err := url.Parse(addr)
	if err != nil || u.Host == "" {
		return "the configured Redis server"
	}
	return u.Host
}

// endpointUserinfo matches the credentials in any scheme://user:pass@host
// fragment. Driver errors can quote the endpoint verbatim, so diagnostics must
// scrub them before printing.
var endpointUserinfo = regexp.MustCompile(
	`([a-zA-Z][a-zA-Z0-9+.-]*://)[^\s@]*@`,
)

// redactEndpointCredentials removes URL userinfo from diagnostic text without
// disturbing the rest of a driver error.
func redactEndpointCredentials(text string) string {
	return endpointUserinfo.ReplaceAllString(text, "$1")
}

// RequireDocker fails the test immediately when the Docker Engine API daemon
// cannot be reached via client.FromEnv (DOCKER_HOST, the socket, and a socket
// proxy are all respected). Integration tests fundamentally require Docker;
// missing infrastructure fails rather than skips. The client is closed via
// t.Cleanup.
func RequireDocker(t *testing.T) *client.Client {
	t.Helper()
	cli, err := client.New(client.FromEnv)
	if err != nil {
		t.Fatalf(
			"docker integration test requires a Docker daemon reachable via "+
				"DOCKER_HOST or the local socket (client: %s)",
			redactEndpointCredentials(err.Error()),
		)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := cli.Ping(ctx, client.PingOptions{}); err != nil {
		_ = cli.Close()
		t.Fatalf(
			"docker integration test requires a reachable Docker daemon via "+
				"DOCKER_HOST or the local socket; start Docker or point DOCKER_HOST "+
				"at a running daemon (ping: %s)",
			redactEndpointCredentials(err.Error()),
		)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

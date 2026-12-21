// Package redisopts resolves the Redis address forms Relay accepts.
//
// It is a leaf package so the Redis backend and test fixtures can share the
// scheme-vs-plain-address parsing without importing the backend, which would
// create an import cycle through the backend's tests.
package redisopts

import (
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"
)

// Parse resolves a plain host:port address or a redis:// / rediss:// URL into
// go-redis options. A malformed URL is reported without echoing credentials;
// variable names the configuration setting in that redacted error.
func Parse(address, variable string) (*redis.Options, error) {
	if strings.HasPrefix(address, "redis://") || strings.HasPrefix(address, "rediss://") {
		opts, err := redis.ParseURL(address)
		if err != nil {
			// redis.ParseURL echoes the full URL, including credentials, so its
			// error must be replaced rather than wrapped.
			return nil, fmt.Errorf("redis: invalid %s DSN (credentials not shown)", variable)
		}
		return opts, nil
	}
	return &redis.Options{Addr: address}, nil
}

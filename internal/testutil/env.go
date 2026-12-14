package testutil

import (
	"os"
	"testing"
)

// RequireEnv returns key's value, failing the test when it is unset or empty.
// Integration dependency URIs have no implicit defaults: a missing
// TEST_DATABASE_URI or TEST_REDIS_URI is a configuration error, not a reason to
// probe localhost.
func RequireEnv(t *testing.T, key string) string {
	t.Helper()
	value := os.Getenv(key)
	if value == "" {
		t.Fatalf("%s must be set explicitly for this test", key)
	}
	return value
}

package testutil

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// These focused tests pin the test-URI selection contract of TestDatabaseURI
// and TestRedisURI: each reads its *_TEST_URI variable exactly, concurrently
// set production variables never win selection, and an unset test variable
// fails the test instead of falling back to a production endpoint. The unset
// path ends in t.Fatalf, so it is observed by re-executing this test binary
// with a marker environment rather than by adding any seam to production code.

const uriChildMarker = "RELAY_TESTUTIL_URI_CHILD"

// withoutEnv returns env with every entry for key removed.
func withoutEnv(env []string, key string) []string {
	prefix := key + "="
	kept := make([]string, 0, len(env))
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			continue
		}
		kept = append(kept, entry)
	}
	return kept
}

// TestTestDatabaseURISelectsExactTestVariable pins exact selection: with
// TEST_DATABASE_URI and production decoys all set, the test variable's value
// is returned byte-for-byte.
func TestTestDatabaseURISelectsExactTestVariable(t *testing.T) {
	const exact = "postgres://relay:pw@test-db.internal:5432/relay?sslmode=disable"
	t.Setenv("TEST_DATABASE_URI", exact)
	t.Setenv("DATABASE_URI", "postgres://production-decoy:5432/relay")
	t.Setenv("DATABASE_URL", "postgres://legacy-decoy:5432/relay")

	if got := TestDatabaseURI(t); got != exact {
		t.Fatalf("TestDatabaseURI = %q, want exactly TEST_DATABASE_URI %q", got, exact)
	}
}

// TestTestRedisURISelectsExactTestVariable pins exact selection for Redis: the
// production REDIS_URI never wins over TEST_REDIS_URI.
func TestTestRedisURISelectsExactTestVariable(t *testing.T) {
	const exact = "redis://test-redis.internal:6379/0"
	t.Setenv("TEST_REDIS_URI", exact)
	t.Setenv("REDIS_URI", "redis://production-decoy:6379")

	if got := TestRedisURI(t); got != exact {
		t.Fatalf("TestRedisURI = %q, want exactly TEST_REDIS_URI %q", got, exact)
	}
}

// TestTestDatabaseURIFailsWhenTestVariableUnset proves there is no production
// fallback: in a child process with TEST_DATABASE_URI removed and production
// decoys set, TestDatabaseURI must fail naming TEST_DATABASE_URI rather than
// returning a DATABASE_URI/DATABASE_URL value.
func TestTestDatabaseURIFailsWhenTestVariableUnset(t *testing.T) {
	if os.Getenv(uriChildMarker) == "database" {
		_ = TestDatabaseURI(t)
		t.Fatal("TestDatabaseURI returned without TEST_DATABASE_URI (fell back to a production variable)")
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestTestDatabaseURIFailsWhenTestVariableUnset$")
	cmd.Env = append(withoutEnv(os.Environ(), "TEST_DATABASE_URI"),
		uriChildMarker+"=database",
		"DATABASE_URI=postgres://production-decoy:5432/relay",
		"DATABASE_URL=postgres://legacy-decoy:5432/relay",
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("child TestDatabaseURI succeeded without TEST_DATABASE_URI; output:\n%s", out)
	}
	if !strings.Contains(string(out), "TEST_DATABASE_URI must be set explicitly for this test") {
		t.Fatalf("child failure does not name TEST_DATABASE_URI; output:\n%s", out)
	}
}

// TestTestRedisURIFailsWhenTestVariableUnset proves there is no production
// fallback for Redis either: with TEST_REDIS_URI removed and REDIS_URI set,
// TestRedisURI must fail naming TEST_REDIS_URI.
func TestTestRedisURIFailsWhenTestVariableUnset(t *testing.T) {
	if os.Getenv(uriChildMarker) == "redis" {
		_ = TestRedisURI(t)
		t.Fatal("TestRedisURI returned without TEST_REDIS_URI (fell back to REDIS_URI)")
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestTestRedisURIFailsWhenTestVariableUnset$")
	cmd.Env = append(withoutEnv(os.Environ(), "TEST_REDIS_URI"),
		uriChildMarker+"=redis",
		"REDIS_URI=redis://production-decoy:6379",
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("child TestRedisURI succeeded without TEST_REDIS_URI; output:\n%s", out)
	}
	if !strings.Contains(string(out), "TEST_REDIS_URI must be set explicitly for this test") {
		t.Fatalf("child failure does not name TEST_REDIS_URI; output:\n%s", out)
	}
}

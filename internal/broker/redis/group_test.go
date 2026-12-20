//go:build !integration && !e2e

package redis

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
)

// fakeGroupCreator records group bootstrap script inputs and returns a canned
// outcome, so group creation and BUSYGROUP semantics are unit-testable without
// Redis.
type fakeGroupCreator struct {
	stream, group, start string
	calls                int
	// err is the command error; nil means success.
	err error
}

func (f *fakeGroupCreator) Eval(_ context.Context, _ string, keys []string, args ...interface{}) *redis.Cmd {
	f.calls++
	f.stream = keys[0]
	f.group, f.start = args[0].(string), "0"
	if f.err != nil && strings.Contains(f.err.Error(), "BUSYGROUP") {
		return redis.NewCmdResult("existing:preserved-token", nil)
	}
	if f.err != nil {
		return redis.NewCmdResult("", f.err)
	}
	return redis.NewCmdResult("created:"+args[1].(string), nil)
}

// TestEnsureGroupBootstrapSemantics pins the single group bootstrap that
// Consumer.EnsureGroup and the worker's external-dependency preflight delegate
// to: it creates at position "0" with MKSTREAM and an atomic token, preserves
// the token on BUSYGROUP, and wraps any other error with both the group and the
// stream named.
func TestEnsureGroupBootstrapSemantics(t *testing.T) {
	t.Run("issues MKSTREAM at position 0", func(t *testing.T) {
		f := &fakeGroupCreator{}
		if err := EnsureGroup(context.Background(), f, "events", "workers"); err != nil {
			t.Fatalf("EnsureGroup = %v, want nil", err)
		}
		if f.calls != 1 {
			t.Fatalf("XGroupCreateMkStream calls = %d, want 1", f.calls)
		}
		if f.stream != "events" || f.group != "workers" || f.start != "0" {
			t.Fatalf("issued (%q, %q, %q), want (events, workers, 0)", f.stream, f.group, f.start)
		}
	})

	t.Run("BUSYGROUP is tolerated", func(t *testing.T) {
		f := &fakeGroupCreator{err: errors.New("BUSYGROUP Consumer Group name already exists")}
		outcome, token, err := EnsureGroupGeneration(context.Background(), f, "events", "workers")
		if err != nil {
			t.Fatalf("EnsureGroup(BUSYGROUP) = %v, want nil", err)
		}
		if outcome != GroupAlreadyExists || token != "preserved-token" {
			t.Fatalf("EnsureGroupGeneration(BUSYGROUP) = (%v, %q), want existing and preserved token", outcome, token)
		}
	})

	t.Run("genuine failure names group and stream", func(t *testing.T) {
		f := &fakeGroupCreator{err: errors.New("connection refused")}
		err := EnsureGroup(context.Background(), f, "events", "workers")
		if err == nil {
			t.Fatal("EnsureGroup genuine failure = nil, want an error")
		}
		for _, want := range []string{"workers", "events", "connection refused"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error %q does not mention %q", err, want)
			}
		}
	})
}

func TestEnsureGroupRotatesTokenBeforeCreatingAbsentGroup(t *testing.T) {
	checks := []struct {
		name  string
		token string
	}{
		{"stream type check", "local streamKind = redis.call('TYPE'"},
		{"group lookup", "redis.pcall('XINFO', 'GROUPS'"},
		{"existing-group branch", "if groupExists then"},
		{"fresh token write", "redis.call('SET', KEYS[2], ARGV[2])"},
		{"group creation", "redis.pcall('XGROUP', 'CREATE'"},
	}
	positions := make([]int, 0, len(checks))
	for _, check := range checks {
		position := strings.Index(EnsureGroupScript, check.token)
		if position < 0 {
			t.Fatalf("EnsureGroupScript is missing %s", check.name)
		}
		positions = append(positions, position)
	}
	for i := 1; i < len(positions); i++ {
		if positions[i] <= positions[i-1] {
			t.Fatalf("%s must follow %s in EnsureGroupScript", checks[i].name, checks[i-1].name)
		}
	}
}

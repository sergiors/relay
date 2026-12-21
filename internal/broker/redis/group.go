package redis

import (
	"context"
	_ "embed"
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"
)

// GroupCreator is the client seam for consumer-group bootstrap. The production
// Redis client and lightweight test doubles both satisfy it.
type GroupCreator interface {
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd
}

// EnsureGroupScript creates the group if absent and writes its opaque
// generation token atomically. It is exported so adapter tests can pin the
// command ordering of the authoritative script.
//
//go:embed lua/ensure_group.lua
var EnsureGroupScript string

//go:embed lua/repair_group_generation.lua
var repairGroupGenerationScript string

// GroupCreation reports what an ensure-group call observed. It lets the
// consumer-group recovery metric distinguish a group this process actually
// created from one another actor had already created (BUSYGROUP).
type GroupCreation int

const (
	// GroupCreated means XGROUP CREATE succeeded: the group did not exist.
	GroupCreated GroupCreation = iota
	// GroupAlreadyExists means Redis answered BUSYGROUP: the group was already
	// present, so nothing was created.
	GroupAlreadyExists
)

// EnsureGroup creates the consumer group if it does not exist, tolerating a
// group that already exists (BUSYGROUP). MKSTREAM creates the stream if
// needed; the group starts at "0", so its consumers see every entry already in
// the stream as well as new ones (not just new messages); a fresh group over
// an existing stream therefore replays the backlog. Group creation and its
// opaque fencing-token update are atomic; BUSYGROUP preserves the current token.
//
// It preserves the error-only bootstrap contract used by the worker's
// external-dependency preflight and by embedders.
func EnsureGroup(ctx context.Context, client GroupCreator, stream, group string) error {
	_, _, err := EnsureGroupGeneration(ctx, client, stream, group)
	return err
}

// EnsureGroupGeneration is EnsureGroup with the observed creation outcome and
// the current generation token, for callers that need to distinguish a created
// group from a pre-existing one. The Redis script is the single authoritative
// implementation.
func EnsureGroupGeneration(
	ctx context.Context,
	client GroupCreator,
	stream,
	group string,
) (GroupCreation, string, error) {
	token, err := NewOpaqueToken("consumer-group generation")
	if err != nil {
		return GroupCreated, "", err
	}
	result, err := client.Eval(ctx, EnsureGroupScript, []string{
		stream,
		GroupGenerationKey(stream, group),
	}, group, token).Text()
	if err != nil {
		return GroupCreated, "", fmt.Errorf(
			"create consumer group %q on stream %q: %w", group, stream, err)
	}
	created := strings.HasPrefix(result, "created:")
	existing := strings.HasPrefix(result, "existing:")
	if !created && !existing {
		return GroupCreated, "", fmt.Errorf("create consumer group %q on stream %q: malformed generation response", group, stream)
	}
	generation := strings.TrimPrefix(strings.TrimPrefix(result, "created:"), "existing:")
	if generation == "" {
		return GroupCreated, "", fmt.Errorf("create consumer group %q on stream %q: missing generation token", group, stream)
	}
	if created {
		return GroupCreated, generation, nil
	}
	return GroupAlreadyExists, generation, nil
}

// ReadGroupGeneration returns the group's current fencing token, repairing a
// missing token only after confirming the group exists. It never resets or
// recreates the group.
func ReadGroupGeneration(
	ctx context.Context,
	client *redis.Client,
	stream,
	group string,
) (string, error) {
	key := GroupGenerationKey(stream, group)
	token, err := client.Get(ctx, key).Result()
	if err == nil {
		if token != "" {
			return token, nil
		}
		return "", fmt.Errorf(
			"read consumer-group generation for %q on stream %q: empty token", group, stream,
		)
	}
	if err != redis.Nil {
		return "", fmt.Errorf(
			"read consumer-group generation for %q on stream %q: %w", group, stream, err,
		)
	}

	candidate, err := NewOpaqueToken("consumer-group generation")
	if err != nil {
		return "", err
	}
	token, err = client.Eval(
		ctx, repairGroupGenerationScript, []string{stream, key}, group, candidate,
	).Text()
	if err != nil {
		return "", fmt.Errorf(
			"repair consumer-group generation for %q on stream %q: %w", group, stream, err,
		)
	}
	if token == "" {
		return "", fmt.Errorf(
			"repair consumer-group generation for %q on stream %q: empty token", group, stream,
		)
	}
	return token, nil
}

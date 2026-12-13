package stream

import (
	"context"

	"github.com/redis/go-redis/v9"

	brokerredis "relay/internal/broker/redis"
)

// The consumer-group lifecycle, its generation-fencing token, and the persisted
// key grammar are Redis adapter concerns owned by internal/broker/redis. These
// aliases keep the consumer's internal seams readable without reimplementing
// the authoritative scripts or key formats.

type GroupCreation = brokerredis.GroupCreation

const (
	GroupCreated       = brokerredis.GroupCreated
	GroupAlreadyExists = brokerredis.GroupAlreadyExists
)

type groupCreator = brokerredis.GroupCreator

func ensureGroup(
	ctx context.Context,
	client groupCreator,
	stream,
	group string,
) (GroupCreation, string, error) {
	return brokerredis.EnsureGroupGeneration(ctx, client, stream, group)
}

func readGroupGeneration(ctx context.Context, client *redis.Client, stream, group string) (string, error) {
	return brokerredis.ReadGroupGeneration(ctx, client, stream, group)
}

func groupGenerationKey(stream, group string) string {
	return brokerredis.GroupGenerationKey(stream, group)
}

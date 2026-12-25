package redis

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"

	"relay/internal/delivery"
	"relay/internal/observability/metrics"
)

// reclaimLoop paces the recovery loop with a ticker so idle pending messages are
// re-delivered without busy-spinning.
func (c *Consumer) reclaimLoop(ctx context.Context, handler Handler) {
	ticker := time.NewTicker(c.reclaimInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.reclaimTick(ctx, handler)
		}
	}
}

// reclaimTick finds messages pending idle beyond MinPendingIdle, takes ownership
// of them for this consumer, and runs them through the shared processing path.
//
// XPendingExt (the full form) is used for the per-message retry count because
// XAUTOCLAIM (RESP2) does not return delivery counts; the retry counter must
// come from Redis (survives restarts), not from in-process state.
//
// Reclaim is message-ownership recovery only: it transfers idle pending messages
// to this consumer. Whether a transferred message's invocation is actually
// executed is decided later, at run time, from the invocation's persisted
// running/next-attempt deadline (see InvocationState.TryStart): a message whose
// invocation is still protected by an active attempt deadline or a retry backoff
// is skipped, so an in-flight handler on another replica is never run
// concurrently and a backoff is honored. MinPendingIdle remains a message-level
// recovery-pacing backstop; it never defines retry timing.
func (c *Consumer) reclaimTick(ctx context.Context, handler Handler) {
	gen := c.groupGeneration()
	pending, err := c.client.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: c.stream,
		Group:  c.group,
		Idle:   c.minPendingIdle,
		Start:  "-",
		End:    "+",
		Count:  c.count,
	}).Result()
	if err != nil {
		if handled, wait := c.handleGroupLoss(ctx, metrics.RedisOpPending, gen, err); handled {
			// The ticker paces the retry; waiting here only bounds a recovery
			// attempt, so the reclaim goroutine is never blocked beyond it.
			_ = waitContext(ctx, wait)
			return
		}
		// The recovery loop is paced by its own ticker, so it only feeds the
		// health state (transition-log + mark unhealthy) and does not run a
		// second backoff mechanism.
		recordRedisReadError(c.metrics, metrics.RedisOpPending, err)
		c.noteOutcome(err, c.backoff.Peek())
		return
	}
	c.noteOutcome(nil, 0)
	if len(pending) == 0 {
		// The same idle threshold gates XAUTOCLAIM and deleted-ID reports.
		return
	}
	byID := make(map[string]redis.XPendingExt, len(pending))
	for _, pe := range pending {
		byID[pe.ID] = pe
	}

	// XAUTOCLAIM atomically moves ownership of idle messages to this consumer
	// and returns the next cursor, so we walk the cursor space until done. An
	// empty page can still carry a non-terminal cursor and deleted IDs; process
	// those IDs before advancing or stopping.
	//
	// XAutoClaimWithDeleted runs the SAME XAUTOCLAIM command; go-redis only adds
	// reply parsing for the third (deleted-ids) array, which the plain variant
	// silently discards. Redis 7+ purges a PEL entry whose stream body was
	// already trimmed/XDEL'd and reports it there instead of claiming it, so on
	// the supported Redis that array is the ONLY place the missing-payload
	// anomaly is observable. A pre-7 server returns a 2-element reply; the
	// parsed deleted list is then empty, and the nil-values branch below stays
	// the defensive fallback for any shape that claims a body-less message.
	start := "0-0"
	for {
		if ctx.Err() != nil {
			return
		}
		gen := c.groupGeneration()
		groupToken, tokenErr := ReadGroupGeneration(ctx, c.client, c.stream, c.group)
		if tokenErr != nil {
			if handled, _ := c.handleGroupLoss(ctx, metrics.RedisOpAutoclaim, gen, tokenErr); handled {
				return
			}
			recordRedisReadError(c.metrics, metrics.RedisOpAutoclaim, tokenErr)
			c.noteOutcome(tokenErr, c.backoff.Peek())
			return
		}
		if c.freeSlots() == 0 {
			return
		}
		msgs, next, deletedIDs, err := c.client.XAutoClaimWithDeleted(ctx, &redis.XAutoClaimArgs{
			Stream:   c.stream,
			Group:    c.group,
			Consumer: c.consumer,
			MinIdle:  c.minPendingIdle,
			Start:    start,
			Count:    c.count,
		}).Result()
		if err != nil {
			if handled, _ := c.handleGroupLoss(ctx, metrics.RedisOpAutoclaim, gen, err); handled {
				// The group was recreated; the XAUTOCLAIM cursor belongs to the
				// vanished group, so stop this tick and start a fresh scan on the
				// next one.
				return
			}
			recordRedisReadError(c.metrics, metrics.RedisOpAutoclaim, err)
			c.noteOutcome(err, c.backoff.Peek())
			return
		}
		// Bind the generation captured before XAUTOCLAIM to the claimed batch: a
		// group recreation between the claim and completion must leave these
		// deliveries pending rather than acknowledging entries the recreated
		// group has not delivered.
		deliveryCtx := withDeliveryGroupGeneration(withDeliveryGeneration(ctx, gen), groupToken)
		// The server already purged these dangling PEL references as part of the
		// scan; there is nothing to ack. Surface each as missing-payload data
		// loss (no handler, no retry, no DLQ) exactly like the nil-values path.
		for _, id := range deletedIDs {
			c.clearMissingValueEntry(deliveryCtx, redis.XMessage{ID: id}, missingPayloadUnknownDeliveries, false)
		}
		for _, msg := range msgs {
			// A pending entry whose stream body is already gone (trimmed or
			// XDEL'd) is claimed with nil values by servers that do not purge
			// dangling PEL entries during XAUTOCLAIM. This is NOT successful
			// processing: there is no payload, so no handler can ever run and it
			// must not be counted as an ACK/DLQ outcome. Surface it loudly and
			// clear the dangling PEL reference (the server did NOT purge it, so
			// an XACK is needed to stop the recovery loop spinning on it).
			if msg.Values == nil {
				deliveries := missingPayloadUnknownDeliveries
				if pe, ok := byID[msg.ID]; ok {
					deliveries = pe.RetryCount
				}
				c.clearMissingValueEntry(deliveryCtx, msg, deliveries, true)
				continue
			}
			pe, ok := byID[msg.ID]
			var deliveryAttempt int64
			if ok {
				// byID comes from the XPENDING snapshot taken before XAUTOCLAIM.
				// XAUTOCLAIM increments the PEL delivery count, so this claim's
				// attempt is one past that pre-claim snapshot value.
				deliveryAttempt = pe.RetryCount + 1
			} else {
				// XAUTOCLAIM walks the whole PEL with a cursor, but byID comes
				// from a Count-truncated XPendingExt. Under backlog (more pending
				// than Count) messages beyond the window miss byID; recover the
				// TRUE pending entry with a targeted single-ID query so DLQ
				// accounting is never fabricated. On failure, skip this tick
				// (leave pending; retried next tick) rather than fabricating
				// attempt 1.
				gen := c.groupGeneration()
				entries, err := c.client.XPendingExt(ctx, &redis.XPendingExtArgs{
					Stream: c.stream, Group: c.group, Start: msg.ID, End: msg.ID, Count: 1,
				}).Result()
				if err != nil {
					if handled, _ := c.handleGroupLoss(ctx, metrics.RedisOpPending, gen, err); handled {
						return
					}
				}
				if err != nil || len(entries) == 0 {
					recordRedisReadError(c.metrics, metrics.RedisOpPending, err)
					c.log.Debug("Message: beyond reclaim window and pending lookup failed; skipping this tick",
						"message_id", msg.ID, "error", err)
					continue
				}
				pe = entries[0]
				// This targeted XPENDING runs after XAUTOCLAIM, so RetryCount
				// already includes this claim's increment.
				deliveryAttempt = pe.RetryCount
			}
			c.log.Debug("Reclaimed message",
				"message_id", msg.ID,
				"consumer", c.consumer,
				"idle", pe.Idle,
				"delivery_attempt", deliveryAttempt,
			)
			c.deliverClaimed(deliveryCtx, msg, deliveryAttempt, handler)
		}
		if next == "0-0" || next == start {
			// A repeated cursor cannot make progress; retry from the beginning
			// on the next tick.
			break
		}
		start = next
	}
}

// missingPayloadUnknownDeliveries is the sentinel passed to clearMissingValueEntry
// when the PEL delivery count is not known (a defensive guard that did not read
// XPENDING); the log then omits the count rather than reporting a fabricated
// zero.
const missingPayloadUnknownDeliveries = int64(-1)

// clearMissingValueEntry handles a message whose stream body no longer exists:
// XAUTOCLAIM claimed it with nil values, XAUTOCLAIM reported it in its purged
// deleted-id array, or a defensive caller observed it downstream. This is data
// loss that surfaced at recovery time, NOT successful processing: there is no
// payload to hand to a handler, so the entry is neither retried nor
// dead-lettered, and no handler attempt, retry, or DLQ entry is fabricated. It
// is surfaced explicitly with a high-signal Warn log and the missing_payload_total
// counter. When ack is true, the dangling PEL reference is cleared only if the
// atomic settlement check finds no unresolved or malformed invocation state.
// Otherwise it stays pending so cleanup cannot discard active work or an
// outstanding exhausted-invocation obligation.
//
// ack is false for ids the server already purged from the PEL during the scan:
// acking them is a no-op at best and misleading at worst, so it is skipped.
//
// deliveries is the Redis PEL delivery count when known
// (missingPayloadUnknownDeliveries otherwise), reported for diagnosis only; it
// is never converted into a handler attempt.
//
// Invocation state: once the dangling PEL reference is confirmed gone (ACKed
// here as settled, or already purged by the server during the scan) the message
// is no longer recoverable, so its state hash is switched to terminal
// retention. Without that, a persistent hash written for a body-less invocation
// would leak forever. When ack is true the ACK and the retention happen in ONE
// atomic script (ackAndRetainTerminal): a failed ACK leaves the marker
// PERSISTENT (no TTL), so the entry stays pending/recoverable and nothing
// expires — a leak is safer than dropping state a redelivery might still need.
// A non-settled ACK result (unread after a group recreation, a foreign PEL
// owner, or unknown because the body is gone with no proof the group passed
// the ID) writes no terminal state, so a still-replayable delivery cannot lose
// its state to a TTL. The unknown case may therefore leave a persistent hash
// that will never resolve; that leak is the accepted cost of never treating
// missing data as success. When ack is false there is no ACK to run, so the
// server-purged reference is retained via the non-XACK retainTerminal path.
func (c *Consumer) clearMissingValueEntry(
	ctx context.Context, msg redis.XMessage, deliveries int64, ack bool,
) {
	c.clearMissingValue(ctx, deliveryFromRedis(msg), deliveries, ack)
}

// clearMissingValue is the broker-neutral implementation shared by the Redis
// recovery path (clearMissingValueEntry) and the processing path. BodyMissing is
// the body-less signal; only ID is needed to clear the reference.
func (c *Consumer) clearMissingValue(
	ctx context.Context, msg delivery.Message, deliveries int64, ack bool,
) {
	c.metrics.Inc(metrics.MetricMissingPayload)
	attrs := []any{
		"message_id", msg.ID,
		"consumer", c.consumer,
	}
	if deliveries != missingPayloadUnknownDeliveries {
		attrs = append(attrs, "deliveries", deliveries)
	}
	c.log.Warn("Message: pending entry has no stream body (trimmed or deleted); not processed", attrs...)
	if ack {
		// Acknowledge the dangling PEL reference AND switch the invocation state
		// to terminal retention in ONE atomic script. The ACK goes through the
		// same generation fence and NOGROUP recovery as every other ACK path; a
		// failed ACK leaves the entry pending/recoverable for a later pass.
		deliveryGen, captured := deliveryGeneration(ctx)
		if !captured {
			deliveryGen = c.groupGeneration()
		}
		// Missing-payload cleanup is data-loss handling, not handler settlement:
		// the body is already gone, so preserve the exceptional path and clear
		// the dangling PEL reference without requiring invocation coverage.
		result, err := c.ackDelivery(
			withAckSkipCoverage(ctx), msg.ID, deliveryGen, true,
		)
		if err != nil {
			c.handleAckFailure(ctx, deliveryGen, msg.ID, err)
			return
		}
		if !result.Settled {
			// The reference is not ours to retire (unread after a recreation, or
			// pending under another consumer). Preserve terminal state so a TTL
			// cannot expire it before the delivery is actually resolved.
			c.log.Debug("Message: missing-value delivery not settled; leaving state recoverable",
				"message_id", msg.ID,
				"disposition", result.Disposition)
		}
		return
	}
	// The server already purged the dangling PEL reference during the scan, so
	// there is no XACK to run. Switch the (never-completing) invocation state to
	// terminal retention under the retention TTL instead of leaking it: this is
	// the non-XACK retention path.
	if err := c.invStateStore.retainTerminal(ctx, c.stream, c.group, msg.ID, c.invocationRetention); err != nil {
		c.log.Warn("Message: retain invocation state for missing-value entry failed",
			"message_id", msg.ID, "error", err)
	}
}

// deliverClaimed runs a reclaimed message through the shared path. Reclaim is
// message-ownership recovery only: it transfers an idle pending message to this
// consumer and replays it. Whether the message's invocations actually execute
// (and whether they are exhausted) is decided at run time from per-invocation
// state, so there is no message-level attempt pre-check here. The stream-level
// retries_total counter counts message reclaims (actual re-delivery events, not
// executions): a reclaim is counted even when the invocation is skipped as
// protected, because a redelivery DID occur. This is distinct from the
// per-app function_retries_total (runner), which counts failed handler
// executions only.
//
// Backpressure: the reclaimed message also counts against the bounded local
// buffer. Slot acquisition is non-blocking (tryAcquire): if the buffer is full
// the message is skipped THIS tick and left pending in the PEL for the next
// reclaim tick. With the default MinPendingIdle the skip simply defers the
// retry by one tick — no starvation beyond pacing — and the reclaim goroutine
// never blocks on the semaphore.
//
// deliveryAttempt is the claim's final effective attempt count, already
// normalized by the caller because snapshot and fallback XPENDING queries have
// different count origins relative to XAUTOCLAIM.
func (c *Consumer) deliverClaimed(
	ctx context.Context,
	msg redis.XMessage,
	deliveryAttempt int64,
	handler Handler,
) {
	c.metrics.Inc(metrics.MetricRetries)
	if !c.buffer.tryAcquire() {
		// Buffer full: leave the message pending; a later reclaim tick retries
		// it. Never block the reclaim goroutine on the semaphore.
		c.log.Debug("Message: buffer full; deferring reclaimed delivery", "message_id", msg.ID)
		return
	}
	// Release the slot when the message finishes (ACK/DLQ/pending).
	// processMessage runs synchronously here on the reclaim goroutine (bounded
	// by the reclaim cadence), exactly as before; the slot is held for its
	// duration so the buffer occupancy reflects a reclaimed message too.
	defer c.buffer.release()
	c.processMessage(ctx, msg, deliveryAttempt, handler)
}

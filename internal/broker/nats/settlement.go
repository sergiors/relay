package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"relay/internal/dlq"
	"relay/internal/invocation"
)

// maxUncoveredExhaustions bounds the uncovered obligations one settlement
// refusal may surface to shared processing.
const maxUncoveredExhaustions = 1024

// uncoveredExhaustionsError reports that settlement authorization refused
// before persisting rows or committing authorization because canonical
// exhausted markers lacked required dead-letter rows. It carries the bounded
// uncovered obligations so shared processing can recover them and reauthorize.
type uncoveredExhaustionsError struct {
	Invocations []invocation.ExhaustedInvocation
}

func (e *uncoveredExhaustionsError) Error() string {
	return fmt.Sprintf(
		"nats: settlement authorization refused: %d exhausted invocation(s) are missing required dead-letter rows",
		len(e.Invocations))
}

func asUncoveredExhaustions(err error) ([]invocation.ExhaustedInvocation, bool) {
	var uncovered *uncoveredExhaustionsError
	if !errors.As(err, &uncovered) {
		return nil, false
	}
	return append([]invocation.ExhaustedInvocation(nil), uncovered.Invocations...), true
}

// State is the durable per-delivery handle returned by NewInvocationState and
// Backend.InvocationState. It embeds the broker-neutral invocation lifecycle
// contract and adds the NATS-specific transition that durably authorizes one
// delivery for settlement.
type State interface {
	invocation.State

	// AuthorizeSettlement validates that every recorded invocation is
	// terminal, persists the delivery's required dead-letter rows through
	// store, and then atomically records monotonic settlement authorization on
	// the delivery's single record. It reports whether authorization is now
	// durably in effect (including when an earlier call already recorded it). It
	// never acknowledges the source delivery: authorization only proves the
	// delivery is ready to be settled, while broker settlement remains separate.
	AuthorizeSettlement(store dlq.Store, entries []dlq.Entry) (bool, error)

	// SettlementAuthorized reports whether the delivery has already recorded
	// durable settlement authorization. A read failure or missing record fails
	// closed to false.
	SettlementAuthorized() bool
}

var _ State = (*invocationState)(nil)

// AuthorizeSettlement records durable, monotonic settlement authorization for
// this delivery. All recorded invocations must be terminal (complete or
// exhausted); an active running or retry-backoff marker, or a pinned schedule
// descriptor with no terminal invocation, refuses authorization because
// recoverable state remains. Every exhausted invocation must have a matching
// supplied dead-letter row with the same app/handler identity and handler
// attempt count, and every supplied real-invocation row must match an exhausted
// marker. A placeholder row with no invocation attribution is accepted only for
// a delivery that never reached a handler and must carry zero handler attempts;
// an invalid schedule rejection requires such a row, while an obsolete
// rejection accepts no rows. Every supplied row must belong to this delivery's
// stream/consumer/message identity and carry the stable delivery entry ID for
// its invocation (or empty placeholder invocation).
//
// An empty invocation record must carry either the event classification claim
// or a reserved schedule rejection: an untouched record has no evidence that
// any handler or rejection path ran, and malformed/pre-handler deliveries never
// claim classification.
//
// The supplied rows are persisted with SaveDLQEntry BEFORE the authorization
// flag is committed. A persistence failure returns an error and leaves the
// terminal handler state untouched so a later attempt can retry the same
// stable-ID rows idempotently. After authorization commits, no new claim can
// start and the flag is never cleared. When validation finds terminal exhausted
// markers without their required rows, it returns bounded uncovered obligations
// before persisting rows or committing authorization, so shared processing can
// recover them and reauthorize; this validation and the latest CAS remain
// authoritative for every supplied row.
func (s *invocationState) AuthorizeSettlement(
	store dlq.Store, entries []dlq.Entry,
) (bool, error) {
	delivery, err := deadLetterIdentityFor(s.identity)
	if err != nil {
		return false, err
	}
	entries = append([]dlq.Entry(nil), entries...)

	if len(entries) > 0 && store == nil {
		return false, errors.New("nats: settlement authorization requires a dead-letter store")
	}
	if len(entries) == 0 {
		authorized := false
		err := s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
			authorized = record.SettlementAuthorized
			if authorized {
				return false, nil
			}
			if err := validateSettlementAuthorization(*record, delivery, entries); err != nil {
				return false, err
			}
			record.SettlementAuthorized = true
			record.DLQPersistence = stateDLQNone
			authorized = true
			return true, nil
		})
		if err != nil {
			return false, err
		}
		return authorized, nil
	}

	record, _, exists, err := s.readRecord(s.ctx)
	if err != nil {
		return false, err
	}
	if !exists {
		record = emptyStateRecord()
	}
	if record.SettlementAuthorized {
		return true, nil
	}
	if err := validateSettlementAuthorization(record, delivery, entries); err != nil {
		return false, err
	}
	for _, entry := range entries {
		if _, err := store.SaveDLQEntry(s.ctx, entry); err != nil {
			return false, fmt.Errorf(
				"nats: persist settlement dead letter %q: %w", entry.ID, err)
		}
	}

	authorized := false
	err = s.mutate(s.ctx, func(record *stateRecord) (bool, error) {
		authorized = false
		if record.SettlementAuthorized {
			authorized = true
			return false, nil
		}
		if err := validateSettlementAuthorization(*record, delivery, entries); err != nil {
			return false, err
		}
		record.SettlementAuthorized = true
		if len(entries) > 0 {
			record.DLQPersistence = stateDLQRows
		} else {
			record.DLQPersistence = stateDLQNone
		}
		authorized = true
		return true, nil
	})
	if err != nil {
		return false, err
	}
	return authorized, nil
}

// SettlementAuthorized reads the durable authorization marker. State read
// errors and missing records are conservatively reported as not authorized.
func (s *invocationState) SettlementAuthorized() bool {
	record, _, exists, err := s.readRecord(s.ctx)
	if err != nil {
		s.log.Debug("Invocation state: settlement authorization read failed; treating as not authorized",
			"error", err)
		return false
	}
	return exists && record.SettlementAuthorized
}

// deadLetterIdentity is the canonical DLQ provenance expected for one NATS
// delivery, derived from the same transport identity used by DeliveryMessage.
type deadLetterIdentity struct {
	source     string
	group      string
	messageID  string
	deliveryID string
}

func deadLetterIdentityFor(identity MessageIdentity) (deadLetterIdentity, error) {
	if !identity.valid() {
		return deadLetterIdentity{}, fmt.Errorf(
			"nats: settlement authorization requires a scoped delivery identity with a resource generation, got %s",
			identity.String(),
		)
	}
	messageID := identity.String()
	return deadLetterIdentity{
		source:     identity.Stream,
		group:      identity.Consumer,
		messageID:  messageID,
		deliveryID: dlq.NewDeliveryID(identity.Stream, identity.Consumer, messageID),
	}, nil
}

// validateSettlementAuthorization enforces the terminality and dead-letter
// evidence requirements against one record. It is pure so both the preflight
// read and the CAS revalidation apply the exact same rules.
func validateSettlementAuthorization(
	record stateRecord, delivery deadLetterIdentity, entries []dlq.Entry,
) error {
	if record.Descriptor != nil && len(record.Invocations) == 0 {
		return fmt.Errorf(
			"nats: settlement authorization refused: pinned schedule descriptor has no terminal invocation")
	}
	if len(record.Invocations) == 0 && !record.Classified &&
		record.Rejection == invocation.ScheduleRejectionNone {
		return fmt.Errorf(
			"nats: settlement authorization refused: unclassified empty invocation state has no schedule rejection evidence")
	}

	hasInvocations := len(record.Invocations) > 0
	covered := make(map[string]struct{}, len(entries))
	placeholderRows := 0
	for _, entry := range entries {
		invocationID, real, err := deadLetterInvocation(entry)
		if err != nil {
			return err
		}
		if err := validateDeadLetterIdentity(delivery, entry, invocationID); err != nil {
			return err
		}
		if !real {
			if hasInvocations {
				return fmt.Errorf(
					"nats: settlement authorization refused: placeholder dead-letter entry %q targets an invoked delivery",
					entry.ID)
			}
			if entry.HandlerAttempts != 0 {
				return fmt.Errorf(
					"nats: settlement authorization refused: placeholder dead-letter entry %q has %d handler attempts, want 0",
					entry.ID, entry.HandlerAttempts)
			}
			placeholderRows++
			continue
		}
		marker, ok := record.Invocations[invocationID]
		if !ok {
			return fmt.Errorf(
				"nats: settlement authorization refused: dead-letter entry %q has no invocation marker %q",
				entry.ID, invocationID)
		}
		if marker.Phase != phaseExhausted {
			return fmt.Errorf(
				"nats: settlement authorization refused: dead-letter entry %q targets %s invocation %q",
				entry.ID, marker.Phase, invocationID)
		}
		if marker.Attempt != entry.HandlerAttempts {
			return fmt.Errorf(
				"nats: settlement authorization refused: dead-letter entry %q attempt %d does not match exhausted attempt %d for %q",
				entry.ID, entry.HandlerAttempts, marker.Attempt, invocationID)
		}
		covered[invocationID] = struct{}{}
	}

	switch record.Rejection {
	case invocation.ScheduleRejectionNone:
	case invocation.ScheduleRejectionInvalid:
		if placeholderRows == 0 {
			return fmt.Errorf(
				"nats: settlement authorization refused: invalid schedule rejection is missing its dead-letter row")
		}
	case invocation.ScheduleRejectionObsolete:
		if len(entries) > 0 {
			return fmt.Errorf(
				"nats: settlement authorization refused: obsolete schedule rejection has no dead-letter row")
		}
	default:
		return fmt.Errorf(
			"nats: settlement authorization refused: unknown schedule rejection %d",
			record.Rejection,
		)
	}

	var uncovered []invocation.ExhaustedInvocation
	for name, marker := range record.Invocations {
		switch marker.Phase {
		case phaseComplete:
			continue
		case phaseExhausted:
			if _, ok := covered[name]; ok {
				continue
			}
			app, handler, ok := strings.Cut(name, "/")
			if !ok || app == "" || handler == "" || strings.HasPrefix(name, "__") {
				return fmt.Errorf(
					"nats: settlement authorization refused: exhausted invocation %q is not a canonical identity",
					name)
			}
			uncovered = append(uncovered, invocation.ExhaustedInvocation{
				App:      app,
				Handler:  handler,
				Attempts: marker.Attempt,
			})
		case phaseRunning, phaseFailed:
			return fmt.Errorf(
				"nats: settlement authorization refused: invocation %q still has recoverable %s state",
				name, marker.Phase)
		default:
			return errStateCorrupt(marker.Phase)
		}
	}
	if len(uncovered) > 0 {
		if len(uncovered) > maxUncoveredExhaustions {
			return fmt.Errorf(
				"nats: settlement authorization refused: %d uncovered exhausted invocations exceed bound %d",
				len(uncovered), maxUncoveredExhaustions)
		}
		slices.SortFunc(uncovered, func(a, b invocation.ExhaustedInvocation) int {
			return strings.Compare(a.Invocation(), b.Invocation())
		})
		return &uncoveredExhaustionsError{Invocations: uncovered}
	}
	return nil
}

// validateDeadLetterIdentity binds one row to this delivery and requires its
// stable entry ID to match the row's invocation (empty for a placeholder).
func validateDeadLetterIdentity(
	delivery deadLetterIdentity, entry dlq.Entry, invocationID string,
) error {
	if entry.Source != delivery.source ||
		entry.SourceGroup != delivery.group ||
		entry.SourceMessageID != delivery.messageID ||
		entry.DeliveryID != delivery.deliveryID {
		return fmt.Errorf(
			"nats: settlement authorization refused: dead-letter entry %q does not belong to delivery %s",
			entry.ID, delivery.messageID,
		)
	}
	expectedID := dlq.NewIDForDelivery(delivery.deliveryID, invocationID)
	if entry.ID != expectedID {
		label := invocationID
		if label == "" {
			label = "<placeholder>"
		}
		return fmt.Errorf(
			"nats: settlement authorization refused: dead-letter entry %q is not the stable entry for invocation %s",
			entry.ID, label,
		)
	}
	return nil
}

// deadLetterInvocation resolves one row's invocation attribution. A row with no
// attribution is a placeholder for a delivery that never reached a handler.
func deadLetterInvocation(entry dlq.Entry) (string, bool, error) {
	placeholderApp := entry.App == "" || entry.App == dlq.NoHandler
	placeholderHandler := entry.Handler == "" || entry.Handler == dlq.NoHandler
	if placeholderApp && placeholderHandler {
		return "", false, nil
	}
	if placeholderApp || placeholderHandler {
		return "", false, fmt.Errorf(
			"nats: settlement authorization refused: dead-letter entry %q has incomplete invocation attribution",
			entry.ID)
	}
	return entry.App + "/" + entry.Handler, true, nil
}

// AuthorizeSettlement binds the message identity to its durable record and
// authorizes settlement, persisting any required dead-letter rows first. The
// identity must belong to the resource generation this backend bound, so a stale
// handle from a replaced resource cannot authorize anything.
func (b *Backend) AuthorizeSettlement(
	ctx context.Context,
	message TransportMessage,
	logger *slog.Logger,
	store dlq.Store,
	entries []dlq.Entry,
) (bool, error) {
	if err := b.validateDeliveryIdentity(message.Identity); err != nil {
		return false, err
	}
	kv, err := b.ensureKV(ctx)
	if err != nil {
		return false, err
	}
	state := newInvocationStateForIdentity(
		ctx, jetStreamStateStore{kv: kv}, message.Identity, logger)
	return state.AuthorizeSettlement(store, entries)
}

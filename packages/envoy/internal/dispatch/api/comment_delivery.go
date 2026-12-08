package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/asks"
	dispatchenvoy "github.com/sjawhar/envoy/internal/dispatch/envoy"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/itemblocks"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/outbox/copyrule"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// ResolvedMention binds a canonical mention to the session that owned it when the comment was
// created. SessionID is nil when no live holder was found; attemptSessionID remains internal so
// legacy message attempts retain their existing session-id representation. unanswered says the
// lookup was cut short by its bound while the request was still live (resolveMentionTarget), so
// the listener has not said who holds the target.
type ResolvedMention struct {
	Target       string
	Delivery     string
	SessionID    *string
	ResolveError string

	title            string
	attemptSessionID string
	unanswered       bool
}

// mentionedSession is the session this mention delivers the comment to, as far as the comment's
// creation knows: the session it counts under (model.MentionSession) when its lookup pinned one or
// went unanswered. A lookup that ended without a pin for any other reason - no live session holds
// the target, the listener failed, the target does not parse - fails the send, so it names none.
func (m ResolvedMention) mentionedSession() (string, bool) {
	if m.SessionID == nil && !m.unanswered {
		return "", false
	}
	return model.MentionSession(deref(m.SessionID), m.Target)
}

// mentionLookupTimeout bounds each listener lookup a comment's creation makes before its
// transaction opens: every mention's, and the issue route's. A lookup cut short leaves its
// target unresolved (resolveMentionTarget), and the comment is created and answered without it.
// Every lookup of one comment runs at once (resolveCommentDeliveries, and
// validateCommentMentions allows ten mentions), so a listener that answers none delays the
// comment by one timeout however many mentions it carries.
const mentionLookupTimeout = 250 * time.Millisecond

// resolveMentionTarget resolves one mention target. timeout, when positive, bounds the lookup on
// the server's clock, so a test moves a fake to that bound rather than waiting it out; zero
// leaves the lookup bounded by the listener client's own window. A lookup that timeout cut short,
// while ctx itself is still live, yields the target unanswered, with no pinned session and no
// resolve error: the listener has not answered, so nothing is known to refuse and nothing is
// pinned. writeComment still counts the session a session:<id> target names
// (mentionedSession) when it decides what the mention makes redundant. Its attempt row records
// neither a session nor an error, which is the shape of an attempt stranded before anything was
// resolved, so the sender resolves it when it sends (mentionResolutionFor).
func (s *server) resolveMentionTarget(
	ctx context.Context, target, delivery string, timeout time.Duration,
) ResolvedMention {
	item := ResolvedMention{Target: target, Delivery: delivery}
	route, err := model.ParseRoute(target)
	if err != nil {
		item.ResolveError = err.Error()
		return item
	}
	lookup := ctx
	if timeout > 0 {
		var cancel context.CancelFunc
		lookup, cancel = s.clock().WithTimeout(ctx, timeout)
		defer cancel()
	}
	sessionID, title, resolveError := s.resolveDeliveryTarget(lookup, route, delivery)
	if sessionID == "" && resolveError != "" && ctx.Err() == nil &&
		errors.Is(lookup.Err(), context.DeadlineExceeded) {
		item.unanswered = true
		return item
	}
	item.title = title
	item.attemptSessionID = sessionID
	item.ResolveError = resolveError
	// A missing session is not a resolved target, even though the legacy message delivery
	// model retains its requested id in an attempt row. A live session that lacks a mode is
	// still resolved and participates in the event's session-level suppression calculation.
	// resolveDeliveryTarget writes this exact prefix for one answer only - the listener
	// holds no record under that session id - so the prefix test separates "no record",
	// whose requested id is kept on the attempt row, from a capability refusal. A read that
	// did not answer gives no session id here, so it sets no pin; an existing attempt keeps
	// the one it holds only through the coalesce(session_id, ...) update further down.
	if sessionID != "" && !strings.HasPrefix(resolveError, noLiveSessionPrefix+" ") {
		item.SessionID = new(sessionID)
	}
	return item
}

// sendOutcome is what one send of an already-resolved delivery did, as the attempt row and its
// receipt record it: the envelope the listener minted, whether the stream already held the
// message, whether the listener stored it for a stopped session rather than handing it to a
// running one (queued), and the failure to record otherwise. roleNotKept says that failure is the
// listener's refusal of a send marked with a role no session holds live, which kept nothing
// (dispatchenvoy.ErrRoleNotKept). The sender can let the delivery sweep retry the same attempt.
type sendOutcome struct {
	envelopeID  *string
	duplicate   bool
	queued      bool
	failure     string
	roleNotKept bool
}

// sendResolvedDelivery sends one already-resolved delivery and reports what the listener did.
// route is the delivery's route as its row names it (a mention's target, a message's target),
// whose role, for a route to a role, the send is marked with (routeRole, dispatchenvoy.SendInput.Role).
// connectedOnly asks the listener to refuse a stopped target rather than store the message for
// it (pendingMessageDelivery.connectedOnly).
//
// Every failure comes with a nil envelope. The dashboard reads a failed attempt row that carries
// an envelope id as one its session answered with an error (rowAnsweredWithError in
// packages/dispatch/web/src/features/conversation/delivery.ts), which gets no same-mode Retry, so
// an envelope returned beside a failure would read as the session's answer
// (TestSendResolvedDeliveryReportsNoEnvelopeWithAnyFailure).
//
// A receipt timeout is worded differently from every other failure, and only here. The listener
// publishes the envelope before it answers, so a send whose answer missed the window may have
// landed. A 503 whose code says the message may be stored (dispatchenvoy.ErrStoreUnconfirmed) may
// have landed too, and is worded as that cause (storeUnconfirmedText), not as a receipt timeout:
// the listener did answer. What the row records is only that CAUSE. Whether retrying is safe
// depends on how old the attempt is - a repeat is recognised only inside
// DELIVERY_DUPLICATE_WINDOW_MS, whose doc in packages/contracts states the promise - so that
// guidance is composed at render time against the attempt's age, never frozen into the row here. A
// row written today would otherwise still promise a safe retry next week.
//
// A send for a role the listener kept on the role's kept lane (its 202, which answers no State),
// because the role's claim named another session than the one resolved when the send arrived, is
// recorded sent, with the kept copy's envelope. The listener took the message for the role, and
// its kept lane hands it to the session that holds the role, live: the role route's recipient,
// which is what a sent role-route attempt says reached it. It is not queued: that state says the
// listener stores the message for the attempt's own session until it runs again
// (packages/dispatch/web/src/features/conversation/delivery.ts, queuedWait), and the attempt's
// session, still the one Dispatch resolved, is not who receives it. The attempt keeps naming that
// session, and the role's holder answers it as any role-route attempt is answered
// (lookUpRoleHolderReply).
func (s *server) sendResolvedDelivery(
	ctx context.Context, target ResolvedMention, route, body, idempotencyKey string, urgency *string,
	wanted contracts.ExpectsReply, frame []byte, connectedOnly bool,
) sendOutcome {
	if target.ResolveError != "" {
		return sendOutcome{failure: target.ResolveError}
	}
	if target.SessionID == nil {
		return sendOutcome{failure: noLiveSessionPrefix}
	}
	input := listenerSendInput(
		*target.SessionID, target.Delivery, body, idempotencyKey, urgency, wanted, frame, connectedOnly,
	)
	input.Role = routeRole(route)
	send, err := s.deps.Envoy.Send(ctx, input)
	if errors.Is(err, dispatchenvoy.ErrReceiptTimeout) {
		return sendOutcome{failure: receiptTimeoutText}
	}
	if errors.Is(err, dispatchenvoy.ErrStoreUnconfirmed) {
		return sendOutcome{failure: storeUnconfirmedText}
	}
	if err != nil {
		return sendOutcome{failure: deliveryErrorText(err), roleNotKept: errors.Is(err, dispatchenvoy.ErrRoleNotKept)}
	}
	// The listener's own word for what it did with the message: handed to a running session, or
	// stored for one it knows that is not running. A listener that predates the field answers
	// none, which reads as connected. A kept send names no state and is sent (above).
	queued := send.State == dispatchenvoy.SendStateStopped
	// A duplicate stored nothing new. Its envelope id names the copy the stream holds under the
	// same key on a listener of this release, which may be an earlier attempt's or another
	// sender's, and the discarded envelope on an older one; the answer tells none of these apart,
	// so the attempt records none (dispatchenvoy.SendResult).
	if send.Duplicate {
		return sendOutcome{duplicate: true, queued: queued}
	}
	return sendOutcome{envelopeID: &send.EnvelopeID, queued: queued}
}

// routeRole is the role route names, for a route to a role ("role:<role>"), and "" for every
// other route.
func routeRole(route string) string {
	parsed, err := model.ParseRoute(route)
	if err != nil || parsed.Kind != "role" {
		return ""
	}
	return parsed.ID
}

// listenerSendInput is the listener send of one delivery to sessionID in mode delivery, carrying
// frame. A targeted message Dispatch queues itself, for a session no store of the listener's
// holds, is the envelope this send would have stored (queuedEnvelope), so both are built here.
// Dispatch queues only a message to a session (mayQueueForUnknownSession), so no role mark is set
// here: sendResolvedDelivery sets it on the send of a role route.
func listenerSendInput(
	sessionID, delivery, body, idempotencyKey string, urgency *string,
	wanted contracts.ExpectsReply, frame []byte, connectedOnly bool,
) dispatchenvoy.SendInput {
	// What the delivered thing wants back, except in btw mode, which interrupts the session it
	// reaches to ask something of it and so always waits on an answer, whatever the thing
	// delivered says. The mode is read here, on every try, because a try after a listener
	// take-over resolves the target again and sends in the mode that resolution names
	// (mentionResolutionFor).
	expectsReply := wanted
	if delivery == "btw" {
		expectsReply = contracts.ExpectsReplyRequired
	}
	// Message is the body a second time, beside the frame, and the listener puts it on the
	// envelope: it takes the part an event carries (model.EventBody), as the frame's own copy
	// does, so one send never carries a body twice at two lengths.
	carried, _ := model.EventBody(body)
	return dispatchenvoy.SendInput{
		TargetSession:  sessionID,
		Message:        carried,
		Payload:        frame,
		IdempotencyKey: idempotencyKey,
		Urgency:        deref(urgency),
		ExpectsReply:   expectsReply,
		ConnectedOnly:  connectedOnly,
	}
}

// commentExpectsReply is what a mention of one comment wants back. A comment that joins no ask
// thread and answers no comment is a remark: the session it names has nothing to answer, and a
// receipt would cost the person who wrote it a read. A reply in a thread and a comment under an
// ask are both conversation, so each keeps the invitation to reply.
//
// The two fields are the whole test. Nothing reads the body: a comment's text does not open an
// ask, and a program that judged what an agent wrote is what this rule refuses to be.
//
// A remark leaves the field out (ExpectsReplyUnset) rather than writing the literal false that
// says the same thing, because a listener built before #2903 reads expects_reply only as a
// string and answers 400 to a send carrying false, so a Dispatch server rolled ahead of the
// listeners of its deployment could deliver no plain mention at all. What removes the
// workaround: every listener of a deployment at or after #2903, after which this returns
// contracts.ExpectsReplyNone and the delivery says "nothing wanted back" out loud.
func commentExpectsReply(comment model.Comment) contracts.ExpectsReply {
	if comment.AskID == nil && comment.ReplyTo == nil {
		return contracts.ExpectsReplyUnset
	}
	return contracts.ExpectsReplyOptional
}

// receiptTimeoutText is the CAUSE a receipt timeout records: what happened, and the one fact
// about it that never expires - the send may have landed. The advice that follows from it
// ("retrying in the same mode cannot deliver twice") is time-limited and belongs to the
// renderer, which has the attempt's age; see isSafeRetry in the dashboard's delivery module.
// The dashboard keys that wording on this exact string, so both sides read one literal.
const receiptTimeoutText = contracts.ReceiptTimeoutCause

// storeUnconfirmedText is the CAUSE a send the listener answered 503 with the code that says the
// message may be stored (dispatchenvoy.ErrStoreUnconfirmed) records: the listener published it
// and could not confirm the store, so it may have landed. The dashboard gives it the receipt
// timeout's possible-second-delivery wording (POSSIBLY_DELIVERED_CAUSES), keyed on this exact
// string, so both sides read one literal.
const storeUnconfirmedText = contracts.StoreUnconfirmedCause

// claimedCommentDelivery is the attempt one delivery call owns. settled is non-nil when that
// attempt already carries its outcome, belongs to a sender that is still working, or is one this
// call makes nothing of, and nothing is to be sent.
type claimedCommentDelivery struct {
	comment model.Comment
	settled *model.CommentDelivery
	// superseded says settled is the pending attempt this caller was bound to, overtaken by a
	// later attempt of the same mention that was sent: its caller settles it failed rather than
	// send it (supersedeCommentDelivery).
	superseded bool
	// mentionMode is the mode the comment recorded on the mention this attempt is of
	// (comment_mentions.delivery), read under the lock the claim transaction already takes on
	// that row. It is what keys the send (model.CommentMentionIdempotencyKey), whatever mode
	// this attempt itself goes in.
	mentionMode string
	attemptClaim
	// pending is the attempt row an earlier call committed and this one resumed, under its
	// original number and idempotency key. Its pinned session, delivery mode and resolve error
	// are the resolution that attempt was opened with - both nil for an attempt stranded before
	// anything was resolved - and a resumed pin is only rechecked, never re-routed.
	pending *model.CommentDelivery
}

// openCommentDeliveryAttempt records a fresh attempt as pending and claimed, before anything
// is resolved or sent. The row is what makes the attempt durable: a process that dies before
// the send leaves it pending rather than losing the attempt entirely. The comment's mention is
// locked, so the highest attempt cannot move between reading it and inserting beside it.
func openCommentDeliveryAttempt(
	ctx context.Context, tx pgx.Tx, comment model.Comment, target ResolvedMention,
) (attemptClaim, error) {
	var claim attemptClaim
	if err := tx.QueryRow(ctx, `
		insert into comment_deliveries (comment_id, target, attempt, delivery, state, claimed_at)
		values (
			$1, $2,
			(select coalesce(max(attempt), 0) + 1 from comment_deliveries where comment_id = $1 and target = $2),
			$3, 'pending', now()
		)
		returning attempt, claimed_at
	`, comment.ID, target.Target, target.Delivery).Scan(&claim.attempt, &claim.claimedAt); err != nil {
		return attemptClaim{}, err
	}
	return claim, nil
}

// claimCommentDeliveryAttempt is the first of the two transactions a delivery runs: it locks
// the comment and its mention, settles which attempt this call owns, and commits - all before
// the listener is called at all, so no connection is held across the send.
//
// resume.attempt > 0 binds the call to that attempt, as deliverMessageResuming binds a message's:
// it takes the attempt while it is pending and nobody else holds it, and otherwise sends nothing
// and reports the attempt as it stands (settled) - another sender's, or its outcome - and never
// opens an attempt, since beside a live sender that would be a second frame on the session's
// subject. Nobody else holds it when no sender does (model.DeliveryClaimFreeSQL) or when the
// claim on it is the caller's own (model.DeliveryClaimSinceSQL): the mention sender's send binds
// to the attempt its comment committed, which this process has held claimed since
// (mentionSender), and so does a keyed repeat's (replayComment); the delivery sweep binds to the
// attempt it found owed, holding no claim of its own, so an older attempt a card retry overtook
// is never sent in that attempt's place.
//
// A later attempt of the same mention - a Retry from the card opened while this one waited on its
// lane (retryCommentMention, the retry of both versions) - decides the bound attempt only once it
// is delivered: a Retry recorded failed is an outcome unknown, since a receipt timeout and a reply
// callback's error both leave an attempt failed whose frame the session may hold, so the bound
// attempt stands (model.MentionAttemptStandsSQL) and this call sends it, under its own number and
// the mention's one idempotency key (model.CommentMentionIdempotencyKey) - the key that Retry's own
// send went under, so a Retry that did land leaves this send a repeat the recipient's host drops.
// One that was sent handed the recipient the comment (model.MentionAttemptDeliveredLaterSQL), so
// this call reports the bound attempt superseded and its caller settles it failed
// (supersedeCommentDelivery), leaving the recipient one copy. While that later attempt is still
// pending neither holds, so this call stands down: it sends nothing, gives its claim back and
// leaves the attempt pending, for the delivery sweep to send once the later attempt failed
// (model.OwedMentionAttemptSQL) or for it to be settled superseded once that attempt is sent - by
// that attempt's own sender (supersedeOvertakenAttempts), or by the sweep
// (settleSupersededMentions). That is the one shape in which neither sending nor superseding
// settles anything: a supersede would lose the comment should the later attempt fail, and a send
// would put a frame on the wire for the host to drop as a repeat should it land, settling this
// attempt a duplicate before the outcome it is waiting on is known.
//
// A zero resume is a person's or an agent's Retry: it resumes the lowest pending attempt nobody
// holds, and otherwise opens one of its own.
func (s *server) claimCommentDeliveryAttempt(
	ctx context.Context, comment model.Comment, target ResolvedMention, resume attemptClaim,
) (claimedCommentDelivery, error) {
	tx, err := s.begin(ctx)
	if err != nil {
		return claimedCommentDelivery{}, err
	}
	defer tx.Rollback(ctx)
	stored, err := s.lockedCommentAllowingClosed(ctx, tx, comment.ID)
	if err != nil {
		return claimedCommentDelivery{}, err
	}
	// An unbound call is a Retry, which resumes or opens an attempt of the comment, so it is the
	// comment as this owner lock leaves it that decides whether any text is left to send: a
	// delete that committed while the Retry waited on the lock refuses it here, where the route's
	// own check read the comment before the lock (retryCommentMention). A bound call takes its
	// own attempt and no other, which that delete has already settled (queueDeletedPostSettlement),
	// so it finds the attempt settled below and sends nothing.
	if resume.attempt == 0 && stored.DeletedAt != nil {
		return claimedCommentDelivery{}, deletedPostError(refs.ItemComment)
	}
	// The mention's own mode comes from the row this lock is taken on, so the send is keyed by it
	// without a read of its own (model.CommentMentionIdempotencyKey).
	claimed := claimedCommentDelivery{comment: stored}
	if err := tx.QueryRow(ctx, `
		select delivery from comment_mentions where comment_id = $1 and target = $2 for update
	`, stored.ID, target.Target).Scan(&claimed.mentionMode); err != nil {
		return claimedCommentDelivery{}, err
	}
	// A bound call reads its own attempt, in whatever state; an unbound one the lowest pending.
	var takeable bool
	if resume.attempt > 0 {
		var stands, delivered bool
		bound, err := scanCommentDelivery(tx.QueryRow(ctx, `
			select `+commentDeliveryColumns+`, `+model.DeliveryClaimFreeSQL+` or `+model.DeliveryClaimSinceSQL("$4")+`,
			       `+model.MentionAttemptStandsSQL("comment_deliveries")+`,
			       `+model.MentionAttemptDeliveredLaterSQL("comment_deliveries")+`
			from comment_deliveries
			where comment_id = $1 and target = $2 and attempt = $3
			for update
		`, stored.ID, target.Target, resume.attempt, resume.claimedAt), &takeable, &stands, &delivered)
		if err != nil {
			return claimedCommentDelivery{}, fmt.Errorf(
				"read attempt %d of comment delivery %s/%s: %w", resume.attempt, stored.ID, target.Target, err)
		}
		switch {
		case bound.State != "pending" || !takeable:
			// Answered or failed already - a reply consumed it while this sender was on its way,
			// or the outbox settled it abandoned and published the session's copy instead
			// (destinations.leftTo in internal/dispatch/outbox) - or held by another live sender,
			// who owns the outcome.
			claimed.settled = &bound
		case delivered:
			// A later attempt of this mention was sent: this one sends nothing and its caller
			// settles it failed, giving its claim back.
			claimed.settled, claimed.superseded = &bound, true
		case !stands:
			// A later attempt is still being sent, and whether it delivers the comment decides
			// this one. Stand down: give the claim back and leave the attempt pending.
			if err := claimed.standDown(ctx, tx, &bound, resume); err != nil {
				return claimedCommentDelivery{}, err
			}
			claimed.settled = &bound
		default:
			if err := claimed.take(ctx, tx, &bound); err != nil {
				return claimedCommentDelivery{}, err
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return claimedCommentDelivery{}, err
		}
		return claimed, nil
	}
	pending, err := scanCommentDelivery(tx.QueryRow(ctx, `
		select `+commentDeliveryColumns+`, `+model.DeliveryClaimFreeSQL+`
		from comment_deliveries
		where comment_id = $1 and target = $2 and state = 'pending'
		order by attempt
		limit 1
		for update
	`, stored.ID, target.Target), &takeable)
	switch {
	case err != nil && !errors.Is(err, pgx.ErrNoRows):
		return claimedCommentDelivery{}, err
	case err == nil && takeable:
		// A Retry that asks for another mode resumes this attempt in the mode its row pinned
		// rather than the one asked for: a resumed attempt keeps the resolution it was opened
		// with, mode included (mentionResolutionFor), and the mention's idempotency key carries
		// the mention's own mode whatever an attempt's, so the mode decides only how the frame
		// is presented and the recipient is handed one copy either way. A send in the other mode
		// is what a Retry opened once this attempt has settled makes.
		if err := claimed.take(ctx, tx, &pending); err != nil {
			return claimedCommentDelivery{}, err
		}
	default:
		// No attempt is pending, or a live sender holds the one that is, so this retry gets one of
		// its own rather than two senders driving the same attempt.
		if claimed.attemptClaim, err = openCommentDeliveryAttempt(ctx, tx, stored, target); err != nil {
			return claimedCommentDelivery{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return claimedCommentDelivery{}, err
	}
	return claimed, nil
}

// take claims pending, an attempt nobody else holds - never claimed, claimed by a sender that
// never came back, or claimed by this caller while the send waited on its lane - under its
// original number, so the listener deduplicates a send that did land. The claim it writes is this
// send's own: every statement of the settle is scoped to it.
func (claimed *claimedCommentDelivery) take(ctx context.Context, tx pgx.Tx, pending *model.CommentDelivery) error {
	if err := tx.QueryRow(ctx, `
		update comment_deliveries set claimed_at = now()
		where comment_id = $1 and target = $2 and attempt = $3
		returning claimed_at
	`, pending.CommentID, pending.Target, pending.Attempt).Scan(&claimed.claimedAt); err != nil {
		return err
	}
	claimed.attempt = pending.Attempt
	claimed.pending = pending
	return nil
}

// standDown gives back the claim this caller held on pending and leaves the attempt as it is:
// pending, unclaimed and unsent, because a later attempt of its mention is in flight and only its
// outcome decides this one (claimCommentDeliveryAttempt). The statement is scoped as the claim
// transaction's read was - the claim is given back only while it is this caller's own, or already
// nobody's - so an attempt another sender has taken since keeps that sender's claim. Giving it
// back is what hands the attempt on: the delivery sweep sends it once the later attempt failed,
// and once that attempt is sent it is settled superseded - by that attempt's own sender
// (supersedeOvertakenAttempts), or by the sweep should that settle not happen
// (settleSupersededMentions) - and none of them waits out this caller's lease first.
func (claimed *claimedCommentDelivery) standDown(
	ctx context.Context, tx pgx.Tx, pending *model.CommentDelivery, resume attemptClaim,
) error {
	_, err := tx.Exec(ctx, `
		update comment_deliveries set claimed_at = null
		where comment_id = $1 and target = $2 and attempt = $3 and state = 'pending'
		  and (`+model.DeliveryClaimFreeSQL+` or `+model.DeliveryClaimSinceSQL("$4")+`)
	`, pending.CommentID, pending.Target, pending.Attempt, resume.claimedAt)
	return err
}

// commentDeliveryReceipt is the comment.delivery receipt an attempt row owes, read off that
// row: what was delivered, to whom, how it ended, and the reply that ended it. Both the sender
// settling an attempt a reply already answered and replyComment's own error branch append
// exactly this.
func commentDeliveryReceipt(
	comment model.Comment, actor model.Actor, attempt model.CommentDelivery,
) model.Event {
	return ownerOf(comment.IssueKey, comment.ArtifactID).event(
		"comment.delivery",
		actor,
		model.CommentDeliveryEventPayload{
			CommentID: comment.ID, AskID: comment.AskID, Target: attempt.Target,
			Attempt: attempt.Attempt, Delivery: attempt.Delivery, SessionID: attempt.SessionID,
			State: attempt.State, Duplicate: attempt.Duplicate, Error: receiptError(attempt.Error),
			ReplyID: attempt.ReplyID,
		},
	)
}

// completeCommentDelivery is the settle transaction of a comment mention's delivery: it records
// what the send did on the attempt this sender claimed and appends the comment.delivery
// receipt, holding no listener call. recorded is the row recordCommentDeliveryResolution left
// before the send, so this receipt states what that row says - the session holding the frame
// included - rather than what the resolution behind the send happened to find. A failed settle
// changes nothing of the comment's comment.created event: a copy the outbox held back for this
// mention is the outbox's fallback pass's (publishFallbackCopies in internal/dispatch/outbox).
func (s *server) completeCommentDelivery(
	ctx context.Context,
	comment model.Comment,
	recorded model.CommentDelivery,
	actor model.Actor,
	claim attemptClaim,
	outcome sendOutcome,
) (model.CommentDelivery, error) {
	sent := recorded
	sent.State, sent.Error = deliveryOutcome(outcome.failure, outcome.queued)
	sent.Duplicate, sent.EnvelopeID = outcome.duplicate, outcome.envelopeID
	return settleDeliveryAttempt(ctx, s, commentDeliveryReceipt(comment, actor, sent),
		func(ctx context.Context, tx pgx.Tx) (model.CommentDelivery, error) {
			settled, err := scanCommentDelivery(tx.QueryRow(ctx, `
				update comment_deliveries set envelope_id = $5, state = $6, error = $7, duplicate = $8
				where comment_id = $1 and target = $2 and attempt = $3
				  and state = 'pending' and claimed_at = $4
				returning `+commentDeliveryColumns,
				comment.ID, sent.Target, claim.attempt, claim.claimedAt,
				sent.EnvelopeID, sent.State, sent.Error, sent.Duplicate,
			))
			return settled, err
		},
		func(ctx context.Context, tx pgx.Tx) (model.CommentDelivery, bool, *string, error) {
			var mine bool
			answered, err := scanCommentDelivery(tx.QueryRow(ctx, `
				select `+commentDeliveryColumns+`, claimed_at is not distinct from $4
				from comment_deliveries
				where comment_id = $1 and target = $2 and attempt = $3
			`, comment.ID, sent.Target, claim.attempt, claim.claimedAt), &mine)
			return answered, mine, answered.ReplyID, err
		},
		func(answered model.CommentDelivery) model.Event {
			return commentDeliveryReceipt(comment, actor, answered)
		},
		// The session this attempt reached, in the transaction that records that it did and
		// under the receipt that records it (graphstore.QueueReached): an attempt the listener
		// took, sent or queued (model.DeliveryTaken), is a delivery and its session is a node
		// from this moment, a pending or failed one reached nobody and writes nothing. A row
		// whose resolution named no session carries a null, which records nothing either.
		// The rest of what the delivery states - its delivered_to tuple, the session's page
		// and that page's part_of - is the publisher's, recorded under the receipt this
		// settle appends (outbox.deliveredGraph), so it is stated whether the attempt
		// settles before its comment's event is published or after.
		func(b *store.WriteBatch, settled model.CommentDelivery) error {
			session := ""
			if settled.SessionID != nil {
				session = *settled.SessionID
			}
			return graphstore.QueueReached(b, settled.State, session, actor, settled.CreatedAt, graphstore.LatestEvent)
		},
	)
}

// mentionSupersededError is the cause an attempt is settled with when a later attempt of the same
// mention delivered the comment before this one was sent (supersedeCommentDelivery).
const mentionSupersededError = "not sent: a later attempt of this mention superseded it"

// supersedeCommentDelivery settles failed, with mentionSupersededError, a pending attempt a later
// attempt of the same mention has delivered the comment in the place of - a Retry from the card
// opened while this attempt waited on its lane, and sent - and gives its claim back, so nothing
// sends it and the recipient gets the later attempt's copy alone. Its caller is the sender bound
// to that attempt, when its lane reaches an attempt already overtaken
// (claimCommentDeliveryAttempt), the sender of the later attempt itself, for an attempt a lane
// stood down from while that send was in flight (supersedeOvertakenAttempts), or the delivery
// sweep, for one left pending and claim-free because neither of those settled it
// (settleSupersededMentions). It runs the settle transaction every outcome of a mention goes
// through (settleDeliveryAttempt), so this attempt carries its comment.delivery receipt like any
// other. Its statement is guarded as the claim
// transaction's read was, under the comment's owner lock, and on a later attempt having been sent
// rather than merely opened: an attempt another sender has taken since, one already settled, and
// one whose overtaking attempt has not delivered the comment are left as they are and reported as
// they stand.
func (s *server) supersedeCommentDelivery(
	ctx context.Context, comment model.Comment, bound model.CommentDelivery, actor model.Actor, claim attemptClaim,
) (model.CommentDelivery, error) {
	failed := bound
	failed.State, failed.Error = deliveryOutcome(mentionSupersededError, false)
	return settleDeliveryAttempt(ctx, s, commentDeliveryReceipt(comment, actor, failed),
		func(ctx context.Context, tx pgx.Tx) (model.CommentDelivery, error) {
			return scanCommentDelivery(tx.QueryRow(ctx, `
				update comment_deliveries set state = 'failed', error = $5, claimed_at = null
				where comment_id = $1 and target = $2 and attempt = $3 and state = 'pending'
				  and (`+model.DeliveryClaimFreeSQL+` or `+model.DeliveryClaimSinceSQL("$4")+`)
				  and `+model.MentionAttemptDeliveredLaterSQL("comment_deliveries")+`
				returning `+commentDeliveryColumns,
				comment.ID, bound.Target, claim.attempt, claim.claimedAt, mentionSupersededError,
			))
		},
		func(ctx context.Context, tx pgx.Tx) (model.CommentDelivery, bool, *string, error) {
			var mine bool
			answered, err := scanCommentDelivery(tx.QueryRow(ctx, `
				select `+commentDeliveryColumns+`, claimed_at is not distinct from $4
				from comment_deliveries
				where comment_id = $1 and target = $2 and attempt = $3
			`, comment.ID, bound.Target, claim.attempt, claim.claimedAt), &mine)
			return answered, mine, answered.ReplyID, err
		},
		func(answered model.CommentDelivery) model.Event {
			return commentDeliveryReceipt(comment, actor, answered)
		},
		nil,
	)
}

// mentionResolutionFor is the resolution one mention delivery is sent with, and the resolve
// error its attempt row records.
//
// A resumed attempt carries the resolution it was opened with, in its pinned session or its
// resolve error, and its first try keeps it: the routing decision - which session this attempt
// targets - stays fixed, exactly as resolveMentionTarget already guarantees against a role
// transition redirecting an in-flight delivery. What a take-over retry of that try resolves is
// deliverResolvedCommentMention's to say: a pinned session is rechecked again, and a resolve error
// is kept for good only on the attempt a comment's other routes were decided on. An attempt
// stranded before either was recorded - the claim transaction commits the row before anything is
// resolved, so a sender that never returns leaves both NULL - has no resolution to keep: it is
// resolved now, under its own attempt number and idempotency key, rather than reported "no live
// session" without the listener ever being called.
//
// A pinned session is rechecked. The resolution behind the attempt was made before the
// comment-creation transaction committed (or, for a genuine retry, at an even earlier
// comment-creation moment) while the send always happens after that commit, whether this is the
// mention sender's send of a fresh comment or a much later retry, and a session's
// advertised capabilities and liveness are live state that changes on every registration. So
// both callers recheck, not just retries - only whether that pinned session can still receive
// this delivery mode right now, through the same resolveMentionTarget/resolveDeliveryTarget
// every other send uses, resolving it as a direct session target so no role lookup (and no
// chance of re-picking a different holder) is involved.
func (s *server) mentionResolutionFor(
	ctx context.Context, target ResolvedMention, pending *model.CommentDelivery,
) (ResolvedMention, *string) {
	if pending == nil || (pending.SessionID == nil && pending.ResolveError == nil) {
		resolved := s.resolveMentionTarget(ctx, target.Target, target.Delivery, 0)
		if resolved.ResolveError == "" {
			return resolved, nil
		}
		return resolved, &resolved.ResolveError
	}
	resumed := ResolvedMention{Target: target.Target, Delivery: pending.Delivery, SessionID: pending.SessionID}
	if pending.ResolveError != nil {
		resumed.ResolveError = *pending.ResolveError
	}
	if pending.SessionID != nil {
		recheck := s.resolveMentionTarget(ctx, "session:"+*pending.SessionID, pending.Delivery, 0)
		resumed.SessionID = recheck.SessionID
		resumed.ResolveError = recheck.ResolveError
		resumed.attemptSessionID = recheck.attemptSessionID
		resumed.title = recheck.title
	}
	return resumed, pending.ResolveError
}

// recordCommentDeliveryResolution writes onto the claimed attempt row, before a send, the
// resolution that send is made with, renews the claim, and returns the row that write left and
// the claim renewed. A pending attempt names the session its frame is going to, so the mentioned
// session can answer that frame while it is still in flight and can still answer it after the
// sender dies without settling - the same rule the message path gets by resolving before it
// claims. The comment path cannot resolve before it claims, because a resumed attempt's pin is
// only known under the mention's lock, so it records the resolution in a statement of its own.
// That statement is scoped to this sender's claim, like both statements of the settle
// transaction: an attempt another sender has since resumed keeps what that sender recorded, and
// this sender reports the resolution it made without writing it anywhere, with held = false and
// the claim it held. The claim moves with every such write, so a sender trying again through a
// listener take-over (takeoverRetry.retry) renews it before each try and settles on the latest.
//
// A session already pinned is kept, the coalesce recordPendingMessageDelivery makes on the
// message twin, spelled once here in SQL too. The recheck behind a resumed
// attempt asks only whether that same session can still receive this mode, so it can return
// that session or nothing at all: a listener that cannot answer - the outage this shape exists
// for - must not un-name the session holding the frame, or that session's reply is refused for
// the life of the comment.
func (s *server) recordCommentDeliveryResolution(
	ctx context.Context,
	comment model.Comment,
	target ResolvedMention,
	claim attemptClaim,
	resolveError *string,
) (model.CommentDelivery, attemptClaim, bool, error) {
	renewed := claim
	// In a transaction of its own, as every write a keyed request makes is, so the request's
	// commit mark hooks it (markRequestKeyCommitted).
	tx, err := s.begin(ctx)
	if err != nil {
		return model.CommentDelivery{}, claim, false, err
	}
	defer tx.Rollback(ctx)
	recorded, err := scanCommentDelivery(tx.QueryRow(ctx, `
		update comment_deliveries
		set claimed_at = now(), delivery = $5, session_id = coalesce(session_id, $6), resolve_error = $7
		where comment_id = $1 and target = $2 and attempt = $3
		  and state = 'pending' and claimed_at = $4
		returning `+commentDeliveryColumns+`, claimed_at`,
		comment.ID, target.Target, claim.attempt, claim.claimedAt, target.Delivery, target.SessionID, resolveError,
	), &renewed.claimedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.CommentDelivery{
			CommentID: comment.ID, Target: target.Target, Attempt: claim.attempt,
			Delivery: target.Delivery, SessionID: target.SessionID,
		}, claim, false, nil
	}
	if err != nil {
		return model.CommentDelivery{}, claim, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return model.CommentDelivery{}, claim, false, err
	}
	return recorded, renewed, true, nil
}

// holdCommentDeliveryClaim is the re-check of the claim a mention's sender holds on its attempt,
// made after the copy rule and before the send (deliverResolvedCommentMention), the comment twin
// of holdMessageDeliveryClaim: it renews that claim in one statement scoped to it, as the settle's
// statements are, in a transaction of its own, as every write a keyed request makes is
// (markRequestKeyCommitted). It answers the claim it renewed, and held = false, with claim
// unchanged, when the claim is no longer this sender's: the attempt was answered, taken by
// another sender, or settled by its post's delete meanwhile, and the settle that follows reads
// which.
func (s *server) holdCommentDeliveryClaim(
	ctx context.Context, comment model.Comment, target string, claim attemptClaim,
) (attemptClaim, bool, error) {
	tx, err := s.begin(ctx)
	if err != nil {
		return claim, false, err
	}
	defer tx.Rollback(ctx)
	renewed := claim
	err = tx.QueryRow(ctx, `
		update comment_deliveries set claimed_at = now()
		where comment_id = $1 and target = $2 and attempt = $3 and state = 'pending' and claimed_at = $4
		returning claimed_at
	`, comment.ID, target, claim.attempt, claim.claimedAt).Scan(&renewed.claimedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return claim, false, nil
	}
	if err != nil {
		return claim, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return claim, false, err
	}
	return renewed, true, nil
}

// deliverResolvedCommentMention delivers one mention of a comment: it claims an attempt in one
// short transaction, resolves with nothing held, records that resolution on the claimed row,
// sends while that record, and the re-check of the claim after the copy rule, still find the
// claim its own, then records the outcome in a second transaction, and settles behind it every
// earlier attempt its send superseded (supersedeOvertakenAttempts). The listener never runs
// inside a transaction.
//
// resume binds the claim (claimCommentDeliveryAttempt): the attempt the mention sender's lane was
// queued for and the claim this process has held on it since its comment committed, an owed
// attempt's number for the delivery sweep, and nothing for a Retry. takeover is the pacing the
// sends start in. A send the comment's own lane makes carries on in the window its mention's
// resolution started before the transaction opened (resolveThroughTakeover, mentionSend.takeover),
// so a resolution that waited a take-over out is not given a second window and the comment costs
// one in all, now spent after its response rather than inside it - unless the send waited on a
// held lane first, whose wait has no bound, and then its delivery starts a window of its own;
// every other caller starts one.
//
// A send that meets a listener take-over tries again under the attempt it claimed
// (takeoverRetry.retry): it resolves again only the recipient the attempt names - the session its
// row is pinned to, rechecked as mentionResolutionFor rechecks it, or the mention's own target for a
// row no session is pinned to yet - records that resolution and renews its claim, and sends under
// the same key, until a try ends otherwise or the window closes; the attempt settles with the last
// try's outcome.
//
// Before each try it asks whether the session the resolution names must take an earlier event of
// the comment's owner first (mentionCopyHolder): an event the outbox still owes a send
// that session may take, which the outbox's own order puts before this comment. Then it makes no
// try and settles nothing: the attempt stays pending under the claim this call renewed, and the
// call answers, beside that pending attempt, a *mentionHeldForOrder carrying that claim, which its
// caller hands to the mention sender's lane for that session (sendCommentMention,
// resumeOwedDelivery, retryCommentMention), so the send is made again once the outbox has sent
// what comes first. A read of that rule that fails is answered the same way, as a wait behind no
// event (mentionHeldForOrder.unread): the send keeps its claim and its place on its lane, so the
// owner's later comments to the session stay behind it, and it tries again a moment later by
// reading the rule alone for that session, as a send held behind an event does (sendCommentMention).
// A rule that holds the send behind nothing is read with nothing held too, so the claim is checked
// again after it and renewed (holdCommentDeliveryClaim): a claim no longer this sender's - a delete
// settled the attempt while the rule was read - makes no try, and the call settles on the row as
// it stands.
//
// Attempt 1 of a comment whose other routes were decided on its mentions' resolution
// (mentions_decide_routes, resolveCommentDeliveries) keeps the resolution it was opened with,
// whichever sender finishes it - the mention sender's lane, the delivery sweep, or a Retry that
// takes it after its sender died. A pinned session is only rechecked, and a resolution that
// reached no session settles failed with its resolve error, never resolved again: the comment's
// route and author fan-outs went out on that outcome, so a session this mention reached now could
// hear the comment from them too, under a key the listener cannot recognise as a repeat of
// theirs. A row that recorded neither a session nor an error - a lookup the listener did not
// answer in time (resolveMentionTarget), whose session route the outbox holds back instead
// (publishFallbackCopies in internal/dispatch/outbox) - has no resolution to keep and is resolved
// as any other.
func (s *server) deliverResolvedCommentMention(
	ctx context.Context,
	comment model.Comment,
	created model.Event,
	target ResolvedMention,
	actor model.Actor,
	resume attemptClaim,
	takeover takeoverRetry,
) (model.CommentDelivery, *mentionHeldForOrder, error) {
	claimed, err := s.claimCommentDeliveryAttempt(ctx, comment, target, resume)
	if err != nil {
		return model.CommentDelivery{}, nil, err
	}
	if claimed.settled != nil {
		if claimed.superseded {
			settled, err := s.supersedeCommentDelivery(ctx, claimed.comment, *claimed.settled, actor, resume)
			return settled, nil, err
		}
		return *claimed.settled, nil, nil
	}
	stored := claimed.comment
	decided := claimed.pending != nil && claimed.pending.Attempt == 1 &&
		(claimed.pending.SessionID != nil || claimed.pending.ResolveError != nil) && mentionsDecideRoutes(created)
	target, resolveError := s.mentionResolutionFor(ctx, target, claimed.pending)
	recorded, held, mine, err := s.recordCommentDeliveryResolution(ctx, stored, target, claimed.attemptClaim, resolveError)
	if err != nil {
		return model.CommentDelivery{}, nil, err
	}
	// The statement that recorded the resolution is scoped to this sender's claim, and it is the
	// last word on that claim before the copy rule; the re-check of the claim after the copy rule
	// (holdCommentDeliveryClaim, in send below) is the last word on it before the send. A claim
	// the record no longer found is no longer this sender's to send on: a delete settled the
	// attempt while the resolution ran (queueDeletedPostSettlement moves claimed_at for exactly
	// this), or another sender took it over. So nothing is sent, and the settle reads the row as it
	// stands and appends whatever receipt that row still owes, as the message sender's settle does
	// once its renew finds its claim gone (deliverMessageResuming). The send is held behind no
	// event either: the attempt is no longer this sender's to send later, so its lane has nothing
	// to wait for.
	if !mine {
		settled, err := s.completeCommentDelivery(ctx, stored, recorded, actor, held, sendOutcome{})
		return settled, nil, err
	}
	frame, err := json.Marshal(struct {
		Event    model.Event `json:"event"`
		Delivery any         `json:"delivery"`
	}{
		Event: mentionFrameEvent(created, stored),
		Delivery: map[string]any{
			"attempt":    claimed.attempt,
			"mode":       target.Delivery,
			"comment_id": stored.ID,
			"target":     target.Target,
		},
	})
	if err != nil {
		return model.CommentDelivery{}, nil, fmt.Errorf("encode comment mention delivery frame: %w", err)
	}
	// The key is the mention's: its target and the mode the comment recorded on it, never the
	// mode of this attempt (model.CommentMentionIdempotencyKey), so a second frame of this
	// mention repeats the key of the first whichever modes the two attempts went in and the
	// recipient's host drops it - and so does every try this send makes again through a listener
	// take-over.
	// When the issue route's copy is suppressed for this send: model.CommentEventPayload.SuppressRoute.
	key := model.CommentMentionIdempotencyKey(stored.ID, target.Target, claimed.mentionMode)
	// What the comment itself wants back, the same for every try. The mode is read inside the
	// send instead, because a try after a listener take-over resolves the mention again and
	// sends in the mode that resolution names (mentionResolutionFor).
	wanted := commentExpectsReply(stored)
	var outcome sendOutcome
	// heldBy is the earlier event a try found the session must take first, which it made no try
	// behind; orderErr is a read of that rule that failed. Either ends the tries: the answer is no
	// take-over's (retryableDeliveryFailure).
	var heldBy *model.MentionCopyHolder
	var orderErr error
	// claimErr is a re-check of the claim that failed. It ends the tries too, as a re-check that
	// turned mine false does (mentionClaimGoneFailure).
	var claimErr error
	send := func() string {
		if heldBy, orderErr = s.mentionCopyHolder(ctx, created, target); heldBy != nil || orderErr != nil {
			return mentionWaitsFailure
		}
		if s.afterMentionCopyRule != nil {
			s.afterMentionCopyRule()
		}
		// The copy rule is read with nothing held, as the resolution is: one statement, and up to
		// mentionLookupTimeout for each role route an earlier event still owes. A delete that
		// commits meanwhile settles the attempt and moves its claim (queueDeletedPostSettlement),
		// so the claim is checked again after the rule, and renewed, in one statement scoped to
		// it: a claim no longer this sender's sends nothing.
		if held, mine, claimErr = s.holdCommentDeliveryClaim(ctx, stored, target.Target, held); claimErr != nil || !mine {
			return mentionClaimGoneFailure
		}
		// A comment mention is never the live view's model and thinking switch, so it asks for no
		// connected session: a stopped session the listener knows takes it when it runs again.
		outcome = s.sendResolvedDelivery(ctx, target, target.Target, stored.Body, key, nil, wanted, frame, false)
		return outcome.failure
	}
	if decided && claimed.pending.SessionID == nil {
		// The resolution the comment's routes were decided on reached no session; its resolve
		// error is this attempt's outcome, with nothing to try again.
		send()
	} else {
		err = takeover.retry(ctx, send, func() (bool, error) {
			// A pinned row is rechecked; with no session pinned yet the recipient is still the
			// mention's target, resolved afresh rather than sent the resolve error the row holds.
			var pinned *model.CommentDelivery
			if recorded.SessionID != nil {
				pinned = &recorded
			}
			var renewed bool
			var err error
			target, resolveError = s.mentionResolutionFor(ctx, target, pinned)
			recorded, held, renewed, err = s.recordCommentDeliveryResolution(ctx, stored, target, held, resolveError)
			return renewed, err
		})
		if err != nil {
			return model.CommentDelivery{}, nil, err
		}
	}
	if claimErr != nil {
		return model.CommentDelivery{}, nil, claimErr
	}
	if !mine {
		// The re-check after the copy rule found the claim no longer this sender's, and no try was
		// made on it: the settle reads the row as it stands, as the arm above does.
		settled, err := s.completeCommentDelivery(ctx, stored, recorded, actor, held, sendOutcome{})
		return settled, nil, err
	}
	if orderErr != nil {
		// Nothing was sent, and whether the session must take an earlier event first is not
		// known: the send waits as one that waited behind an event does, under the claim this call
		// renewed, behind no event, and its lane parks it (park).
		slog.Error("dispatch: read whether a comment mention's session must take an earlier event first; the send waits",
			"comment", stored.ID, "target", target.Target, "attempt", recorded.Attempt, "error", orderErr)
		return recorded, &mentionHeldForOrder{comment: stored, target: target, claim: held, unread: true}, nil
	}
	if heldBy != nil {
		return recorded, &mentionHeldForOrder{comment: stored, target: target, claim: held, by: *heldBy}, nil
	}
	if outcome.roleNotKept {
		waiting, released, err := s.awaitMentionRoleHolder(ctx, recorded, held)
		if err != nil || released {
			return waiting, nil, err
		}
	}
	settled, err := s.completeCommentDelivery(ctx, stored, recorded, actor, held, outcome)
	if err != nil {
		return model.CommentDelivery{}, nil, err
	}
	if err := s.supersedeOvertakenAttempts(ctx, stored, settled, actor); err != nil {
		// The attempt stays pending, claim-free and sent by nobody: a later attempt of its mention
		// was sent, and the delivery sweep owes only the attempts that stand
		// (model.OwedMentionAttemptSQL). So no copy is delivered twice and none is lost, and the
		// next delivery sweep settles it superseded (settleSupersededMentions).
		slog.Error("dispatch: settle the attempts a comment mention's send superseded",
			"comment", stored.ID, "target", settled.Target, "attempt", settled.Attempt, "error", err)
	}
	return settled, nil, nil
}

// awaitMentionRoleHolder gives back this sender's claim on a refused role mention. The sweep
// retries the same attempt under the mention's original key, with no extra receipt or copy.
func (s *server) awaitMentionRoleHolder(ctx context.Context, attempt model.CommentDelivery, claim attemptClaim) (model.CommentDelivery, bool, error) {
	tx, err := s.begin(ctx)
	if err != nil {
		return model.CommentDelivery{}, false, err
	}
	defer tx.Rollback(ctx)
	waiting, err := scanCommentDelivery(tx.QueryRow(ctx, `
		update comment_deliveries set claimed_at = null
		where comment_id = $1 and target = $2 and attempt = $3
		  and state = 'pending' and claimed_at = $4
		  and created_at > now() - make_interval(secs => $5)
		returning `+commentDeliveryColumns,
		attempt.CommentID, attempt.Target, claim.attempt, claim.claimedAt, roleHolderWait.Seconds(),
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return model.CommentDelivery{}, false, nil
	}
	if err != nil {
		return model.CommentDelivery{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return model.CommentDelivery{}, false, err
	}
	return waiting, true, nil
}

// mentionWaitsFailure is what a try that waited for an earlier event answers the take-over loop:
// no take-over's failure (retryableDeliveryFailure), so the loop makes no further try. No attempt
// records it: the call answers a *mentionHeldForOrder instead and settles nothing.
const mentionWaitsFailure = "the mention waits for an earlier event of its comment's owner"

// mentionClaimGoneFailure is what a try answers the take-over loop when the re-check of its claim
// after the copy rule (holdCommentDeliveryClaim) found the attempt no longer this sender's, or
// failed: no take-over's failure (retryableDeliveryFailure), so the loop makes no further try. No
// attempt records it: the call settles on the row as it stands, or ends with the re-check's error.
const mentionClaimGoneFailure = "the mention's claim on its attempt is no longer its sender's"

// mentionHeldForOrder is the answer of a mention's send that waited for an earlier event of its
// comment's owner (mentionCopyHolder) and made no try: the comment as the claim read it, the
// mention as last resolved, naming the session it waits to reach, the claim the call renewed on
// its attempt, which stays pending, and the earlier event it waits behind. The caller hands it to
// the mention sender's lane for that session (send), which writes the claim again while the send
// waits and makes it again under it. unread is that the read of the rule failed: the send waits
// all the same, behind no event, so it is no held copy (mentionSend.held, park).
type mentionHeldForOrder struct {
	comment model.Comment
	target  ResolvedMention
	claim   attemptClaim
	by      model.MentionCopyHolder
	unread  bool
}

// send is the mention sender's send that takes the held attempt up again, for a caller that holds
// no lane of its own (resumeOwedDelivery, retryCommentMention): bound to the attempt and the
// claim the held call left on it, queued on the lane of the session it waits to reach, as actor,
// with a take-over window of its own, held from now, a moment the caller read on the mention
// sender's clock (mentionSender.sendClock), behind the event it waits behind, or behind none when
// the read of the rule failed (held).
func (h *mentionHeldForOrder) send(created model.Event, actor model.Actor, takeover takeoverRetry, now time.Time) mentionSend {
	item := mentionSend{
		comment: h.comment, created: created, mention: h.target, actor: actor,
		attempt: h.claim.attempt, claimed: h.claim.claimedAt, takeover: takeover,
	}
	item.held(h, now)
	return item
}

// mentionCopyHolder is the earlier event of the comment's owner that a send of a mention of the
// comment whose comment.created event is created, to the session target names, waits behind - an
// event the outbox still owes a send that session may take: one to the owner's topic family,
// which the session may follow, one to that session's own subject, or one an event whose
// recipient read failed may owe any session; or a role route whose role that session holds now -
// and nil while it waits for none (copyrule.Holder, model.MentionCopyRuleSQL). It
// is the order the outbox keeps for its own sends, which this send would otherwise pass, since it
// reaches the session outside the outbox (planChains in internal/dispatch/outbox).
//
// Nothing waits in a deployment no outbox publishes (Deps.OutboxPublishes false): no earlier event
// is ever sent there, so there is no order to keep and the wait would never end. Nor does a send
// to no session: a target the resolution reached no session for, or refused, fails without
// reaching anyone (sendResolvedDelivery).
func (s *server) mentionCopyHolder(ctx context.Context, created model.Event, target ResolvedMention) (*model.MentionCopyHolder, error) {
	if target.SessionID == nil || target.ResolveError != "" {
		return nil, nil
	}
	return s.mentionCopyHolderFor(ctx, created, *target.SessionID)
}

// mentionCopyHolderFor is mentionCopyHolder for a send to sessionID, the rule a send held before
// reads again before it tries once more (sendCommentMention): copyrule.Holder, the one read of the
// rule both roads of a copy make, in one statement, for sessionID's own subject. Each role route
// an earlier event still owes is asked of the listener (roleHolderMayBe, within
// mentionLookupTimeout): the route holds the send when the holder is sessionID, as planChains keys
// the route on whoever holds the role at its next batch, and when the read fails in any way but
// the listener saying the role has no holder, since sessionID may be the holder - the lane tries
// again a moment later (mentionOrderRetry).
func (s *server) mentionCopyHolderFor(
	ctx context.Context, created model.Event, sessionID string,
) (*model.MentionCopyHolder, error) {
	if !s.deps.OutboxPublishes {
		return nil, nil
	}
	return copyrule.Holder(ctx, s.deps.Store.Pool, created.ID, contracts.LegacyAgentSubject(sessionID),
		func(ctx context.Context, role string) bool { return s.roleHolderMayBe(ctx, role, sessionID) })
}

// roleHolderMayBe is whether sessionID holds role now, or may. Only two answers are a no: the
// listener's own refusal that no live session holds the role (dispatchenvoy.ErrNoRoleHolder), and a
// holder that is another session. Everything else holds the send, since it says nothing about who
// holds the role: unreachable, timed out within mentionLookupTimeout, a status the listener did
// not explain or chose for another reason - a 500 for a claim record it cannot read - an answer
// that does not decode, and an answer that names no holder. A deployment with no listener reaches
// no session, so it answers no.
func (s *server) roleHolderMayBe(ctx context.Context, role, sessionID string) bool {
	if s.deps.Envoy == nil {
		return false
	}
	lookup, cancel := s.clock().WithTimeout(ctx, mentionLookupTimeout)
	defer cancel()
	holder, err := s.deps.Envoy.Role(lookup, role)
	switch {
	case errors.Is(err, dispatchenvoy.ErrNoRoleHolder):
		return false
	case err != nil || holder.SessionID == "":
		return true
	}
	return holder.SessionID == sessionID
}

// supersedeOvertakenAttempts settles superseded every earlier attempt of sent's mention that this
// send has delivered the comment in the place of and no sender holds: the attempt a lane stood
// down from because this one was in flight (claimCommentDeliveryAttempt), which the delivery
// sweep sends no more than any other overtaken attempt. A lane that reaches such an attempt after
// this send has landed settles it itself, under the same guard, and the sweep settles one neither
// of them did (settleSupersededMentions), so each is settled once and by whichever comes first.
//
// It costs a read only when this send settled an attempt past the first, which is the only way an
// earlier attempt can exist, and nothing at all when that send delivered nothing: a failed
// attempt supersedes none, and the attempt it overtook stands and is sent again
// (model.MentionAttemptStandsSQL), under the same key this send went under. A queued attempt
// delivered the comment as a sent one did - the listener took it and stores it for the session -
// so it supersedes exactly what a sent one does.
func (s *server) supersedeOvertakenAttempts(
	ctx context.Context, comment model.Comment, sent model.CommentDelivery, actor model.Actor,
) error {
	if !model.DeliveryTaken(sent.State) || sent.Attempt < 2 {
		return nil
	}
	rows, err := s.deps.Store.Pool.Query(ctx, `
		select `+commentDeliveryColumns+`
		from comment_deliveries
		where comment_id = $1 and target = $2 and attempt < $3
		  and state = 'pending' and `+model.DeliveryClaimFreeSQL+`
		order by attempt
	`, comment.ID, sent.Target, sent.Attempt)
	if err != nil {
		return err
	}
	overtaken, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.CommentDelivery, error) {
		return scanCommentDelivery(row)
	})
	if err != nil {
		return err
	}
	for _, attempt := range overtaken {
		if _, err := s.supersedeCommentDelivery(
			ctx, comment, attempt, actor, attemptClaim{attempt: attempt.Attempt},
		); err != nil {
			return err
		}
	}
	return nil
}

// mentionsDecideRoutes reports whether a comment.created event records that the comment's other
// routes were decided on its mentions' resolution (model.CommentEventPayload.MentionsDecideRoutes):
// the creating request holds the payload it appended, every later sender the one
// loadCommentCreatedEvent decoded. An event written before the field was is read as false.
func mentionsDecideRoutes(created model.Event) bool {
	switch payload := created.Payload.(type) {
	case model.CommentEventPayload:
		return payload.MentionsDecideRoutes
	case map[string]any:
		decided, _ := payload["mentions_decide_routes"].(bool)
		return decided
	}
	return false
}

// mentionFrameEvent is the comment.created event a mention's frame replays, carrying the
// comment's text as stored holds it - the comment as its claim read it under the owner lock
// (claimCommentDeliveryAttempt) - rather than as the event recorded it when the comment was
// created: its body, cut to the share an event carries (model.EventBody), and the time of its
// last edit, which are what an edit of a comment moves. The rest of the event - the mentions as
// they were resolved, the thread, the routes the outbox decided on - is the creation's, which no
// later write changes. So a frame carries no text that an edit committed before its claim
// replaced, and it says what the body sent beside it says (listenerSendInput). created carries
// the creating request's model.CommentEventPayload or, for every later sender, the map
// loadCommentCreatedEvent decoded, as mentionsDecideRoutes reads it; either is copied, never
// written, since the mention sender hands one event to every mention of its comment.
func mentionFrameEvent(created model.Event, stored model.Comment) model.Event {
	body, truncated := model.EventBody(stored.Body)
	switch payload := created.Payload.(type) {
	case model.CommentEventPayload:
		payload.Body, payload.BodyTruncated, payload.EditedAt = body, truncated, stored.EditedAt
		created.Payload = payload
	case map[string]any:
		copied := maps.Clone(payload)
		copied["body"], copied["edited_at"] = body, stored.EditedAt
		// The key is omitted where the body rides whole, as the payload's own omitempty omits it.
		delete(copied, "body_truncated")
		if truncated {
			copied["body_truncated"] = true
		}
		created.Payload = copied
	}
	return created
}

// loadCommentCreatedEvent reads comment's comment.created event within the comment's owner, so
// the read walks that owner's events by its (issue_key, seq) or (artifact_id, seq) index instead
// of matching the payload id across the whole log. A comment has one comment.created event, and
// every caller asks about a recent comment, so the walk starts from the owner's newest event.
//
// The event names its owner's project as every reader of the log reads it (eventSelect, and the
// outbox's readBatchSQL): the issue's or the document's, the value the append read from the same
// row (events.Broker's lockEventOwner), which no route changes afterwards (project_scope.go). The
// event row cannot hold it, since its project_key names a project's own event alone
// (events_one_owner, migration 0027). Each caller builds a mention's frame from this event (a
// retry, the delivery sweep, a keyed repeat), as the comment's create builds its first one from the
// event it appended, and a frame of a document's comment has no issue: its event's project is all a
// reader of the frame has to tell whose document it is.
func (s *server) loadCommentCreatedEvent(ctx context.Context, q queryer, comment model.Comment) (model.Event, error) {
	ownerColumn, ownerID := commentEventOwner(comment)
	var event model.Event
	var actor, payload []byte
	if err := q.QueryRow(ctx, eventSelect+`
		where e.`+ownerColumn+` = $1 and e.type = 'comment.created' and e.payload ->> 'id' = $2
		order by e.seq desc
		limit 1
	`, ownerID, comment.ID).Scan(
		&event.ID, &event.IssueKey, &event.ArtifactID, &event.Project, &event.Seq, &event.Type,
		&actor, &event.Notify, &event.CreatedAt, &payload,
	); err != nil {
		return model.Event{}, err
	}
	if err := json.Unmarshal(actor, &event.Actor); err != nil {
		return model.Event{}, fmt.Errorf("decode comment-created event actor: %w", err)
	}
	if err := json.Unmarshal(payload, &event.Payload); err != nil {
		return model.Event{}, fmt.Errorf("decode comment-created event payload: %w", err)
	}
	return event, nil
}

// commentEventOwner is the events column and value naming comment's owner, so a read of its
// events walks that owner's (issue_key, seq) or (artifact_id, seq) index.
func commentEventOwner(comment model.Comment) (column, id string) {
	switch {
	case comment.IssueKey != nil:
		return "issue_key", *comment.IssueKey
	case comment.ArtifactID != nil:
		return "artifact_id", *comment.ArtifactID
	}
	return "issue_key", ""
}

// commentDeliveryColumns is the comment_deliveries select list scanCommentDelivery reads, in
// scan order. commentSideTablesQuery unions it with commentMentionColumns, which must change with
// it.
const commentDeliveryColumns = `comment_id::text, target, attempt, delivery, session_id, envelope_id, duplicate, state, error, resolve_error, reply_id::text, created_at`

// commentMentionColumns is the comment_mentions select list that commentSideTablesQuery unions
// with commentDeliveryColumns. It must list the same columns in the same order and types as
// commentDeliveryColumns, a typed null where a mention has no value: a column it lacks fails the
// union, and a column out of place is read as another. scanCommentSideTables reads a mention's
// comment id, target, delivery and resolved session id by their places in this list.
const commentMentionColumns = `comment_id::text, target, null::integer, delivery, resolved_session_id, null::text, null::boolean, null::text, null::text, null::text, null::text, null::timestamptz`

// scanCommentDelivery decodes one commentDeliveryColumns row; extra receives any columns
// selected after them.
func scanCommentDelivery(row pgx.Row, extra ...any) (model.CommentDelivery, error) {
	var attempt model.CommentDelivery
	fields := []any{
		&attempt.CommentID, &attempt.Target, &attempt.Attempt, &attempt.Delivery, &attempt.SessionID,
		&attempt.EnvelopeID, &attempt.Duplicate, &attempt.State, &attempt.Error, &attempt.ResolveError,
		&attempt.ReplyID, &attempt.CreatedAt,
	}
	if err := row.Scan(append(fields, extra...)...); err != nil {
		return model.CommentDelivery{}, err
	}
	return attempt, nil
}

func loadCommentDelivery(ctx context.Context, q queryer, commentID, target string, attemptNumber int) (model.CommentDelivery, error) {
	return scanCommentDelivery(q.QueryRow(ctx, `
		select `+commentDeliveryColumns+`
		from comment_deliveries
		where comment_id = $1 and target = $2 and attempt = $3
	`, commentID, target, attemptNumber))
}

// createCommentDeliveryInput is the body of POST /api/v1/comments/{id}/deliveries and of POST
// /api/v2/comments/{id}/deliveries (createCommentDeliveryV2).
type createCommentDeliveryInput struct {
	Actor    *model.Actor `json:"actor"`
	Target   *string      `json:"target"`
	Delivery string       `json:"delivery" required:"true"`
}

func (s *server) createCommentDelivery(w http.ResponseWriter, r *http.Request) {
	actor, human, err := s.optionalActor(r)
	if err != nil {
		s.writeAuthenticationError(w, r, err)
		return
	}
	var input createCommentDeliveryInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if !human {
		if actor, err = bearerSessionActor(r, actor, input.Actor); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
	}
	s.retryCommentMention(w, r, actor, input)
}

// retryCommentMention opens a new delivery attempt of one mention of the comment the path's {id}
// names, in the mode input asks, for actor, once the route has read its body and resolved who
// acts: the work of POST /api/v1/comments/{id}/deliveries and POST /api/v2/comments/{id}/deliveries.
// It answers the attempt as it settled, or the refusal.
func (s *server) retryCommentMention(w http.ResponseWriter, r *http.Request, actor model.Actor, input createCommentDeliveryInput) {
	if !validDelivery(input.Delivery) {
		writeError(w, r, apicode.MentionInput, "delivery must be one of btw, aside, steer")
		return
	}
	comment, err := s.loadComment(r.Context(), s.deps.Store.Pool, r.PathValue("id"))
	if err != nil {
		writeError(w, r, apicode.CommentNotFound, "comment not found")
		return
	}
	// A delivery of a deleted comment would send the text the delete withdrew, so there is
	// nothing left to send.
	if comment.DeletedAt != nil {
		s.writeHandlerError(w, r, deletedPostError(refs.ItemComment))
		return
	}
	rows, err := s.deps.Store.Pool.Query(r.Context(), `
		select target from comment_mentions where comment_id = $1 order by target
	`, comment.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	targets := []string{}
	for rows.Next() {
		var target string
		if err := rows.Scan(&target); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		targets = append(targets, target)
	}
	if err := rows.Err(); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	rows.Close()
	if len(targets) == 0 {
		writeError(w, r, apicode.CommentNotFound, "comment has no mentions")
		return
	}
	target := ""
	if input.Target == nil {
		if len(targets) != 1 {
			writeError(w, r, apicode.MentionInput, "target is required when a comment has multiple mentions")
			return
		}
		target = targets[0]
	} else {
		target = *input.Target
		found := false
		for _, candidate := range targets {
			if candidate == target {
				found = true
				break
			}
		}
		if !found {
			writeError(w, r, apicode.MentionInput, "target must name one of the comment mentions")
			return
		}
	}
	created, err := s.loadCommentCreatedEvent(r.Context(), s.deps.Store.Pool, comment)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	resolved := ResolvedMention{Target: target, Delivery: input.Delivery}
	// The send outlives the request's connection, as createStoredMessage's does: the attempt is
	// committed before the listener call, a cut connection must not strand it, and one a process
	// death strands the delivery sweep resumes.
	attempt, held, err := s.deliverResolvedCommentMention(
		context.WithoutCancel(r.Context()), comment, created, resolved, actor, attemptClaim{}, s.newTakeoverRetry(),
	)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if held != nil {
		// The session must take an earlier event of the comment's owner first, or may: the
		// attempt is pending, and the mention sender's lane for that session sends it once the
		// outbox has sent that event. The answer is the pending attempt, as a send still on its
		// way is.
		s.mentions.enqueue(context.WithoutCancel(r.Context()), held.send(created, actor, s.newTakeoverRetry(), s.mentions.sendClock().Now()))
	}
	WriteJSON(w, http.StatusCreated, attempt)
}

// commentReplyInput is the body of POST /api/v1/comments/{id}/reply and of POST
// /api/v2/comments/{id}/replies (replyCommentV2).
type commentReplyInput struct {
	Actor   *model.Actor `json:"actor"`
	Target  *string      `json:"target"`
	Attempt int          `json:"attempt" required:"true"`
	Body    *string      `json:"body"`
	Error   *string      `json:"error"`
	// ReplyToBlock is the id of the block of comment {id} the reply answers ("b2"), and Quote
	// and Occurrence the words of that block the reply quotes, as commentInput's.
	ReplyToBlock *string `json:"reply_to_block"`
	Quote        *string `json:"quote"`
	Occurrence   *int    `json:"occurrence"`
}

// commentReplyPlan is everything a delivery callback's reply is decided on, read and planned
// before the route takes its first row lock (replyRowPlan), with the thread that reply joins.
type commentReplyPlan struct {
	replyRowPlan
	// thread is the head of the thread the reply joins, with ReplyBlock set to the block of
	// the answered comment the reply names (nil when it names none).
	thread commentThreadTarget
	// stored is what the reply is in the node and tuple store (commentStoreWrite): its node,
	// written in the batch that inserts its row, and its facts, written after its event.
	stored commentStoreWrite
}

// planCommentReply plans one delivery callback's reply under the comment's owner lock and above
// every row lock: the thread climb, the block the reply names, with the words of it the reply
// quotes (quote, occurrence), and the index its comment owes, the reply's own index and
// references, and what it is in the node and tuple store, for an id and a created_at reserved
// here. Nothing it reads is read again below, and nothing it plans is written here. who is the
// session replying, which a block it may not see is refused to.
//
// The reply row is not inserted yet, so what no read of that row can answer is handed over: the
// document its `#id`s resolve against, named by the fields that row will hold (planPendingItem,
// refs.PendingSource), exactly as the comments route hands it over for a row it has only
// queued. The named block is addressed under the reply's owner here for the same reason: the
// read that gives a stored reply its block would find no row yet, and addressing a document's
// comment is itself a read (ownerAddress).
func (s *server) planCommentReply(
	ctx context.Context, tx pgx.Tx, who model.Actor, comment model.Comment, body string, replyToBlock, quote *string, occurrence *int,
) (commentReplyPlan, error) {
	var plan commentReplyPlan
	var err error
	owner := ownerOf(comment.IssueKey, comment.ArtifactID)
	if plan.thread, err = s.threadHeadOf(ctx, tx, owner, comment); err != nil {
		plan.refusal, err = deferredRefusal(err)
		return plan, err
	}
	if replyToBlock != nil {
		repair, block, err := s.planReplyBlock(ctx, tx, who, refs.ItemComment, comment.ID, *replyToBlock, "reply_to_block", apicode.InvalidComment, quote, occurrence)
		if err != nil {
			plan.refusal, err = deferredRefusal(err)
			return plan, err
		}
		plan.parentIndex, plan.thread.ReplyBlock = repair, block
		issueKey, project, slug, err := s.ownerAddress(ctx, tx, owner)
		if err != nil {
			return plan, err
		}
		plan.replyBlock = block.replyBlock(issueKey, project, slug)
	}
	if err := tx.QueryRow(ctx, `select gen_random_uuid()::text, clock_timestamp()`).Scan(&plan.id, &plan.createdAt); err != nil {
		return plan, err
	}
	// The reply carries no anchor - a callback reply names none - and belongs to whatever the
	// comment it answers belongs to, in that one's project.
	replyProject, replyParties, err := graphstore.ScopeOf(ctx, tx, comment.IssueKey, comment.ArtifactID)
	if err != nil {
		return plan, err
	}
	if plan.stored, err = commentStored(ctx, tx, plan.id, who, plan.createdAt, graphstore.VisibilityProject, nil, comment.ArtifactID, replyProject, replyParties); err != nil {
		return plan, err
	}
	plan.changes, plan.write, err = s.planPendingItem(ctx, tx, who, refs.ItemComment, plan.id, body, refs.PendingSource{
		IssueKey: comment.IssueKey, ArtifactID: comment.ArtifactID, ReplyTo: plan.thread.ReplyTo, AskID: plan.thread.AskID,
	}, plan.createdAt, true)
	return plan, err
}

func (s *server) replyComment(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(r.Header.Get("Authorization")) == "" {
		writeError(w, r, apicode.ReplyForbidden, "reply requires an agent bearer token")
		return
	}
	var input commentReplyInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.answerCommentDelivery(w, r, input)
}

// answerCommentDelivery is the mentioned session's answer to one delivery attempt of the comment
// the path's {id} names - a reply's body, or the error the session met - once the route has read
// its body: the work of POST /api/v1/comments/{id}/reply and POST /api/v2/comments/{id}/replies,
// whose caller has already shown a bearer credential. It answers the reply, an answered attempt's
// stored reply, the failed attempt, or the refusal.
func (s *server) answerCommentDelivery(w http.ResponseWriter, r *http.Request, input commentReplyInput) {
	actor, ok := s.requireActor(w, r, input.Actor)
	if !ok {
		return
	}
	if actor.Kind != "session" || input.Attempt < 1 || (input.Body == nil) == (input.Error == nil) {
		writeError(w, r, apicode.ReplyForbidden, "reply requires one body or error for a delivery attempt")
		return
	}
	if input.Body != nil {
		if strings.TrimSpace(*input.Body) == "" {
			writeError(w, r, apicode.MentionInput, "comment body is required")
			return
		}
		// A reply is stored as a comment of its own, so it takes the comment routes' bound.
		if err := blockBoundError(itemblocks.Check("body", *input.Body)); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
	}
	if input.ReplyToBlock != nil && input.Body == nil {
		writeError(w, r, apicode.InvalidComment, "reply_to_block names the block a reply's body answers; an error report has none")
		return
	}
	if err := replyQuoteRefusal(apicode.InvalidComment, "reply_to_block", input.ReplyToBlock, input.Quote, input.Occurrence); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The mention the reply answers and the session its attempt names are read before the
	// transaction, so a reply from a session the attempt does not name asks the listener, with
	// nothing held, whether that session holds the role now, for a mention of a role, or replaced
	// the attempt's session, for a mention of a session (lookUpRoleHolderReply). The mention is
	// the one the request names, else the comment's first, which is its only one wherever the
	// transaction below takes a reply naming none, and the session is that of the mention's own
	// attempt, the one it was sent to. A read that finds nothing asks nothing: the transaction
	// below answers that comment, mention or attempt as it always has. A read that fails is the
	// route's 500. An attempt past comment_deliveries.attempt's range names no delivery, so no read
	// is made with it: the bound below (fitsIntegerColumn) answers it, where it always has.
	var roleReply roleHolderReply
	var err error
	if fitsIntegerColumn(input.Attempt) {
		roleReply, err = s.roleHolderReplyOf(r, actor, r.PathValue("id"), `
		select m.target, d.session_id
		from comment_mentions m
		left join comment_deliveries d on d.comment_id = m.comment_id and d.target = m.target and d.attempt = $3
		where m.comment_id = $1 and m.target = coalesce($2, m.target)
		order by m.target
		limit 1
	`, input.Target, input.Attempt)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
	}

	tx, err := s.begin(r.Context())
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	defer tx.Rollback(r.Context())
	comment, err := s.lockedCommentAllowingClosed(r.Context(), tx, r.PathValue("id"))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			writeError(w, r, apicode.CommentNotFound, "comment not found")
			return
		}
		s.writeHandlerError(w, r, err)
		return
	}
	// A reply adds text under the post, which a deleted one no longer holds; the session's own
	// text is not withdrawn by it, so the refusal names the post and not the reply.
	if comment.DeletedAt != nil {
		s.writeHandlerError(w, r, deletedPostError(refs.ItemComment))
		return
	}
	// Everything this reply is decided on, its own body included, is read here, before the
	// first statement that takes a row lock, so no document work runs while the transaction
	// holds a transaction id (INFRA-636). It is all decided under the comment's owner lock,
	// which lockedCommentAllowingClosed took and which assigns no transaction id
	// (store.LockOwner), so it reads what it read below it. A refusal it raises is raised where
	// it was raised, after the mention and the attempt have been checked, so no answer of this
	// route moves; every statement it plans is written with the reply's own writes.
	var plan commentReplyPlan
	if input.Body != nil {
		if plan, err = s.planCommentReply(r.Context(), tx, actor, comment, *input.Body, input.ReplyToBlock, input.Quote, input.Occurrence); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
	}
	// The mention rows are read, not locked: nothing updates or deletes one, their only writer
	// inserts them under the comment's owner lock (createCommentFor), and this read holds that
	// lock, so a FOR UPDATE here would guard nothing the advisory lock does not and would open
	// the transaction id window a statement earlier.
	rows, err := tx.Query(r.Context(), `
		select target from comment_mentions where comment_id = $1 order by target
	`, comment.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	targets := []string{}
	for rows.Next() {
		var target string
		if err := rows.Scan(&target); err != nil {
			rows.Close()
			s.writeHandlerError(w, r, err)
			return
		}
		targets = append(targets, target)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		s.writeHandlerError(w, r, err)
		return
	}
	rows.Close()
	target := ""
	if input.Target == nil {
		if len(targets) != 1 {
			writeError(w, r, apicode.MentionInput, "target is required when a comment has multiple mentions")
			return
		}
		target = targets[0]
	} else {
		target = *input.Target
		found := false
		for _, candidate := range targets {
			if candidate == target {
				found = true
				break
			}
		}
		if !found {
			writeError(w, r, apicode.MentionInput, "target must name one of the comment mentions")
			return
		}
	}

	// The attempt is a number comment_deliveries keeps in an integer column, so one past that
	// column (fitsIntegerColumn) is a delivery no comment has, answered as the read below answers
	// one, before any query is made with it.
	if !fitsIntegerColumn(input.Attempt) {
		writeError(w, r, apicode.CommentNotFound, "comment delivery not found")
		return
	}
	attempt, err := scanCommentDelivery(tx.QueryRow(r.Context(), `
		select `+commentDeliveryColumns+`
		from comment_deliveries where comment_id = $1 and target = $2 and attempt = $3 for update
	`, comment.ID, target, input.Attempt))
	if err != nil {
		writeError(w, r, apicode.CommentNotFound, "comment delivery not found")
		return
	}
	// The session the attempt names answers it, and so does the session that holds the mentioned
	// role now, while it is live, and a session that replaced the one the attempt names: a
	// different session that took the role, or that replaced the session, is handed what that
	// session had not read (lookUpRoleHolderReply).
	if (attempt.SessionID == nil || *attempt.SessionID != actor.ID) && !roleReply.allows(attempt.Target) {
		writeError(w, r, apicode.ReplyForbidden, replyForbiddenSession)
		return
	}
	// A replay of a callback that already posted its reply writes nothing and answers the stored
	// reply as it is, with no ask_waiting_on: that names whom the ask waits on once a reply is its
	// newest, which a replayed reply need no longer be.
	if attempt.ReplyID != nil {
		reply, err := s.loadComment(r.Context(), tx, *attempt.ReplyID)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		if err := hydrateCommentReplyBlocks(r.Context(), tx, actor, &reply); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		if err := tx.Commit(r.Context()); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		WriteJSON(w, http.StatusOK, reply)
		return
	}
	if attempt.State == "failed" && input.Error != nil {
		if err := tx.Commit(r.Context()); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		WriteJSON(w, http.StatusOK, attempt)
		return
	}
	if input.Error != nil {
		updated, err := scanCommentDelivery(tx.QueryRow(r.Context(), `
			update comment_deliveries
			set state = 'failed', error = $4
			where comment_id = $1 and target = $2 and attempt = $3
			returning `+commentDeliveryColumns,
			comment.ID, attempt.Target, input.Attempt, *input.Error,
		))
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		attempt = updated
		event, err := s.appendEvent(r.Context(), tx, commentDeliveryReceipt(comment, actor, attempt))
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		if err := tx.Commit(r.Context()); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		s.publish(r.Context(), event)
		WriteJSON(w, http.StatusOK, attempt)
		return
	}
	author, err := json.Marshal(actor)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// A callback reply joins its thread exactly as `POST .../comments` would: the shared climb
	// walks `reply_to` up to the head of the thread, so a reply anywhere under an ask stores
	// that ask's `ask_id` - the column every ask read, the Inbox row and the ask card select
	// on - instead of a bare `reply_to` none of them can see. The comment it answers is
	// already loaded under its owner's lock, so the climb starts there rather than re-reading
	// it. `reply_to_block` names a block of that same comment, the only item the request names
	// — never a part of the ask the thread hangs under, which a reply naming `ask_id` on the
	// comments route names. Both are read above the locks (planCommentReply), and the refusal
	// either raises is raised here, where it was raised.
	if plan.refusal != nil {
		s.writeHandlerError(w, r, plan.refusal)
		return
	}
	// A session replying in an ask's thread follows the ask: the follow is planned here, under
	// the owner lock the reply's write already holds and before any of its writes
	// (asks.PlanFollowAuthor), and queued with what the reply states, after its event.
	var follow asks.PlannedFollow
	if plan.thread.AskID != nil {
		var err error
		if follow, err = asks.PlanFollowAuthor(r.Context(), tx, *plan.thread.AskID, actor, plan.createdAt); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
	}
	// The index the named block's comment was found to owe is written here, before the reply's
	// own writes, as refs.IndexItemIfOwed writes one.
	if err := plan.parentIndex.Write(r.Context(), tx); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// A callback reply requests no turn, so it hands the turn back the way any session reply
	// with no `turn` does.
	turn := plan.thread.replyTurn(actor, nil)
	// The row's id and created_at were taken above, so the reply's own index and references
	// could be planned for them with nothing held; both are written explicitly here, as the
	// comments route writes them (comment_create.go). The reply's node goes in before the row,
	// whose foreign key names it, in the one batch that writes the row (commentStoreWrite), and
	// a reply left out of the store writes none.
	var reply model.Comment
	nodeKind, nodeAddress := plan.stored.rowNode()
	quote, occurrence := replyQuote(plan.replyBlock)
	if err := store.RunWrite(r.Context(), tx, func(b *store.WriteBatch) error {
		if !plan.stored.unprojected {
			graphstore.QueueNodes(b, plan.stored.written)
		}
		b.Queue("", `
			insert into comments (id, issue_key, artifact_id, author, body, reply_to, ask_id, turn, replies_to_block,
			                      replies_to_quote, replies_to_occurrence, answers, node_kind, node_address, created_at)
			values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
			returning `+commentColumns+`
		`, plan.id, comment.IssueKey, comment.ArtifactID, author, *input.Body, plan.thread.ReplyTo, plan.thread.AskID, turn,
			plan.thread.ReplyBlock.nodeID(), quote, occurrence, plan.thread.Answers, nodeKind, nodeAddress, plan.createdAt).QueryRow(func(row pgx.Row) error {
			var err error
			reply, err = scanComment(row)
			return err
		})
		return nil
	}); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The block the reply names was read above its locks, where its row did not exist yet, so
	// the reply carries it from the plan rather than reading it back: the read that gives a
	// stored reply its block is one statement of the transaction id's window, and the comments
	// route carries the same block for the same reason (comment_create.go).
	reply.ReplyBlock = plan.replyBlock
	waitingOn := plan.thread.waitingOnAfter(turn)
	// The reply's blocks, the mentions each holds and its own references were planned above;
	// their statements run here as one batch of their own, where the index of a reply this
	// route wrote has always run.
	if err := store.RunWrite(r.Context(), tx, plan.write); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if _, err := tx.Exec(r.Context(), `
		update comment_deliveries set reply_id = $4, state = 'sent', error = null
		where comment_id = $1 and target = $2 and attempt = $3
	`, comment.ID, attempt.Target, input.Attempt, reply.ID); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	artifactName, err := s.commentArtifactName(r.Context(), tx, reply)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	payload, err := s.commentEventPayload(
		r.Context(), tx, &reply, artifactName, plan.thread.eventThread(waitingOn), plan.changes,
	)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	payload.ThreadLogins, err = commentThreadLogins(r.Context(), tx, reply)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	event, err := s.appendEvent(r.Context(), tx, ownerOf(reply.IssueKey, reply.ArtifactID).event(
		"comment.answered", actor, payload,
	))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The stamp of the reply's references and everything the reply states in the node and tuple
	// store, in one batch right after its event: the reply's node's cause, its two base
	// attributes and the artifact it is owned by; who wrote it, which for a session answering a
	// mention is the first write that records that session (graphstore.QueueAuthored), skipped
	// with the rest for a reply left out of the store; the follow of the ask a session replies
	// in the thread of, which comes after the author's own write for the reason the comment
	// path takes them in that order - that write takes the author's person node and their
	// session node in one statement in ascending (kind, id), and a follow before it would take
	// the pair in the other order (R17); and what the answer makes of the attempt it answers,
	// which the flip above records sent, an attempt the store owes its session a node for.
	answered := answeredDelivery{was: attempt.State, itemKind: graphstore.KindComment, itemID: comment.ID}
	if attempt.SessionID != nil {
		answered.session = *attempt.SessionID
	}
	if err := store.RunWrite(r.Context(), tx, func(b *store.WriteBatch) error {
		refs.QueueStamp(b, graphstore.KindComment, reply.ID)
		if !plan.stored.unprojected {
			graphstore.QueueCaused(b, plan.stored.written, event.ID)
			if err := graphstore.QueueAuthored(b, graphstore.KindComment, reply.ID, actor, reply.CreatedAt, event.ID); err != nil {
				return err
			}
		}
		if plan.thread.AskID != nil {
			if _, err := follow.Queue(b, event.ID); err != nil {
				return err
			}
		}
		return queueAnsweredDelivery(b, answered, actor, event.CreatedAt, event.ID)
	}); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if err := tx.Commit(r.Context()); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.publish(r.Context(), event)
	s.storeBodyDisplayTrees(r.Context(), reply.ID, reply.Body)
	WriteJSON(w, http.StatusCreated, commentWriteResponse{shapedComment: newShapedComment(reply, wantsDisplayTrees(r)), AskWaitingOn: waitingOn})
}

// answeredDelivery is what one answer makes of the attempt it answers: the session that attempt
// names, the state the row recorded before the answer, and the thing the attempt carried as the
// store addresses it. itemID is empty for a thing whose delivery this store records no tuple of
// yet, which a message is: a message is a node of its project, but the change that records its
// deliveries is a later one.
type answeredDelivery struct {
	session  string
	was      string
	itemKind string
	itemID   string
}

// queueAnsweredDelivery queues, in the answering transaction and under the event that records
// the answer, what that answer makes of the attempt it answers. An answer flips its attempt to
// `sent` whatever the row recorded before: a failed attempt - a stale receipt, an error the
// session itself reported, a reply callback that failed a frame the session plainly received -
// reads as sent and answered (answerCommentDelivery, answerMessageDelivery). An attempt that
// reads sent is one the listener took, so the session it names is one the store owes a node for
// (R14, graphcensus's recordedSessions), and this answer is the write that moves the attempt into
// that set: without it the census holds the store to a node no writer ever wrote, for good.
//
// The node is written as a settle writes one (graphstore.QueueReached): `do nothing`, so a
// session another write recorded keeps that write's cause, and nothing at all for a session past
// the store's address bound. The event is in hand here, so the node states its own two base
// attributes under it and no fact of this write waits for a cause.
//
// The delivered_to tuple is stated only where this flip is what makes the attempt a delivery.
// An attempt the listener had already taken carries its own comment.delivery receipt, and the
// outbox's record of that receipt states the tuple (outbox's mentionReached); stating it again
// under this event would write one delivery as two. A thing whose delivery this store records no
// tuple of yet carries no tuple at all, and a session past the bound is no far end the store can
// key.
//
// It is queued after the write that records who answered (graphstore.QueueAuthored), which takes
// the author's person node and their session node in one statement in ascending (kind, id). The
// session recorded here is that same session, so taking it first would be the pair in the other
// order, which is the cycle R17's node order exists to keep out.
func queueAnsweredDelivery(
	b *store.WriteBatch, answered answeredDelivery, actor model.Actor, at time.Time, event int64,
) error {
	session := strings.TrimSpace(answered.session)
	if session == "" {
		return nil
	}
	if err := graphstore.QueueSessionRecorded(b, session, actor, at, event); err != nil {
		return fmt.Errorf("record the session the answered attempt reached: %w", err)
	}
	if answered.itemID == "" || model.DeliveryTaken(answered.was) || !graphstore.AddressFits(session) {
		return nil
	}
	graphstore.QueueWrite(b, nil, []graphstore.Tuple{{
		FromKind: answered.itemKind, FromID: answered.itemID, Kind: graphstore.TupleDeliveredTo,
		ToKind: graphstore.KindSession, ToID: session,
		At: at, Who: actor, SourceEvent: event, Asserted: true,
	}})
	return nil
}

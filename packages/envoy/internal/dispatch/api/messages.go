package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/accesslog"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/itemblocks"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

const maxMessageReplyPreview16 = 160

type createMessageInput struct {
	Body      string  `json:"body" required:"true"`
	InReplyTo *string `json:"in_reply_to"`
	// InReplyToBlock is the id of the block of message InReplyTo the reply answers ("b2"). Quote
	// and Occurrence are the words of that block the reply quotes, in its plain text, and which
	// of their matches in the block they are, counted from 0, as model.AnchorInput holds them for
	// a document's text.
	InReplyToBlock *string      `json:"in_reply_to_block"`
	Quote          *string      `json:"quote"`
	Occurrence     *int         `json:"occurrence"`
	Target         *string      `json:"target"`
	Delivery       *string      `json:"delivery"`
	Urgency        *string      `json:"urgency"`
	Actor          *model.Actor `json:"actor"`
	sendRequestKey *string
	liveView       bool
}

// messageRead is one conversation as a route answers it: its root message and every message
// replying to it, each shaped for the dashboard (shapedMessage) so a caller that asked for the
// display trees is given them beside every body.
type messageRead struct {
	Message shapedMessage   `json:"message"`
	Replies []shapedMessage `json:"replies"`
}

// agentConversationMessage is a stored message with its optional correlation for its author.
type agentConversationMessage struct {
	shapedMessage
	SendRequestKey *string `json:"send_request_key,omitempty" description:"The request key of a direct Send, returned only to its author acting as themselves."`
}

type agentConversationRead struct {
	Message agentConversationMessage   `json:"message"`
	Replies []agentConversationMessage `json:"replies"`
	// Unread is this conversation's own unread verdict for the caller, from the shared
	// unreadDirectRepliesCTE: the one definition the count reads too, so a client never
	// re-derives it from timestamps.
	Unread bool `json:"unread,omitempty"`
}

func (s *server) createMessage(w http.ResponseWriter, r *http.Request) {
	actor, human, err := s.optionalActor(r)
	if err != nil {
		s.writeAuthenticationError(w, r, err)
		return
	}
	var input createMessageInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.postIssueMessage(w, r, actor, human, input)
}

// postIssueMessage writes the message input asks on the issue the path's {key} names, as the
// caller optionalActor resolved (actor, and whether it is a person at a browser), once the route
// has read its body: the work of POST /api/v1/issues/{key}/messages and POST
// /api/v2/issues/{key}/messages. It answers 201 the message with the write's advice, or the
// refusal.
func (s *server) postIssueMessage(w http.ResponseWriter, r *http.Request, actor model.Actor, human bool, input createMessageInput) {
	var err error
	if !human {
		if actor, err = bearerSessionActor(r, actor, input.Actor); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
	}
	delivery, err := validateCreateMessage(&input)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	issueKey := r.PathValue("key")
	message, advice, err := s.createStoredMessage(r.Context(), "", &issueKey, input, delivery, false, actor)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	WriteJSON(w, http.StatusCreated, withAdvice(newShapedMessage(message, wantsDisplayTrees(r)), advice))
}

// createAgentMessageInput is the body of POST /api/v1/agents/{session_id}/messages and of POST
// /api/v2/agents/{session_id}/messages.
type createAgentMessageInput struct {
	Body           string  `json:"body" required:"true"`
	Delivery       string  `json:"delivery" required:"true"`
	InReplyTo      *string `json:"in_reply_to"`
	InReplyToBlock *string `json:"in_reply_to_block"`
	// Quote and Occurrence are the words of block InReplyToBlock the reply quotes, as
	// createMessageInput's.
	Quote      *string `json:"quote"`
	Occurrence *int    `json:"occurrence"`
	// ConnectedOnly asks that this message reach a session that is running now or not at all:
	// the send is made with the listener's connected_only, which refuses a session the listener
	// knows and that is not running rather than storing the message for it, and the attempt
	// records that refusal as its failure, as it does on every later attempt of the message. The
	// live view's model and thinking switch sets it; a switch sent without it, from a tab loaded
	// before the field existed, is held to a running session all the same (isSessionSwitch), as a
	// person's own Send or Aside (not one an agent wrote for them) whose body is one switch line.
	// Every other send that leaves it out is queued for a stopped session, and the listener hands
	// it the message when it runs again. An issue message takes no such field: a stopped
	// session's is queued whatever its body says.
	ConnectedOnly bool `json:"connected_only"`
}

// createAgentMessage is POST /api/v1/agents/{session_id}/messages: a person's send to one session.
// A send under an Idempotency-Key commits its message as the key's recovery point, and a repeat is
// answered from it (replayAgentMessage).
func (s *server) createAgentMessage(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actingPerson(w, r)
	if !ok {
		return
	}
	var input createAgentMessageInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.sendAgentMessage(w, r, actor, input)
}

func hasLiveViewMessageSource(r *http.Request) bool {
	return slices.Equal(r.Header.Values(contracts.DispatchMessageSourceHeader), []string{contracts.DispatchLiveViewMessageSource})
}

// sendAgentMessage sends the message input asks to the session the path's {session_id} names, as
// the person actor, once the route has read its body: the work of POST
// /api/v1/agents/{session_id}/messages and POST /api/v2/agents/{session_id}/messages. It answers
// 201 the message once its first attempt has settled, or the refusal.
func (s *server) sendAgentMessage(w http.ResponseWriter, r *http.Request, actor model.Actor, input createAgentMessageInput) {
	target := "session:" + r.PathValue("session_id")
	messageInput := createMessageInput{
		Body: input.Body, InReplyTo: input.InReplyTo, InReplyToBlock: input.InReplyToBlock,
		Quote: input.Quote, Occurrence: input.Occurrence, Target: &target, Delivery: &input.Delivery,
		liveView: hasLiveViewMessageSource(r),
	}
	delivery, err := validateCreateMessage(&messageInput)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// Only the browser's own Send has a transcript row to correlate. Take the key from
	// the claim, not the body or a header the keyed-write layer did not accept.
	if claim, ok := r.Context().Value(requestKeyClaimKey{}).(requestKeyClaim); ok &&
		ownsSendRequestKey(actor, model.Actor{Kind: "user", ID: claim.login}) {
		messageInput.sendRequestKey = &claim.key
	}
	message, _, err := s.createStoredMessage(r.Context(), "", nil, messageInput, delivery, input.ConnectedOnly, actor)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	noteAgentSend(r.Context(), &message)
	accesslog.NoteDirectMessage(r.Context(), message.ID, messageInput.liveView)
	WriteJSON(w, http.StatusCreated, newShapedMessage(message, wantsDisplayTrees(r)))
}

// noteAgentSend uses the attempts already in the response, in attempt order. A failed,
// pending or duplicate delivery supplies no envelope for joining the listener's request log.
func noteAgentSend(ctx context.Context, message *model.Message) {
	if len(message.Deliveries) != 0 {
		attempt := &message.Deliveries[0]
		if attempt.Attempt == 1 && model.DeliveryTaken(attempt.State) && attempt.EnvelopeID != nil {
			accesslog.NoteDirectSend(ctx, message.ID, *attempt.EnvelopeID)
			return
		}
	}
	accesslog.NoteDirectSend(ctx, message.ID, "")
}

// messageRecovery is the recovery point a keyed message write commits with its message
// (bindRequestKeyRecovery): the message, its delivery mode and whether the original send
// carried the live-view marker.
type messageRecovery struct {
	MessageID string `json:"message_id"`
	Delivery  string `json:"delivery"`
	LiveView  bool   `json:"live_view,omitempty"`
}

// recoveredMessage is the message a keyed write committed, read once sendHeldMessageOn has put a
// targeted one on its way, with its deliveries as they stand and the block it answers, read for
// who, the writer the repeat answers. It is read from the database before the listener is, so a
// repeat never fails because the listener is down.
func (s *server) recoveredMessage(ctx context.Context, who model.Actor, point messageRecovery) (model.Message, error) {
	message, err := s.loadMessage(ctx, s.deps.Store.Pool, "", point.MessageID)
	if err != nil {
		return model.Message{}, err
	}
	// loadMessage scans the row alone, so a reply that names a block carries only its node id:
	// without this the repeat of a keyed reply answers reply_block null where the first answered
	// the block.
	if err := hydrateMessageReplyBlocks(ctx, s.deps.Store.Pool, who, &message); err != nil {
		return model.Message{}, err
	}
	if message.Target != nil {
		if err := s.sendHeldMessageOn(ctx, message, point.Delivery); err != nil {
			return model.Message{}, err
		}
	}
	if err := s.hydrateWrittenMessage(ctx, s.deps.Store.Pool, &message); err != nil {
		return model.Message{}, err
	}
	return message, nil
}

// replayAgentMessage answers a repeat of a keyed single-session send whose message committed: the
// message as GET /api/v1/agents/{session_id}/messages reads it (recoveredMessage), under the send's
// own 201.
func (s *server) replayAgentMessage(w http.ResponseWriter, r *http.Request, point messageRecovery, _ []byte) {
	who, ok := s.actingReader(w, r)
	if !ok {
		return
	}
	message, err := s.recoveredMessage(r.Context(), who, point)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The response still carries the original IDs.
	// Replay does not call noteAgentSend, so this request line has no timing message_id.
	// NoteDirectMessage still records the separate dispatch_message_id for source attribution.
	accesslog.NoteDirectMessage(r.Context(), message.ID, point.LiveView && hasLiveViewMessageSource(r))
	WriteJSON(w, http.StatusCreated, newShapedMessage(message, wantsDisplayTrees(r)))
}

// replayIssueMessage answers a repeat of a keyed issue message whose message committed: the
// message as it stands (recoveredMessage), a targeted one's owed delivery made first, in the first
// answer's shape - its advice kept - under the post's own 201.
func (s *server) replayIssueMessage(w http.ResponseWriter, r *http.Request, point messageRecovery, stored []byte) {
	who, ok := s.actingReader(w, r)
	if !ok {
		return
	}
	message, err := s.recoveredMessage(r.Context(), who, point)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.writeRefreshed(w, r, http.StatusCreated, stored, message)
}

// freshMessage is one message as a write of it answers it: the row with the block it replies to,
// read for who, the caller the answer goes to, and its delivery attempts (hydrateWrittenMessage),
// read now from the pool.
func (s *server) freshMessage(ctx context.Context, who model.Actor, id string) (model.Message, error) {
	pool := s.deps.Store.Pool
	message, err := s.loadMessage(ctx, pool, "", id)
	if err != nil {
		return model.Message{}, err
	}
	if err := hydrateMessageReplyBlocks(ctx, pool, who, &message); err != nil {
		return model.Message{}, err
	}
	if err := s.hydrateWrittenMessage(ctx, pool, &message); err != nil {
		return model.Message{}, err
	}
	return message, nil
}

// rereadMessage is the keyedReread of PATCH /api/v1/messages/{id} and of PATCH and DELETE
// /api/v2/messages/{id}: the message as it stands now, read for the caller the repeat answers
// (freshMessage), unshaped, as editMessageAs and deleteMessageAs answer it.
func (s *server) rereadMessage(w http.ResponseWriter, r *http.Request, id string, status int, stored []byte) {
	who, ok := s.actingReader(w, r)
	if !ok {
		return
	}
	message, err := s.freshMessage(r.Context(), who, id)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.writeRefreshed(w, r, status, stored, message)
}

// rereadMessageReply is the keyedReread of POST /api/v1/messages/{id}/reply and POST
// /api/v2/messages/{id}/replies, whose answer is the reply, not the message the path names: the
// reply as it stands now, read for the caller the repeat answers (freshMessage), shaped as
// answerMessageDelivery answers it (replyRead), its duplicate mark kept from the first answer. A
// reply to a definition's side question is kept with the definition and no message row: its kept
// answer names the definition, and is replayed as the key kept it (replayDefinitionAnswer).
func (s *server) rereadMessageReply(w http.ResponseWriter, r *http.Request, id string, status int, stored []byte) {
	who, ok := s.actingReader(w, r)
	if !ok {
		return
	}
	reply, err := s.freshMessage(r.Context(), who, id)
	if errors.Is(err, pgx.ErrNoRows) && s.replayDefinitionAnswer(w, r, id, status, stored) {
		return
	}
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.writeRefreshed(w, r, status, stored, newShapedMessage(reply, wantsDisplayTrees(r)))
}

// sendHeldMessageOn makes sure a keyed send's message is on its way before its repeat is answered,
// in the mode it was sent in, as its author's send: the attempt it owes (owedMessageAttempts) is
// sent bound to its number (deliverMessageResuming), so of two senders that both find it owed, one
// sends and the other finds the attempt taken and sends nothing. A pending attempt whose claim is
// live is in flight and left to its sender, and an attempt that settled owes nothing. The send
// runs on past the request, as the original's does, and a listener it cannot reach is recorded on
// the attempt, never returned.
func (s *server) sendHeldMessageOn(ctx context.Context, message model.Message, delivery string) error {
	owed, err := s.owedMessageAttempts(ctx, []string{message.ID})
	attempt := owed[message.ID]
	if err != nil || attempt == 0 {
		return err
	}
	sending := context.WithoutCancel(ctx)
	if _, err := s.deliverMessageResuming(sending, message, delivery, message.Author, nil, attempt); err != nil &&
		!errors.Is(err, errAttemptNotPending) {
		return err
	}
	return nil
}

// owedMessageAttempts is the attempt each of the targeted messages owes, keyed by message id, with
// a message that owes nothing absent: the first attempt of a message with no attempt at all,
// which only a message an earlier release stored can be, since createStoredMessage writes attempt
// 1 in the transaction that stores the message - or
// the message's latest attempt when it is pending and its claim has lapsed, which Postgres judges
// against the claimed_at it wrote (model.DeliveryClaimFreeSQL). A pending attempt whose claim is
// live is in flight and left to its sender, and a latest attempt that settled owes nothing: an
// earlier pending one a later retry from the agent card overtook is that retry's to answer. A
// keyed send's repeat (sendHeldMessageOn) and a broadcast's (sendOwedBroadcastRecipients) both
// ask it.
func (s *server) owedMessageAttempts(ctx context.Context, messageIDs []string) (map[string]int, error) {
	owed := make(map[string]int, len(messageIDs))
	if len(messageIDs) == 0 {
		return owed, nil
	}
	rows, err := s.deps.Store.Pool.Query(ctx, `
		select m.id::text, coalesce(latest.attempt, 1), coalesce(latest.owed, true)
		from unnest($1::uuid[]) as m(id)
		left join lateral (
			select attempt, state = 'pending' and `+model.DeliveryClaimFreeSQL+` as owed
			from message_deliveries where message_id = m.id
			order by attempt desc
			limit 1
		) latest on true
	`, messageIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var messageID string
		var attempt int
		var stranded bool
		if err := rows.Scan(&messageID, &attempt, &stranded); err != nil {
			return nil, err
		}
		if stranded {
			owed[messageID] = attempt
		}
	}
	return owed, rows.Err()
}

// planMessageNode reads, in a request's read phase, the scope of message id, which the request
// is about to store, and answers the write of its node (graphstore.MessageNode), held for the
// event that records the message: the request queues the node write before the row's insert
// (graphstore.QueueNodes) and its cause after the event (graphstore.QueueCaused), both in its
// write phase. A message on an issue is in that issue's project. A message on none is between
// its thread's parties (graphstore.ThreadParties): those of the root it answers, read up
// in_reply_to as messageThreadCTE walks it, or, for a message that answers nothing, its own
// author and target. at is the row's created_at, which the node is dated with.
func planMessageNode(
	ctx context.Context, tx pgx.Tx, id string, issueKey, inReplyTo *string, author model.Actor, target *string, at time.Time,
) (graphstore.Uncaused, error) {
	var project string
	var parties []string
	switch {
	case issueKey != nil:
		var err error
		if project, _, err = graphstore.ScopeOf(ctx, tx, issueKey, nil); err != nil {
			return graphstore.Uncaused{}, err
		}
	case inReplyTo != nil:
		var rootAuthor []byte
		var rootTarget *string
		if err := tx.QueryRow(ctx, messageThreadCTE+`
			select m.author, m.target from messages m join thread t on t.id = m.id
			where t.in_reply_to is null
		`, *inReplyTo).Scan(&rootAuthor, &rootTarget); err != nil {
			return graphstore.Uncaused{}, fmt.Errorf("read the thread root of a reply to message %s: %w", *inReplyTo, err)
		}
		var root model.Actor
		if err := json.Unmarshal(rootAuthor, &root); err != nil {
			return graphstore.Uncaused{}, fmt.Errorf("decode the author of the thread root of message %s: %w", *inReplyTo, err)
		}
		parties = graphstore.ThreadParties(root, rootTarget)
	default:
		parties = graphstore.ThreadParties(author, target)
	}
	// The message is the node this write makes (graphstore.Created).
	return graphstore.PlanUncaused([]graphstore.Node{graphstore.Created(graphstore.MessageNode(id, project, parties, author, at))}, nil), nil
}

// createStoredMessage writes one message in a single transaction, with it the keyed request's
// recovery point (bindRequestKeyRecovery), so a repeat under the key is answered with this message
// however this request ends, then sends a targeted message's first attempt. connectedOnly is the
// request's connected_only, which only the agents route takes
// (createAgentMessageInput.ConnectedOnly). chosenID is the id the message is stored under: empty
// for every request, whose message takes a fresh id, and the id a caller inside this process
// chose for a post it may make again (postSystemMessage).
func (s *server) createStoredMessage(
	ctx context.Context,
	chosenID string,
	issueKey *string,
	input createMessageInput,
	delivery string,
	connectedOnly bool,
	actor model.Actor,
) (model.Message, *writeAdvice, error) {
	tx, err := s.begin(ctx)
	if err != nil {
		return model.Message{}, nil, err
	}
	defer tx.Rollback(ctx)
	// The issue's owner lock is taken first (lockIssue), the order recordPendingMessageDelivery
	// states, without the closed refusal: a closed issue still takes a message.
	var status string
	if issueKey != nil {
		status, err = s.lockIssue(ctx, tx, *issueKey)
		if err != nil {
			return model.Message{}, nil, err
		}
	}
	parent, err := loadMessageReplyParent(ctx, tx, issueKey, input.Target, input.InReplyTo)
	if err != nil {
		return model.Message{}, nil, err
	}
	// A reply adds text under the message it answers, and a deleted post takes none: the
	// thread reply is refused as the delivery callback's reply is (message_delivery.go's
	// answerMessageDelivery), on the parent row this read already holds. Only the message in_reply_to
	// named is judged, and a reply written before the delete keeps its text and its place.
	if parent.Deleted {
		return model.Message{}, nil, deletedPostError(refs.ItemMessage)
	}
	// A block the reply names is read here, with the index its parent owes planned beside it: the
	// parent's lock and that index are queued with this message's own writes, in that order
	// (below), so neither holds a transaction id while the reply is read (INFRA-636).
	var block *namedBlock
	var parentRepair refs.ItemRepair
	if input.InReplyToBlock != nil {
		if parentRepair, block, err = s.planReplyBlock(ctx, tx, actor, refs.ItemMessage, parent.ID, *input.InReplyToBlock, "in_reply_to_block", apicode.InvalidMessage, input.Quote, input.Occurrence); err != nil {
			return model.Message{}, nil, err
		}
		parent.ReplyBody = messageReplyPreview(block.excerpt)
	}
	// A reply's conversation is its thread root's, so every reply event names the root's
	// target. A human's reply that names no target also continues the thread the way it was
	// last delivered: when the thread's root was targeted at a session, the reply reaches
	// that session too, which needs the thread's delivery mode as well as its target. A
	// session's own reply never inherits - the target would be itself - but the event still
	// has to name the conversation the reply lands in.
	thread := messageReplyThread{ReplyBody: parent.ReplyBody}
	if input.InReplyTo != nil {
		if input.Target == nil && actor.Kind == "user" {
			var rootTarget *string
			rootTarget, delivery, err = threadRootDelivery(ctx, tx, *input.InReplyTo)
			if err != nil {
				return model.Message{}, nil, err
			}
			input.Target = rootTarget
			thread = messageReplyThread{
				ReplyBody:    parent.ReplyBody,
				ThreadTarget: messageTarget(rootTarget),
			}
		} else {
			thread, err = parent.thread(ctx, tx)
			if err != nil {
				return model.Message{}, nil, err
			}
		}
	}
	author, err := json.Marshal(actor)
	if err != nil {
		return model.Message{}, nil, err
	}
	// The message's index, its references and the advice are read here, before its first write, so
	// none holds a transaction id (INFRA-636). Its id, which both are planned for, and its
	// created_at, the transaction's now() its column defaults to, are taken before the insert
	// (neither assigns one), and the advice counts the message.created this write appends after it
	// (writeAdvice).
	var messageID string
	var createdAt time.Time
	if err := tx.QueryRow(ctx, `select coalesce(nullif($1, ''), gen_random_uuid()::text), now()`, chosenID).Scan(&messageID, &createdAt); err != nil {
		return model.Message{}, nil, err
	}
	eventType := "message.created"
	if input.InReplyTo != nil {
		eventType = "message.answered"
	}
	// An issue message's thread_logins are read by its event's insert, after the message's insert
	// and the user_threads trigger it fires, on the thread root found here. A direct conversation
	// keeps no Replies row: its Inbox row is the thread root author's Agent row, read here, since
	// nothing the insert fires decides it (directThreadLogins).
	var logins *events.Logins
	var advice *writeAdvice
	root := parent.RootID
	if issueKey != nil {
		root, err = messageThreadRoot(ctx, tx, messageID, input.InReplyTo)
		if err != nil {
			return model.Message{}, nil, err
		}
		logins = events.ThreadLoginsOf(root)
		advice = s.writeAdvice(
			ctx, tx, routeName(ctx), *issueKey, actor, adviceAsks{}, status, eventType, false,
		)
	}
	message, err := insertedMessage(messageID, issueKey, author, input, createdAt)
	if err != nil {
		return model.Message{}, nil, err
	}
	message.RepliesToBlock = block.nodeID()
	message.ReplyBlock = block.replyBlock(issueKey, "", "")
	var directLogins []string
	if issueKey == nil {
		if directLogins, err = directThreadLogins(ctx, tx, message); err != nil {
			return model.Message{}, nil, err
		}
	}
	cites := issueKey != nil
	var referenceChanges model.ReferenceChanges
	var indexWrite docs.WriteStep
	if !cites && input.InReplyTo == nil && chosenID == "" {
		// This direct message has a fresh id and no mentions, so there is no index to read.
		plan, err := refs.PlanNewItemIndex(refs.ItemMessage, input.Body, s.deps.Origins, nil)
		if err != nil {
			return model.Message{}, nil, err
		}
		indexWrite = func(b *store.WriteBatch) error {
			plan.For(messageID, createdAt).Queue(b)
			return nil
		}
	} else {
		// The queued row's issue gives #ids their scope before there is a row to read.
		referenceChanges, indexWrite, err = s.planPendingItem(
			ctx, tx, actor, refs.ItemMessage, messageID, input.Body, refs.PendingSource{IssueKey: issueKey}, createdAt, cites,
		)
		if err != nil {
			return model.Message{}, nil, err
		}
	}
	// The message's node, in its issue's project or between its thread's parties, read here in
	// the read phase; its write goes in before the row's insert, and what it states waits for the
	// event below (graphstore.QueueCaused).
	messageNode, err := planMessageNode(ctx, tx, messageID, issueKey, input.InReplyTo, actor, input.Target, createdAt)
	if err != nil {
		return model.Message{}, nil, err
	}
	const (
		noDismissal = iota
		dismissReply
		dismissAgent
	)
	dismissal := noDismissal
	var login string
	// A system post supplies its own id and is not the person's own write.
	if chosenID == "" && input.InReplyTo != nil {
		login = directPersonLogin(actor)
	}
	if login != "" {
		if issueKey != nil {
			dismissal = dismissReply
		} else if slices.Contains(directLogins, login) {
			dismissal = dismissAgent
			if err := lockPersonMarks(ctx, tx, login, marksBesideTheInbox); err != nil {
				return model.Message{}, nil, err
			}
		}
	}
	// The parent's lock, the index its blocks owe, the message's node, the insert, a direct Send's
	// request key, the recovery point, the writer's own dismissal, this message's own index, the
	// event, its stamp, what the node write stated and a targeted message's first delivery attempt
	// go in one batch (store.WriteBatch): the message is known before the insert runs, and the
	// stamp and the node's cause name the event's id as the id sequence left it. The insert stores
	// the words of the block the reply quotes from the block it carries (replyQuote).
	// For an Agent dismissal that names a block, take a distinct parent before the root,
	// as a session's reply takes its parent before the insert trigger locks the root.
	// When the parent is the root, FOR UPDATE already covers the parent's lock. The
	// dismissal statement after the insert sees session replies that held the root first.
	quote, occurrence := replyQuote(message.ReplyBlock)
	var event model.Event
	if err := store.RunWrite(ctx, tx, func(b *store.WriteBatch) error {
		if block != nil && (dismissal != dismissAgent || parent.ID != root) {
			queueReplyParentMessageLock(b, parent.ID)
		}
		if dismissal == dismissAgent {
			b.Queue("lock the Agent thread root", ownAgentDismissalLockRoot, root)
		}
		if block != nil {
			parentRepair.Queue(b)
		}
		graphstore.QueueNodes(b, messageNode)
		b.Queue("", `
			insert into messages (id, issue_key, author, body, target, in_reply_to, replies_to_block, replies_to_quote, replies_to_occurrence, created_at)
			values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		`, messageID, issueKey, author, input.Body, input.Target, input.InReplyTo, message.RepliesToBlock, quote, occurrence, createdAt)
		// A direct Send's request key commits with its message (message_send_request_keys), so
		// the author's read finds the key as soon as it finds the message.
		if input.sendRequestKey != nil {
			b.Queue("", `
				insert into message_send_request_keys (message_id, send_request_key) values ($1, $2)
			`, messageID, *input.sendRequestKey)
		}
		// The recovery point right after its message and before the event append: a repeat that
		// took the key over meanwhile refuses it, and this transaction rolls back.
		if err := queueRequestKeyRecovery(ctx, b, messageRecovery{
			MessageID: messageID, Delivery: delivery, LiveView: input.liveView,
		}); err != nil {
			return err
		}
		switch dismissal {
		case dismissAgent:
			queueOwnAgentDismissal(ctx, b, login, actor.ID, root, createdAt)
		case dismissReply:
			queueOwnReplyDismissal(ctx, b, "dismiss the writer's Reply thread", login, root, createdAt)
		}
		if err := indexWrite(b); err != nil {
			return err
		}
		payload := thread.payload(message, referenceChanges)
		payload.ThreadLogins = directLogins
		// Only an issue message's references are stamped: a direct message writes none.
		stamped := ""
		if issueKey != nil {
			stamped = "message"
		}
		if err := s.queueLoggedEventOn(b, messageEvent(message, eventType, actor, payload), logins, stamped, message.ID, func(appended model.Event) {
			event = appended
		}); err != nil {
			return err
		}
		graphstore.QueueCaused(b, messageNode, graphstore.LatestEvent)
		// A targeted message's attempt 1 is queued here, with the writes of the transaction that
		// stores the message, unclaimed and naming no session yet, as writeBroadcast opens each
		// recipient's: a process that dies, or a request whose connection is cut, between this
		// commit and the send then leaves a pending attempt the delivery sweep
		// (delivery_sweep.go) sends. An earlier release opened it after the listener lookup, so a
		// message it stored could have no attempt at all, and the recovery that opens a first
		// attempt for one (owedKeyedSend, openFirstMessageDeliveryAttempt) serves only the
		// messages such a release stored. It records who asked for it, the urgency they chose and
		// the request's own connected_only (connectedOnly, the agents route's alone), which every
		// later attempt of the message inherits (insertMessageDeliveryAttempt). No attempt row
		// records the switch rule (isSessionSwitch): each send judges it from the message and the
		// mode it is sent in (deliverMessageResuming), so this request's own send of a switch asks
		// for a running session while a later Use BTW instead, which changes no model, inherits
		// nothing of it. The target is read here and not at validation, since a person's reply
		// that names none takes its thread root's above.
		if message.Target != nil {
			b.Queue("", `
				insert into message_deliveries (message_id, attempt, delivery, session_id, state, requested_by,
				                                urgency, connected_only)
				values ($1, 1, $2, '', 'pending', $3, $4, $5)
			`, messageID, delivery, author, input.Urgency, model.ConnectedOnlyColumn(connectedOnly))
		}
		return nil
	}); err != nil {
		return model.Message{}, nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return model.Message{}, nil, err
	}
	s.publish(ctx, event)
	// Publishing stores the event's body tree. Store the full body only if the event cut it.
	if event.Payload.(model.MessageEventPayload).BodyTruncated {
		s.storeBodyDisplayTrees(ctx, message.ID, input.Body)
	}
	if message.Target != nil {
		// The send keeps the request's values (its transaction tracking) and drops its
		// cancellation: a connection cut after the commit - a closed tab, a front door's pod
		// roll - must not take the send with it, and nor must a deploy: http.Server.Shutdown
		// waits for this handler, so the send finishes inside the drain, and the listener
		// client's receipt timeout bounds it there.
		sending := context.WithoutCancel(ctx)
		// Bound to attempt 1, never the unbound send, so this request cannot open a second
		// attempt beside one the delivery sweep or a person's Retry already took. Another sender
		// owning attempt 1 - a repeat of a keyed send that found this message committed
		// (sendHeldMessageOn) among them - means the message's delivery is under way there: the
		// message is stored, so it is answered with the attempts as that sender has left them.
		attempt, err := s.deliverMessageResuming(sending, message, delivery, actor, &thread, 1)
		switch {
		case errors.Is(err, errAttemptNotPending):
			if err := s.hydrateWrittenMessage(sending, s.deps.Store.Pool, &message); err != nil {
				return model.Message{}, nil, err
			}
		case err != nil:
			return model.Message{}, nil, err
		default:
			message.Deliveries = []model.MessageDelivery{attempt}
		}
	}
	return message, advice, nil
}

func messageEvent(message model.Message, eventType string, actor model.Actor, payload any) model.Event {
	if message.IssueKey != nil {
		return issueOwner(*message.IssueKey).event(eventType, actor, payload)
	}
	return model.Event{Type: eventType, Actor: actor, Payload: payload}
}

// validateCreateMessage holds a send to what a message may carry and leaves input ready to store:
// the body with line feeds alone, and the target as validateMessageDelivery resolved it. A body is
// markdown a reader is shown, so it reaches the store the way text written into a document reaches
// it (pmdoc.LineFeeds), and every surface that reads it back - the message row, its event, its
// delivery and the tree the display read makes of it - sees one line ending.
func validateCreateMessage(input *createMessageInput) (string, error) {
	input.Body = pmdoc.LineFeeds(input.Body)
	if strings.TrimSpace(input.Body) == "" {
		return "", errorf(apicode.InvalidMessage, "message body is required")
	}
	if err := blockBoundError(itemblocks.Check("body", input.Body)); err != nil {
		return "", err
	}
	target, delivery, err := validateMessageDelivery(input.Target, input.Delivery)
	if err != nil {
		return "", errorf(apicode.MessageInput, "%s", err)
	}
	input.Target = target
	if input.InReplyToBlock != nil && input.InReplyTo == nil {
		return "", errorf(apicode.InvalidMessage, "in_reply_to_block requires in_reply_to, the message whose block it names")
	}
	if err := replyQuoteRefusal(apicode.InvalidMessage, "in_reply_to_block", input.InReplyToBlock, input.Quote, input.Occurrence); err != nil {
		return "", err
	}
	if input.Urgency != nil && !validMessageUrgency(*input.Urgency) {
		return "", errorf(apicode.MessageInput, "urgency must be one of low, med, high, blocking")
	}
	return delivery, nil
}

// isSessionSwitchCommand reports whether body is a model or thinking switch line, the line the
// live view's switch writes: the whole body, trimmed, is one `/model <value>` or `/effort <value>`
// line, its value not empty and holding no whitespace (switchMessageInput in
// packages/dispatch/web/src/features/agent-view/use-session-switch.ts, and switchCommand there
// in the release before it). A body that only mentions /model in its prose is not one. The body
// alone decides nothing: isSessionSwitch judges whether a send of it would switch the session.
func isSessionSwitchCommand(body string) bool {
	command := strings.TrimSpace(body)
	value, found := strings.CutPrefix(command, "/model ")
	if !found {
		value, found = strings.CutPrefix(command, "/effort ")
	}
	return found && value != "" && !strings.ContainsFunc(value, unicode.IsSpace)
}

// isSessionSwitch reports whether a send of message in mode delivery is a model or thinking switch
// the session runs as its own turn: a message a person wrote themselves (an author of kind "user"
// with no act, the agent an author records when it wrote for its person) on no issue, no
// broadcast's copy, sent as Send (steer) or Aside, whose body is one switch line
// (isSessionSwitchCommand). It mirrors isUserTurnCandidate in
// packages/pi-shared/src/accept-user-turn.ts and the accept route's own checks (acceptDeliveryAs,
// the accept of both versions, which refuses a message an agent wrote for its person as
// ACCEPT_WRITTEN_BY_AGENT), which admit only that shape to run as the session's own turn. Every
// other message reaches the session as a card and changes no model - an issue message, a mention, a
// broadcast copy, a BTW, a session's message and a message an agent wrote for its person among
// them, whatever its body - so a stopped session's listener stores it like any other message (spec
// R6).
//
// A send that is one asks the listener for a session that is running now whatever its request
// said, at every attempt and every send, each judged in the mode that attempt is sent in and never
// stored on a row (deliverMessageResuming): a switch an earlier release stored with no flag on its
// rows included, and a Retry or a Use Aside instead of a switch included, while a Use BTW instead
// of it is queued. This rule decides a switch, not the client's connected_only, which a send to a
// session may still set to ask the same (createAgentMessageInput.ConnectedOnly). A tab loaded
// before connected_only existed sends the switch without the field, and a switch stored for a
// stopped session would change that session's model or thinking level at an unknown later time,
// long after the person chose it. The spec keeps the switch out of the queued path (its non-goal,
// dispatch://INFRA-626/spec), and plan D9 and its switch rule table refuse it for a stopped session
// with nothing stored (dispatch://INFRA-626/artifact/plan-md).
func isSessionSwitch(message model.Message, delivery string) bool {
	return message.IssueKey == nil && message.BroadcastID == nil &&
		message.Author.Kind == "user" && message.Author.Act == nil &&
		(delivery == "aside" || delivery == "steer") && isSessionSwitchCommand(message.Body)
}

func validMessageUrgency(value string) bool {
	return value == "low" || value == "med" || value == "high" || value == "blocking"
}

func validDelivery(value string) bool {
	return value == "btw" || value == "aside" || value == "steer"
}

func validateMessageDelivery(target *string, delivery *string) (*string, string, error) {
	if target == nil && delivery == nil {
		return nil, "", nil
	}
	if target == nil || strings.TrimSpace(*target) == "" {
		return nil, "", errors.New("delivery requires target")
	}
	if delivery == nil || !validDelivery(*delivery) {
		return nil, "", errors.New("delivery must be one of btw, aside, steer")
	}
	parsed, err := model.ParseRoute(*target)
	if err != nil || (parsed.Kind != "role" && parsed.Kind != "session") {
		return nil, "", errors.New("target must be role:<name> or session:<id>")
	}
	canonical := parsed.Kind + ":" + parsed.ID
	return &canonical, *delivery, nil
}

// messageReplyParent is the message a reply names: its id, the preview its event carries, and
// the parent's own place in the thread, which is the thread root whenever the parent answers
// nothing itself.
type messageReplyParent struct {
	ID        string
	ReplyBody string
	Target    *string
	InReplyTo *string
	// RootID is the root found while validating a direct (issue-less) conversation.
	RootID string
	// Deleted says the parent's author withdrew it. It is read with the parent's own row, so
	// the refusal a reply takes from it costs no read of its own.
	Deleted bool
}

// messageReplyPreview is how much of a parent's body a reply's event and delivery frame carry.
func messageReplyPreview(body string) string {
	return text.HeadRunes(body, maxMessageReplyPreview16)
}

// thread is what a reply to this parent says about the thread it joins.
func (p messageReplyParent) thread(ctx context.Context, tx pgx.Tx) (messageReplyThread, error) {
	threadTarget, err := replyThreadTarget(ctx, tx, p)
	if err != nil {
		return messageReplyThread{}, err
	}
	return messageReplyThread{ReplyBody: p.ReplyBody, ThreadTarget: threadTarget}, nil
}

// messageReplyParentOf is the reply parent an already-loaded message makes, for a caller that
// holds the row rather than an id a request supplied.
func messageReplyParentOf(message model.Message) messageReplyParent {
	return messageReplyParent{
		ID:        message.ID,
		ReplyBody: messageReplyPreview(message.Body),
		Target:    message.Target,
		InReplyTo: message.InReplyTo,
		Deleted:   message.DeletedAt != nil,
	}
}

// loadMessageReplyParent validates a reply's parent and returns it. A reply stays in its
// parent's conversation: on an issue, the parent is a message of that issue; in an issue-less
// agent conversation, the parent is issue-less and its thread root is targeted at the same
// session the reply is being sent to.
func loadMessageReplyParent(
	ctx context.Context, tx pgx.Tx, issueKey, target, inReplyTo *string,
) (messageReplyParent, error) {
	if inReplyTo == nil {
		return messageReplyParent{}, nil
	}
	invalid := errorf(apicode.MessageInput, "in_reply_to must identify a message on this issue")
	if issueKey == nil {
		invalid = errorf(apicode.MessageInput, "in_reply_to must identify a message of this session's conversation")
	}
	if strings.TrimSpace(*inReplyTo) == "" {
		return messageReplyParent{}, invalid
	}
	if _, err := uuid.Parse(*inReplyTo); err != nil {
		return messageReplyParent{}, invalid
	}
	var parent messageReplyParent
	var parentBody string
	var err error
	if issueKey != nil {
		err = tx.QueryRow(ctx, `
			select body, target, in_reply_to::text, deleted_at is not null from messages where id = $1 and issue_key = $2
		`, *inReplyTo, *issueKey).Scan(&parentBody, &parent.Target, &parent.InReplyTo, &parent.Deleted)
	} else {
		if target == nil {
			return messageReplyParent{}, invalid
		}
		err = tx.QueryRow(ctx, `
			with recursive thread as (
				select id, body, issue_key, target, in_reply_to, deleted_at, 0 as depth from messages where id = $1
				union all
				select m.id, m.body, m.issue_key, m.target, m.in_reply_to, m.deleted_at, t.depth + 1
				from messages m join thread t on m.id = t.in_reply_to
			)
			select
				(select body from thread where depth = 0),
				(select target from thread where depth = 0),
				(select in_reply_to::text from thread where depth = 0),
				(select deleted_at is not null from thread where depth = 0),
				id::text
			from thread
			where in_reply_to is null and issue_key is null and target = $2
			  and not exists (select 1 from thread where issue_key is not null)
		`, *inReplyTo, *target).Scan(&parentBody, &parent.Target, &parent.InReplyTo, &parent.Deleted, &parent.RootID)
	}
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return messageReplyParent{}, invalid
		}
		return messageReplyParent{}, err
	}
	parent.ID = *inReplyTo
	parent.ReplyBody = messageReplyPreview(parentBody)
	return parent, nil
}

// messageReplyThread is what a message's event and its delivery frame both say about the
// thread it joins: the preview of the parent it answers and the target of that thread's root.
// Both are empty for a root message, which answers nothing and is its own thread.
type messageReplyThread struct {
	ReplyBody    string
	ThreadTarget string
}

// payload is the event or delivery-frame payload for a message in this thread, so the two
// always say the same thing about it.
func (t messageReplyThread) payload(
	message model.Message,
	changes model.ReferenceChanges,
) model.MessageEventPayload {
	payload := model.MessageEventPayload{
		Message:                 message,
		ReferenceChangesPayload: model.NewReferenceChangesPayload(changes),
		ReplyBody:               t.ReplyBody,
		ThreadTarget:            t.ThreadTarget,
	}
	// A body is bounded block by block, so it can be longer than one event carries: the event
	// takes its first part and says so, and a reader gets the rest from the message itself.
	payload.Body, payload.BodyTruncated = model.EventBody(message.Body)
	return payload
}

// loadMessageReplyThread derives that for a stored message, for a caller that did not derive
// it while writing the message. A reply naming a block previews that block's text, as its write
// did, read from the message's ReplyBlock, which the caller hydrates.
func loadMessageReplyThread(ctx context.Context, tx pgx.Tx, message model.Message) (messageReplyThread, error) {
	parent, err := loadMessageReplyParent(ctx, tx, message.IssueKey, message.Target, message.InReplyTo)
	if err != nil {
		return messageReplyThread{}, err
	}
	// A message that answers nothing has no parent to preview: loadMessageReplyParent returns
	// the zero value for a nil in_reply_to, so there is nothing to carry forward.
	if message.InReplyTo == nil {
		return messageReplyThread{}, nil
	}
	if message.ReplyBlock != nil {
		parent.ReplyBody = messageReplyPreview(message.ReplyBlock.Text)
	}
	return parent.thread(ctx, tx)
}

// messageThreadCTE names `thread`: the message $1 and every ancestor it answers, up to the
// thread root. A message's in_reply_to is set once at insert and never updated, so the chain
// only ever points at older rows and the walk terminates.
const messageThreadCTE = `
		with recursive thread as (
			select id, target, in_reply_to from messages where id = $1
			union all
			select m.id, m.target, m.in_reply_to from messages m join thread t on m.id = t.in_reply_to
		)`

// threadRootDelivery walks a reply's ancestry to the thread root and returns that root's
// target - the conversation the whole thread belongs to - together with the mode of the
// thread's most recent delivery attempt, so a reply can be delivered like the thread was.
// An untargeted thread yields nothing.
func threadRootDelivery(ctx context.Context, tx pgx.Tx, inReplyTo string) (*string, string, error) {
	var target *string
	var delivery *string
	err := tx.QueryRow(ctx, messageThreadCTE+`
		select
			(select target from thread where in_reply_to is null),
			(select d.delivery from message_deliveries d join thread t on d.message_id = t.id
			 order by d.created_at desc, d.attempt desc limit 1)
	`, inReplyTo).Scan(&target, &delivery)
	if err != nil {
		return nil, "", err
	}
	if target == nil {
		return nil, "", nil
	}
	if delivery == nil {
		return target, "steer", nil
	}
	return target, *delivery, nil
}

// replyThreadTarget is the target of the thread root a reply to parent lands under: the
// conversation the reply joins, empty under an untargeted thread. The parent is that root
// unless it answers something itself, so only a deeper reply walks.
func replyThreadTarget(ctx context.Context, tx pgx.Tx, parent messageReplyParent) (string, error) {
	if parent.InReplyTo == nil {
		return messageTarget(parent.Target), nil
	}
	var rootTarget *string
	if err := tx.QueryRow(ctx, messageThreadCTE+`
		select (select target from thread where in_reply_to is null)
	`, parent.ID).Scan(&rootTarget); err != nil {
		return "", err
	}
	return messageTarget(rootTarget), nil
}

func messageIssueKey(message model.Message) string {
	if message.IssueKey == nil {
		return ""
	}
	return *message.IssueKey
}

func messageTarget(target *string) string {
	if target == nil {
		return ""
	}
	return *target
}

func (s *server) getMessage(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) || !requireUUIDPath(w, r, "message", apicode.MessageIDInput) {
		return
	}
	who, ok := s.actingReader(w, r)
	if !ok {
		return
	}
	trees := wantsDisplayTrees(r)
	read, err := s.readMessage(r.Context(), who, r.PathValue("key"), r.PathValue("id"), trees)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	messagesAtTheCut(r.Context(), []messageRead{read}, func(int) string { return "" }, trees)
	WriteJSON(w, http.StatusOK, read)
}

// getMessageThread reads the conversation a message belongs to by the id of any message in it:
// the thread root with its deliveries, and every reply, oldest first. It takes no issue, so it
// is how a session reads back a human's direct message and its own replies to it, which belong
// to no issue. A thread on an issue follows the issue's rule, as GET /issues/{key}/messages/{id}
// does. An issue-less thread is a direct conversation between a human and one session: a human
// reads any of them, and a bearer names its session in ?session= and reads only one that session
// is in (the root targets it, or it authored a reply). The session is the caller's own claim,
// like `actor`, so this keeps a session from reading another session's direct conversation by
// mistake; it is not an authorization boundary. Direct-conversation text also reaches every
// authenticated caller through that caller's events view on GET /ws/live; nothing in Dispatch
// restricts it by session.
func (s *server) getMessageThread(w http.ResponseWriter, r *http.Request) {
	read, ok := s.readableMessageThread(w, r)
	if !ok {
		return
	}
	messagesAtTheCut(r.Context(), []messageRead{read}, func(int) string { return "" }, wantsDisplayTrees(r))
	WriteJSON(w, http.StatusOK, read)
}

// readableMessageThread is the conversation message {id} belongs to, when the caller may read it
// under getMessageThread's rule: a person's own credential reads any, and every other reads an
// issue thread and only a direct conversation its ?session= is in. Every route that reads a
// message by its id alone (the conversation, the message's blocks) asks it. ok is false once it
// has written the refusal.
func (s *server) readableMessageThread(w http.ResponseWriter, r *http.Request) (messageRead, bool) {
	_, _, err := s.optionalActor(r)
	if err != nil {
		s.writeAuthenticationError(w, r, err)
		return messageRead{}, false
	}
	if !requireUUIDPath(w, r, "message", apicode.MessageIDInput) {
		return messageRead{}, false
	}
	return s.readableThreadAs(w, r, r.PathValue("id"), strings.TrimSpace(r.URL.Query().Get("session")))
}

// readableThreadAs is readableMessageThread's rule once the route has read the session the caller
// names (session, "" for none) and held id to a message: the conversation message id belongs to,
// read whole for a person's own credential and for an issue thread, and a direct conversation for
// every other credential only where session is in it. GET /api/v2/messages/{id} passes the
// session its decoded query names (requestSession). ok is false once it has written the refusal.
func (s *server) readableThreadAs(w http.ResponseWriter, r *http.Request, id, session string) (messageRead, bool) {
	var rootID string
	if err := s.deps.Store.Pool.QueryRow(r.Context(), messageThreadCTE+`
		select id::text from thread where in_reply_to is null
	`, id).Scan(&rootID); err != nil {
		s.writeHandlerError(w, r, err)
		return messageRead{}, false
	}
	read, err := s.readMessage(r.Context(), s.requestReader(r), "", rootID, wantsDisplayTrees(r))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return messageRead{}, false
	}
	// A direct conversation is the person's own, so a credential of theirs reads it whole and
	// names no session in it, as their browser does. The scope is the request's credential's;
	// this rule records no actor, so there is nothing else to resolve.
	if !s.callerHoldsScope(r, model.ScopePerson) && read.Message.IssueKey == nil {
		if session == "" {
			writeError(w, r, apicode.SessionRequired,
				"a direct conversation is read as a session in it: name yours in ?session=")
			return messageRead{}, false
		}
		if !read.hasSession(session) {
			writeError(w, r, apicode.ThreadForbidden,
				"session "+session+" is not in this direct conversation: its root targets another session and it has not replied in it")
			return messageRead{}, false
		}
	}
	return read, true
}

// hasSession reports whether session is in this conversation: the root targets it, or it
// authored a reply.
func (read messageRead) hasSession(session string) bool {
	if messageTarget(read.Message.Target) == "session:"+session {
		return true
	}
	for _, reply := range read.Replies {
		if reply.Author.Kind == "session" && reply.Author.ID == session {
			return true
		}
	}
	return false
}

// readMessage is one message, on issueKey when it is not empty, with its deliveries and every
// message transitively replying to it, read for who.
func (s *server) readMessage(ctx context.Context, who model.Actor, issueKey, id string, trees bool) (messageRead, error) {
	message, err := s.loadMessage(ctx, s.deps.Store.Pool, issueKey, id)
	if err != nil {
		return messageRead{}, err
	}
	reads, err := s.hydrateMessageThreads(ctx, who, []model.Message{message}, trees)
	if err != nil {
		return messageRead{}, err
	}
	return reads[0], nil
}

// hydrateMessageThreadRows reads each side table once for all roots: the roots' deliveries,
// the replies at every depth, and the blocks those messages answer, as visible to who.
func (s *server) hydrateMessageThreadRows(ctx context.Context, who model.Actor, roots []model.Message) (map[string][]model.MessageDelivery, map[string][]model.Message, error) {
	rootIDs := make([]string, len(roots))
	for index, root := range roots {
		rootIDs[index] = root.ID
	}
	deliveries, err := s.loadMessageDeliveries(ctx, s.deps.Store.Pool, rootIDs)
	if err != nil {
		return nil, nil, err
	}
	replies, err := s.loadMessageReplyChains(ctx, s.deps.Store.Pool, rootIDs)
	if err != nil {
		return nil, nil, err
	}
	if err := hydrateThreadReplyBlocks(ctx, s.deps.Store.Pool, who, roots, replies); err != nil {
		return nil, nil, err
	}
	return deliveries, replies, nil
}

// hydrateMessageThreads shapes the batch in one display-tree reader, which fetches the trees
// and stores back any that were missing.
func (s *server) hydrateMessageThreads(ctx context.Context, who model.Actor, roots []model.Message, trees bool) ([]messageRead, error) {
	deliveries, replies, err := s.hydrateMessageThreadRows(ctx, who, roots)
	if err != nil {
		return nil, err
	}
	reader := s.readDisplayTrees(ctx, trees)
	reads := make([]messageRead, len(roots))
	for index, root := range roots {
		root.Deliveries = deliveries[root.ID]
		reads[index].Message.Message = root
		reads[index].Message.shape(reader)
		reads[index].Replies = shapedMessages(replies[root.ID], reader)
	}
	reader.resolve()
	return reads, nil
}

// listIssueRootMessagesQuery is every root message of one issue, oldest first. It is named
// rather than written into its handler so that the plan test and the equality test read the
// statement the route runs, not a copy of it: messages_issue_roots (20261101182433) is keyed on
// exactly this predicate and this order, and a test that held a copy would keep passing after
// an edit that took the statement off the index.
var listIssueRootMessagesQuery = `
		select ` + messageColumns + `
		from messages
		where issue_key = $1 and in_reply_to is null
		order by created_at, id
	`

// listIssueMessages answers every root message of one issue, oldest first, with its deliveries
// and every message replying to it: one row per thread. Without order the list is unpaged,
// as the issue's comment list is. A targeted message is an ordinary root and is listed like
// any other. An activity page limits the roots before building their threads. At a cut the list
// answers no page (refuseThreadPageAtCut), and its threads leave out what messagesAtTheCut names.
func (s *server) listIssueMessages(w http.ResponseWriter, r *http.Request) {
	who, ok := s.actingReader(w, r)
	if !ok || refuseThreadPageAtCut(w, r) {
		return
	}
	page, err := parseThreadPage(r.URL.Query(), "in", "none")
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	trees := wantsDisplayTrees(r)
	if page != nil {
		result, err := s.readMessageThreadPage(r.Context(), who, r.PathValue("key"), *page, trees)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		WriteJSON(w, http.StatusOK, result)
		return
	}
	roots, err := s.issueRootMessages(r.Context(), r.PathValue("key"))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	result, err := s.hydrateMessageThreads(r.Context(), who, roots, trees)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	messagesAtTheCut(r.Context(), result, elementsOf(""), trees)
	WriteJSON(w, http.StatusOK, result)
}

// issueRootMessages is every root message of the issue key, oldest first
// (listIssueRootMessagesQuery), unhydrated: the rows both versions' lists of an issue's threads
// read.
func (s *server) issueRootMessages(ctx context.Context, key string) ([]model.Message, error) {
	rows, err := s.deps.Store.Pool.Query(ctx, listIssueRootMessagesQuery, key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	roots := []model.Message{}
	for rows.Next() {
		root, err := scanMessage(rows)
		if err != nil {
			return nil, err
		}
		roots = append(roots, root)
	}
	return roots, rows.Err()
}

// agentConversationRootsCTE names `roots`: every root of one session's conversations, with the
// time it last moved and whether it holds a reply the caller has not read. Its parameters are
// unreadDirectRepliesCTE's own (unreadDirectRepliesArgs), the session in $3, so a read appending
// its own starts at $4; the reads select messageColumns and then unread from it, the columns
// readAgentConversations scans.
const agentConversationRootsCTE = `
		with recursive` + unreadDirectRepliesCTE + `,
		-- Two indexed branches rather than one scan with an OR across two tables: the roots
		-- targeted at this session (messages_session_roots) and the roots one of its deliveries
		-- names (message_deliveries_session). An OR spanning messages and message_deliveries can
		-- use neither index, and Postgres reads every root there is.
		candidates as (
			select m.id, m.issue_key, m.author, m.body, m.target, m.in_reply_to, m.broadcast_id, m.created_at, m.replies_to_block, m.edited_at, m.deleted_at, m.deleted_by
			from messages m
			where m.in_reply_to is null and m.target = 'session:' || $3::text
			union
			select m.id, m.issue_key, m.author, m.body, m.target, m.in_reply_to, m.broadcast_id, m.created_at, m.replies_to_block, m.edited_at, m.deleted_at, m.deleted_by
			from messages m
			join message_deliveries d on d.message_id = m.id
			where m.in_reply_to is null and d.session_id = $3::text
		),
		-- One walk down every candidate's replies, not one per candidate. A lateral per root
		-- estimates at the recursive walk's cost times the number of roots, which put the plan
		-- a million units over jit_above_cost: on production's own data the read spent 780 ms
		-- compiling and 3 ms running (LEGION-301).
		descendants as (
			select candidates.id as root_id, reply.id, reply.created_at
			from messages reply join candidates on reply.in_reply_to = candidates.id
			union all
			select descendants.root_id, reply.id, reply.created_at
			from messages reply join descendants on reply.in_reply_to = descendants.id
		),
		activity as (
			select root_id, max(created_at) as latest from descendants group by root_id
		),
		roots as (
			select c.id::text as id, c.issue_key, c.author, c.body, c.target,
			       c.in_reply_to::text as in_reply_to, c.broadcast_id, c.created_at, c.replies_to_block,
			       c.edited_at, c.deleted_at, c.deleted_by,
			       greatest(c.created_at, activity.latest) as moved,
			       unread.root_id is not null as unread
			from candidates c
			left join activity on activity.root_id = c.id
			left join (select distinct root_id from unread_direct_replies) unread
			  on unread.root_id = c.id
		)`

func (s *server) listAgentMessages(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actingPerson(w, r)
	if !ok {
		return
	}
	sessionID := strings.TrimSpace(r.PathValue("session_id"))
	if sessionID == "" {
		writeError(w, r, apicode.MessageInput, "session id is required")
		return
	}
	// Newest activity first: a conversation moves up when anyone replies anywhere in it, so the
	// newest one the Agents page opens on is the one that last moved, not the one last started.
	// The window is the 50 that moved last, plus every conversation holding a reply this viewer
	// has not read, in one activity order. The unread term has no ceiling: it is exactly what
	// `unread_replies` counts (both read the shared unreadDirectRepliesCTE), so the count and the
	// window can never disagree. Bounding it would reopen LEGION-301's defect at a higher
	// threshold - a reply counted, never shown, and then marked read by a watermark that only
	// moves forward.
	result, err := s.readAgentConversations(r.Context(), actor, agentConversationRootsCTE+`,
		ranked as (
			select *, row_number() over (order by moved desc, id desc) as rank from roots
		)
		select `+messageColumns+`, unread
		from ranked
		where rank <= 50 or unread
		order by moved desc, id desc
	`, unreadDirectRepliesArgs(actor.ID, &sessionID), wantsDisplayTrees(r))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	WriteJSON(w, http.StatusOK, result)
}

// readAgentConversations reads roots and their unread verdicts in query order, then hydrates and
// shapes their threads in one batch for both route versions, with the request key of each message
// of who's own (sendRequestKeys).
func (s *server) readAgentConversations(ctx context.Context, who model.Actor, query string, args []any, trees bool) ([]agentConversationRead, error) {
	rows, err := s.deps.Store.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	roots := []model.Message{}
	var unread []bool
	for rows.Next() {
		var holdsUnread bool
		message, err := scanMessage(rows, &holdsUnread)
		if err != nil {
			return nil, err
		}
		roots = append(roots, message)
		unread = append(unread, holdsUnread)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	deliveries, replies, err := s.hydrateMessageThreadRows(ctx, who, roots)
	if err != nil {
		return nil, err
	}
	var owned []string
	for _, root := range roots {
		if ownsSendRequestKey(who, root.Author) {
			owned = append(owned, root.ID)
		}
		for _, reply := range replies[root.ID] {
			if ownsSendRequestKey(who, reply.Author) {
				owned = append(owned, reply.ID)
			}
		}
	}
	keys, err := s.sendRequestKeys(ctx, owned)
	if err != nil {
		return nil, err
	}
	reader := s.readDisplayTrees(ctx, trees)
	result := make([]agentConversationRead, len(roots))
	for index, root := range roots {
		row := &result[index]
		row.Unread = unread[index]
		root.Deliveries = deliveries[root.ID]
		row.Message.shapeFor(root, keys[root.ID], who, reader)
		chain := replies[root.ID]
		// The agent conversation routes answer [] even when there are no replies.
		row.Replies = make([]agentConversationMessage, len(chain))
		for i, reply := range chain {
			row.Replies[i].shapeFor(reply, keys[reply.ID], who, reader)
		}
	}
	reader.resolve()
	return result, nil
}

// sendRequestKeys is the request key of each message of ids that has one, by the message's id
// (message_send_request_keys). It sends no query for no id.
func (s *server) sendRequestKeys(ctx context.Context, ids []string) (map[string]*string, error) {
	keys := map[string]*string{}
	if len(ids) == 0 {
		return keys, nil
	}
	rows, err := s.deps.Store.Pool.Query(ctx, `
		select message_id::text, send_request_key from message_send_request_keys where message_id = any($1::uuid[])
	`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, key string
		if err := rows.Scan(&id, &key); err != nil {
			return nil, err
		}
		keys[id] = &key
	}
	return keys, rows.Err()
}

// ownsSendRequestKey allows only a person acting as themselves to use their own correlation.
func ownsSendRequestKey(who, author model.Actor) bool {
	return who.Kind == "user" && who.Act == nil && who.SameAs(author)
}

// Only the author's browser reads the correlation, sendRequestKey, the request key of the Send
// that stored message, nil where it has none. It never reaches events or delivery.
func (result *agentConversationMessage) shapeFor(message model.Message, sendRequestKey *string, who model.Actor, reader *displayTreeReader) {
	result.shapedMessage.Message = message
	if sendRequestKey != nil && ownsSendRequestKey(who, message.Author) {
		result.SendRequestKey = sendRequestKey
	}
	result.shapedMessage.shape(reader)
}

func (s *server) loadMessage(ctx context.Context, q queryer, issueKey, id string) (model.Message, error) {
	query := `
		select ` + messageColumns + `
		from messages where id = $1`
	args := []any{id}
	if issueKey != "" {
		query += " and issue_key = $2"
		args = append(args, issueKey)
	}
	return scanMessage(q.QueryRow(ctx, query, args...))
}

// insertedMessage is the message createStoredMessage inserts as messageColumns reads it back: its
// author as the jsonb column decodes, its in_reply_to in the uuid type's text form, and its
// created_at the transaction's now(), its column's default. The insert runs in a batch with the
// event that carries this message, so nothing reads the row back before that event is queued.
func insertedMessage(id string, issueKey *string, author []byte, input createMessageInput, createdAt time.Time) (model.Message, error) {
	message := model.Message{
		ID: id, IssueKey: issueKey, Body: input.Body, Target: input.Target, CreatedAt: createdAt,
		Deliveries: []model.MessageDelivery{},
	}
	if input.InReplyTo != nil {
		parent, err := uuid.Parse(*input.InReplyTo)
		if err != nil {
			return model.Message{}, fmt.Errorf("message in_reply_to: %w", err)
		}
		message.InReplyTo = new(parent.String())
	}
	if err := json.Unmarshal(author, &message.Author); err != nil {
		return model.Message{}, fmt.Errorf("decode message author: %w", err)
	}
	return message, nil
}

// messageColumns is the messages select list scanMessage reads, in scan order.
const messageColumns = `id::text, issue_key, author, body, target, in_reply_to::text, broadcast_id::text, created_at, replies_to_block, edited_at, deleted_at, deleted_by`

// scanMessage decodes one messageColumns row; extra receives any columns selected after them.
func scanMessage(row pgx.Row, extra ...any) (model.Message, error) {
	var message model.Message
	var author, deletedBy []byte
	var deletedAt *time.Time
	dest := append([]any{
		&message.ID, &message.IssueKey, &author, &message.Body, &message.Target, &message.InReplyTo, &message.BroadcastID, &message.CreatedAt, &message.RepliesToBlock,
		&message.EditedAt, &deletedAt, &deletedBy,
	}, extra...)
	if err := row.Scan(dest...); err != nil {
		return model.Message{}, err
	}
	if err := json.Unmarshal(author, &message.Author); err != nil {
		return model.Message{}, fmt.Errorf("decode message author: %w", err)
	}
	var err error
	if message.DeletedAt, message.DeletedBy, err = model.DeletedPostMark(deletedAt, deletedBy); err != nil {
		return model.Message{}, err
	}
	message.Deliveries = []model.MessageDelivery{}
	return message, nil
}

// loadMessageReplyChains reads, for each seed message, every message transitively replying to
// it, oldest first, in one recursive query; each reply carries its own deliveries. A seed with
// no replies maps to an empty (never nil) slice. Seeds must not be replies of one another: a
// reply is grouped under exactly one seed.
func (s *server) loadMessageReplyChains(ctx context.Context, q queryer, seedIDs []string) (map[string][]model.Message, error) {
	chains := make(map[string][]model.Message, len(seedIDs))
	for _, id := range seedIDs {
		chains[id] = []model.Message{}
	}
	if len(seedIDs) == 0 {
		return chains, nil
	}
	rows, err := q.Query(ctx, `
		with recursive replies as (
			select id, issue_key, author, body, target, in_reply_to, broadcast_id, created_at, replies_to_block, edited_at, deleted_at, deleted_by, in_reply_to as seed_id
			from messages where in_reply_to = any($1::uuid[])
			union all
			select m.id, m.issue_key, m.author, m.body, m.target, m.in_reply_to, m.broadcast_id, m.created_at, m.replies_to_block, m.edited_at, m.deleted_at, m.deleted_by, r.seed_id
			from messages m join replies r on m.in_reply_to = r.id
		)
		select `+messageColumns+`, seed_id::text
		from replies
		order by created_at, id
	`, seedIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var replyIDs []string
	for rows.Next() {
		var seedID string
		reply, err := scanMessage(rows, &seedID)
		if err != nil {
			return nil, err
		}
		chains[seedID] = append(chains[seedID], reply)
		replyIDs = append(replyIDs, reply.ID)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	// A reply in the thread may itself have been delivered (a human's follow-up on a targeted
	// thread); its attempts belong to the chain a reader sees.
	deliveries, err := s.loadMessageDeliveries(ctx, q, replyIDs)
	if err != nil {
		return nil, err
	}
	for _, chain := range chains {
		for index := range chain {
			chain[index].Deliveries = deliveries[chain[index].ID]
		}
	}
	return chains, nil
}

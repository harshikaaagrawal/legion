package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/asks"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/texttrees"
)

const maxAskOptions = 8

const (
	askHintLimit         = 8
	askQuestionHintLimit = 120
)

func (s *server) askIDInputForOwner(ctx context.Context, q queryer, who model.Actor, owner owner) error {
	asks, _, err := s.queryOwnerAsks(ctx, q, who, owner, "open")
	if err != nil {
		return err
	}
	scope := "this document's"
	if owner.IssueKey != nil {
		scope = "this issue's"
	}
	hints := make([]string, 0, min(len(asks), askHintLimit))
	for index, ask := range asks {
		if index == askHintLimit {
			break
		}
		hints = append(hints, ask.ID[:8]+"… "+askQuestionHint(ask.Question))
	}
	if len(hints) == 0 {
		hints = append(hints, "none")
	}
	return errorf(apicode.AskIDInput, "ask IDs are UUIDs; use the full ask ID; %s open asks: %s", scope, strings.Join(hints, ", "))
}

func askQuestionHint(question string) string {
	oneLine := strings.Join(strings.Fields(question), " ")
	runes := []rune(oneLine)
	if len(runes) <= askQuestionHintLimit {
		return oneLine
	}
	return string(runes[:askQuestionHintLimit]) + "…"
}

func validateAskQuestion(question string) error {
	if strings.TrimSpace(question) == "" {
		return errorf(apicode.InvalidAsk, "ask question is required")
	}
	return nil
}

// validateAskWording holds an ask's question and every option's label and description, together,
// to contracts.DispatchEventBodyMax UTF-16 units. They share one bound because they travel
// together: an ask.answered event carries the wording, the labels the human selected and the
// answer's text at once, and that is the largest event Dispatch publishes. A bound on the
// question alone would leave the options free to carry the same text past what the event takes.
func validateAskWording(question string, options []model.AskOption) error {
	if units := docs.AskWordingUnits(question, options); units > contracts.DispatchEventBodyMax {
		return capExceededError("question and options", units, contracts.DispatchEventBodyMax)
	}
	return nil
}

// validateAskOptions checks the options a write sends, trims each label, and empties each
// option's id. An option's id is read-only: it is the part the index minted for that option
// (attachAskPartIDs), so a caller sending an option back as it read it neither mints a part id
// nor moves one, and the id never reaches the ask's row.
func validateAskOptions(options []model.AskOption) error {
	if len(options) > maxAskOptions {
		return countExceededError(apicode.CapExceeded, "options", len(options), maxAskOptions)
	}
	seen := make(map[string]struct{}, len(options))
	for index := range options {
		label := strings.TrimSpace(options[index].Label)
		if label == "" {
			return errorf(apicode.InvalidAsk, "ask option labels are required")
		}
		if _, duplicate := seen[label]; duplicate {
			return errorf(apicode.InvalidAsk, "ask option labels must be unique")
		}
		seen[label] = struct{}{}
		options[index].Label = label
		options[index].ID = ""
	}
	return nil
}

func normalizeAskUrgency(value string) (string, error) {
	urgency := strings.TrimSpace(value)
	if urgency == "" {
		urgency = "med"
	}
	if !validUrgency(urgency) {
		return "", errorf(apicode.InvalidAsk, "ask urgency must be low, med, high, or blocking")
	}
	return urgency, nil
}

func normalizeAskKind(value string) (string, error) {
	switch kind := strings.TrimSpace(value); kind {
	case "", "question":
		return "question", nil
	case "approval":
		return "", errorf(apicode.AskKindInput, "approval asks are server-created only")
	case "action":
		return "", errorf(apicode.AskKindInput, "the action ask kind was removed; open a question with the options you want, such as Done / Can't")
	default:
		return "", errorf(apicode.AskKindInput, "ask kind must be question")
	}
}

func (s *server) createAsk(w http.ResponseWriter, r *http.Request) {
	s.createAskFor(w, r, issueOwner(r.PathValue("key")))
}

// createAskInput is the body of POST /api/v1/issues/{key}/asks and POST
// /api/v1/artifacts/{id}/asks, and of POST /api/v2/issues/{key}/asks (createIssueAskV2) and POST
// /api/v2/artifacts/{id}/asks (createArtifactAskV2).
type createAskInput struct {
	Question string             `json:"question" required:"true"`
	Kind     string             `json:"kind"`
	Options  []model.AskOption  `json:"options"`
	Multiple *bool              `json:"multiple"`
	Urgency  string             `json:"urgency"`
	Anchor   *model.AnchorInput `json:"anchor"`
	Actor    *model.Actor       `json:"actor"`
}

func (s *server) createAskFor(w http.ResponseWriter, r *http.Request, owner owner) {
	if !s.requireAuthenticated(w, r) {
		return
	}
	var input createAskInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	ask, advice, suggestions, ok := s.openAsk(w, r, owner, input, nil)
	if !ok {
		return
	}
	WriteJSON(w, http.StatusCreated, withSuggestions(newShapedAsk(ask, wantsDisplayTrees(r)), advice, suggestions))
}

// askReadBack reads, on q, what a /api/v2 write of an ask answers of the ask id names: on the
// write's own transaction, once its writes are made and before it commits, as an upload reads
// its row (storeArtifact). A read that fails then rolls the write back, so its 500 is true of
// what is stored and a retry under the request's Idempotency-Key makes the write afresh; read
// after the commit, it would answer 500 for a write that stands, its key marked committed with it
// (markRequestKeyCommitted), and the retry would hear 409 KEY_COMMITTED and never the ask. An
// /api/v1 write answers what its own handler holds or reads on its transaction (a hand-on reads
// its ask back with loadAsk, an opened ask its waiting person with askWaitingOnPerson), and has
// none (nil).
type askReadBack func(ctx context.Context, q queryer, id string) error

// read runs readBack where there is one.
func (readBack askReadBack) read(ctx context.Context, q queryer, id string) error {
	if readBack == nil {
		return nil
	}
	return readBack(ctx, q, id)
}

// commit commits the transaction ledger joined, running readBack where there is one between its
// write phase and its commit (docs.Ledger.CommitReading): the writes such a route answers are
// queued on the ledger, so the rows readBack reads are there only once the write phase has run
// them, and a read that fails still rolls them back.
func (readBack askReadBack) commit(ctx context.Context, ledger *docs.Ledger, id string) error {
	if readBack == nil {
		return ledger.Commit(ctx)
	}
	return ledger.CommitReading(ctx, func(ctx context.Context, tx pgx.Tx) error {
		return readBack(ctx, tx, id)
	})
}

// openAsk opens the question ask input asks on owner, once the route has read its body: the ask's
// row, its author's follow, its references and parts and its ask.opened event, and after the
// write commits the related-item check, whose result rides the write's advice. POST
// /api/v1/issues/{key}/asks and /api/v1/artifacts/{id}/asks (createAskFor) and POST
// /api/v2/issues/{key}/asks and /api/v2/artifacts/{id}/asks (createIssueAskV2,
// createArtifactAskV2) each answer what it opened in their own shape, the /api/v2 routes reading
// theirs on the write's transaction (readBack). It writes a refusal itself and answers false.
func (s *server) openAsk(
	w http.ResponseWriter, r *http.Request, owner owner, input createAskInput, readBack askReadBack,
) (model.Ask, *writeAdvice, *model.Suggestions, bool) {
	actor, ok := s.requireActor(w, r, input.Actor)
	if !ok {
		return model.Ask{}, nil, nil, false
	}
	kind, err := normalizeAskKind(input.Kind)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	if err := validateAskQuestion(input.Question); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	if input.Options == nil {
		input.Options = []model.AskOption{}
	}
	if err := validateAskOptions(input.Options); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	if err := validateAskWording(input.Question, input.Options); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	multiple := false
	if input.Multiple != nil {
		multiple = *input.Multiple
	}
	urgency, err := normalizeAskUrgency(input.Urgency)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}

	tx, err := s.begin(r.Context())
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	defer tx.Rollback(r.Context())
	documentCtx, ledger := s.deps.Docs.Join(r.Context(), tx)
	defer ledger.Discard()
	status, err := s.requireOpenOwnerStatus(r.Context(), tx, owner)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	// The ask's id and its created_at, drawn before anything is written: the node goes in before
	// the row, and each relation it states is dated as graph_edges' old arm dates the row, by the
	// transaction's now(), its column default, which the insert below writes explicitly, so the
	// ask this route answers and its event carry the time the row will hold. Beside them, in the
	// same statement, the spec of the owning issue, the document an ask that names no other is in
	// (refs.AskScopeOf), which the ask.opened names as its question map's (scopeArtifactID below).
	var ask model.Ask
	var issueSpec *string
	if err := tx.QueryRow(r.Context(), `select gen_random_uuid()::text, now(), `+refs.IssueSpec(`$1::text`), owner.IssueKey).
		Scan(&ask.ID, &ask.CreatedAt, &issueSpec); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	rowID := ask.ID
	// The person this question reaches, read here in the read phase, under the owner's lock
	// requireOpenOwnerStatus took, through the rule every read of that person shares, so a
	// /api/v1 caller is told whose Inbox it just landed in rather than having to read the ask
	// again; a /api/v2 route reads its whole answer on this transaction (readBack) and needs none
	// of it. A new ask is handed to nobody, so the rule is read over its owner alone
	// (askWaitingOnPerson): the row itself is only queued below.
	var waitingOnPerson string
	if readBack == nil {
		waitingOnPerson, err = askWaitingOnPerson(r.Context(), tx, owner, nil)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return model.Ask{}, nil, nil, false
		}
	}
	// Everything up to Commit is the read phase (Docs.Join): the document operations and this
	// route queue their writes on the ledger, in the order made, and Commit sends them as one
	// batch. Write advice is read here, before the first write is queued, so its queries hold no
	// transaction id, and counts the ask.opened this ask appends (writeAdvice). This write opens
	// a question, so it hears about the asks of this issue a person declined to answer, and the
	// same question is not put to them again.
	var advice *writeAdvice
	if owner.IssueKey != nil && status != nil {
		advice = s.writeAdvice(
			r.Context(), tx, routeName(r.Context()), *owner.IssueKey, actor, adviceAsks{excluded: []string{rowID}}, *status, "ask.opened", true,
		)
	}
	anchor, artifactName, snapshot, err := s.resolveAnchor(documentCtx, tx, owner, input.Anchor, docs.MarkAsk, rowID, actor)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}

	options, err := encodeJSON(input.Options)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	author, err := encodeJSON(actor)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	var anchorJSON any
	if anchor != nil {
		anchorJSON, err = encodeJSON(anchor)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return model.Ask{}, nil, nil, false
		}
	}
	// The ask's node goes in before its row, in the project of the issue or the document it is
	// asked on, with the documents it is anchored to and belongs to and who asked it
	// (graphstore.AskFacts), read here in the read phase; its write is a step of the write phase,
	// queued before the row's insert, which names the node, and what it states waits for the
	// ask.opened event below (graphstore.QueueCaused).
	project, parties, err := graphstore.ScopeOf(r.Context(), tx, owner.IssueKey, owner.ArtifactID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	var anchorArtifact *string
	if anchor != nil {
		anchorArtifact = &anchor.ArtifactID
	}
	places, err := graphstore.ReadAskPlaces(r.Context(), tx, anchorArtifact, owner.ArtifactID, nil)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	nodes, facts, marked := graphstore.AskFacts(rowID, project, parties, actor, ask.CreatedAt, graphstore.NoEvent, places)
	// The ask is the node this create makes, first of the nodes AskFacts answers
	// (graphstore.Created).
	nodes[0] = graphstore.Created(nodes[0])
	askNode := graphstore.PlanUncaused(nodes, facts)
	if err := ledger.Queue(func(b *store.WriteBatch) error {
		graphstore.QueueNodes(b, askNode)
		return nil
	}); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	nodeKind, nodeAddress := graphstore.AskRowNode(rowID, marked)
	if err := queueExec(ledger, `
		insert into asks (id, issue_key, artifact_id, author, question, options, multiple, urgency, anchor, kind, created_at, node_kind, node_address)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
	`, rowID, owner.IssueKey, owner.ArtifactID, author, input.Question, options, multiple, urgency, anchorJSON, kind, ask.CreatedAt, nodeKind, nodeAddress); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	// The asker follows the ask it opened, and a session asker is a node of the store from this
	// write on; its node learns the ask.opened event below, right after that event's insert. The
	// ask is new, so its follower row is too, and the follow is planned with no read
	// (asks.PlanFollowNewAsk: the ask's node queued above is the one the row is marked with, and
	// the row is dated by the ask's created_at); its step fills followed when the write phase runs
	// it, before the step that causes it.
	follow := asks.PlanFollowNewAsk(rowID, actor, ask.CreatedAt)
	var followed graphstore.Uncaused
	if err := ledger.Queue(func(b *store.WriteBatch) error {
		var err error
		followed, err = follow.Queue(b, graphstore.NoEvent)
		return err
	}); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	ask.IssueKey = owner.IssueKey
	ask.ArtifactID = owner.ArtifactID
	ask.Author = actor
	ask.Question = input.Question
	ask.Options = input.Options
	ask.Multiple = multiple
	ask.Urgency = urgency
	ask.Anchor = anchor
	ask.State = "open"
	ask.Kind = kind
	if anchor != nil {
		ask.AnchorArtifact, err = s.loadAskAnchorArtifact(r.Context(), tx, anchor.ArtifactID)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return model.Ask{}, nil, nil, false
		}
	}
	// The question and the parts are read with the whole grammar (refs.Reader.Mentions), so the
	// bare keys, `#id`s and short ids they write are stored as the ask's edges, and the index's
	// statements follow the row's insert, queued above, which the rows of a part reference. The
	// event below names what the question and the parts moved between them.
	askChanges, err := s.queueNewAskReferences(r.Context(), tx, ledger, ask)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	appended := []*model.Event{}
	if snapshot != nil {
		snapshotEvent, err := s.commitArtifactVersionEvent(ledger, owner, actor, anchor.ArtifactID, artifactName, *snapshot, nil)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return model.Ask{}, nil, nil, false
		}
		appended = append(appended, snapshotEvent)
	}
	// The ask's thread_logins are read by its event's insert, after the ask's own insert and the
	// user_threads trigger it fires.
	event, err := s.queueLoggedEvent(ledger, owner.event(
		"ask.opened", actor, model.NewAskEventPayload(ask, askChanges, refs.AskScopeOf(ask, deref(issueSpec))),
	), events.ThreadLoginsOf(ask.ID), "ask", ask.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	// The ask's node and the asker's follow learn the ask.opened event the step before appended.
	if err := ledger.Queue(func(b *store.WriteBatch) error {
		graphstore.QueueCaused(b, askNode, graphstore.LatestEvent)
		graphstore.QueueCaused(b, followed, graphstore.LatestEvent)
		return nil
	}); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	// The person read in the read phase above for a /api/v1 caller is set only now, after the
	// payload is built:
	// model.Ask carries the field on reads alone, and no `ask.*` event payload may hold it
	// (model.Ask's own comment, and AskEventPayloadSchema in packages/contracts, which strips it).
	ask.WaitingOnPerson = waitingOnPerson
	appended = append(appended, event)
	// The review the issue's specification already carries, reported beside the advice above.
	// It is read here, in the read phase after every write of this ask is queued, so it answers
	// for the specification as this write leaves it: a version the anchor's snapshot queued of
	// that document, and a review that version's carry queued, come off the ledger, and the rest
	// from the table. It is about the document rather than about this session, so it is read for
	// a person's question as for an agent's, and it rides the advice the write already answers
	// rather than a read of its own. A question on a project document has no issue and so no
	// specification, and a write whose advice read failed carries nothing to hang it on; both
	// report no review.
	if advice != nil && owner.IssueKey != nil {
		advice.StandingReview = s.standingReviewAdvice(
			r.Context(), tx, ledger, routeName(r.Context()), *owner.IssueKey,
		)
	}
	// A /api/v2 route reads its answer between the write phase, which writes the rows it reads,
	// and the commit (askReadBack).
	if err := readBack.commit(r.Context(), ledger, ask.ID); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, nil, nil, false
	}
	ask.OpenedEventID = &event.ID
	s.publish(r.Context(), appendedEvents(appended...)...)
	s.storeDisplayTrees(r.Context(), ask.ID, texttrees.AskWrittenTexts(nil, ask.Question, ask.Options)...)
	// The related-item check. An ask on an issue searches that issue's project and, normally, rides its check's
	// result on the issue's own advice; one on an unlinked project document searches the
	// document's and has no issue state to report, so its advice carries the result alone, as does
	// an issue ask whose write-advice read failed. The check resolves the project itself under its
	// own deadline, so that lookup cannot hold this response past relatedAllowance.
	source := suggestionSource{kind: "ask", askID: ask.ID, actor: actor}
	if owner.IssueKey != nil {
		source.issueKey = *owner.IssueKey
	} else if owner.ArtifactID != nil {
		source.artifactID = *owner.ArtifactID
	}
	suggestions := s.relatedCheck(r.Context(), relatedInput{
		text: ask.Question, title: ask.Question, source: source, question: true, record: true,
	})
	return ask, advice, suggestions, true
}

// editAskInput is the body of PATCH /api/v1/asks/{id}, and the reword half of PATCH
// /api/v2/asks/{id}'s body (editAskV2Input).
type editAskInput struct {
	Question *string            `json:"question"`
	Options  *[]model.AskOption `json:"options"`
	Multiple *bool              `json:"multiple"`
	Urgency  *string            `json:"urgency"`
	Actor    *model.Actor       `json:"actor"`
}

func (s *server) editAsk(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) {
		return
	}
	var input editAskInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	ask, ok := s.rewordAsk(w, r, input, nil)
	if !ok {
		return
	}
	WriteJSON(w, http.StatusOK, newShapedAsk(ask, wantsDisplayTrees(r)))
}

// rewordAsk rewords the open ask the path names as input asks, once the route has read its body:
// its question, options, multiple and urgency, written into a block ask's `:::ask` block first,
// and its ask.edited event. PATCH /api/v1/asks/{id} (editAsk) and PATCH /api/v2/asks/{id}
// (editAskV2) each answer what it wrote in their own shape, the /api/v2 route reading its own on
// the write's transaction (readBack). It writes a refusal itself and answers false.
func (s *server) rewordAsk(w http.ResponseWriter, r *http.Request, input editAskInput, readBack askReadBack) (model.Ask, bool) {
	if input.Question == nil && input.Options == nil && input.Multiple == nil && input.Urgency == nil {
		writeError(w, r, apicode.InvalidAsk, "ask edit requires at least one field")
		return model.Ask{}, false
	}
	// A block ask's text is written into its document, where text reaches the parser with line
	// feeds alone (pmdoc.LineFeeds); the ask's row takes the same text.
	if input.Question != nil {
		question := pmdoc.LineFeeds(*input.Question)
		input.Question = &question
	}
	if input.Options != nil {
		options := make([]model.AskOption, len(*input.Options))
		for index, option := range *input.Options {
			options[index] = model.AskOption{Label: pmdoc.LineFeeds(option.Label), Description: pmdoc.LineFeeds(option.Description)}
		}
		input.Options = &options
	}
	actor, ok := s.requireActor(w, r, input.Actor)
	if !ok {
		return model.Ask{}, false
	}
	if !requireUUIDPath(w, r, "ask", apicode.AskIDInput) {
		return model.Ask{}, false
	}
	if input.Question != nil {
		if err := validateAskQuestion(*input.Question); err != nil {
			s.writeHandlerError(w, r, err)
			return model.Ask{}, false
		}
	}
	if input.Options != nil {
		if err := validateAskOptions(*input.Options); err != nil {
			s.writeHandlerError(w, r, err)
			return model.Ask{}, false
		}
	}
	var requestedUrgency string
	if input.Urgency != nil {
		var err error
		requestedUrgency, err = normalizeAskUrgency(*input.Urgency)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return model.Ask{}, false
		}
	}
	// The person this credential acts for, where it holds the `person` scope, resolved here and
	// not at the author check below: resolving a credential reads the store, and the pool
	// refuses a second connection inside the transaction the next line opens
	// (store.ErrNestedAcquire). It is nil for every credential that is nobody's person. The same
	// read is the writer the check of who writes an issue's spec or Verification document judges.
	var asThePerson *model.Actor
	writer := s.specWriterOf(r, actor)
	if writer.person {
		person, held := s.actingPerson(w, r)
		if !held {
			return model.Ask{}, false
		}
		if person, ok = actSessionFromBody(w, r, person, input.Actor); !ok {
			return model.Ask{}, false
		}
		asThePerson = &person
	}

	tx, err := s.begin(r.Context())
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, false
	}
	defer tx.Rollback(r.Context())
	// A block ask's text lives in its `:::ask` block and the row projects it, so writing both
	// needs the document: the edit joins the ledger here, before it takes any lock.
	//
	// Locks, in the order this handler takes them: the owner's lock (requireOpenOwner), under
	// which it reads the ask row, then - inside the live write - the room's writer slot and the
	// document's advisory lock. Settlement takes the owner's lock, the advisory lock, then the ask
	// rows. They cannot deadlock because a block ask's owner IS its block document's owner:
	// createAskBlock copies the document's owner onto the ask, so the owner's lock serialises both
	// transactions before either takes a second lock. closeAsk relies on the same invariant.
	documentCtx, ledger := s.deps.Docs.Join(r.Context(), tx)
	defer ledger.Discard()
	unlockedAsk, err := s.loadAsk(r.Context(), tx, r.PathValue("id"))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, false
	}
	if err := s.requireOpenOwner(documentCtx, tx, ownerOf(unlockedAsk.IssueKey, unlockedAsk.ArtifactID)); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, false
	}
	ask, scope, err := s.readAskForTransition(documentCtx, tx, unlockedAsk.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, false
	}
	if ask.State != "open" {
		writeError(w, r, apicode.AskNotOpen, "only open asks may be edited")
		return model.Ask{}, false
	}
	if ask.Kind == "approval" {
		writeError(w, r, apicode.AskKindFixed, "an approval ask's question and options are fixed; revise its document, then, once the human has agreed to every point in it, hand the request back with `dispatch request-approval`")
		return model.Ask{}, false
	}
	if actor.Kind == "session" && !ask.Author.SameAs(actor) {
		// A session rewording its own ask is recorded as that session acting for its owner, as
		// it always was, so nothing a session reads back of its own reword changes. Rewording
		// somebody else's is the person's act, which needs the `person` scope: a credential of
		// theirs that holds it is recorded as the person with the agent beside them, exactly as
		// their browser's reword is recorded as them, and every other credential keeps the
		// refusal.
		if asThePerson == nil {
			writeError(w, r, apicode.NotAuthor,
				"only the asking session, or a credential holding the person scope, may edit an ask")
			return model.Ask{}, false
		}
		actor = *asThePerson
	}

	wording := askWording{Question: input.Question, Options: input.Options, Multiple: input.Multiple}
	if input.Urgency != nil {
		wording.Urgency = &requestedUrgency
	}
	// The bound is on the ask as it will be stored, not on the fields this request named: an
	// edit that sends options alone is held against the question the row already holds.
	edited := wording.applyTo(ask)
	if err := validateAskWording(edited.Question, edited.Options); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, false
	}
	if ask.BlockID != nil {
		blockArtifact, err := blockArtifactOf(ask)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return model.Ask{}, false
		}
		// The check of who writes an issue's spec or Verification document, on the block's
		// document alone: an edit settles no copy of the ask, and a copy takes only its source's
		// server attributes, not its wording.
		if err := refuseSpecWriterOfDocuments(r.Context(), tx, writer, blockArtifact); err != nil {
			s.writeHandlerError(w, r, err)
			return model.Ask{}, false
		}
	}
	ask, previous, event, err := s.writeAskEdit(documentCtx, tx, ledger, ask, scope, wording, actor, nil)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, false
	}
	if err := readBack.commit(r.Context(), ledger, ask.ID); err != nil {
		s.writeHandlerError(w, r, err)
		return model.Ask{}, false
	}
	s.publish(r.Context(), *event)
	// The question and options this edit replaced are stored beside the new ones: the row holds
	// only what the ask says now, and every read of the ask's history (askEditReads) is shown the
	// previous wording, which no other write would ever store.
	s.storeDisplayTrees(r.Context(), ask.ID, texttrees.AskWrittenTexts(
		texttrees.AskWrittenTexts(nil, ask.Question, ask.Options), previous.Question, previous.Options)...)
	return ask, true
}

// askWording is a rewording of an ask: the fields an edit names, nil for each it leaves as it
// is. Urgency is already normalized (normalizeAskUrgency). QuestionMarkdown is whether Question is
// markdown, which a decision block's rewrite alone writes (rewriteDecisionBlock,
// docs.AskBlockEdit.QuestionMarkdown); every other edit's question is plain text.
type askWording struct {
	Question         *string
	Options          *[]model.AskOption
	Multiple         *bool
	Urgency          *string
	QuestionMarkdown bool
}

// applyTo is ask with the wording's named fields in place of its own.
func (wording askWording) applyTo(ask model.Ask) model.Ask {
	if wording.Question != nil {
		ask.Question = *wording.Question
	}
	if wording.Options != nil {
		ask.Options = *wording.Options
	}
	if wording.Multiple != nil {
		ask.Multiple = *wording.Multiple
	}
	if wording.Urgency != nil {
		ask.Urgency = *wording.Urgency
	}
	return ask
}

// writeAskEdit writes wording into the open ask as actor's edit, in tx, whose document context
// is ctx and whose writes queue on ledger (docs.API.Join): the edit route's one path (rewordAsk),
// which a Rewrite takes too (applyAskRewrite, rewriteDecisionBlock). The caller has taken the
// ask's owner's lock, read the ask under it, checked the wording's bounds and, for a block ask,
// who writes its document. A block ask's `:::ask` block is written first and the row takes what
// the block parses back to, so the document's next version holds the wording; the row, the ask's
// references and its parts follow, and an ask.edited holding the previous wording is appended,
// each queued on the ledger in that order. rewrite, where set, is the rewrite the edit is: the
// event carries it and is quiet, so it reaches no session as a card. It answers
// the ask as edited, its previous wording and the event, which is the appended one once the
// caller's commit has run the write phase, and which the caller publishes then. scope is the
// ask's scope as the caller's read under the lock gave it (readAskForTransition), which the
// event names as its question map's (model.AskEventPayload.ScopeArtifactID).
func (s *server) writeAskEdit(ctx context.Context, tx pgx.Tx, ledger *docs.Ledger, ask model.Ask, scope string, wording askWording, actor model.Actor, rewrite *model.AskRewriteEdit) (model.Ask, model.AskEditPrevious, *model.Event, error) {
	previous := model.NewAskEditPrevious(ask)
	ask = wording.applyTo(ask)
	// The block is the text's source of truth. Write it first, then take the row's values from
	// what the block parses back to, so trimming can never leave the two disagreeing and the
	// next settlement has nothing to reconcile. Only the fields this edit named are written:
	// the row holds the question as plain text, so rebuilding the whole body from it would strip
	// an untouched question's formatting and links and orphan the anchors inside it.
	if ask.BlockID != nil {
		blockArtifact, err := blockArtifactOf(ask)
		if err != nil {
			return model.Ask{}, previous, nil, err
		}
		edit := docs.AskBlockEdit{
			Question: wording.Question, Options: wording.Options, Multiple: wording.Multiple, Urgency: wording.Urgency,
			QuestionMarkdown: wording.QuestionMarkdown,
		}
		stored, err := s.deps.Docs.SetAskBlockText(ctx, blockArtifact, *ask.BlockID, edit, actor)
		if err != nil {
			return model.Ask{}, previous, nil, err
		}
		ask.Question = stored.Question
		// The row keeps the options it held where the write left a block no parse reads as a
		// decision, whose joined options a row must not take for the reason
		// docs.AskBlockText.SeveralOptionLists holds. It keeps them whichever fields the
		// edit named: an edit that sends the question and options together sends those
		// joined options, since a block holding two lists is refused any others
		// (docs.SetAskBlockText), so taking the edit's own would write that same reading
		// into the row. The next edit of a block that reads as a decision writes the options
		// it sends.
		if stored.SeveralOptionLists {
			ask.Options = previous.Options
		} else {
			ask.Options = stored.Options
		}
		ask.Multiple = stored.Multiple
		ask.Urgency = stored.Urgency
	}
	options, err := encodeJSON(ask.Options)
	if err != nil {
		return model.Ask{}, previous, nil, err
	}
	// edited_at is the transaction's now(), which the queued update writes, read here so the ask
	// this edit answers and its event carry it before that update runs.
	editedAt, err := ledger.Now(ctx)
	if err != nil {
		return model.Ask{}, previous, nil, err
	}
	if err := queueExec(ledger, `
		update asks
		set question = $2, options = $3, multiple = $4, urgency = $5, edited_at = $6
		where id = $1
	`, ask.ID, ask.Question, options, ask.Multiple, ask.Urgency, editedAt); err != nil {
		return model.Ask{}, previous, nil, err
	}
	ask.EditedAt = timestampPtr(&editedAt)
	askChanges, err := s.queueEditedReferences(ctx, tx, ledger, ask.Author, "ask", ask.ID, previous.Question, ask.Question)
	if err != nil {
		return model.Ask{}, previous, nil, err
	}
	// The edit writes the question and the options, so it is a revision of the ask's parts: plan
	// them at the edited_at the queued update writes, which the row above carries already, queue
	// the index after that update and after the question's reconciliation just queued, and name
	// what they moved beside the rest.
	askChanges, err = s.queueAskParts(ctx, ledger, ask, nil, editedAt, true, askChanges)
	if err != nil {
		return model.Ask{}, previous, nil, err
	}
	// An edit of an ask's words made for a run (store.WithRun, which withinGoingRun puts on a
	// request naming its run) names the ask as changed by that run where it changed them
	// (spec requirement r-interaction): its question, or the words of an option
	// (askWordsChanged); an edit of its urgency or of multiple alone changes no fact the store
	// holds of the ask and no words of it, and names no change. Nothing else this edit writes
	// reaches the ask's node, so it writes that node as the create and the backfill write it
	// (graphstore.AskNode): in the project, or between the parties, of what it is asked on
	// (graphstore.ScopeOf, read here in the read phase), made by its asker at its created_at, and
	// names it changed at its edited_at by its writer (graphstore.PlanChangedForRun, which reads
	// and plans nothing for no run). The node write is queued after the row's update and the
	// parts the edit queued above, and what it states right after ask.edited
	// (graphstore.QueueCaused over graphstore.LatestEvent), as an issue's own field write does
	// (writeIssue).
	var askNode graphstore.Uncaused
	if askWordsChanged(previous, ask) {
		askNode, err = graphstore.PlanChangedForRun(ctx, editedAt, actor, func() (graphstore.Node, error) {
			project, parties, err := graphstore.ScopeOf(ctx, tx, ask.IssueKey, ask.ArtifactID)
			if err != nil {
				return graphstore.Node{}, err
			}
			return graphstore.AskNode(ask.ID, project, parties, ask.Author, ask.CreatedAt), nil
		})
		if err != nil {
			return model.Ask{}, previous, nil, err
		}
		if err := ledger.Queue(func(b *store.WriteBatch) error {
			graphstore.QueueNodes(b, askNode)
			return nil
		}); err != nil {
			return model.Ask{}, previous, nil, err
		}
	}
	payload := model.NewAskEditEventPayload(ask, previous, actor, askChanges, scope)
	if rewrite != nil {
		payload.Rewrite, payload.Quiet = rewrite, true
	}
	event, err := s.queueStampedEvent(ledger, ownerOf(ask.IssueKey, ask.ArtifactID).event("ask.edited", actor, payload), "ask", ask.ID)
	if err != nil {
		return model.Ask{}, previous, nil, err
	}
	// The stamp queueStampedEvent queues with the event appends no event, so the id sequence
	// still names ask.edited here.
	if err := ledger.Queue(func(b *store.WriteBatch) error {
		graphstore.QueueCaused(b, askNode, graphstore.LatestEvent)
		return nil
	}); err != nil {
		return model.Ask{}, previous, nil, err
	}
	return ask, previous, event, nil
}

// blockArtifactOf is the document an indexed ask's block lives in. Every write that touches the
// block needs it, and a row carrying a block id without one is a broken invariant, not input.
func blockArtifactOf(ask model.Ask) (string, error) {
	if ask.BlockArtifactID == nil {
		return "", fmt.Errorf("ask %q has block id without block artifact", ask.ID)
	}
	return *ask.BlockArtifactID, nil
}

// askWordsChanged is whether an edit changed the words of the ask, as the row now stores them
// against what it held before: its question, or the label or the description of an option, an
// option added or an option dropped. An option's block id is no word of it, and multiple and
// urgency are none either. It is what an edit made for a run names the ask's node changed by
// (writeAskEdit).
func askWordsChanged(previous model.AskEditPrevious, ask model.Ask) bool {
	return previous.Question != ask.Question || !slices.EqualFunc(previous.Options, ask.Options, func(was, now model.AskOption) bool {
		return was.Label == now.Label && was.Description == now.Description
	})
}

func timestampPtr(value *time.Time) *string {
	if value == nil {
		return nil
	}
	text := timestampValue(*value)
	return &text
}

func timestampValue(value time.Time) string {
	return value.UTC().Format(time.RFC3339Nano)
}

type openAskOwner struct {
	Issue    *inboxIssue    `json:"issue,omitempty"`
	Document *inboxDocument `json:"document,omitempty"`
}

type openAsk struct {
	ID         string    `json:"id"`
	Ref        string    `json:"ref"`
	Question   string    `json:"question"`
	Kind       string    `json:"kind"`
	Urgency    string    `json:"urgency"`
	CreatedAt  time.Time `json:"created_at"`
	AgeSeconds int64     `json:"age_seconds"`
	Priority   *int      `json:"priority"`
	// ResolvedPriority and PriorityFrom are the ask's issue's (model.Issue's), null on a project
	// document's ask, which has no issue.
	ResolvedPriority *int                `json:"resolved_priority"`
	PriorityFrom     *string             `json:"priority_from"`
	Owner            openAskOwner        `json:"owner"`
	HumanReplied     bool                `json:"human_replied"`
	LastReply        *model.AskLastReply `json:"last_reply"`
	WaitingOn        string              `json:"waiting_on"`
	// WaitingOnPerson is the person the ask waits on (askedOfPersonExpression): the person it
	// was handed to, else its issue's assignee, else its project's default assignee.
	WaitingOnPerson string `json:"waiting_on_person"`
}

type openAsksResponse struct {
	SessionID      string    `json:"session_id"`
	AsOf           string    `json:"as_of"`
	OpenedSince    bool      `json:"opened_since"`
	Count          int       `json:"count"`
	WaitingOnHuman int       `json:"waiting_on_human"`
	WaitingOnAgent int       `json:"waiting_on_agent"`
	Asks           []openAsk `json:"asks"`
}

// listOpenAsks returns every active open ask in one scope, by the priority its issue resolves to
// (refs.IssuePriorityTerms: its own, else the nearest issue's above it) and then oldest first:
// authored by one host session (?author_session=) across issues and unlinked project documents,
// or every open ask on one project's issues and documents (?project=) regardless of author --
// issue-owned via issues.project_key, document-owned via artifacts.project_key. Exactly one of the
// two query parameters selects the scope. A human clarification leaves an ask open but makes the
// author responsible for the next reply. An ask is open as the Inbox picks it: its row's state and
// its node's (askOpenOf).
func (s *server) listOpenAsks(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) {
		return
	}
	sessionID := strings.TrimSpace(r.URL.Query().Get("author_session"))
	project := strings.TrimSpace(r.URL.Query().Get("project"))
	if sessionID == "" && project == "" {
		writeError(w, r, apicode.AuthorSessionOrProjectRequired, "exactly one of author_session or project is required")
		return
	}
	if sessionID != "" && project != "" {
		writeError(w, r, apicode.AuthorSessionOrProjectConflict, "author_session and project are mutually exclusive; supply exactly one")
		return
	}
	var since *time.Time
	if values, ok := r.URL.Query()["since"]; ok {
		if len(values) != 1 {
			writeError(w, r, apicode.InvalidSince, "since must be one RFC3339 timestamp")
			return
		}
		value, err := time.Parse(time.RFC3339, values[0])
		if err != nil {
			writeError(w, r, apicode.InvalidSince, "since must be an RFC3339 timestamp")
			return
		}
		since = &value
	}

	// At a cut the answer stands at the cut: as_of is the cut, and each ask's age counts from it
	// (decision 12 of INFRA-4620's plan).
	clock, args := `statement_timestamp()`, []any{sessionID, since, project}
	cut, atCut := asof.CutFrom(r.Context())
	if atCut {
		clock, args = `$4::timestamptz`, append(args, cut.Time())
	}
	var asOf time.Time
	var openedSince bool
	var rawAsks []byte
	// mine names the ask columns active and the count read: a.* would compute every column for
	// every ask of the scope, which at a cut includes the asks shadow's search vector, about
	// 0.7 ms an ask on a copy of production's event log. node_kind is among them because the
	// open test reads the ask's node where its row names one (askOpenOf).
	err := s.deps.Store.Pool.QueryRow(r.Context(), `
		with recursive mine as (
			select a.id, a.issue_key, a.artifact_id, a.question, a.kind, a.urgency, a.state, a.created_at,
				a.approval, a.asked_of, a.handed_back_reply_id, a.node_kind
			from asks a
			left join issues i on i.key = a.issue_key
			left join artifacts ar on ar.id = a.artifact_id
			where
				($1 <> '' and a.author->>'kind' = 'session' and a.author->>'id' = $1)
				or ($3 <> '' and coalesce(i.project_key, ar.project_key) = $3)
		), subjects as (
			-- The issues of the scope's asks that are open as the listing below tests it, by their
			-- row and their node (askOpenOf), which the priority walk climbs from once for the
			-- whole answer.
			select distinct a.issue_key as key from mine a
			where `+askOpenOf("a")+` and a.issue_key is not null
		), `+refs.IssuePriorityTerms+`, active as (
			select
				a.id::text,
				`+askItemRefExpression+` as ref,
				a.question,
				a.kind,
				a.urgency,
				a.created_at,
				greatest(0, floor(extract(epoch from (`+clock+` - a.created_at))))::bigint as age_seconds,
				i.priority,
				`+refs.IssuePriorityResolved+` as resolved_priority,
				`+refs.IssuePrioritySource+` as priority_from,
				-- The issue's own assignee beside its key and title, which is not the person the
				-- question reaches: a question on an issue nobody holds carries a null assignee
				-- here and the project's default in waiting_on_person below. The Inbox's rows
				-- carry the pair the same way (inboxIssue, api/inbox.go).
				case
					when i.key is not null then jsonb_build_object('issue', jsonb_build_object('key', i.key, 'title', i.title, 'assignee', i.assignee))
					else jsonb_build_object('document', jsonb_build_object('project', ar.project_key, 'slug', ar.slug, 'name', ar.name))
				end as owner,
				exists (
					select 1 from comments c
					where c.ask_id = a.id and c.author->>'kind' = 'user'
				) as human_replied,
				case when lr.created_at is null then null else jsonb_build_object(
					'author', lr.author,
					'created_at', lr.created_at
				) end as last_reply,
				`+waitingOnExpression+` as waiting_on,
				`+askedOfPersonExpression+` as waiting_on_person
			from mine a`+askedOfPersonJoins+`
			`+refs.IssuePriorityJoin+lastReplyJoin+`
			where `+askOpenOf("a")+` and (i.key is null or i.closed_at is null)
		)
		select
			`+clock+`,
			exists (select 1 from mine where $2::timestamptz is not null and created_at >= $2),
			coalesce((select jsonb_agg(to_jsonb(active) order by resolved_priority asc nulls last, created_at asc, id) from active), '[]'::jsonb)
	`, args...).Scan(&asOf, &openedSince, &rawAsks)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}

	asks := []openAsk{}
	if err := json.Unmarshal(rawAsks, &asks); err != nil {
		s.writeHandlerError(w, r, fmt.Errorf("decode open asks: %w", err))
		return
	}
	response := openAsksResponse{
		SessionID:   sessionID,
		AsOf:        timestampValue(asOf),
		OpenedSince: openedSince,
		Asks:        asks,
	}
	for _, ask := range asks {
		switch ask.WaitingOn {
		case "human":
			response.WaitingOnHuman++
		case "agent":
			response.WaitingOnAgent++
		default:
			s.writeHandlerError(w, r, fmt.Errorf("open ask %q has invalid waiting_on %q", ask.ID, ask.WaitingOn))
			return
		}
	}
	response.Count = len(response.Asks)
	openAsksAtTheCut(r.Context(), asks)
	WriteJSON(w, http.StatusOK, response)
}

// issueAskRow is one row of an issue's ask list: the ask itself, plus the newest reply in its
// thread and, when the caller asked for it, the thread a card renders. Embedding model.Ask keeps
// every field a reader already has exactly where it was, so the row stays a superset of the ask.
type issueAskRow struct {
	shapedAsk
	LastReply *model.AskLastReply `json:"last_reply"`
	Thread    *askThread          `json:"thread,omitempty"`
}

// listIssueAsks returns asks on an issue, filtered by state: "open" or "answered" match only
// that state; "all" (the default) includes resolved ones. Each ask carries its newest reply,
// so a client can order by it. Without order the list is unpaged, and three surfaces read it.
// Only the surface that draws threads asks for them with ?thread=1, so other readers do not
// pay to build them. That parameter batches thread reads over the whole answer, and under
// order=activity only the page's asks are built (readAskThreadPage). At a cut the list answers
// no page (refuseThreadPageAtCut), and its rows leave out what issueAsksAtTheCut names.
func (s *server) listIssueAsks(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) || refuseThreadPageAtCut(w, r) {
		return
	}
	state, err := parseAskListState(r)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	withThread, err := parseAskListThread(r)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	page, err := parseThreadPage(r.URL.Query())
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	who, ok := s.actingReader(w, r)
	if !ok {
		return
	}
	if page != nil {
		result, err := s.readAskThreadPage(r.Context(), who, r.PathValue("key"), state, *page, withThread, wantsDisplayTrees(r))
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		WriteJSON(w, http.StatusOK, result)
		return
	}
	asks, lastReplies, err := s.queryOwnerAsks(r.Context(), s.deps.Store.Pool, who, issueOwner(r.PathValue("key")), state)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	trees := wantsDisplayTrees(r)
	rows, err := s.shapeIssueAskRows(r.Context(), who, asks, lastReplies, withThread, trees)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if err := s.issueAsksAtTheCut(r.Context(), asks, rows, trees); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	WriteJSON(w, http.StatusOK, rows)
}

// attachIssueAskThreads hangs each row's thread off it, read for who. loadAskThreads leaves
// `answers` empty - an Inbox row, its other caller, is an open ask and can have none - so this
// list, which does carry answered asks, merges them over the same ask ids itself.
func (s *server) attachIssueAskThreads(ctx context.Context, who model.Actor, rows []issueAskRow, reader *displayTreeReader) error {
	askIDs := make([]string, len(rows))
	for index := range rows {
		askIDs[index] = rows[index].ID
	}
	threads, err := s.loadAskThreads(ctx, who, askIDs, reader)
	if err != nil {
		return err
	}
	answers, err := s.loadAskAnswersByAsk(ctx, s.deps.Store.Pool, askIDs)
	if err != nil {
		return err
	}
	// The answers this list merges are its own read: loadAskThreads reads none, so the only one
	// the list's reader already holds is the single answer each ask row carries, and an ask
	// answered twice shows the superseded one here.
	for index := range rows {
		thread := threads[rows[index].ID]
		thread.Answers = askAnswerReads(answers[rows[index].ID], reader)
		rows[index].Thread = &thread
	}
	return nil
}

func parseAskListState(r *http.Request) (string, error) {
	state := r.URL.Query().Get("state")
	if state == "" {
		return "all", nil
	}
	if state != "all" && state != "open" && state != "answered" {
		return "", errorf(apicode.InvalidAskState, "state must be all, open, or answered")
	}
	return state, nil
}

// parseAskListThread reads ?thread=, which asks an issue's ask list to carry each ask's thread:
// absent is a row without one, `1` is a row with it. Any other value is a caller that meant
// something this server does not read, refused rather than silently answered without the thread.
func parseAskListThread(r *http.Request) (bool, error) {
	thread := r.URL.Query().Get("thread")
	if thread == "" {
		return false, nil
	}
	if thread != "1" {
		return false, errorf(apicode.InvalidAskThread, "thread must be 1 or absent")
	}
	return true, nil
}

// askRead is the body GET /api/v1/asks/{id} answers: the single-ask read is a thread with the
// ask beside it.
type askRead struct {
	Ask shapedAsk `json:"ask"`
	askThread
}

func (s *server) getAsk(w http.ResponseWriter, r *http.Request) {
	who, ok := s.actingReader(w, r)
	if !ok || !requireUUIDPath(w, r, "ask", apicode.AskIDInput) {
		return
	}
	ask, err := s.loadAsk(r.Context(), s.deps.Store.Pool, r.PathValue("id"))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The ask read is the one caller that serialises the count; the write paths load the row
	// only to check its owner and answer from their own re-read, so they do not pay for it. The
	// same goes for the part ids of its options and of its answer, and its part revision.
	if err := attachAskReadFields(r.Context(), s.deps.Store.Pool, who, []*model.Ask{&ask}); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// At a cut the read leaves out what the records at the cut do not give of the ask
	// (askFieldsAtTheCut), and of its thread what threadsAtTheCut names. askFieldsAtTheCut answers
	// whether no record gives the block id of the ask's anchor at the cut, which anchorAtTheCut
	// takes to leave out the place of the ask's block.
	trees := wantsDisplayTrees(r)
	_, atCut := asof.CutFrom(r.Context())
	var undatedBlocks map[string]bool
	if atCut {
		undatedBlocks, err = s.askFieldsAtTheCut(r.Context(), []model.Ask{ask}, func(int) string { return "/ask" }, trees)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
	}
	if !anchorAtTheCut(r.Context(), ask.Anchor, "/ask", undatedBlocks[ask.ID]) {
		ask.AnchorPosition, err = s.anchorBlock(r.Context(), ask.Anchor)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
	}
	replies, err := s.loadReplyChain(r.Context(), s.deps.Store.Pool, who, "ask_id", ask.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The ask's rewrite reads the newest of these edits, so the one statement gives both.
	edits, err := s.loadAskEditsAndRewrite(r.Context(), s.deps.Store.Pool, &ask)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	answers, err := s.loadAskAnswers(r.Context(), s.deps.Store.Pool, ask.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	followers, err := asks.Followers(r.Context(), s.deps.Store.Pool, ask.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	reaches, err := s.loadAskReaches(r.Context(), []string{ask.ID})
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The single-ask read is a thread with the ask beside it, so it and every Inbox or ask-list
	// thread serialise through one definition and carry the same keys.
	//
	// The ask, its replies, the wordings it went through and every answer it was given are one
	// read of the table: the whole page the dashboard draws from this route in one query.
	reader := s.readDisplayTrees(r.Context(), trees)
	read := askRead{askThread: askThread{
		Replies:   shapedComments(replies, reader),
		Edits:     askEditReads(edits, reader),
		Answers:   askAnswerReads(answers, reader),
		Followers: followers,
		askReach:  reaches[ask.ID],
	}}
	read.Ask.Ask = ask
	read.Ask.shape(reader)
	reader.resolve()
	if atCut {
		if err := s.threadsAtTheCut(r.Context(), []*askThread{&read.askThread}, []string{""}, trees); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
	}
	WriteJSON(w, http.StatusOK, read)
}

// loadAskEdits reads every rewording of an ask back from its ask.edited events,
// oldest first, so a reader can see each version the question went through.
func (s *server) loadAskEdits(ctx context.Context, q queryer, askID string) ([]model.AskEdit, error) {
	edits, err := s.loadAskEditsByAsk(ctx, q, []string{askID})
	if err != nil {
		return nil, err
	}
	return edits[askID], nil
}

// askEventsSource is where a read of the edits or the answers of the asks whose ids $1 holds
// (text[]) reads their events, aliased e: from is the from item, and filter the test of its events
// that it needs, which the read joins to its own tests with `and`. At the present it is `events e`
// and the test of each event's ask id, which a read of one type takes through
// events_ask_payload_id. At the cut that ctx carries it is asof.AskEventsAtCut, which holds those
// asks' events alone, and true. Only a read at a cut may take events_ask_state (migration
// 20261120004316, TestPresentAskReadsDoNotUseEventsAskState).
func askEventsSource(ctx context.Context) (from, filter string) {
	if cut, atCut := asof.CutFrom(ctx); atCut {
		return asof.AskEventsAtCut("$1::text[]", cut.Literal()), `true`
	}
	return `events e`, `e.payload->>'id' = any($1::text[])`
}

// A document settlement can restore an answered block and write the same answer under its
// editor. Only an event whose actor matches the user in the answer counts. For the same ask
// and answer time, keep the earliest matching event.
const (
	answerEventKey        = `e.payload->>'id', e.payload->'answer'->>'at'`
	answerEventActorMatch = `e.actor->>'kind' = 'user'
		  and e.actor->>'id' = e.payload->'answer'->>'user'`
	answerEventOrder = `order by ` + answerEventKey + `, e.id asc`
)

// answerEventsQuery selects one event per answer from events aliased e.
// readMyAnswers filters by person; at a cut, askEventsSource restricts the source by ask ID.
func answerEventsQuery(columns, from, filter string) string {
	return `select distinct on (` + answerEventKey + `) ` + columns + `
		from ` + from + `
		where e.type = 'ask.answered' and ` + answerEventActorMatch + ` and ` + filter + `
		` + answerEventOrder
}

// loadAskAnswersByAsk reads every real answer to each listed ask back from its ask.answered
// events, oldest first, keyed by ask id; an ask nobody answered gets an
// empty slice. One query for the whole list: the ask read batches one ask, an issue's ask list
// asked for a thread a page of them.
func (s *server) loadAskAnswersByAsk(ctx context.Context, q queryer, askIDs []string) (map[string][]model.AskAnswer, error) {
	answers := make(map[string][]model.AskAnswer, len(askIDs))
	for _, askID := range askIDs {
		answers[askID] = []model.AskAnswer{}
	}
	if len(askIDs) == 0 {
		return answers, nil
	}
	const columns = `e.payload->>'id', e.payload->'answer', e.id`
	// At the present, keep the actor predicate out of the keyed read so PostgreSQL can
	// seek by ask ID instead of scanning the index over answers by users.
	statement := `
		with answer_events as materialized (
			select e.id, e.payload, e.actor
			from events e
			where e.type = 'ask.answered' and e.payload->>'id' = any($1::text[])
		)
		select distinct on (` + answerEventKey + `) ` + columns + `
		from answer_events e
		where ` + answerEventActorMatch + `
		` + answerEventOrder
	if _, atCut := asof.CutFrom(ctx); atCut {
		from, filter := askEventsSource(ctx)
		statement = answerEventsQuery(columns, from, filter)
	}
	rows, err := q.Query(ctx, statement, askIDs)
	if err != nil {
		return nil, fmt.Errorf("load ask answers: %w", err)
	}
	defer rows.Close()
	type answerEvent struct {
		answer model.AskAnswer
		id     int64
	}
	events := map[string][]answerEvent{}
	for rows.Next() {
		var askID string
		var encoded []byte
		var event answerEvent
		if err := rows.Scan(&askID, &encoded, &event.id); err != nil {
			return nil, fmt.Errorf("scan ask answer: %w", err)
		}
		if err := json.Unmarshal(encoded, &event.answer); err != nil {
			return nil, fmt.Errorf("decode ask answer: %w", err)
		}
		events[askID] = append(events[askID], event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("load ask answers: %w", err)
	}
	// The dedupe orders the kept events by each answer's own `at`; an ask's answers are handed
	// back in the order they were written, so sort each ask's by event id.
	for askID, askEvents := range events {
		sort.Slice(askEvents, func(left, right int) bool { return askEvents[left].id < askEvents[right].id })
		ordered := make([]model.AskAnswer, len(askEvents))
		for index := range askEvents {
			ordered[index] = askEvents[index].answer
		}
		answers[askID] = ordered
	}
	return answers, nil
}

// loadAskAnswers reads every real answer to one ask, oldest first.
func (s *server) loadAskAnswers(ctx context.Context, q queryer, askID string) ([]model.AskAnswer, error) {
	answers, err := s.loadAskAnswersByAsk(ctx, q, []string{askID})
	if err != nil {
		return nil, err
	}
	return answers[askID], nil
}

// loadAsk reads one ask for a response: unlike readAskForTransition, which feeds the
// ask.* event payloads, it carries WaitingOn for an open ask.
func (s *server) loadAsk(ctx context.Context, q queryer, id string) (model.Ask, error) {
	var openedEventID *int64
	ask, _, err := scanAskRead(q.QueryRow(ctx, `
		select `+askReadColumns+`, `+events.AskOpenedEventIDSQL(ctx)+`
		`+askReadFrom+`
		where a.id = $1
	`, id), &openedEventID)
	if err != nil {
		return model.Ask{}, err
	}
	if openedEventID == nil {
		return model.Ask{}, missingAskOpenedEvent(ask.ID)
	}
	ask.OpenedEventID = openedEventID
	return ask, nil
}

// pgx caches prepared plans by query text. State and ownership each have a fixed query, with the
// state written in as a literal. A state is the ask's node's (asks.NodeStateOf), which every row
// these read shows (scanAskRead), so a list by state is picked by the state it shows (R3); no
// index of asks holds it, so the issue's lists read asks_issue_key (20261101182426) and a
// document's read asks_artifact_id (0032), and each filters the owner's asks by their node's
// state. The partial index asks_open (0001), on (issue_key) where the row's state is open, served
// an issue's open asks while they were picked by the row's state; the open counts still read it
// (issueSummaryJoins). asks_open_artifact, the partial index 0009 built for a document's open
// asks, went unused for the nine days the index audit measured and migration 20261101182440 drops
// it. An issue's asks with no state filter read asks_issue_key too. They are vars, not consts,
// because askReadFrom builds its anchor join from store.CastableUUID and asks.NodeStateOf its read
// of the node from graphstore.CurrentTupleRead.
var (
	listIssueAsksQueryAll = `select ` + askReadColumns + ` ` + askReadFrom + `
		where a.issue_key = $1 order by a.created_at, a.id`
	listIssueAsksQueryOpen = `select ` + askReadColumns + ` ` + askReadFrom + `
		where a.issue_key = $1 and ` + asks.NodeStateOf("a") + ` = 'open' order by a.created_at, a.id`
	listIssueAsksQueryAnswered = `select ` + askReadColumns + ` ` + askReadFrom + `
		where a.issue_key = $1 and ` + asks.NodeStateOf("a") + ` = 'answered' order by a.created_at, a.id`
	listArtifactAsksQueryAll = `select ` + askReadColumns + ` ` + askReadFrom + `
		where a.artifact_id = $1 order by a.created_at, a.id`
	listArtifactAsksQueryOpen = `select ` + askReadColumns + ` ` + askReadFrom + `
		where a.artifact_id = $1 and ` + asks.NodeStateOf("a") + ` = 'open' order by a.created_at, a.id`
	listArtifactAsksQueryAnswered = `select ` + askReadColumns + ` ` + askReadFrom + `
		where a.artifact_id = $1 and ` + asks.NodeStateOf("a") + ` = 'answered' order by a.created_at, a.id`
)

// queryOwnerAsks returns an owner's asks, oldest first, filtered by state ("all",
// "open", or "answered"), each with its opening event id, its block document, the part ids of its
// options and answer with its part revision (attachAskPartIDs), its rewrite (queueAskRewrites)
// and WaitingOn when open. The newest reply in each ask's thread is returned keyed by ask id; an
// ask nobody has replied to has no entry. The issue detail's `open_asks` and the issue's own ask
// list read through it.
func (s *server) queryOwnerAsks(ctx context.Context, q queryer, who model.Actor, owner owner, state string) ([]model.Ask, map[string]model.AskLastReply, error) {
	var query, value string
	switch {
	case owner.IssueKey != nil:
		value = *owner.IssueKey
		switch state {
		case "open":
			query = listIssueAsksQueryOpen
		case "answered":
			query = listIssueAsksQueryAnswered
		default:
			query = listIssueAsksQueryAll
		}
	case owner.ArtifactID != nil:
		value = *owner.ArtifactID
		switch state {
		case "open":
			query = listArtifactAsksQueryOpen
		case "answered":
			query = listArtifactAsksQueryAnswered
		default:
			query = listArtifactAsksQueryAll
		}
	default:
		return nil, nil, errorf(apicode.OwnerInvalid, "owner requires exactly one issue or artifact")
	}
	return queryAskReads(ctx, q, who, query, value)
}

// queryAskReads runs statement, an askReadColumns query, and answers its asks in the order it
// lists them, each with its details and its rewrite (loadAskReadDetails), and the newest reply in
// each ask's thread keyed by ask id (scanAskReads). An owner's asks (queryOwnerAsks) and an
// issue's ask page (readAskThreadPage) read through it.
func queryAskReads(ctx context.Context, q queryer, who model.Actor, statement string, args ...any) ([]model.Ask, map[string]model.AskLastReply, error) {
	rows, err := q.Query(ctx, statement, args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	asks, replies, err := scanAskReads(rows)
	if err != nil {
		return nil, nil, err
	}
	if err := loadAskReadDetails(ctx, q, who, askReadPointers(asks)); err != nil {
		return nil, nil, err
	}
	return asks, replies, nil
}

// scanAskReads reads the rows an askReadColumns query returns, in the order it listed them, with
// the newest reply in each ask's thread keyed by ask id; an ask nobody has replied to has no
// entry. The issue read queues one of those queries in a batch (getIssue) and reads its rows
// with this, so the two paths decode an ask the same way.
func scanAskReads(rows pgx.Rows) ([]model.Ask, map[string]model.AskLastReply, error) {
	asks := []model.Ask{}
	replies := map[string]model.AskLastReply{}
	for rows.Next() {
		ask, reply, err := scanAskRead(rows)
		if err != nil {
			return nil, nil, err
		}
		if reply != nil {
			replies[ask.ID] = *reply
		}
		asks = append(asks, ask)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return asks, replies, nil
}

// askReadPointers addresses each ask in place, which the opened-event and backlink-count
// loaders fill.
func askReadPointers(asks []model.Ask) []*model.Ask {
	pointers := make([]*model.Ask, len(asks))
	for index := range asks {
		pointers[index] = &asks[index]
	}
	return pointers
}

// askScopeColumn and askScopeJoin are the scope of the ask aliased a (refs.AskScopeColumn), as
// text, and the join of its issue's spec that scope reads, for a statement over askRowFrom: an
// ask.* event names the scope of the row its write holds, read in the read of that row the write
// already makes, and every /api/v2 ask row carries it (askV2Rows). "" is an ask on no document.
var (
	askScopeColumn = refs.AskScopeColumn("a", "sp") + `::text`
	askScopeJoin   = "\n\t" + refs.AskScopeJoin("a", "sp")
)

// readAskForTransition reads one ask for the transition about to be applied, after the caller took
// its owner's lock (requireOpenOwner), and the ask's scope beside it (askScopeColumn), which the
// transition's event names. It takes no row lock: every writer of an ask while requests
// are served - a transition, an edit, an approval request, move or carry, a settlement, an anchor
// refresh - holds its owner's lock first, so two transitions of the same ask, and a reply against
// a transition, run one after the other, and the ask read here holds still until this transaction
// ends. (The boot's restoration of decided wordings, docs.RestoreDecidedWordings, runs before the
// server serves anything.)
func (s *server) readAskForTransition(ctx context.Context, tx pgx.Tx, id string) (model.Ask, string, error) {
	var scope *string
	ask, err := scanAskRow(tx.QueryRow(ctx, `
		select `+askRowColumns+`, `+askScopeColumn+`
		`+askRowFrom+askScopeJoin+`
		where a.id = $1
	`, id), &scope)
	if err != nil {
		return model.Ask{}, "", err
	}
	if err := s.attachOpenedEventIDs(ctx, tx, []*model.Ask{&ask}); err != nil {
		return model.Ask{}, "", err
	}
	return ask, deref(scope), nil
}

func (s *server) attachOpenedEventIDs(
	ctx context.Context,
	q queryer,
	asks []*model.Ask,
) error {
	askIDs := distinctAskIDs(asks)
	if len(askIDs) == 0 {
		return nil
	}

	openedEventIDs, err := events.OpenedEventIDs(ctx, q, askIDs)
	if err != nil {
		return err
	}
	return applyOpenedEventIDs(asks, openedEventIDs)
}

// distinctAskIDs is each listed ask's id once, in the order the asks are listed: the argument
// events.OpenedEventIDs takes, whether it is run on its own or queued in a batch
// (events.QueueOpenedEventIDs, through queueAskDetails).
func distinctAskIDs(asks []*model.Ask) []string {
	askIDs := make([]string, 0, len(asks))
	seen := make(map[string]struct{}, len(asks))
	for _, ask := range asks {
		if _, exists := seen[ask.ID]; !exists {
			seen[ask.ID] = struct{}{}
			askIDs = append(askIDs, ask.ID)
		}
	}
	return askIDs
}

// applyOpenedEventIDs stamps each ask with its identity event. An ask the query answered none
// for has no identity to serve, so the read fails rather than answering an ask without one.
func applyOpenedEventIDs(asks []*model.Ask, openedEventIDs map[string]int64) error {
	for _, ask := range asks {
		openedEventID, ok := openedEventIDs[ask.ID]
		if !ok {
			return missingAskOpenedEvent(ask.ID)
		}
		ask.OpenedEventID = &openedEventID
	}
	return nil
}

func missingAskOpenedEvent(id string) error {
	return fmt.Errorf("ask %q has no event", id)
}

func validUrgency(value string) bool {
	switch value {
	case "low", "med", "high", "blocking":
		return true
	default:
		return false
	}
}

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/asks"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/itemblocks"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/specform"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// Document approval: a human review pinned to a document version. Approve, or
// request changes with a reason. A later version makes an approval stale, unless
// a carry case of docs takes the change since the version he approved - a version
// whose text is byte for byte the approved version's with no ask block in it
// decided since, among others; then Dispatch carries the approval to it (docs
// writes that carry). A person's answer, resolve, decline, close or reopen of an ask writes one
// version. When the answer, resolve, decline, close or reopen is that version's whole change
// (docs' changesAskAttributesAlone: text a person was editing in the browser can settle into the
// same version), the version changes only the server-owned attributes of the ask's block -
// `state`, and `answered_by` and `answered_at` where the ask is answered - and R5's carry
// carries a standing approval across it.
// A request for approval is an ask of kind "approval" with fixed options, so it reaches the
// human through the Inbox like any question; one opened on a document with an
// earlier approval carries that approval's version, time and approver
// (approval.approved: version, at, by). Answering it, or reviewing from
// the document header, writes the review (docs.QueueReview) and emits
// artifact.approved / artifact.changes_requested on the document's owner.

var approvalAskOptions = []model.AskOption{
	{Label: docs.ApprovalOptionApprove, Description: "Approve this version of the document."},
	{Label: docs.ApprovalOptionRequestChanges, Description: "Say what must change before it can be approved."},
}

// latestVersionNumber is the newest version an artifact has, nil when it has none.
func latestVersionNumber(ctx context.Context, q queryer, artifactID string) (*int, error) {
	var latest *int
	if err := q.QueryRow(ctx, `select max(number) from artifact_versions where artifact_id = $1`, artifactID).Scan(&latest); err != nil {
		return nil, fmt.Errorf("latest artifact version: %w", err)
	}
	return latest, nil
}

// settledVersionNumber is latestVersionNumber for the callers that read a missing version as 0.
func settledVersionNumber(ctx context.Context, q queryer, artifactID string) (int, error) {
	latest, err := latestVersionNumber(ctx, q, artifactID)
	if err != nil || latest == nil {
		return 0, err
	}
	return *latest, nil
}

// versionOfText is the version a read of a document's text names beside markdown, the text it
// answers: the newest version whose stored markdown is markdown, with unsettled false, so a review
// naming it approves the text the reader got. The read renders its text first and asks this after,
// and a version another session writes in between stores other text, so it is not named over the
// text read before it, however late this runs. Where no version stores markdown - a room holding
// edits no version holds yet - it is the newest version, with unsettled true: the text holds edits
// after it; nil, unsettled true, for a document with no version. The match is the markdown alone:
// the document token is no part of it, since the token covers inline marks the markdown leaves
// out, and a comment anchored after a version changes the document's token and writes no version,
// which would leave that version's own text matching no version. Postgres compares two texts'
// lengths before it reads them, so a version of another length costs the match no read of its
// markdown. One statement, so the newest version and the match are of one snapshot.
func versionOfText(ctx context.Context, q queryer, artifactID, markdown string) (version *int, unsettled bool, err error) {
	var matched, latest *int
	if err := q.QueryRow(ctx, `
		select
			(select number from artifact_versions where artifact_id = $1 and markdown = $2 order by number desc limit 1),
			(select max(number) from artifact_versions where artifact_id = $1)
	`, artifactID, markdown).Scan(&matched, &latest); err != nil {
		return nil, false, fmt.Errorf("read the version of the document's text: %w", err)
	}
	if matched != nil {
		return matched, false, nil
	}
	return latest, true, nil
}

// loadReviews is every review of the document, newest first in the order its events committed
// (docs.ReviewOrder).
func (s *server) loadReviews(ctx context.Context, q queryer, artifactID string) ([]model.ArtifactReview, error) {
	rows, err := q.Query(ctx, `select `+docs.ReviewColumns+` from artifact_reviews where artifact_id = $1 order by `+docs.ReviewOrder, artifactID)
	if err != nil {
		return nil, err
	}
	reviews, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.ArtifactReview, error) { return docs.ScanReview(row) })
	if err != nil {
		return nil, err
	}
	if reviews == nil {
		reviews = []model.ArtifactReview{}
	}
	return reviews, nil
}

const latestReviewsSelect = `
		select distinct on (artifact_id) ` + docs.ReviewColumns + `
		from artifact_reviews where artifact_id = any(`

const latestReviewsOrder = `)
		order by artifact_id, ` + docs.ReviewOrder + `
	`

// latestReviewsStatement reads the newest review of every document in $1, one row each
// (docs.ReviewOrder decides which); scanLatestReviews reads its rows.
const latestReviewsStatement = latestReviewsSelect + `$1::uuid[]` + latestReviewsOrder

// openApprovalAsksHead is the select list, the from and the head of the lateral join that both
// statements of the open approval requests share, so the two scan alike
// (scanOpenApprovalRequests). Each statement goes on with the documents it joins.
const openApprovalAsksHead = `
		select a.id::text, a.author, document ->> 'artifact_id', a.approval -> 'documents', ` + waitingOnExpression + `
		from asks a` + lastReplyJoin + `
		cross join lateral jsonb_array_elements(`

// openApprovalAsksStatement reads the open approval requests naming any document in $1, with the
// turn waitingOnExpression gives each; scanOpenApprovalRequests reads its rows. One row per
// document of each open request naming one of these documents, so a request that covers a spec
// and its Verification document is found by either and reported on both. A request is open as the
// Inbox picks an ask (askOpenOf): the row's state keeps the read on the indexes of open asks, and
// the node's decides. It is a var, not a const, because askOpenOf builds its read of the ask's
// node from graphstore.CurrentTupleRead.
var openApprovalAsksStatement = openApprovalAsksFor(`$1::text[]`)

func openApprovalAsksFor(ids string) string {
	return openApprovalAsksHead + `a.approval -> 'documents') document
		where a.kind = 'approval' and ` + askOpenOf("a") + `
		  and ` + docs.ApprovalDocumentsJSONPath + ` ?| ` + ids + `
		  and document ->> 'artifact_id' = any(` + ids + `)
	`
}

// openApprovalAsksAtCutStatement is openApprovalAsksStatement for a read at a cut, where the asks
// shadow gives the approval of each request as its newest event at the cut wrote it. A request
// whose newest event at the cut is older than the documents of approval requests (event 186,599)
// holds no documents there: migration 20261102110100 filled them in the row with no event. Such a
// request named one document, its approval.artifact_id, and the statement finds the request by
// that document, with null documents (scanOpenApprovalRequests). The shadow is a relation of its
// own, which the index asks_open_approval_documents does not serve, so the statement does not test
// the path of the documents.
var openApprovalAsksAtCutStatement = openApprovalAsksAtCutFor(`$1::text[]`)

func openApprovalAsksAtCutFor(ids string) string {
	return openApprovalAsksHead + `coalesce(a.approval -> 'documents',
			jsonb_build_array(jsonb_build_object('artifact_id', a.approval -> 'artifact_id')))) document
		where a.kind = 'approval' and a.state = 'open'
		  and document ->> 'artifact_id' = any(` + ids + `)
	`
}

// openApprovalRequest is one document's open approval request: who asked, whose turn it is, and
// the documents the request names when it names more than this one. documentsUnknown is set for a
// request that a read at a cut finds with no documents (openApprovalAsksAtCutStatement).
type openApprovalRequest struct {
	id               string
	author           model.Actor
	waitingOn        string
	documents        []model.AskApprovalDocument
	documentsUnknown bool
}

// approvalTargets is the ids of the documents of artifacts. A file or image has no approval.
func approvalTargets(artifacts []*model.Artifact) []string {
	ids := make([]string, 0, len(artifacts))
	for _, artifact := range artifacts {
		if artifact.Kind == "doc" {
			ids = append(ids, artifact.ID)
		}
	}
	return ids
}

// scanLatestReviews reads the rows latestReviewsStatement returns into latestReviews, keyed by
// document id. Its rows always come from a batch (queueApprovals queues the statement), whose own
// execution error comes out of the last rows.Err(), unwrapped; the leading check names the read
// for an error pgx recorded before this callback ran.
func scanLatestReviews(rows pgx.Rows, latestReviews map[string]model.ArtifactReview) error {
	if err := rows.Err(); err != nil {
		return fmt.Errorf("load latest reviews: %w", err)
	}
	for rows.Next() {
		review, err := docs.ScanReview(rows)
		if err != nil {
			return err
		}
		latestReviews[review.ArtifactID] = review
	}
	return rows.Err()
}

// scanOpenApprovalRequests reads the rows openApprovalAsksStatement returns into requests, keyed
// by document id, reaching an error the way scanLatestReviews does: the statement's own failure
// is the last rows.Err(), unwrapped, and the leading check names the read for an error pgx
// recorded before this callback ran. Null documents are a request that a read at a cut finds with
// none (openApprovalAsksAtCutStatement).
func scanOpenApprovalRequests(rows pgx.Rows, requests map[string]openApprovalRequest) error {
	if err := rows.Err(); err != nil {
		return fmt.Errorf("load open approval asks: %w", err)
	}
	for rows.Next() {
		var id, artifactID, waitingOn string
		var author, documents []byte
		if err := rows.Scan(&id, &author, &artifactID, &documents, &waitingOn); err != nil {
			return err
		}
		var actor model.Actor
		if err := json.Unmarshal(author, &actor); err != nil {
			return fmt.Errorf("decode approval ask author: %w", err)
		}
		request := openApprovalRequest{id: id, author: actor, waitingOn: waitingOn, documentsUnknown: documents == nil}
		var named []model.AskApprovalDocument
		if documents != nil {
			if err := json.Unmarshal(documents, &named); err != nil {
				return fmt.Errorf("decode approval ask documents: %w", err)
			}
		}
		// One document is the document being read, which the chip already names; two or more are
		// what it must spell out.
		if len(named) > 1 {
			request.documents = named
		}
		requests[artifactID] = request
	}
	return rows.Err()
}

type approvalFacts struct {
	reviews  map[string]model.ArtifactReview
	requests map[string]openApprovalRequest
}

// applyApprovals is the state rule for both artifact reads and issue approval gates. An
// artifact read gets latest from the version metadata it already reads and retired from its row
// (model.Artifact.Retired); a gate reads only those two facts (gateVersionsStatement). A retired
// document's approval is superseded by its retirement (docs.RetireDocument), which writes no
// version, so it reads stale at its latest version as an approval a later version left behind
// reads: a gate or a reader that asks whether the document stands approved hears that it does not.
func applyApprovals(id string, latest int, retired bool, facts approvalFacts) *model.ArtifactApproval {
	approval := &model.ArtifactApproval{State: "draft", LatestVersion: latest}
	if review, ok := facts.reviews[id]; ok {
		version := review.Version
		at := review.CreatedAt.UTC().Format(time.RFC3339Nano)
		actor := review.Actor
		approval.Version = &version
		approval.By = &actor
		approval.At = &at
		approval.Seq = review.EventSeq
		approval.Reason = review.Reason
		approval.AskID = review.AskID
		approval.Kind = review.Kind
		approval.CarriesVersion = review.CarriesVersion
		approval.ContentSHA256 = review.ContentSHA256
		approval.ContentSHA256Source = review.ContentSHA256Source
		switch {
		case review.State == "changes_requested":
			approval.State = "changes_requested"
		case review.Version == latest && !retired:
			approval.State = "approved"
		default:
			approval.State = "stale"
		}
	}
	if request, ok := facts.requests[id]; ok && approval.State != "approved" {
		author := request.author
		askID := request.id
		approval.State = "awaiting"
		approval.RequestedBy = &author
		approval.AskID = &askID
		approval.WaitingOn = request.waitingOn
		approval.Documents = request.documents
		approval.DocumentsUnknown = request.documentsUnknown
	}
	return approval
}

// queueApprovals queues in b the latest review and the open approval request of every document in
// artifacts, and returns the apply that fills each document's Approval once the batch is closed.
// The apply reads each document's Versions (applyApprovals), so a caller that queues those too
// applies them first (queueArtifactDetails). No document queues nothing and its apply fills
// nothing. A read at the cut ctx carries finds the open requests then, with each request whose
// documents no record at the cut gives (openApprovalAsksAtCutStatement).
func queueApprovals(ctx context.Context, b *pgx.Batch, artifacts []*model.Artifact) func() {
	ids := approvalTargets(artifacts)
	if len(ids) == 0 {
		return func() {}
	}
	facts := queueApprovalFacts(ctx, b, ids, latestReviewsStatement, openApprovalAsksStatement, openApprovalAsksAtCutStatement)
	return func() {
		for _, artifact := range artifacts {
			if artifact.Kind != "doc" {
				continue
			}
			latest := 0
			for _, version := range artifact.Versions {
				latest = max(latest, version.Number)
			}
			artifact.Approval = applyApprovals(artifact.ID, latest, artifact.Retired, facts)
		}
	}
}

// queueApprovalFacts reads the same reviews and open requests whether the statements take
// document ids directly or resolve them from a batch of issue keys.
func queueApprovalFacts(ctx context.Context, b *pgx.Batch, keys []string, reviews, requests, requestsAtCut string) approvalFacts {
	facts := approvalFacts{reviews: map[string]model.ArtifactReview{}, requests: map[string]openApprovalRequest{}}
	b.Queue(reviews, keys).Query(func(rows pgx.Rows) error {
		return scanLatestReviews(rows, facts.reviews)
	})
	if _, atCut := asof.CutFrom(ctx); atCut {
		requests = requestsAtCut
	}
	b.Queue(requests, keys).Query(func(rows pgx.Rows) error {
		return scanOpenApprovalRequests(rows, facts.requests)
	})
	return facts
}

// attachApprovals fills Approval for every document in place, sending queueApprovals's two
// statements as a batch of their own on q (as loadArtifactDetails sends the whole detail batch),
// so a read that wants the approval alone costs one round trip. A list holding no document
// queues nothing and reads nothing.
func (s *server) attachApprovals(ctx context.Context, q queryer, artifacts []*model.Artifact) error {
	batch := &pgx.Batch{}
	apply := queueApprovals(ctx, batch, artifacts)
	if batch.Len() == 0 {
		return nil
	}
	if err := q.SendBatch(ctx, batch).Close(); err != nil {
		return err
	}
	apply()
	return nil
}

func (s *server) attachApproval(ctx context.Context, q queryer, artifact *model.Artifact) error {
	return s.attachApprovals(ctx, q, []*model.Artifact{artifact})
}

// reviewFromAnswer maps an approval ask's answer to a review state and reason.
func reviewFromAnswer(selected []string, text *string) (string, *string, error) {
	if len(selected) != 1 {
		return "", nil, errorf(apicode.InvalidAnswer, "an approval ask takes exactly one of Approve or Request changes")
	}
	reason := (*string)(nil)
	if text != nil && strings.TrimSpace(*text) != "" {
		trimmed := strings.TrimSpace(*text)
		reason = &trimmed
	}
	switch selected[0] {
	case docs.ApprovalOptionApprove:
		return "approved", reason, nil
	case docs.ApprovalOptionRequestChanges:
		if reason == nil {
			return "", nil, errorf(apicode.ReasonRequired, "requesting changes requires a reason")
		}
		return "changes_requested", reason, nil
	default:
		return "", nil, errorf(apicode.InvalidAnswer, "selected answers must be ask option labels")
	}
}

// GET /api/v1/artifacts/{id}/reviews
func (s *server) listArtifactReviews(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) {
		return
	}
	artifact, err := s.loadArtifact(r.Context(), s.deps.Store.Pool, r.PathValue("id"))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	reviews, err := s.loadReviews(r.Context(), s.deps.Store.Pool, artifact.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	reader := s.readDisplayTrees(r.Context(), wantsDisplayTrees(r))
	reads := artifactReviewReads(reviews, reader)
	reader.resolve()
	WriteJSON(w, http.StatusOK, reads)
}

// createArtifactReviewInput is the body of the /api/v1 review routes, POST
// /api/v1/artifacts/{id}/reviews and POST /api/v1/artifacts/{id}/versions/{number}/reviews, and,
// beside the version it names, of POST /api/v2/artifacts/{id}/reviews (artifactReviewV2Input).
type createArtifactReviewInput struct {
	Actor  *model.Actor `json:"actor"`
	State  string       `json:"state" required:"true"`
	Reason *string      `json:"reason"`
}

// POST /api/v1/artifacts/{id}/reviews  {state, reason?, actor?}  (the person and approve scopes)
func (s *server) createArtifactReview(w http.ResponseWriter, r *http.Request) {
	s.recordArtifactReview(w, r, false)
}

// POST /api/v1/artifacts/{id}/versions/{number}/reviews  {state, reason?, actor?}  (the person and approve scopes)
//
// The review a caller sends when the version it read is a guard: {number} is that version, and a
// review that would record any other version of this document is refused with nothing written.
// The guard is a route of its own rather than a member of the body above, because a route
// ignores a member it does not declare (decodeJSON): a build without this route answers no
// route, where a build that ignored a version member would record the review in the person's
// name at whichever version it would record. recordArtifactReview reads {number}, once the
// credential is known to be a person's.
func (s *server) createArtifactVersionReview(w http.ResponseWriter, r *http.Request) {
	s.recordArtifactReview(w, r, true)
}

// recordArtifactReview is the handler both review routes share: it records the calling person's
// review of the document {id} names, and answers the approval request open on it when one is.
// versioned is whether the route names the version the caller read, as POST
// /api/v1/artifacts/{id}/versions/{number}/reviews does in its {number}. That number is read once
// the credential is known to be a person's, so a caller without one is refused for that first, as
// on the route without a number; a number that is not a whole number of 1 or more is 400
// INVALID_REVIEW, before any document is read or anything is written. Without a number, the
// review records whichever version it would record, as the document header's does.
func (s *server) recordArtifactReview(w http.ResponseWriter, r *http.Request, versioned bool) {
	var input createArtifactReviewInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	actor, ok := s.actingPerson(w, r)
	if !ok {
		return
	}
	actor, ok = actSessionFromBody(w, r, actor, input.Actor)
	if !ok {
		return
	}
	var readVersion *int
	if versioned {
		number, err := strconv.Atoi(r.PathValue("number"))
		if err != nil || number < 1 {
			writeError(w, r, apicode.InvalidReview, "version must name a version of the document, 1 or more")
			return
		}
		readVersion = &number
	}
	s.recordReview(w, r, actor, input, readVersion)
}

// recordReview records actor's review of the document {id} names, as input asks, once the route
// has read its body and the version the caller read where it names one (readVersion, nil for
// none): the work of the /api/v1 review routes (recordArtifactReview) and of POST
// /api/v2/artifacts/{id}/reviews (createArtifactReviewV2), whose body names the version. It
// answers the review 201.
func (s *server) recordReview(w http.ResponseWriter, r *http.Request, actor model.Actor, input createArtifactReviewInput, readVersion *int) {
	state := strings.TrimSpace(input.State)
	if state != "approved" && state != "changes_requested" {
		writeError(w, r, apicode.InvalidReview, "state must be approved or changes_requested")
		return
	}
	var reason *string
	if input.Reason != nil && strings.TrimSpace(*input.Reason) != "" {
		trimmed := strings.TrimSpace(*input.Reason)
		reason = &trimmed
	}
	if state == "changes_requested" && reason == nil {
		writeError(w, r, apicode.ReasonRequired, "requesting changes requires a reason")
		return
	}
	// Before the open approval request is looked for: a reason answers that request, so it
	// rides the ask.answered event, and the review it writes carries it too.
	if reason != nil {
		if length := itemblocks.Units16(*reason); length > contracts.DispatchEventBodyMax {
			capExceeded(w, r, "reason", length, contracts.DispatchEventBodyMax)
			return
		}
	}
	tx, err := s.begin(r.Context())
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	defer tx.Rollback(r.Context())
	// The answer of the open approval request and the review are this route's writes, queued on
	// the ledger in the order it makes them and sent as one batch by Commit.
	documentCtx, ledger := s.deps.Docs.Join(r.Context(), tx)
	defer ledger.Discard()
	artifact, err := s.loadArtifact(r.Context(), tx, r.PathValue("id"))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if artifact.Kind != "doc" {
		writeError(w, r, apicode.NotDocument, "only documents are reviewed")
		return
	}
	if err := s.requireOpenOwner(r.Context(), tx, ownerForArtifact(artifact)); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	version, err := settledVersionNumber(r.Context(), tx, artifact.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if version == 0 {
		writeError(w, r, apicode.NoVersion, "the document has no settled version to review yet")
		return
	}
	// A moved approval ask names this latest version and is answered by this review, keeping its
	// thread as the review's provenance.
	open, err := docs.OpenApprovalAsk(r.Context(), tx, artifact.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// Without a request open, this reviews the document at its latest settled version; with one,
	// it answers that request, so it reviews every document the request named, each at the
	// version the request named, and the request is answered once for both (approvalDocuments).
	// The version this review records for the document is the one the open request names for it
	// (OpenApprovalAsk finds only a request that names it, so a request with no entry for it is a
	// fault of this server's, answered 500 before anything is written), else the latest settled
	// version. A caller that names the version it read (readVersion) is refused here when that is
	// not it, before the request is answered or anything is written, so no review records in a
	// person's name a version of this document that person did not name. With a request open,
	// every other document the request names is reviewed at the version the request names for it,
	// which the caller does not name and this check does not compare.
	reviewed := model.AskApprovalDocument{ArtifactID: artifact.ID, Name: artifact.Name, Version: version}
	var request *model.AskApproval
	if open != nil {
		request = open.Approval
		entry := request.Document(artifact.ID)
		if entry == nil {
			s.writeHandlerError(w, r, fmt.Errorf("the open approval request %s names no entry for the document %s it was found by", open.ID, artifact.ID))
			return
		}
		reviewed = *entry
	}
	recorded := reviewed.Version
	if readVersion != nil && *readVersion != recorded {
		writeError(w, r, apicode.ReviewVersionMoved, fmt.Sprintf(
			"the review would record version %d of %s, not version %d: read version %d and review it",
			recorded, artifact.Name, *readVersion, recorded))
		return
	}
	appended := []*model.Event{}
	var askID *string
	if open != nil {
		selected := docs.ApprovalOptionApprove
		if state == "changes_requested" {
			selected = docs.ApprovalOptionRequestChanges
		}
		answered, answeredEvents, err := s.closeAskTx(documentCtx, tx, ledger, open.ID, actor, answerTransition(actor, []string{selected}, reason, answerOptions{}))
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		appended = append(appended, answeredEvents...)
		askID = &answered.ID
	}
	review, reviewEvents, err := s.queueApprovalReviews(documentCtx, tx, ledger, artifact, request, reviewed, state, actor, reason, askID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	appended = append(appended, reviewEvents...)
	if err := ledger.Commit(r.Context()); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.publish(r.Context(), appendedEvents(appended...)...)
	// The reason the review gave, which every read of the document's reviews is shown
	// (artifactReviewReads). A review that gave none - an approval with nothing written beside
	// it - stores nothing, as an empty text has no tree.
	if reason != nil {
		s.storeDisplayTrees(r.Context(), artifact.ID, *reason)
	}
	WriteJSON(w, http.StatusCreated, *review)
}

// queueApprovalReviews queues state on every document a review of document covers
// (approvalDocuments): document alone, or every document of request, the approval request the
// review answers, each at the version named for it. An approval is judged for the form first,
// each of those documents, as the carry of an approval judges them (spec_form.go). It returns the
// named document's review with one event per document, all filled in once Commit has run the
// write phase (docs.QueueReview). Each is a person's review (docs.ReviewKindPerson): a plan review
// writes its own, on one document.
//
// A second document's row is read here, in the read phase. This transaction does write artifacts:
// an event on a document no issue holds is owned by that document (docs.documentAskEvent), and the
// append moves the row's last_seq (events/broker.go). What makes the read safe is that no write
// this transaction queues changes a column artifactMetadata returns - docs.ArtifactColumns, the
// row's id, issue_key, project_key, session_id, ref_key, slug, name, kind, is_primary, role,
// created_by and created_at - so the stored row is the one a read after the write phase would
// return.
func (s *server) queueApprovalReviews(
	ctx context.Context,
	tx pgx.Tx,
	ledger *docs.Ledger,
	artifact model.Artifact,
	request *model.AskApproval,
	document model.AskApprovalDocument,
	state string,
	actor model.Actor,
	reason *string,
	askID *string,
) (*model.ArtifactReview, []*model.Event, error) {
	documents, err := s.deps.SpecForm.approvalDocuments(ctx, tx, request, document, state)
	if err != nil {
		return nil, nil, err
	}
	named := new(model.ArtifactReview)
	appended := make([]*model.Event, 0, len(documents))
	for _, document := range documents {
		reviewed, review := artifact, named
		if document.ArtifactID != artifact.ID {
			var err error
			if reviewed, err = artifactMetadata(ctx, tx, document.ArtifactID); err != nil {
				return nil, nil, err
			}
			// Only the named document's review is answered with; another document's is written
			// and left.
			review = new(model.ArtifactReview)
		}
		reviewEvent := new(model.Event)
		if err := ledger.Queue(func(b *store.WriteBatch) error {
			return ledger.QueueReview(b, s.deps.Events, reviewed, document.Version, state, docs.ReviewKindPerson,
				actor, reason, askID, func(written model.ArtifactReview, event model.Event) {
					*review, *reviewEvent = written, event
				})
		}); err != nil {
			return nil, nil, err
		}
		appended = append(appended, reviewEvent)
	}
	return named, appended, nil
}

// approvalRequestInput is the body of POST /api/v1/artifacts/{id}/approval-requests and of POST
// /api/v2/artifacts/{id}/approval-requests.
type approvalRequestInput struct {
	Actor   *model.Actor `json:"actor"`
	Summary *string      `json:"summary"`
	// IncludeVerification asks the human to approve the issue's Verification document in the
	// same request, each document at its own current settled version.
	IncludeVerification bool `json:"include_verification"`
}

// approvalRequestResponse is the body POST /api/v1/artifacts/{id}/approval-requests answers, and
// what requestApproval hands POST /api/v2/artifacts/{id}/approval-requests to copy into its own
// shape (approvalRequestV2), all but the ask, which that route answers as an /api/v2 ask read on
// the write's transaction (writtenAskV2).
type approvalRequestResponse struct {
	Ask        *shapedAsk           `json:"ask"`
	ArtifactID string               `json:"artifact_id"`
	Version    int                  `json:"version"`
	Approval   artifactApprovalRead `json:"approval"`
	// Coverage is one line per requirement of the spec with no check, as the approver reads
	// them (coverage.go); never a missing plan task, even where the issue already has a plan,
	// and empty for any document that is not an issue's spec. A gap refuses nothing: the
	// request is recorded as it always was.
	Coverage []string `json:"coverage"`
	// CoverageUnread says the spec's coverage could not be read, so the empty Coverage is
	// no answer about it. The request is recorded either way.
	CoverageUnread bool `json:"coverage_unread,omitempty"`
	// SpecForm is what Dispatch read of the form of The Spec in the documents this request hands
	// the person, when the document it names is in scope (spec_form.go); absent otherwise.
	SpecForm *specFormSummary `json:"spec_form,omitempty"`
}

// POST /api/v1/artifacts/{id}/approval-requests  {summary?, include_verification?}  (any
// authenticated actor)
func (s *server) requestArtifactApproval(w http.ResponseWriter, r *http.Request) {
	var input approvalRequestInput
	if !s.decodeOptionalJSON(w, r, &input) {
		return
	}
	if status, answer, ok := s.requestApproval(w, r, input, nil); ok {
		WriteJSON(w, status, answer)
	}
}

// requestApproval opens, renews or hands back the approval request of the document {id} names,
// as input asks, once the route has read its body: the work of POST
// /api/v1/artifacts/{id}/approval-requests (requestArtifactApproval) and of its /api/v2 route
// (requestArtifactApprovalV2). It answers the status to answer, 201 for a request it wrote and 200
// for one that stood, and the answer as /api/v1 writes it, for the route to write in the shape of
// its version; readBack reads on the write's transaction, before it commits, what the /api/v2 route
// answers of the request's ask. A request it refuses it answers itself, and reports answered
// false.
func (s *server) requestApproval(w http.ResponseWriter, r *http.Request, input approvalRequestInput, readBack askReadBack) (
	status int, answer approvalRequestResponse, answered bool,
) {
	// A summary is trimmed and must hold text, so "" below means the request named none.
	var summary string
	if input.Summary != nil {
		summary = strings.TrimSpace(*input.Summary)
		if summary == "" {
			writeError(w, r, apicode.SummaryInput, "summary is blank; say what the human is approving, or omit it")
			return
		}
	}
	actor, ok := s.requireActor(w, r, input.Actor)
	if !ok {
		return
	}
	pool, err := s.readyPool()
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The coverage is read before the transaction opens, and a read that fails leaves the
	// request recorded all the same (approvalCoverage).
	coverage, coverageUnread, err := s.approvalCoverage(r.Context(), pool, actor, r.PathValue("id"))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}

	tx, err := s.begin(r.Context())
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	defer tx.Rollback(r.Context())
	// The row this request opens or hands back, the references its question cites and its events
	// are this route's writes, queued on the ledger in the order it makes them and sent as one
	// batch by Commit. Everything the request is decided on - the document, its settled version,
	// the open request and the turn it waits on - is read before the first of them.
	documentCtx, ledger := s.deps.Docs.Join(r.Context(), tx)
	defer ledger.Discard()
	artifact, err := s.loadArtifact(r.Context(), tx, r.PathValue("id"))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if artifact.Kind != "doc" {
		writeError(w, r, apicode.NotDocument, "only documents can be approved")
		return
	}
	// A closed owner takes no approval of any kind, a plan review included (createArtifactPlanReview),
	// so it is refused before the refusals that name another route: the answer names the real
	// blocker rather than a command that would be refused too.
	owner := ownerForArtifact(artifact)
	if err := s.requireOpenOwner(r.Context(), tx, owner); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if documentPlays(artifact, model.ArtifactRolePlan) {
		writeError(w, r, apicode.PlanApprovedByReview, fmt.Sprintf(
			"a plan is approved by its plan review, not by a person: record it with dispatch plan-approve (POST %s/artifacts/{id}/plan-reviews)",
			versionPrefix(requestAPIVersion(r))))
		return
	}
	// include_verification asks the human to approve the issue's spec and its Verification
	// document in one card, so it is refused on any other document: on the Verification
	// document itself it would name that document twice, and the one answer would write two
	// reviews and two artifact.approved events on it.
	if input.IncludeVerification && !isSpecDocument(artifact) {
		writeError(w, r, apicode.NotSpecDocument,
			"include_verification asks for the issue's spec and its Verification document together, and this document is not the issue's spec: request approval of it alone")
		return
	}
	version, err := settledVersionNumber(r.Context(), tx, artifact.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if version == 0 {
		writeError(w, r, apicode.NoVersion, "the document has no settled version to approve yet")
		return
	}
	documents := []model.AskApprovalDocument{
		{ArtifactID: artifact.ID, Name: artifact.Name, Version: version, RequestedVersion: version},
	}
	if input.IncludeVerification {
		verification, err := s.verificationDocumentFor(r.Context(), tx, *artifact.IssueKey)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		documents = append(documents, verification)
	}
	// A supplied summary is validated even when this request opens no row.
	question, err := approvalQuestion(documents, summary)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	trees := wantsDisplayTrees(r)
	// The approval before this request, and the transaction's now() beside it in the same batch:
	// a request that opens an approval ask dates its node and its row by that now(), the row's
	// created_at column default, which its insert writes explicitly (openApprovalAsk), and reading
	// it here costs that request no round trip of its own. A request that renews the open one
	// dates its requester's follow by it (renewApprovalAsk), and one that does neither reads it
	// for nothing. The spec of the document's issue is read in the same statement: an approval
	// request names no document of its own beside its owner, so an issue's request is in that
	// spec (refs.AskScopeOf), the question map its events name (approvalScope).
	var now time.Time
	var issueSpec *string
	batch := &pgx.Batch{}
	applyApproval := queueApprovals(r.Context(), batch, []*model.Artifact{&artifact})
	batch.Queue(`select now(), `+refs.IssueSpec(`$1::text`), owner.IssueKey).QueryRow(func(row pgx.Row) error { return row.Scan(&now, &issueSpec) })
	if err := tx.SendBatch(r.Context(), batch).Close(); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	applyApproval()
	// An approval of every document this request names, each at its current version, needs no
	// request: return the named document's as it stands.
	settled, err := docs.NamedDocumentsApproved(r.Context(), tx, documents, artifact.ID,
		artifact.Approval != nil && artifact.Approval.State == "approved")
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if settled {
		// The approval's reason is read where it stands: this answer carries what the request
		// has just written, and the write beside it stored the tree.
		return http.StatusOK, approvalRequestResponse{Ask: nil, ArtifactID: artifact.ID, Version: version,
			Approval:       newArtifactApprovalRead(*artifact.Approval, trees),
			Coverage:       coverage,
			CoverageUnread: coverageUnread}, true
	}
	// The open request is found by any document this one names, not by the named document
	// alone: a request already open over the issue's Verification document is renewed to cover
	// the spec too, rather than a second request being opened on a document the first one is
	// still asking about, which would strand one of the two in the human's Inbox.
	named := make([]string, 0, len(documents))
	for _, document := range documents {
		named = append(named, document.ArtifactID)
	}
	open, err := docs.OpenApprovalAskForDocuments(r.Context(), tx, named)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The form of The Spec, call site 1 (spec_form.go), judged at the versions this request
	// hands the person: the documents it names, or, with a request open, every document the open
	// request names at the version the row records, which a hand-back hands back
	// (handBackApprovalAsk), and any document this request adds. It comes after the settled
	// branch above, which opens nothing.
	judged := documents
	if open != nil {
		judged = renewedApprovalDocuments(open.Approval.Documents, documents)
	}
	form, err := s.deps.SpecForm.refuseSpecForm(r.Context(), tx, judged, specform.ActRequest)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The person this request reaches, named on the answer as the /api/v1 question create names
	// it (openAsk in api/asks.go): read here in the read phase, under the owner's lock, through
	// the rule every read of that person shares, before the insert or the hand-back below is
	// queued. Neither moves the person: a new request is handed to nobody, and a hand-back
	// leaves the open request's asked_of, issue and document as they stand. The settled branch
	// returned above answers no ask at all and so names nobody; every branch here has an open
	// request, the one a hand-back puts back in front of the human.
	reached, askedOf := owner, (*string)(nil)
	if open != nil {
		reached, askedOf = ownerOf(open.IssueKey, open.ArtifactID), open.AskedOf
	}
	waitingOnPerson, err := askWaitingOnPerson(r.Context(), tx, reached, askedOf)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	ask := open
	var appended []*model.Event
	var opened *model.Event
	// The question map document of the request's events: an approval request is on no block and
	// has no anchor (openApprovalAsk), so it is the project document that owns it, else its issue's
	// spec, read above; the open request this one renews is of the same owner, the one its
	// documents are found under.
	approvalScope := refs.AskScopeOf(model.Ask{IssueKey: owner.IssueKey, ArtifactID: owner.ArtifactID}, deref(issueSpec))
	if open != nil {
		if appended, err = s.renewApprovalAsk(documentCtx, tx, ledger, open, actor, documents, summary, now, approvalScope); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
	} else {
		if ask, opened, err = s.openApprovalAsk(documentCtx, tx, ledger, owner, artifact, actor, documents, question, now, approvalScope); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		appended = []*model.Event{opened}
	}
	// Set once the payloads above are built, since no `ask.*` event payload may carry it.
	ask.WaitingOnPerson = waitingOnPerson
	// The approval as this request leaves it: awaiting, waiting on whom the request now waits on.
	approval := approvalAfterRequest(*artifact.Approval, *ask)
	// A /api/v2 route reads its answer between the write phase, which writes the request it
	// reads, and the commit (askReadBack).
	if err := readBack.commit(r.Context(), ledger, ask.ID); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if opened != nil {
		// The id of the event that opened the request is known once the write phase has run.
		ask.OpenedEventID = &opened.ID
	}
	s.publish(r.Context(), appendedEvents(appended...)...)
	// The question this request wrote: the one it opened the approval ask with, or the rewording
	// a renewal left on the open ask (renewApprovalAsk).
	if ask != nil {
		s.storeDisplayTrees(r.Context(), ask.ID, ask.Question)
	}
	// 201 says this request opened the request, reworded it or handed it to the human; 200 says the
	// open request already stood as asked, whether or not it made its requester a follower
	// (ask.follower_added, renewApprovalAsk). A rewording is never this route's only write: the
	// hand-back that follows it appends an event of its own, which is published here, while the
	// rewording's goes to the ledger and is published by Commit.
	status = http.StatusOK
	for _, event := range appended {
		if event.Type != "ask.follower_added" {
			status = http.StatusCreated
			break
		}
	}
	var askAnswer *shapedAsk
	if ask != nil {
		read := newShapedAsk(*ask, trees)
		askAnswer = &read
	}
	// The reason, like the question above, is read where it stands: the write beside it stored
	// its tree. The approval is the one this request's queued writes leave
	// (approvalAfterRequest), which no read of this transaction could answer from the rows.
	return status, approvalRequestResponse{Ask: askAnswer, ArtifactID: artifact.ID, Version: version,
		Approval:       newArtifactApprovalRead(approval, trees),
		Coverage:       coverage,
		CoverageUnread: coverageUnread,
		SpecForm:       form.summary(artifact.ID)}, true
}

// approvalAfterRequest is the document's approval as this request's writes leave it: the approval
// read before them (attachApprovals) with the request this route opened or handed back written
// over it. Those writes are queued, so the rows hold none of it until Commit and no read of this
// transaction can answer from them; the overlay applies the rule such a read would
// (waitingOnExpression, approvalMoved). A request waits on its agent while a version it has not
// handed back has moved any document it names past the version named for that document, and on
// the human otherwise: a request this route opened or handed back names every document's settled
// version, and the reply its hand-back recorded is the thread's newest one, which the owner lock
// this transaction holds keeps newest until it commits.
func approvalAfterRequest(approval model.ArtifactApproval, ask model.Ask) model.ArtifactApproval {
	requester := ask.Author
	id := ask.ID
	approval.State = "awaiting"
	approval.RequestedBy = &requester
	approval.AskID = &id
	approval.WaitingOn = "human"
	for _, document := range ask.Approval.Documents {
		if document.RequestedVersion < document.Version {
			approval.WaitingOn = "agent"
			break
		}
	}
	return approval
}

// openApprovalAsk queues the insert of the approval request naming documents, asking question,
// the index of its parts and the append of its ask.opened event; the requester follows it. A
// document a human approved before carries that approval's version, time and approver on the
// request (approval.approved), so the human reads what the re-approval follows; a first request
// carries none. The approval named is the first document's, the one the request was opened on.
// createdAt is the transaction's now(), which the caller read with the approval before the write,
// and scope the request's question map document, read beside it (approvalScope).
// The event is filled in once Commit has run the write phase (queueLoggedEvent), and so is the
// ask's OpenedEventID, which its caller takes from the event then.
func (s *server) openApprovalAsk(
	ctx context.Context,
	tx pgx.Tx,
	ledger *docs.Ledger,
	owner owner,
	artifact model.Artifact,
	actor model.Actor,
	documents []model.AskApprovalDocument,
	question string,
	createdAt time.Time,
	scope string,
) (*model.Ask, *model.Event, error) {
	// The request's id, drawn here as createAskBlock draws an ask block's, because the node goes
	// in before the row; the node, its relations and the row are dated by createdAt, the
	// transaction's now(), which the insert writes explicitly as the row's created_at, so they
	// are dated as the row is, by the database's clock, and the request this route answers with
	// carries the time the row will hold. Neither costs a round trip.
	rowID := uuid.NewString()
	approval := &model.AskApproval{Documents: documents}
	approved, err := docs.LatestApprovedReview(ctx, tx, artifact.ID)
	if err != nil {
		return nil, nil, err
	}
	if approved != nil {
		approval.Approved = &model.AskApprovalApproved{Version: approved.Version, At: timestampValue(approved.CreatedAt), By: approved.Actor}
	}
	ask := model.Ask{
		ID:         rowID,
		IssueKey:   owner.IssueKey,
		ArtifactID: owner.ArtifactID,
		Author:     actor,
		Kind:       "approval",
		Question:   question,
		Options:    approvalAskOptions,
		Multiple:   false,
		Urgency:    "high",
		Anchor:     nil,
		State:      "open",
		CreatedAt:  createdAt,
		Approval:   approval,
	}
	options, err := encodeJSON(ask.Options)
	if err != nil {
		return nil, nil, err
	}
	author, err := encodeJSON(actor)
	if err != nil {
		return nil, nil, err
	}
	encodedApproval, err := docs.EncodeApproval(ask.Approval)
	if err != nil {
		return nil, nil, err
	}
	// The request's node goes in before its row, in the project of the document it is asked on,
	// which the issue that owns the request is in too (an issue's document carries its issue's
	// project), with the document a request on no issue belongs to and who requested it
	// (graphstore.AskFacts); its write is queued before the row's insert, which names the node,
	// and what it states waits for the ask.opened event below. The document is read already, so
	// its project costs no round trip of its own.
	project, parties := graphstore.SessionScope(artifact.Project, deref(artifact.SessionID))
	places, err := graphstore.ReadAskPlaces(ctx, tx, nil, owner.ArtifactID, nil)
	if err != nil {
		return nil, nil, err
	}
	nodes, facts, marked := graphstore.AskFacts(ask.ID, project, parties, actor, ask.CreatedAt, graphstore.NoEvent, places)
	// The approval request's ask is the node this write makes, first of the nodes AskFacts
	// answers (graphstore.Created).
	nodes[0] = graphstore.Created(nodes[0])
	askNode := graphstore.PlanUncaused(nodes, facts)
	if err := ledger.Queue(func(b *store.WriteBatch) error {
		graphstore.QueueNodes(b, askNode)
		return nil
	}); err != nil {
		return nil, nil, err
	}
	nodeKind, nodeAddress := graphstore.AskRowNode(ask.ID, marked)
	if err := queueExec(ledger, `
		insert into asks (id, issue_key, artifact_id, author, question, options, multiple, urgency, anchor, kind, approval, created_at, node_kind, node_address)
		values ($1, $2, $3, $4, $5, $6, false, 'high', null, 'approval', $7, $8, $9, $10)
	`, ask.ID, owner.IssueKey, owner.ArtifactID, author, ask.Question, options, encodedApproval, ask.CreatedAt, nodeKind, nodeAddress); err != nil {
		return nil, nil, err
	}
	// The request's own references and its parts - its question and its two review options -
	// both named by the ask.opened below. They are planned against the ask this route writes,
	// since the row holding it is queued above, and their statements are queued after that
	// insert, which the rows of a part reference.
	askChanges, err := s.queueNewAskReferences(ctx, tx, ledger, ask)
	if err != nil {
		return nil, nil, err
	}
	// The request's thread_logins are read by its event's insert, after the row's own insert and
	// the user_threads trigger it fires.
	event, err := s.queueLoggedEvent(ledger, owner.event(
		"ask.opened", actor, model.NewAskEventPayload(ask, askChanges, scope),
	), events.ThreadLoginsOf(ask.ID), "ask", ask.ID)
	if err != nil {
		return nil, nil, err
	}
	// The request's node learns the ask.opened that records it, and the requester follows the
	// request it opened, both right after that event. The session's node is the request's
	// author's, which the node write above wrote (graphstore.AuthorFacts), so the follow makes
	// none and states its followed_by under that event in the statement after its own. Nothing
	// before the event reads the follower row: its payload's logins are the thread's
	// (events.ThreadLogins), and the outbox reads the followers after the commit. The request is
	// new, so its follower row is too, and the follow is planned with no read
	// (asks.PlanFollowNewAsk), dated by the request's created_at.
	follow := asks.PlanFollowNewAsk(ask.ID, actor, ask.CreatedAt)
	if err := ledger.Queue(func(b *store.WriteBatch) error {
		graphstore.QueueCaused(b, askNode, graphstore.LatestEvent)
		_, err := follow.Queue(b, graphstore.LatestEvent)
		return err
	}); err != nil {
		return nil, nil, err
	}
	return &ask, event, nil
}

// renewApprovalAsk answers a request on a document whose approval request is already open, and
// returns the events it queued for this route to publish after Commit. summary is the request's,
// "" when it named none, which keeps the open request's own; documents are the documents this
// request names, which are added to the open request's, each at its current version. A request
// that names fewer documents than the open one takes nothing away: the open request's documents
// stand until it is answered. now is the transaction's now(), which the route read beside the
// approval, and scope the request's question map document, which its hand-back and follow events
// name (approvalScope).
//
// The turn decides, read once before anything is written. A request waiting on its agent - moved
// to a later version, or answered in its thread - goes back to the human: a new summary, or a
// document the open request did not name, first rewords it (docs.RewriteApprovalAsk, ask.edited,
// whose event goes to the ledger, which publishes it), then handBackApprovalAsk hands it back. A
// request already waiting on the human is left as it stands. The same summary over the same
// documents, or none, is a retry: it changes the request in nothing, and records only that a
// session that did not follow the request follows it now (ask.follower_added). Anything else is
// refused, since an approval request carries nothing new: rewording it would rewrite the card the
// human is reading, with no turn of theirs, and refuse an answer they had started (ASK_EDITED).
func (s *server) renewApprovalAsk(
	ctx context.Context,
	tx pgx.Tx,
	ledger *docs.Ledger,
	open *model.Ask,
	actor model.Actor,
	documents []model.AskApprovalDocument,
	summary string,
	now time.Time,
	scope string,
) ([]*model.Event, error) {
	openSummary, err := docs.ApprovalAskSummary(*open)
	if err != nil {
		return nil, err
	}
	if summary == "" {
		summary = openSummary
	}
	renewed := renewedApprovalDocuments(open.Approval.Documents, documents)
	changed := summary != openSummary || len(renewed) != len(open.Approval.Documents)
	// Every version write moves the open request to its version (docs.MoveApprovalAsk) under the
	// owner lock this request holds, so the turn read here is the one every read reports.
	waitingOn, err := askWaitingOn(ctx, tx, open.ID)
	if err != nil {
		return nil, err
	}
	var appended []*model.Event
	switch {
	case waitingOn == "human" && changed:
		return nil, errorf(apicode.ApprovalWaitsOnHuman,
			"the approval request already waits on the human, asking %q, and a different summary or another document would rewrite the card they are reading, so nothing was changed; raise what changed with the human first, in the request's thread or as an ask block in the document, and once they have agreed to every point in it and a reply or a new version leaves the request waiting on you, hand it back with the new summary",
			open.Question)
	case waitingOn == "agent":
		if changed {
			if err := docs.RewriteApprovalAsk(ctx, tx, s.deps.Events, open, actor, renewed, summary, s.deps.Origins); err != nil {
				return nil, err
			}
		}
		handedBack, err := s.handBackApprovalAsk(ledger, open, actor, scope)
		if err != nil {
			return nil, err
		}
		appended = append(appended, handedBack)
	}
	// The requester follows the request again. The follow is planned here, in the read phase,
	// under the owner lock this request holds (asks.PlanFollowAuthor), whose read of the
	// requester's follower row also says whether the follow is new (PlannedFollow.Added), so no
	// second read asks it. A renewal that appended no event above - an unchanged request that
	// already waits on the human - and adds the requester as a follower records that as
	// ask.follower_added, in this transaction, as the follower route does: a follower is a
	// destination of the issue's later ask events, and an earlier event of the issue that now
	// reaches it must hold a later comment's mention to it until the outbox has read the change,
	// which a new event of the issue does (model.MentionCopyHolderSQL). The follower route takes
	// the owner lock this route holds, so no other follow of this ask commits between the plan's
	// read and this transaction's commit. The plan needs nothing of that event but its time, which
	// is now: the events are dated by the transaction's now(), their column's default.
	//
	// A renewal that appended events queues the follow right after them, so a session
	// requester's node is caused by the last of them. One that appends ask.follower_added queues
	// the follow before it, given no cause, and appends what the follow holds under it once it is
	// appended, as the follower route does; a retry that appends neither, the requester following
	// already, leaves the node it makes, if the store holds none yet, at the sentinel. A follow
	// given no cause states no base attribute of its own and holds the node's two for the step
	// after it, which appends them at the cause it is handed, the sentinel included
	// (asks.Followed).
	follow, err := asks.PlanFollowAuthor(ctx, tx, open.ID, actor, now)
	if err != nil {
		return nil, err
	}
	followCause := graphstore.NoEvent
	if len(appended) > 0 {
		followCause = graphstore.LatestEvent
	}
	var held graphstore.Uncaused
	if err := ledger.Queue(func(b *store.WriteBatch) error {
		var err error
		held, err = follow.Queue(b, followCause)
		return err
	}); err != nil {
		return nil, err
	}
	heldCause := followCause
	if len(appended) == 0 && follow.Added {
		followed, err := s.queueEvent(ledger, ownerOf(open.IssueKey, open.ArtifactID).event(
			"ask.follower_added", actor, model.AskFollowerEventPayload{AskID: open.ID, SessionID: actor.ID, By: actor, ScopeArtifactID: scope},
		))
		if err != nil {
			return nil, err
		}
		appended = append(appended, followed)
		heldCause = graphstore.LatestEvent
	}
	if err := ledger.Queue(func(b *store.WriteBatch) error {
		graphstore.QueueCaused(b, held, heldCause)
		return nil
	}); err != nil {
		return nil, err
	}
	if err := s.attachOpenedEventIDs(ctx, tx, []*model.Ask{open}); err != nil {
		return nil, err
	}
	return appended, nil
}

// renewedApprovalDocuments is the open request's documents, each keeping the requested_version
// the row records, plus any document this request names that the row does not: a request that
// adds the issue's Verification document to one already open grows it, and one that names fewer
// documents leaves it as it stands. The open row already carries each document's current version
// (docs.MoveApprovalAsk moves it on every version write), so nothing re-reads them here.
func renewedApprovalDocuments(open, requested []model.AskApprovalDocument) []model.AskApprovalDocument {
	renewed := slices.Clone(open)
	for _, document := range requested {
		if !slices.ContainsFunc(renewed, func(named model.AskApprovalDocument) bool {
			return named.ArtifactID == document.ArtifactID
		}) {
			renewed = append(renewed, document)
		}
	}
	return renewed
}

// handBackApprovalAsk queues the return of the open approval request to the human at every
// document's current version and the append of its ask.handed_back event, which is filled in once
// Commit has run the write phase (queueEvent). It records those versions as the ones handed back
// and the thread's newest reply as the one this hand-back answered (waitingOnExpression), which
// its own statement reads in that phase. The caller holds the owner lock every reply takes before
// it inserts, so no reply commits between the turn it read and this transaction's commit, and a
// reply that inserts after it gets a later created_at (the insert time, migration 0065), sorts
// after the one recorded and decides the turn, however early its own transaction began. The
// question is left as it stands: a request that changes it rewords first through
// docs.RewriteApprovalAsk, which ask.edited records.
func (s *server) handBackApprovalAsk(ledger *docs.Ledger, ask *model.Ask, actor model.Actor, scope string) (*model.Event, error) {
	for index := range ask.Approval.Documents {
		ask.Approval.Documents[index].RequestedVersion = ask.Approval.Documents[index].Version
	}
	approval, err := docs.EncodeApproval(ask.Approval)
	if err != nil {
		return nil, err
	}
	if err := queueExec(ledger, `
		update asks a
		set approval = $2, handed_back_reply_id = (select lr.id from (`+newestReply+`) lr)
		where a.id = $1
	`, ask.ID, approval); err != nil {
		return nil, err
	}
	return s.queueEvent(ledger, ownerOf(ask.IssueKey, ask.ArtifactID).event(
		"ask.handed_back", actor, model.NewAskEventPayload(*ask, model.ReferenceChanges{}, scope),
	))
}

// maxApprovalVersion is the largest version an approval ask can name: asks_approval_kind_check
// (migration 0064) admits a version of at most ten digits.
const maxApprovalVersion = 9_999_999_999

// approvalQuestion is an approval ask's question: every document and version it names, then the
// requester's summary of what the human is approving, when one was given. A summary that would
// take the ask past the bound its wording shares is refused naming the characters left for it.
func approvalQuestion(documents []model.AskApprovalDocument, summary string) (string, error) {
	question := docs.ApprovalQuestion(documents, summary)
	if summary == "" {
		return question, nil
	}
	// The room left is the ask bound less everything the ask carries besides the summary: the
	// longest question the request can reach, since a version move rebuilds the question at the
	// documents' new versions without asking again (docs.MoveApprovalAsk); the one space the
	// summary follows that question after; and the fixed options, which validateAskWording
	// counts beside the question. So no summary accepted here can make that ask fail the bound,
	// through a move or otherwise.
	longest := slices.Clone(documents)
	for index := range longest {
		longest[index].Version = maxApprovalVersion
	}
	fixed := docs.AskWordingUnits(docs.ApprovalQuestion(longest, ""), approvalAskOptions)
	left := max(0, contracts.DispatchEventBodyMax-fixed-1)
	if length := itemblocks.Units16(summary); length > left {
		return "", capExceededError("summary", length, left)
	}
	return question, nil
}

// artifactMetadata reads one document's row as QueueReview takes it, without its versions or its
// derived approval: the reader of a second document an approval request names.
func artifactMetadata(ctx context.Context, q queryer, id string) (model.Artifact, error) {
	artifact, err := docs.ScanArtifact(q.QueryRow(ctx, `select `+docs.ArtifactColumns+` from artifacts where id = $1`, id))
	if err != nil {
		return model.Artifact{}, fmt.Errorf("read the document an approval request names: %w", err)
	}
	return artifact, nil
}

// verificationDocumentFor is the Verification document of the issue issueKey names, at its
// current settled version, for a request that asks a human to approve it and the issue's spec at
// once. An issue with no Verification document, and one whose Verification document has no
// settled version, each refuse the request, since there is nothing to name beside the spec. The
// one caller is behind the NOT_SPEC_DOCUMENT guard, which already refuses a document that is no
// issue's spec (isSpecDocument), so a document with no issue never reaches here.
func (s *server) verificationDocumentFor(ctx context.Context, q queryer, issueKey string) (model.AskApprovalDocument, error) {
	const noVerification = "the issue has no Verification document to approve beside this one; write verification.md first, or request approval of this document alone"
	verification, held, err := s.verificationDocument(ctx, q, issueKey, "")
	if err != nil {
		return model.AskApprovalDocument{}, fmt.Errorf("read the issue's Verification document: %w", err)
	}
	if !held {
		return model.AskApprovalDocument{}, errorf(apicode.NoVerificationDocument, "%s", noVerification)
	}
	version, err := settledVersionNumber(ctx, q, verification.ID)
	if err != nil {
		return model.AskApprovalDocument{}, err
	}
	if version == 0 {
		return model.AskApprovalDocument{}, errorf(apicode.NoVersion,
			"%s has no settled version to approve yet", verification.Name)
	}
	return model.AskApprovalDocument{
		ArtifactID: verification.ID, Name: verification.Name, Version: version, RequestedVersion: version,
	}, nil
}

// createPlanReviewInput is the body of POST /api/v1/artifacts/{id}/plan-reviews and of POST
// /api/v2/artifacts/{id}/plan-reviews.
type createPlanReviewInput struct {
	Actor   *model.Actor `json:"actor"`
	Version int          `json:"version" required:"true"`
}

// POST /api/v1/artifacts/{id}/plan-reviews  {version}  (any authenticated actor)
//
// A plan is approved by the plan review an agent runs over it, never by a person: this records
// that approval of one plan version, as a person's answer records theirs, so every read of the
// document shows it approved and a later version makes it stale. It is refused on any document
// whose role is not plan, the issue's spec included, and on a plan stored as a file or an image.
func (s *server) createArtifactPlanReview(w http.ResponseWriter, r *http.Request) {
	var input createPlanReviewInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.recordPlanReview(w, r, input)
}

// recordPlanReview records the plan review input names of the plan {id} names, once the route has
// read its body: the work of POST /api/v1/artifacts/{id}/plan-reviews (createArtifactPlanReview)
// and of its /api/v2 route (createArtifactPlanReviewV2). It answers the review 201.
func (s *server) recordPlanReview(w http.ResponseWriter, r *http.Request, input createPlanReviewInput) {
	actor, ok := s.requireActor(w, r, input.Actor)
	if !ok {
		return
	}
	tx, err := s.begin(r.Context())
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	defer tx.Rollback(r.Context())
	// The review is this route's one write, queued on the ledger and sent by Commit; everything
	// it is decided on - the document, its owner and its settled versions - is read before it.
	_, ledger := s.deps.Docs.Join(r.Context(), tx)
	defer ledger.Discard()
	artifact, err := s.loadArtifact(r.Context(), tx, r.PathValue("id"))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if !documentPlays(artifact, model.ArtifactRolePlan) {
		writeError(w, r, apicode.NotPlanDocument,
			"only an issue's plan document (plan.md) is approved by a plan review")
		return
	}
	// A file or an image stored under the plan's slug reads as the plan to documentPlays, which
	// asks the slug of a row with no role, but it is no document: its versions hold no text a
	// plan review read, and the coverage read finds no plan task in it. A Markdown upload under
	// its name makes it the plan (storeArtifact).
	if artifact.Kind != "doc" {
		stored := "a file"
		if artifact.Kind == "image" {
			stored = "an image"
		}
		writeError(w, r, apicode.NotPlanDocument, fmt.Sprintf(
			"%s (%s) is %s, not a document: a plan review approves a version of a document; upload its Markdown under %s to make it one",
			artifact.Name, artifact.Slug, stored, artifact.Name))
		return
	}
	if err := s.requireOpenOwner(r.Context(), tx, ownerForArtifact(artifact)); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	latest, err := settledVersionNumber(r.Context(), tx, artifact.ID)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if latest == 0 {
		writeError(w, r, apicode.NoVersion, "the document has no settled version to review yet")
		return
	}
	if input.Version < 1 || input.Version > latest {
		writeError(w, r, apicode.InvalidReview,
			fmt.Sprintf("version must name a settled version of the plan, between 1 and %d", latest))
		return
	}
	var review model.ArtifactReview
	reviewEvent := new(model.Event)
	if err := ledger.Queue(func(b *store.WriteBatch) error {
		return ledger.QueueReview(b, s.deps.Events, artifact, input.Version, "approved", docs.ReviewKindPlanReview,
			actor, nil, nil, func(written model.ArtifactReview, event model.Event) {
				review, *reviewEvent = written, event
			})
	}); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if err := ledger.Commit(r.Context()); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.publish(r.Context(), *reviewEvent)
	WriteJSON(w, http.StatusCreated, review)
}

package docs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// Retirement is what RetireDocument did: the document.retired event it appended, which the
// caller publishes once its transaction commits, and the approval the retirement superseded, nil
// where the document held none standing.
type Retirement struct {
	Event              model.Event
	SupersededApproval *model.SupersededApproval
}

// documentRetirement is the record the decisions pass restores if it leaves work.
type documentRetirement struct {
	first, latest                   time.Time
	updatesThrough, versionsThrough int64
}

// ErrDocumentRetired refuses another retirement, a live write, a version or a rebuild while the
// retirement row stands. The write reads that row under the document owner's lock
// (retiredWriteRefusal).
var ErrDocumentRetired = errors.New("docs: the document is retired already")

// RetiredDocumentError is a write refused because its document is retired: a live write
// (joinLiveWrite), a version (NamedVersion, SnapshotVersion) or a rebuild (RebuildDocument), each
// refused by retiredWriteRefusal. It holds the document's id, name and slug, and the issue it
// belongs to (nil for a project document), read off the owner the write locked, and the number of
// its latest saved version (savedVersionNumber). api answers it as it answers a write it refuses
// itself: 409 DOCUMENT_RETIRED naming the document and the address of that version, or 409
// DECISIONS_ARE_NODES for an issue's decisions document (retiredDocumentRefusal). It is
// ErrDocumentRetired.
type RetiredDocumentError struct {
	ID, Name, Slug string
	IssueKey       *string
	LatestVersion  int
}

func (e *RetiredDocumentError) Error() string {
	return fmt.Sprintf("docs: document %s (%s) is retired and takes no new text", e.ID, e.Slug)
}

func (e *RetiredDocumentError) Unwrap() error { return ErrDocumentRetired }

// retiredWriteRefusal refuses a write into artifactID, whose owner lockArtifactOwner read in tx,
// the write's transaction: a RetiredDocumentError, logged at Info naming the document, where the
// read found it retired (artifactOwner.Retired), and nil where it stands. The refusal is an input a
// route answers with a documented 409 in ordinary use - an agent that still holds a retired
// decisions document's address writes to it - and no fault, so it logs no warning. The retirement
// takes the same lock, so it committed before that read or waits for the write's transaction.
func retiredWriteRefusal(ctx context.Context, tx pgx.Tx, artifactID string, owner artifactOwner) error {
	if !owner.Retired {
		return nil
	}
	latest, err := savedVersionNumber(ctx, tx, artifactID)
	if err != nil {
		return err
	}
	slog.Info("dispatch: refuse a write into a retired document", "document", artifactID)
	return &RetiredDocumentError{ID: artifactID, Name: owner.Name, Slug: owner.Slug, IssueKey: owner.IssueKey, LatestVersion: latest}
}

// errRetirementReason refuses a retirement that says not why: the reason is the event's record of
// it, and the only one.
var errRetirementReason = errors.New("docs: a retirement needs a reason")

// retirementEvents appends document.retired. Append fans out nothing (the stream is
// Publish's), so the one broker serves every retirement, and the caller publishes the event on
// its own broker after its commit.
var retirementEvents = events.NewBroker()

// RetireDocument retires the document artifactID, any document, inside tx: it inserts a row into
// artifact_retirements and clears the document's role, states the document's
// artifact node gone, appends one document.retired event naming the reason, and supersedes the
// approval the document holds, which it reports. The document keeps its row, its versions, its
// reviews, its comments, its block texts and its slug, so its versions stay readable and a
// citation of it stays valid: its address resolves to its issue from then on (refs'
// loadArtifactNodes), and every list of its issue's or its project's documents leaves it out.
// The decisions lookup (decisions_documents()) includes a retired decisions document only with
// a newer version or with stored changes past its update mark.
//
// It takes no new text after it: every process closes its room of the document once tx commits,
// through the announcement a removal sends (AnnounceDocumentRemoved), a socket that comes back is
// refused (ServeHTTP), api refuses an upload, a create and an edit of it 409 DOCUMENT_RETIRED, or
// DECISIONS_ARE_NODES for an issue's decisions document (api's retiredDocumentRefusal), and this
// package refuses a live write, a version and a rebuild of it (retiredWriteRefusal), a rebuild
// only where DOCUMENT_LIVE and DOCUMENT_LOADS do not refuse it first.
//
// No version is written, so the approval is not left behind a later version as a write leaves
// one: the approval read answers a retired document's approval stale (api's applyApprovals), and
// no review is written, since a review would record an act no person made and a request for
// changes would wake the document's agent. The approval superseded is the one that stands, the
// document's newest review where it approves the latest version; one a later version already left
// behind was superseded by that version, and an open request for changes holds no approval.
//
// Nobody runs a retired document's checks, so it retracts each prevented_by the store asserts at a
// block of the document, as actor at the retirement's own time (retiredPreventions), and the store
// refuses any later one (graphstore's pointerRules): a risk such a check covered reads prevented
// by nothing from then on, and the check reads preventing no risk
// (spec requirement r-constraint-risk; its race with a prevented_by write: api's
// lockReasoningOwners).
//
// It takes the document's owner lock (store.LockOwner, through lockArtifactOwner) first, then
// writes the store's lock order as a create writes it: the node, its projection row, the event,
// and the node's facts under that event, the retractions among them (graphstore.PlanUncaused and
// QueueNodes, then graphstore.Caused). A document already retired is refused with
// ErrDocumentRetired, and a reason that is blank with errRetirementReason.
func RetireDocument(ctx context.Context, tx pgx.Tx, artifactID string, actor model.Actor, reason string) (Retirement, error) {
	return retireDocument(ctx, tx, artifactID, actor, reason, nil)
}

// retireDocument keeps the first retirement time when the decisions pass cleared a prior row
// in this transaction. The latest retirement always takes this transaction's time.
func retireDocument(ctx context.Context, tx pgx.Tx, artifactID string, actor model.Actor, reason string, prior *documentRetirement) (Retirement, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return Retirement{}, errRetirementReason
	}
	owner, _, err := lockArtifactOwner(ctx, tx, artifactID)
	if err != nil {
		return Retirement{}, err
	}
	var refKey, role string
	var session *string
	var createdBy []byte
	var createdAt, at time.Time
	var retired bool
	if err := tx.QueryRow(ctx, `
		select a.ref_key, coalesce(a.role, ''), a.session_id, a.created_by, a.created_at,
		       exists (select 1 from artifact_retirements r where r.artifact_id = a.id), now()
		from artifacts a where a.id = $1
	`, artifactID).Scan(&refKey, &role, &session, &createdBy, &createdAt, &retired, &at); err != nil {
		return Retirement{}, fmt.Errorf("read the document to retire: %w", err)
	}
	if retired {
		return Retirement{}, ErrDocumentRetired
	}
	var creator model.Actor
	if err := json.Unmarshal(createdBy, &creator); err != nil {
		return Retirement{}, fmt.Errorf("decode the creator of %s: %w", refKey, err)
	}
	retractions, err := retiredPreventions(ctx, tx, artifactID, refKey, at.UTC(), actor)
	if err != nil {
		return Retirement{}, err
	}
	node, err := writeRetiredNode(ctx, tx, refKey, owner.Project, session, creator, createdAt, retractions)
	if err != nil {
		return Retirement{}, err
	}
	var first *time.Time
	if prior != nil {
		first = &prior.first
	}
	var versionsThrough int64
	if err := tx.QueryRow(ctx, insertArtifactRetirement, artifactID, first).Scan(&versionsThrough); err != nil {
		return Retirement{}, fmt.Errorf("retire the document: %w", err)
	}
	if _, err := tx.Exec(ctx, `update artifacts set role = null where id = $1`, artifactID); err != nil {
		return Retirement{}, fmt.Errorf("clear the retired document's role: %w", err)
	}
	superseded, err := standingApproval(ctx, tx, artifactID)
	if err != nil {
		return Retirement{}, err
	}
	event, err := retirementEvents.Append(ctx, tx, documentAskEvent(owner, artifactID, model.DocumentRetiredEventType, actor,
		model.DocumentRetiredEventPayload{
			ArtifactID: artifactID, RefKey: refKey, Name: owner.Name, Role: role, Reason: reason,
			SupersededApproval: superseded, VersionsThrough: versionsThrough,
		}))
	if err != nil {
		return Retirement{}, fmt.Errorf("append %s: %w", model.DocumentRetiredEventType, err)
	}
	if err := graphstore.Caused(ctx, tx, node, event.ID); err != nil {
		return Retirement{}, fmt.Errorf("state the retired document's node gone: %w", err)
	}
	if err := AnnounceDocumentRemoved(ctx, tx, artifactID); err != nil {
		return Retirement{}, err
	}
	return Retirement{Event: event, SupersededApproval: superseded}, nil
}

// retiredPreventions is the retraction of every prevented_by tuple the store asserts at a block of
// the document artifactID, stored at refKey (spec requirement r-constraint-risk): nobody runs a
// retired document's checks, so no risk stays prevented by one, as the index pass retracts each
// prevented_by at a block a version drops (refs' retractGonePointers), through the same read
// (refs.PreventionRetractions). The blocks are those the document's document_blocks rows name,
// which a retirement keeps; a block a version dropped took its pointers with it then. A
// constrained_by out of a requirement of the document stays: what the requirement was held to is
// the record of the document, which stays readable. Each retraction is dated at and signed by
// actor, the retirement's own time and writer, and rides with the facts the retirement states
// under its document.retired event (writeRetiredNode, graphstore.Caused), in the retirement's
// transaction.
//
// It logs how many it retracts, with the document's address, and answers the number to no reader:
// the risk a check covered may be one only its author may see, and a count served beside the
// document would tell another reader it is there.
func retiredPreventions(ctx context.Context, tx pgx.Tx, artifactID, refKey string, at time.Time, actor model.Actor) ([]graphstore.Tuple, error) {
	retracted, err := refs.PreventionRetractions(ctx, tx, `array(select held.node_id from document_blocks held where held.artifact_id = $1::uuid)`,
		[]any{artifactID}, at, actor)
	if err != nil {
		return nil, fmt.Errorf("read the prevented_by tuples at the checks of %s: %w", refKey, err)
	}
	if len(retracted) > 0 {
		slog.Info("dispatch: a retired document's checks take their prevented_by tuples with them",
			"document", refKey, "retracted", len(retracted))
	}
	return retracted, nil
}

// retirementUpdateHead includes the newest stored update even when a pending prune has moved
// the visible head to its ceiling. It also includes a checkpoint that outlived the rows.
func retirementUpdateHead(artifact string) string {
	return `greatest(
		coalesce((select max(version) from doc_updates where artifact_id = ` + artifact + `), 0),
		coalesce((select ceiling from doc_checkpoints where artifact_id = ` + artifact + `), 0)
	)`
}

// The decisions pass uses joinAtOnce, so its writes and room flushes have already run. The
// version mark (versions_through) is the document's newest version number, read after this
// transaction's own versions; the transaction holds the owner's lock to its commit, so every
// version written after the retirement numbers above it (refs.RetiredOwedAgain). The insert
// answers the mark, which the document.retired event records too.
var insertArtifactRetirement = `
	insert into artifact_retirements (artifact_id, retired_at, last_retired_at, updates_through, versions_through)
	values ($1, coalesce($2::timestamptz, now()), now(), ` + retirementUpdateHead("$1") + `,
		coalesce((select max(number) from artifact_versions where artifact_id = $1), 0))
	returning versions_through`

// retirementColumns are the columns of an artifact_retirements row a documentRetirement holds, in
// the order its fields name them.
const retirementColumns = `retired_at, last_retired_at, updates_through, versions_through`

// fields are where a read of retirementColumns scans them.
func (r *documentRetirement) fields() []any {
	return []any{&r.first, &r.latest, &r.updatesThrough, &r.versionsThrough}
}

// clearRetirement deletes the retirement row of artifactID in tx, which the decisions pass does
// under the owner's lock so it can write the document, and answers the row as it stood.
func clearRetirement(ctx context.Context, tx pgx.Tx, artifactID string) (documentRetirement, error) {
	var cleared documentRetirement
	err := tx.QueryRow(ctx, `delete from artifact_retirements where artifact_id = $1 returning `+retirementColumns, artifactID).
		Scan(cleared.fields()...)
	return cleared, err
}

// putBack inserts r, a row clearRetirement answered, as the retirement row of artifactID in tx,
// unchanged: the decisions pass puts it back where it leaves work.
func (r *documentRetirement) putBack(ctx context.Context, tx pgx.Tx, artifactID string) error {
	_, err := tx.Exec(ctx, `insert into artifact_retirements (artifact_id, `+retirementColumns+`) values ($1, $2, $3, $4, $5)`,
		artifactID, r.first, r.latest, r.updatesThrough, r.versionsThrough)
	return err
}

// documentRetired is whether the document whose id is room is retired (artifact_retirements),
// read from q.
func documentRetired(ctx context.Context, q Queryer, room string) (bool, error) {
	var retired bool
	if err := q.QueryRow(ctx, `select exists (select 1 from artifact_retirements r where r.artifact_id = a.id) from artifacts a where a.id = $1`, room).Scan(&retired); err != nil {
		return false, fmt.Errorf("read whether the document is retired: %w", err)
	}
	return retired, nil
}

// retiredUnderOwnerLock is whether the document artifactID is retired, read in the statement after
// its owner's lock (lockArtifactOwner, artifactOwner.Retired), the lock RetireDocument takes: a
// retirement that committed before the read is read, and one that has not waits for tx to end.
// Every writer that walks an issue's documents reads it before it writes into one, and skips a
// document it reads retired: it writes nothing into it, refuses nothing, and goes on with the
// issue's other documents (WriteIssueAskStates, FollowClosedIssueVersions, KeepAskBlockInStep). A
// comment thread's margin record skips a retired document as they do (ProjectMark), and so does
// the reject of a deleted comment's pending suggestion (RejectDeletedCommentSuggestion). A list
// that leaves retired documents out is read before this lock is, or under a lock its caller
// took, so it is never the read that decides.
func retiredUnderOwnerLock(ctx context.Context, tx pgx.Tx, artifactID string) (bool, error) {
	owner, _, err := lockArtifactOwner(ctx, tx, artifactID)
	if err != nil {
		return false, err
	}
	return owner.Retired, nil
}

// retiredOutsideLiveWrite is whether the document artifactID is retired, for a write that holds no
// live write to it yet: read under its owner's lock (retiredUnderOwnerLock), and false without a
// read where the transaction holds its write to the document already, which read the document
// standing under that lock (joinLiveWrite) and so no retirement passes before the transaction
// ends. ProjectMark and RejectDeletedCommentSuggestion write nothing into a retired document by it.
func retiredOutsideLiveWrite(ctx context.Context, artifactID string) (bool, error) {
	tx, joined := txFromContext(ctx)
	if !joined {
		return false, errUnjoined
	}
	if joinedLiveWrite(ctx, artifactID) != nil {
		return false, nil
	}
	return retiredUnderOwnerLock(ctx, tx, artifactID)
}

// writeRetiredNode writes the retired document's artifact node gone, held for the event that
// causes it, with stated, the caller's own facts of the same write (graphstore.PlanUncaused,
// QueueNodes). The node keeps every other fact the store holds of it - its supertag, its
// visibility, its project and who made it - and a document whose node no writer wrote yet takes
// the node its upload would have written, made by creator when it was created. A ref_key past the
// store's address bound is no node, as every writer of the store leaves such an address out.
func writeRetiredNode(ctx context.Context, tx pgx.Tx, refKey, project string, session *string, creator model.Actor, createdAt time.Time, stated []graphstore.Tuple) (graphstore.Uncaused, error) {
	if !graphstore.AddressFits(refKey) {
		return graphstore.Uncaused{}, nil
	}
	node, held, err := graphstore.ReadNode(ctx, tx, graphstore.KindArtifact, refKey)
	if err != nil {
		return graphstore.Uncaused{}, err
	}
	if !held {
		conversation := ""
		if session != nil {
			conversation = *session
		}
		node = graphstore.ArtifactNode(refKey, project, conversation, creator, createdAt)
	}
	node.State = graphstore.StateGone
	node.SourceEvent = graphstore.NoEvent
	write := graphstore.PlanUncaused([]graphstore.Node{node}, stated)
	if err := store.RunWrite(ctx, tx, func(b *store.WriteBatch) error {
		graphstore.QueueNodes(b, write)
		return nil
	}); err != nil {
		return graphstore.Uncaused{}, err
	}
	return write, nil
}

// standingApproval is the approval of artifactID that stands, the newest review where it approves
// the document's latest version (newestApproval), as the approval read answers one approved (api's
// applyApprovals), or nil.
func standingApproval(ctx context.Context, tx pgx.Tx, artifactID string) (*model.SupersededApproval, error) {
	approval, err := newestApproval(ctx, tx, artifactID)
	if err != nil || approval == nil {
		return nil, err
	}
	var latest int
	if err := tx.QueryRow(ctx, `select coalesce(max(number), 0) from artifact_versions where artifact_id = $1`, artifactID).Scan(&latest); err != nil {
		return nil, fmt.Errorf("read the latest version of the document to retire: %w", err)
	}
	if approval.ApprovedVersion != latest {
		return nil, nil
	}
	return approval, nil
}

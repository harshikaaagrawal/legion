package docs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"weak"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/persistence"
	"github.com/reearth/ygo/provider/websocket"

	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

type versionWrite struct {
	named            bool
	summary          *string
	authors          []model.Actor
	capture          *authorCapture
	docUpdateVersion *int64
	// settled is who introduced each credited block of the document as the settlement writing the
	// version read it (askBlockSources), which the version's typed nodes take their authors from
	// (typedSources); nil for a version no settlement writes.
	settled *askBlockSources
	// closedIssue is set by a settlement of a closed issue's document (settlement.issueClosed),
	// and by the version a joined transaction writes as that settlement would (SettleVersion),
	// whose version moves no approval request and carries no approval (writeVersionTx): a move
	// rewrites an open request and appends its ask.edited, a carry appends an artifact.approved in
	// the reviewer's name, each an event that reaches a person, and such a settlement wakes nobody.
	closedIssue bool
	// settlement is set by a settlement's version alone (settlement.commitVersion, and
	// SettleVersion, which writes the version that settlement would), the one version write whose
	// move of the open approval request may keep it waiting on the person (MoveApprovalAsk's
	// bySettlement). A version a route writes - a named version, an edit, a summary edit - moves
	// the request to its agent, whatever text it stores.
	settlement bool
	// keptEditor is set by a settlement's version whose credit is only the editor a settlement on
	// the document's closed issue kept (settlementVersionCredit.kept), to that editor; the
	// version's own actor is then SettlementActor. A request such a version moves from a version
	// before the latest one spans the versions written while the issue was closed, whose move the
	// reopen left to this settlement (FollowClosedIssueVersions), so that move names that editor,
	// as the reopen's own move does (moveApprovalAsk, which takes those versions to hold that
	// editor's text, since no stored version says whose text each added).
	keptEditor *model.Actor
	// steps names the phases of the decisions step whose own write this version is (restoreCase,
	// conversionCase): set by the step's own version write (issueRestore.writeVersion), which
	// hands them to snapshotVersion and which no route reaches, and zero for every other version,
	// which the restore's and the conversion's carry cases do not reach.
	//
	// kept for one release: decisions-step
	steps decisionStepCases
}

// mergeInto copies src into *dst, allocating *dst if it is nil and src holds anything; a nil or
// empty src leaves *dst exactly as it was, nil included.
func mergeInto[K comparable, V any](dst *map[K]V, src map[K]V) {
	if len(src) == 0 {
		return
	}
	if *dst == nil {
		*dst = make(map[K]V, len(src))
	}
	maps.Copy(*dst, src)
}

// recoverMutation, deferred around a document mutation, turns its panic into *err and logs it, to
// logger, the mutating service's (logTo), and reports through *panicked that the mutation panicked.
func recoverMutation(logger *slog.Logger, room string, err *error, panicked *bool) {
	if recovered := recover(); recovered != nil {
		*panicked = true
		*err = fmt.Errorf("document mutation panicked: %v\n%s", recovered, debug.Stack())
		logTo(logger).Error("dispatch: document mutation panicked", "room", room, "error", *err)
	}
}

// liveOperation is one operation of a joined transaction's write to a document: the transaction it
// appends in, the write it belongs to (liveWrite), the fork of the room it changes, the updates
// that change made, and whether it recorded them. applyLive and applyMargin each open one
// (openLiveOperation), change its fork (change) and record what it leaves (recordLiveOperation),
// so the refusals both meet run in one order, and the append and the record exist once.
type liveOperation struct {
	tx    pgx.Tx
	write *liveWrite
	fork  *crdt.Doc
	// read is the room replica's epoch and foreign count as this operation's own fork read found
	// them (liveWrite.forkRead), copied when the fork is read: a later fork read in the same
	// operation (a joined read's) must not pair this operation's rendering with another read's
	// counters (publishedRendering).
	read     forkReadMark
	updates  [][]byte
	recorded bool
	// panicked is whether the operation's change panicked (change), which abandon releases the
	// fork for whatever updates holds.
	panicked bool
	// upload is whether the operation replaces the whole document (ReplaceText, through
	// applyLiveOperation's upload), and may rebuild a live state refused at the decode cap
	// (rebuildUpload).
	upload bool
	// decisionsStep gives only issueRestore's own writes the upload's rebuild permission
	// (applyDecisionsStep), never an ordinary live write, whatever actor it names.
	//
	// kept for one release: decisions-step
	decisionsStep bool
	// logger is the logger of the service that opened the operation (Service.logger), which a
	// panic of its change is logged to (recoverMutation).
	logger *slog.Logger
}

// openLiveOperation opens an operation on artifactID's document inside the transaction the
// context's ledger joined. It refuses a document the service is shutting down
// (ErrServiceUnavailable) and a context Join did not return (errUnjoined), then takes the
// transaction's write to the document (joinLiveWrite) and brings that write's fork up to date with
// the room (forkLive). The caller defers the operation's abandon once it is open.
func (s *Service) openLiveOperation(ctx context.Context, artifactID string) (liveOperation, error) {
	if s.shuttingDown(artifactID) {
		return liveOperation{}, ErrServiceUnavailable
	}
	tx, joined := txFromContext(ctx)
	if !joined {
		return liveOperation{}, errUnjoined
	}
	ledger := ledgerFrom(ctx)
	write, err := s.joinLiveWrite(ctx, ledger, artifactID)
	if err != nil {
		return liveOperation{}, err
	}
	fork, err := s.forkLive(ctx, write)
	if err != nil {
		return liveOperation{}, err
	}
	return liveOperation{tx: tx, write: write, fork: fork, read: write.forkRead, logger: s.logger}, nil
}

// abandon, deferred once the operation is open, undoes what an operation that changed the fork but
// does not reach its record leaves on its write: the fork holds changes its transaction never
// recorded, so it goes, and the next operation builds it again on the state the transaction's read
// found (forkLive). An operation that made no update and did not panic changed nothing, since ygo
// emits an update only for a transaction that changes the document, so the fork stays as the next
// operation's. One whose change panicked always goes: ygo emits a panicking transaction's update,
// except when its phase 2 fails before handing the update on (buildPhase2, or a type observer it
// fires first), which leaves the fork holding a change no update carries, so its updates cannot
// say what it left. The rendering a joined read would take of the fork (liveWrite.rendering) goes
// with it, neither of them describing what the transaction records; a panicked change that left
// the fork as it was costs only that rebuild.
func (op *liveOperation) abandon() {
	if !op.panicked && (op.recorded || len(op.updates) == 0) {
		return
	}
	// The rendering describes that fork, so it goes with it (releaseFork), which covers an
	// operation that recorded the rendering and then failed to version.
	op.write.releaseFork()
	// A stamp this failed operation ran (stampAskBlockIDs, registerStampedAskBlocks) staged its
	// renamed ids and any carried-forward authors on these before refusal - a later operation of
	// the same transaction must not inherit them as its own.
	op.write.addedAskBlockIDs, op.write.renamedAskBlockIDs, op.write.carriedAskAuthors = nil, nil, nil
}

// change runs mutate, which writes the operation's fork, and captures every update it makes, for
// the record to append, and the margin records it changes (watchMargin), for the growth weigh. A
// panic in mutate is its error (recoverMutation), and marks the operation panicked, so abandon
// drops the fork.
func (op *liveOperation) change(mutate func() error) (*marginWatch, error) {
	unsubscribe := op.fork.OnUpdate(func(update []byte, _ any) {
		op.updates = append(op.updates, append([]byte(nil), update...))
	})
	margin, stopMargin := watchMargin(op.fork)
	err := func() (err error) {
		defer recoverMutation(op.logger, op.write.artifactID, &err, &op.panicked)
		return mutate()
	}()
	stopMargin()
	unsubscribe()
	return margin, err
}

// recordLiveOperation records op, a change its caller has weighed, inside its transaction:
// rendered is the fork's tree as the change left it with that tree's rendering, and contentChanged
// whether the change moved the rendered markdown, the class its update is appended with. It
// refuses a live state ygo could not decode (refuseUndecodable), stores the room's updates the
// write's read point holds ahead of its own (Ledger.flushThrough), appends the update, refuses a
// write whose room failed before that append, keeps the rendering on the transaction's write for a
// version it writes later, and refreshes the document's anchors against the tree in the same
// transaction (writeVersionTx). An upload (liveOperation.upload), or a write of the decisions step
// (applyDecisionsStep), whose live state refuseUndecodable refuses is stored as a fresh history in
// place of the append, unless a room of the document may be open (rebuildUpload). Only once all of
// that is done is op recorded, so a refusal anywhere in it leaves abandon to drop the fork and the
// rendering. rendering and marginRoom are recorded beside the update, index for index
// (liveWrite.renderings, liveWrite.marginRooms), so none of the three can fall out of step with the
// others: rendering is what the room's update observer may take in place of rendering the room
// after the update (publishedRendering), the zero value for a fork read cold; marginRoom is the
// room a margin write's fork was warm-built from, which its publish tags the update against, and
// the zero pointer for every other write.
func (s *Service) recordLiveOperation(ctx context.Context, op *liveOperation, actor model.Actor, rendered renderedTree, contentChanged bool, rendering publishedRendering, marginRoom weak.Pointer[crdt.Doc]) error {
	// Every write is refused when the live state it leaves could not be decoded, the one check
	// that decodes a whole second copy of the document, except an upload or the decisions step's
	// own write, which rebuilds where nothing may hold its room (rebuildUpload) or is refused.
	// The caller has let go of whatever tree it held from before the change, so the decode runs
	// beside the fork and the tree the change left, not a third tree (LEGION-504).
	var update []byte
	var version persistence.Version
	if refusal := refuseUndecodable(op.fork); refusal != nil {
		// kept for one release: decisions-step
		if !op.upload && !op.decisionsStep {
			return refusal
		}
		var err error
		if update, version, err = s.rebuildUpload(ctx, op, rendered.tree); err != nil {
			return err
		}
	} else {
		var err error
		if update, err = mergeUpdates(op.updates); err != nil {
			return err
		}
		// The room's updates the fork holds and the store does not go first, in the room's order,
		// so this update follows in the store the state it was made on (Ledger.flushThrough). A
		// second operation of the transaction stores nothing more: the read point never moves.
		if err := ledgerFrom(ctx).flushThrough(ctx, op.tx, op.write.artifactID, op.write.point); err != nil {
			return fmt.Errorf("store the room's updates ahead of a live document write: %w", err)
		}
		if version, err = s.persistence.AppendUpdateTx(ctx, op.tx, op.write.artifactID, update, contentChanged); err != nil {
			return fmt.Errorf("append transactional live document update: %w", err)
		}
	}
	if len(op.write.versions) == 0 {
		s.hooks.parkLiveWrite(s.logger, op.write.artifactID, PauseAfterFirstAppend)
	}
	// The transaction holds the document's advisory lock from its read to its end, so no eviction
	// of the room can finish before then, and a later reload holds the write. A room that failed
	// before it may already have reloaded without the write, beyond the writer slot, which is on
	// the failed room: the write cannot reach it coherently, so it fails - before it records the
	// rendering below, which a refused write must not leave behind.
	if err := op.write.state.failure(); err != nil {
		// The 503 this becomes is the only other trace of a room that stays failed, so the
		// refusal names the room and the cause here too (see awaitRoomRecovery).
		s.log().Warn("dispatch: refuse a joined write on a failed document room",
			"room", op.write.artifactID, "error", err)
		return err
	}
	// The rendering is the document as the transaction now sees it, so a version it writes later
	// snapshots this tree rather than walking and rendering the document again
	// (captureLiveTextAndAuthors), and a later margin write records it again (applyMargin). Only
	// the transaction's next operation moves the fork, and it records its own.
	op.write.tree, op.write.markdown, op.write.offsets = rendered.tree, rendered.markdown, rendered.offsets
	if _, err := s.writeVersionTx(ctx, op.tx, op.write.artifactID, rendered, actor, nil); err != nil {
		return fmt.Errorf("refresh transactional document anchors: %w", err)
	}
	op.write.anchorsTree = rendered.tree
	op.write.updates = append(op.write.updates, update)
	op.write.versions = append(op.write.versions, version)
	op.write.renderings = append(op.write.renderings, rendering)
	op.write.marginRooms = append(op.write.marginRooms, marginRoom)
	op.recorded = true
	return nil
}

// applyLive runs mutate against artifactID's live document inside the transaction the context's
// ledger joined, and credits actor with the content it changes. Every document write a caller
// makes runs here - an upload's, an edit's, an accepted or rejected suggestion's, an ask's text
// and its answer, a comment's anchor - except a comment's or suggestion's margin record, which
// runs in applyMargin. Both open and record their operation through the same steps
// (openLiveOperation, recordLiveOperation), so two rules hold for every write by structure rather
// than by its caller remembering them, and a third for every write applyLive runs:
//
//   - It refuses a context Join did not return (errUnjoined), as SeedText and the version writes
//     do: an unjoined write would reach no transaction to be weighed and appended in.
//   - It weighs what the write leaves, and refuses one that would grow the document past what one
//     upload may hold (refuseGrowth) or that leaves a live state ygo could not decode
//     (refuseUndecodable), before anything is appended. An upload past the decode cap is stored
//     as a rebuilt history where no room of the document may be open (applyLiveOperation's
//     upload, rebuildUpload), as the decisions step's own writes are (applyDecisionsStep).
//     applyLive takes every measure of the growth weigh; a margin record, which leaves the
//     rendering and the anchor marks as they were, is weighed by the margin bound alone
//     (applyMargin).
//   - applyLive refuses a write introducing a check block that breaks a rule of a check CI proves
//     or of `ci_repo` (refuseCICheckText, then refuseCICheckBlocks for the recorded result) or a
//     block pointer at a block the attribute may not name — one no document holds, one of a type
//     its targets do not allow, or one outside the issues and documents it may point into
//     (refuseBlockPointers) — before anything is appended, the rules that read the text alone
//     first. A margin record leaves the rendering, and so every pointer and check block, as it
//     was.
//
// It writes the transaction's fork of the room (see liveWrite), appends the update inside the
// transaction, and leaves the room and the credit to its ledger's Commit, so a transaction that
// does not commit never reaches the room, a browser or a version's authors. It returns
// websocket.ErrNoChanges, as the room's Apply does for a write that wrote nothing, when mutate
// left the fork as it was: ygo emits an update only for a transaction that changes the document.
// It returns ErrServiceUnavailable when the room its slot is on failed before its append.
//
// mutate is handed the fork and current, the fork's tree as the operation starts, which applyLive
// reads anyway to weigh the write against: every mutate starts from it (startTree, editTree) rather
// than reading the fork again, and so holds no third copy of a heavy document beside the fork and
// the tree it writes (LEGION-504). current is applyLive's to compare with what the write leaves, so
// a mutate never changes it: every pmdoc edit returns a copy. It is nil when the fork's tree is
// outside the schema, where startTree reads the fork again for the refusal.
//
// The rendering of the fork before the operation, which only a write that changed the fork, or a
// failure to classify, needs, is often known without rendering the fork again, and is then taken
// as it is: forkLive's (liveWrite.forkMarkdown), the room replica's rendering of the very state
// the fork was read from (warmFork says why that is exact), or else the transaction's previous
// operation's (liveWrite.markdown), which is the fork's as it stands for as long as the write
// keeps its tree. A fork moves only through an operation's mutate, after which that operation
// records the rendering of what it left or abandons the fork with its rendering (abandon,
// releaseFork), and through the rebuild that follows such an abandon (rebuildFork), which keeps
// no rendering. Rendering
// is deterministic over one state - pmdoc.Read and ReadForRendering differ only in copying
// attributes, and both trees render through pmdoc.RenderWithBlockOffsets - so either is the very
// string the render would make. A fork no rendering is known for is rendered here.
func (s *Service) applyLive(ctx context.Context, artifactID string, actor model.Actor, mutate func(doc *crdt.Doc, current pmdoc.ValidDocument, transact func(func(*crdt.Transaction))) error) error {
	return s.applyLiveOperation(ctx, artifactID, actor, nil, false, mutate)
}

// applyLiveOperation is applyLive's body, run by every write applyLive runs and by an upload
// (ReplaceText), the one write that renders the tree it is about to write before it writes it:
// upload is that tree with the rendering the write made of it, which this operation takes for the
// fork it leaves rather than rendering the same text over again, and only where the fork reads
// back as that very tree, block ids and marks included (writtenRendering). upload is nil for every
// other write. A warm operation hands the room's update observer the rendering it leaves
// with the layout of the same render (publishedRendering), so such a write records its rendering's
// layout too (renderTreeWithLayout). A write that put another tree in the fork - an upload that
// marked its replacement with the anchors it carried over - renders the fork here, as every other
// write does. Passing upload also lets the write rebuild the document's stored history, with no
// person, when its live state would pass the decode cap (liveOperation.upload, rebuildUpload).
//
// kept for one release: decisions-step
func (s *Service) applyLiveOperation(ctx context.Context, artifactID string, actor model.Actor, upload *renderedTree, decisionsStep bool, mutate func(doc *crdt.Doc, current pmdoc.ValidDocument, transact func(func(*crdt.Transaction))) error) error {
	op, err := s.openLiveOperation(ctx, artifactID)
	if err != nil {
		return err
	}
	defer op.abandon()
	op.upload = upload != nil
	// kept for one release: decisions-step
	op.decisionsStep = decisionsStep
	fork, write := op.fork, op.write
	// The tree the operation starts from. One outside the Proof schema - the reader refuses it, or
	// only the renderer does - is the document's own refusal (OutsideSchemaError), which every
	// schema refusal this operation meets is then answered with, unless the operation repairs it.
	// One holding an element this build does not know (NewerContentError) is refused here, as any
	// other error is: no operation of this build repairs it, since a repair would delete what a
	// newer build wrote.
	// Its rendering is taken only when something needs it: a failure to classify, or the content
	// comparison of a write that changed the fork. It may be known without rendering the fork
	// (above), and is then picked up here, before mutate moves the fork it describes; only beside
	// a readable tree, since one the reader refuses is the refusal, whatever else is known. The
	// path it took is counted once, when it is first needed (renderPathCounts).
	before, startErr := s.readForkTree(fork)
	if startErr != nil && !errors.Is(startErr, ErrDocOutsideSchema) {
		return startErr
	}
	// No operation of the transaction has changed the fork yet: it is the document as the read
	// found it (liveWrite.readTree).
	if write.readTree == nil && startErr == nil && len(write.updates) == 0 {
		write.readTree = before.Node()
	}
	// beforeKnown says beforeMarkdown is known without rendering the fork, and knownPath is the
	// count of the path it was had by, bumped when it is first needed.
	var beforeMarkdown string
	var beforeKnown bool
	var knownPath *atomic.Uint64
	if startErr == nil {
		switch {
		case write.forkMarkdown != nil:
			beforeMarkdown, beforeKnown, knownPath = *write.forkMarkdown, true, &s.renderPaths.beforeFromReplica
		case write.tree != nil:
			beforeMarkdown, beforeKnown, knownPath = write.markdown, true, &s.renderPaths.beforeFromWrite
		}
	}
	write.forkMarkdown = nil
	rendered := startErr != nil
	start := func() error {
		if !rendered {
			if beforeKnown {
				knownPath.Add(1)
			} else {
				beforeMarkdown, startErr = documentMarkdownValid(before)
				s.renderPaths.beforeRendered.Add(1)
			}
			rendered = true
		}
		return startErr
	}
	// What says the write changed the fork is its updates: ygo emits one only for a transaction
	// that adds or deletes something.
	margin, mutateErr := op.change(func() error {
		return mutate(fork, before, func(inner func(*crdt.Transaction)) { fork.Transact(inner) })
	})
	if mutateErr != nil {
		return joinedSchemaError(mutateErr, start)
	}
	// A write whose transactions changed nothing made no update and writes nothing. Appended, an
	// empty update would refresh the anchors and mark the document owing a settlement again
	// (updateOwedStatement): a settlement with nothing to save, and a document the repair's next
	// pass over a closed issue would sweep again while it still owed that settlement.
	if len(op.updates) == 0 {
		return websocket.ErrNoChanges
	}
	tree, err := s.readForkTree(fork)
	var markdown string
	var offsets []pmdoc.BlockOffset
	var layout *pmdoc.Layout
	// Only a warm operation's layout is ever taken (publishedRendering below).
	if err == nil {
		markdown, offsets, layout, err = writtenRendering(upload, op.read.warm, tree)
	}
	if err != nil {
		return joinedSchemaError(err, start)
	}
	// A write over a tree outside the Proof schema that leaves it readable is a repair, so it
	// necessarily changes the content a version stores, and what it leaves is weighed as a new
	// document's rendering is (SeedText): against nothing, with no anchor marks before it and no
	// typed-block state to be the only change. Other writes compare the markdown before and after,
	// the measure the room's update observer classifies a live update by (updateChangesMarkdown): a
	// write that leaves the rendered markdown alone - an anchor mark, an attribute no rendering
	// carries - changes nothing a version stores.
	contentChanged, weighedFrom := true, (*pmdoc.Node)(nil)
	err = start()
	if err != nil && !errors.Is(err, ErrDocOutsideSchema) {
		return err
	}
	unchanged := beforeMarkdown == markdown
	if unchanged {
		// One string retained, not two equal ones: the write's rendering and the one it was
		// compared with.
		markdown = beforeMarkdown
	}
	if err == nil {
		contentChanged, weighedFrom = !unchanged, before.Node()
	}
	// The ask blocks the write added are read off the tree before it now, so that tree is done
	// with ahead of the decode check the record runs.
	var added map[string]struct{}
	if contentChanged {
		added = addedAskBlockIDs(before.Node(), tree.Node())
	}
	if err := refuseGrowth(growth{before: beforeMarkdown, after: markdown, unchanged: unchanged, margin: margin, anchors: anchorWatch{before: weighedFrom, after: tree.Node()}, serverState: func() bool {
		return weighedFrom != nil && tree.Node().EqualOutsideServerState(weighedFrom)
	}}); err != nil {
		return err
	}
	// An agent's or API write is refused when a check block it introduces breaks a rule of a check
	// CI proves or of `ci_repo`, a block pointer it introduces names a block of a type its
	// attribute does not allow, or a reading it introduces stands in an ask that holds no answer,
	// each compared with the tree before the write (nil when that tree was outside the schema:
	// every pointer, check block and reading of a repair is introduced). The rules that read the
	// check block alone run first, with the write's other checks of its text, and then those that
	// read the database: the pointers' targets and a check's recorded result, in the order a new
	// document's seed runs them (SeedText), and the answers of the asks the readings stand in. The
	// check blocks the write introduces are found once, for both refusals that read them.
	introduced := introducedCIChecks(tree.Node(), weighedFrom)
	if err := refuseCICheckText(introduced); err != nil {
		return err
	}
	if err := refuseBlockPointers(ctx, op.tx, artifactID, tree.Node(), weighedFrom, offsets); err != nil {
		return err
	}
	if err := refuseCICheckBlocks(ctx, op.tx, artifactID, introduced); err != nil {
		return err
	}
	if err := refuseReadingsWithoutAnswers(ctx, op.tx, artifactID, tree.Node(), weighedFrom); err != nil {
		return err
	}
	// The tree before the write has served every use it has, so it is let go before the record's
	// decode check (LEGION-504).
	before, weighedFrom = pmdoc.ValidDocument{}, nil
	// What the room's update observer can take in place of rendering the room after this update
	// (publishedRendering): this operation's rendering and its layout, when its fork was read warm.
	var rendering publishedRendering
	if op.read.warm {
		rendering = publishedRendering{forkReadMark: op.read, rendered: &replicaRendering{markdown: markdown, layout: layout}}
		if contentChanged {
			rendering.askBlocks = askBlockIDs(tree.Node())
		}
	}
	if err := s.recordLiveOperation(ctx, &op, actor, renderedTree{tree: tree.Node(), markdown: markdown, offsets: offsets}, contentChanged, rendering, weak.Pointer[crdt.Doc]{}); err != nil {
		return err
	}
	// A server lifecycle write (withLifecycleWrite) is no edit of the document: it credits no
	// pending author and leaves the document's latest edit source as it was.
	if contentChanged && !isLifecycleWrite(ctx) {
		s.creditLiveWrite(op.write, actor)
		maps.DeleteFunc(added, func(id string, _ struct{}) bool {
			_, excluded := op.write.renamedAskBlockIDs[id]
			return excluded
		})
		mergeInto(&op.write.addedAskBlockIDs, added)
	}
	return nil
}

// writtenRendering is the rendering of tree, the fork as an operation left it, with the
// pmdoc.Layout a warm operation hands the room's update observer with it: the rendering the write
// made of the tree it wrote (applyLiveOperation's upload), where the fork reads back as that very
// tree - its content, its structure, its block ids, its attributes and its marks
// (pmdoc.Node.EqualWithBlockIDs) - and a render of the fork otherwise. Rendering is deterministic
// over one tree, so the write's rendering of an equal tree is the very string, the very offsets
// and the very layout this render would make.
//
// Only a warm operation's rendering is ever taken from here (publishedRendering), and the replica
// that takes it splices later updates into the layout beside its markdown (renderedReplica.keep),
// so a warm fork takes the write's rendering only with the layout that render recorded
// (renderTreeWithLayout) and renders the fork for one otherwise. A cold fork needs none: no
// replica is offered its rendering.
func writtenRendering(written *renderedTree, warm bool, tree pmdoc.ValidDocument) (string, []pmdoc.BlockOffset, *pmdoc.Layout, error) {
	if written != nil && written.tree != nil && (written.layout != nil || !warm) &&
		written.tree.EqualWithBlockIDs(tree.Node()) {
		return written.markdown, written.offsets, written.layout, nil
	}
	if warm {
		return documentRenderingValidWithLayout(tree)
	}
	markdown, offsets, err := documentMarkdownValidWithOffsets(tree)
	return markdown, offsets, nil, err
}

// applyMargin writes record as markID's margin record - a comment's or suggestion's, which a
// browser shows beside the document (ProjectMark) - inside the transaction the context's ledger
// joined. It is applyLive for the one write that changes the marks map alone and never the
// document's XML fragment, so the document's tree and rendering are the same on either side of it,
// and it skips the work applyLive does to tell what a write changed.
//
// It opens and records its operation through applyLive's own steps (openLiveOperation,
// recordLiveOperation), so it refuses a shutting-down document and an unjoined context
// (errUnjoined), refuses a live state ygo could not decode (refuseUndecodable) and appends its
// update at the same points, and refreshes the document's anchors against the tree in its own
// transaction (writeVersionTx) as every applyLive operation does - on an anchored comment's root
// that refresh is the first to see the comment's new row. Between those steps:
//
//   - It reads no tree to compare the write against and renders none. applyLive reads and renders
//     it to tell what the write leaves - the content class (updateChangesMarkdown's measure), the
//     ask blocks added (addedAskBlockIDs), the anchor marks gained - and here both are the same
//     fragment: the update changes no content, adds no ask block, and credits actor with nothing
//     (creditLiveWrite).
//   - The tree and rendering it records are the ones the transaction's last operation left on its
//     write (liveWrite.rendering, taken through reuseRendering), when no operation since has moved
//     the fork: the fork goes with its rendering whenever an operation that changed it fails
//     (abandon, releaseFork), so kept, they describe the fork's fragment exactly, and this write
//     does not move it. Otherwise it reads and renders the fork once (readForkTree), before the
//     write rather than after it, which the unmoved fragment makes the same reading: that is where
//     applyLive refuses a tree holding an element this build does not know (NewerContentError),
//     before anything of the write, so both leave the fork alike. A tree the reader or only the
//     renderer refuses is the document's OutsideSchemaError (treeOf, documentMarkdownWithOffsets),
//     the one applyLive answers from the tree it started from (joinedSchemaError), which is this
//     same fragment; applyLive answers it after its write, since a write can repair it, so this
//     one does too, and it comes before any growth refusal, as there.
//   - Of the growth weigh (refuseGrowth) only the margin bound applies (marginWatch). The anchor
//     marks the weigh counts (anchorWatch) are on the unchanged tree, so they carry what they
//     carried and their weigh never refuses - it walks every mark of the tree to say so
//     (anchorText) - and an unchanged rendering is never weighed.
//   - It records beside its update the room its fork was warm-built from (liveWrite.marginRooms),
//     so the room's update observer, which would render the publish only to find the same
//     markdown, keeps its rendering instead when the update reaches that same room
//     (liveWriteOrigin.marginOnly says why that is exact). It records no rendering of its own,
//     where applyLive records a warm operation's (publishedRendering): the margin-only path
//     answers before the observer would look at a rendering (renderedReplica.changedBy), and a
//     publish that path does not answer - into a room the fork was not built from, or onto a
//     replica that holds no rendering - the observer measures itself. A cold fork names no room.
//
// A marks-map Set always adds an item, so the write always changes the fork: unlike applyLive it
// never answers websocket.ErrNoChanges. A panic in it is its error (recoverMutation), as there.
func (s *Service) applyMargin(ctx context.Context, artifactID string, actor model.Actor, markID string, record map[string]any) error {
	op, err := s.openLiveOperation(ctx, artifactID)
	if err != nil {
		return err
	}
	defer op.abandon()
	// The tree and rendering the record keeps, read before the write: the marks map it sets is
	// outside the document's fragment, so the fork reads the same on either side of the write, and
	// a tree this build cannot read is refused before the write moves the fork, where applyLive
	// refuses it. A tree outside the Proof schema is held back to after the write, as applyLive
	// holds it back: a write over such a tree can repair it, and a refused one leaves the write's
	// fork released, not standing.
	rendered, reused := s.reuseRendering(op.write, op.fork, "margin")
	var outsideSchema error
	if !reused {
		valid, readErr := s.readForkTree(op.fork)
		if readErr == nil {
			rendered.tree = valid.Node()
			rendered.markdown, rendered.offsets, readErr = documentMarkdownValidWithOffsets(valid)
		}
		if readErr != nil {
			if !errors.Is(readErr, ErrDocOutsideSchema) {
				return readErr
			}
			outsideSchema = readErr
		}
	}
	margin, err := op.change(func() error {
		marks := op.fork.GetMap(marksMapName)
		op.fork.Transact(func(txn *crdt.Transaction) {
			marks.Set(txn, markID, record)
		})
		return nil
	})
	if err != nil {
		return err
	}
	if outsideSchema != nil {
		return outsideSchema
	}
	if err := margin.refusal(); err != nil {
		return err
	}
	// The room the fork was warm-built from, which the publish tags the update against
	// (liveWriteOrigin.marginOnly). A cold fork was built from the stored document, with no room
	// behind it, so it names none; write.cold says so directly rather than leaving it to coldFork
	// to have cleared the room it read and the fork read's counters.
	var room weak.Pointer[crdt.Doc]
	if !op.write.cold {
		room = op.write.forkedFrom
	}
	return s.recordLiveOperation(ctx, &op, actor, rendered, false, publishedRendering{}, room)
}

// joinedSchemaError is the error a joined operation answers for err, a failure it met after it
// read the tree it started from (start). A schema refusal is that tree's own when the tree is
// outside the schema - start's OutsideSchemaError, the same one every route answers - and
// otherwise the operation's fault, since the tree it started from was readable. A refusal of the
// caller's own ask block keeps its reason, which writeHandlerError answers before any schema
// refusal.
func joinedSchemaError(err error, start func() error) error {
	var invalidAsk *ErrInvalidAskBlock
	if !errors.Is(err, ErrDocSchema) || errors.As(err, &invalidAsk) {
		return err
	}
	if startErr := start(); errors.Is(startErr, ErrDocOutsideSchema) {
		return startErr
	}
	return producedSchemaError(err)
}

// refuseBlockPointers refuses tree, the tree a write to artifactID leaves (rendered as offsets),
// when a `block[]` pointer it introduces over prior names a block the attribute may not name: one
// no document holds, one of a type its targets do not allow, one of an issue that is neither the
// document's own nor above it, or one outside the document where the attribute points only inside
// it (pmdoc.CheckBlockPointers). Each target is read as the block index would hold it once the
// write is indexed, with the writing document's issue and that issue's ancestors
// (refs.BlockTargets), in the write's transaction. It refuses too a tie the write introduces to
// something of another issue than the document's own: a `shaped` value naming a block of another
// issue, or a `from_ask` naming an ask of another issue (pmdoc.CheckIssueTies), which the editor
// refuses as well (proof-editor's otherIssueRefusal). The refusal is pmdoc.ErrBlockPointer, which
// no schema refusal path (joinedSchemaError) reclassifies. A browser's write (settlement) and the
// reconciliation never come here: what a browser wrote is already stored, so it is never refused,
// a pointer of its at a block no document holds stays unresolved, and a tie of its to another
// issue is one the block index states nothing of (refs.DecisionFacts).
func refuseBlockPointers(ctx context.Context, tx pgx.Tx, artifactID string, tree, prior *pmdoc.Node, offsets []pmdoc.BlockOffset) error {
	if err := pmdoc.CheckBlockPointers(tree, prior, func(targets []text.Ref) (pmdoc.BlockWriting, map[string]pmdoc.BlockTarget, error) {
		// The address is resolved here, inside the check's one call, so a write that
		// introduces no pointer reads nothing for it.
		address, err := addressOfDocument(ctx, tx, artifactID)
		if err != nil {
			return pmdoc.BlockWriting{}, nil, err
		}
		return refs.BlockTargets(ctx, tx, artifactID, address, offsetBlocks(offsets), targets)
	}); err != nil {
		return err
	}
	return pmdoc.CheckIssueTies(tree, prior, func() (string, error) {
		// The document's issue as its address reads it, which answers for a document this
		// transaction creates as well as for a stored one.
		address, err := addressOfDocument(ctx, tx, artifactID)
		if err != nil {
			return "", err
		}
		return address.IssueKey, nil
	})
}

// addressOfDocument is where document artifactID sits (refs.DocumentAddress): the address this
// transaction recorded for an artifacts row it is creating (Ledger.RegisterPendingArtifact),
// else the stored row's, read from its ref_key, issue_key, project_key and session_id columns. A
// stored address is left without the document's own dispatch:// reference (DocumentAddress.Ref):
// its one reader - refs.BlockTargets, which keys the write by its reference key and issue - reads
// none of it, and the one reader of that field reads it off a pending address alone
// (Ledger.PendingArtifact). A stored row's address carries no pending parent either: a
// transaction that is not creating the document creates no issue for it.
func addressOfDocument(ctx context.Context, tx pgx.Tx, artifactID string) (refs.DocumentAddress, error) {
	if address, pending := pendingArtifact(ctx, artifactID); pending {
		return address, nil
	}
	var address refs.DocumentAddress
	var issueKey *string
	if err := tx.QueryRow(ctx, `
		select coalesce(ref_key, ''), issue_key, coalesce(project_key, ''), coalesce(session_id, '')
		from artifacts where id = $1
	`, artifactID).Scan(&address.RefKey, &issueKey, &address.Project, &address.Session); err != nil {
		return refs.DocumentAddress{}, fmt.Errorf("read the address of document %s: %w", artifactID, err)
	}
	if issueKey != nil {
		address.IssueKey = *issueKey
	}
	return address, nil
}

func mergeUpdates(updates [][]byte) ([]byte, error) {
	switch len(updates) {
	case 0:
		return nil, websocket.ErrNoChanges
	case 1:
		return updates[0], nil
	default:
		update, err := crdt.MergeUpdatesV1(updates...)
		if err != nil {
			return nil, fmt.Errorf("merge live document updates: %w", err)
		}
		return update, nil
	}
}

// SeedRendering is the markdown a new document's seed of markdown stores, or the refusal that seed
// makes of the text before it writes anything (SeedText): the steps of the seed that read nothing
// but the text - its parse, its asks' content rule, its render, the weigh of that rendering
// against the limits one document holds (weighRendering), and the three rules of a check CI proves
// that read its attributes alone (refuseCICheckText). It reads and writes nothing. The markdown
// round trip asked for a new document's refusals answers from it, so every refusal the seed makes
// of a text alone is the round trip's too, in the same words, and the seed makes these before any
// check that reads the database.
func SeedRendering(markdown string) (string, error) {
	seeded, _, err := seedRendering(markdown)
	return seeded.markdown, err
}

// seedRendering is the part of SeedText that reads the text alone: its parse over no live
// document, as an upload is taken, with the read-back that parse made (parseWrittenReplacing), its
// asks held to their content rule, its render with each block's offsets, that rendering weighed
// against the limits one document holds, against no rendering before it, and its check blocks held
// to the three rules of a check CI proves that read the block alone. SeedText and SeedRendering
// share it, so the two refuse a text alike and store the same rendering of it, and the text is
// parsed once and rendered once.
func seedRendering(markdown string) (renderedTree, pmdoc.WrittenReadBack, error) {
	tree, read, err := parseWrittenReplacing(nil, markdown)
	if err != nil {
		return renderedTree{}, pmdoc.WrittenReadBack{}, err
	}
	if err := validateWrittenAskBlocks(tree); err != nil {
		return renderedTree{}, pmdoc.WrittenReadBack{}, &ErrInvalidAskBlock{Reason: err}
	}
	canonical, offsets, err := renderTreeWithOffsets(tree)
	if err != nil {
		return renderedTree{}, pmdoc.WrittenReadBack{}, err
	}
	if err := weighRendering("", canonical); err != nil {
		return renderedTree{}, pmdoc.WrittenReadBack{}, err
	}
	if err := refuseCICheckText(introducedCIChecks(tree, nil)); err != nil {
		return renderedTree{}, pmdoc.WrittenReadBack{}, err
	}
	return renderedTree{tree: tree, markdown: canonical, offsets: offsets}, read, nil
}

// ReplacementRendering is the markdown the most permissive replacement of a whole document stores
// for markdown, or the refusal every replacement makes of it. That replacement is one over a
// document that already holds what the text holds, so it relaxes every rule a replacement relaxes
// (ReplaceText): it parses the text as such a replacement parses it
// (pmdoc.ParseWrittenAsReplacement), takes it as a write takes it (writtenInput) and renders it,
// and makes none of the steps only a new document's seed makes (seedRendering). Its refusals are
// those every replacement makes, in ReplaceText's words (textRefusalError): the parse's element
// budget, its schema and its read-back, the refusal of an ask that breaks its content rule in a
// text whose rendering does not read back, which that read-back's refusal names instead
// (askRefusalInstead), and a render that fails. It reads and writes nothing. The markdown round
// trip asked for no new document's refusals answers from it.
func ReplacementRendering(markdown string) (string, error) {
	parsed, _, err := pmdoc.ParseWrittenAsReplacement(markdown)
	tree, err := writtenInput(markdown, parsed, err)
	if err != nil {
		return "", err
	}
	return renderTree(tree)
}

// SeedText writes a new room's first Yjs update inside the caller's artifact
// creation transaction. A new room is loaded from this update on first use.
//
// The seed leaves the document owing a settlement, the one that stamps, indexes and versions what
// it wrote, which its caller schedules once the transaction has committed, unless ctx marks it
// CreateDocument's (withVersionedSeed) and its tree needs none (seedOwesSettlement). Such a seed
// records nothing owed: its append writes no pending-settlement row, as a room's parked bytes
// write none (withUnowedAppend, AppendParkedUpdate), and its commit records no latest edit source
// and leaves its room no record (ledgerSeed.owesNothing). So no resumption, room load or Shutdown
// finds a settlement owed and warms the room for one, and WriteDocumentText answers that the
// document owes none.
func (s *Service) SeedText(ctx context.Context, artifactID, markdown string, actor model.Actor) (string, error) {
	tx, joined := txFromContext(ctx)
	if !joined {
		return "", errUnjoined
	}
	// Every check of the text alone runs first (seedRendering), so a text that breaks one of them
	// and a rule below as well is refused for the text, as the markdown round trip refuses it.
	seeded, read, err := seedRendering(markdown)
	if err != nil {
		return "", err
	}
	// A new document holds no pointer, no check block and no reading before this write, so every
	// one it seeds is checked: a pointer's target, a check's recorded result and the answer of the
	// ask a reading stands in, which the database holds. The check blocks are found again for the
	// recorded result, which a create pays once.
	if err := refuseBlockPointers(ctx, tx, artifactID, seeded.tree, nil, seeded.offsets); err != nil {
		return "", err
	}
	if err := refuseCICheckBlocks(ctx, tx, artifactID, introducedCIChecks(seeded.tree, nil)); err != nil {
		return "", err
	}
	if err := refuseReadingsWithoutAnswers(ctx, tx, artifactID, seeded.tree, nil); err != nil {
		return "", err
	}
	update, err := encodeDocumentTree(seeded.tree)
	if err != nil {
		return "", fmt.Errorf("seed live document tree: %w", err)
	}
	owes := !isVersionedSeed(ctx) || seedOwesSettlement(seeded.tree)
	appendCtx := ctx
	if !owes {
		appendCtx = withUnowedAppend(ctx)
	}
	if _, err := s.persistence.AppendUpdateTx(appendCtx, tx, artifactID, update, true); err != nil {
		return "", fmt.Errorf("seed live document: %w", err)
	}
	// The seeding actor is the caller's own first version author (written directly by the
	// caller, never through writeVersionTx), so it must not join `pending` - only the
	// settlement that indexes the seeded ask blocks needs to know who wrote them. The ledger
	// records it once the transaction commits (Ledger.creditRooms), so a seed that never commits
	// leaves the document no state, and a seed that owes no settlement leaves it none either.
	ledgerFrom(ctx).seeded(artifactID, seeded, actor, owes)
	// The parse read its markdown back already, to refuse a document that reads back otherwise;
	// the rest of the request reads the rendering through that parse rather than making a second
	// one of it (Ledger.ReadBackOf).
	ledgerFrom(ctx).wroteReadBack(artifactID, read)
	return seeded.markdown, nil
}

// textRefusalError marks a refusal ReplaceText makes of its markdown alone: its parse's
// (parseWrittenReplacing), the ask rule's refusal that the parse's read-back names instead
// (askRefusalInstead) among them, and its render's (renderTreeWithLayout). ReplaceText answers
// the refusal it marks as it stands, in its own words and chain, without the context "replace
// live document" it puts before every other failure of the write: a new document's upload
// (SeedText) and the markdown round trip without new_document (ReplacementRendering) make the
// same refusals of the same text in those words. `dispatch artifact --force` asks that round trip
// before it uploads and throws the round trip's refusal, so this refusal reaches a client that
// uploads without that check: an older `dispatch`, a call whose check got no answer, or a caller
// of the API itself. Each of them gets the round trip's own words. A repair's render refusal
// reaches ReplaceText as the document's own refusal instead (joinedSchemaError), which carries
// no mark. Its text and what it wraps are the refusal's own. It is used by pointer, as pmdoc's
// unknownElementError is: two values of it compared with == compare the errors they hold, which
// panics where those are of one type that cannot be compared.
type textRefusalError struct{ error }

func (e *textRefusalError) Unwrap() error { return e.error }

// ReplaceText replaces the entire live document tree so connected clients
// receive document uploads as a regular server-side transaction. The precondition names the
// token of the version the caller believes it is replacing and is checked under the write's own
// locks; a replacement that names none is taken unchecked (see below). A replacement whose live
// state would pass the decode cap, because of the items earlier versions deleted, is stored as a
// fresh history of the document while no room of it is open (rebuildUpload).
func (s *Service) ReplaceText(ctx context.Context, artifactID, markdown string, actor model.Actor, precondition *model.EditPrecondition) (string, error) {
	if _, joined := txFromContext(ctx); !joined {
		return "", errUnjoined
	}
	anchors, err := s.openAnchoredMarks(ctx, s.queryFrom(ctx), artifactID)
	if err != nil {
		return "", err
	}
	by := dropperOf(ctx, actor)
	// The live document's locks, in their order (see liveWrite), are taken by the write's one read
	// of the document (applyLive, forkLive): its owner's lock and writer slot, then its advisory
	// lock with the head. The upload's version clears every pending author and each in-flight
	// credit that read held (Ledger.WroteVersion), so no edit may land between that read and its
	// commit. A document no room holds is read from the store under that lock (coldFork), which
	// loads no room for the write.
	var canonical string
	var read pmdoc.WrittenReadBack
	var unchanged bool
	// The rendering of the replacement, which this write makes to tell whether the upload changes
	// the document and answers its caller with: the write leaves that very tree in the fork,
	// unless it has anchors to carry over, so applyLive takes this rendering for the fork it
	// leaves rather than rendering the same text again (writtenRendering). It is rendered with
	// its layout, which a warm operation hands the room's update observer with it
	// (replicaRendering), so taking it costs the observer no render either.
	var written renderedTree
	// roomRead is the tree the write read, the room's browser edits no settlement has versioned
	// among it, nil for a repair, whose tree has no readable blocks.
	var roomRead *pmdoc.Node
	err = s.applyLiveOperation(ctx, artifactID, actor, &written, false, func(doc *crdt.Doc, start pmdoc.ValidDocument, transact func(func(*crdt.Transaction))) error {
		fragment := doc.GetXmlFragment(fragmentName)
		valid, err := startTree(start, doc)
		current := valid.Node()
		var currentMarkdown string
		if err == nil {
			currentMarkdown, err = documentMarkdownValid(valid)
		}
		// A tree outside the Proof schema - one treeOf refuses, or one it reads that does not
		// render - has no readable text to compare or reanchor against: this replacement repairs it.
		// A tree holding an element this build does not know (ErrDocNewerContent) is refused, as
		// applyLive refuses it before this runs, so no replacement deletes that element.
		repairing := errors.Is(err, ErrDocOutsideSchema)
		if err != nil && !repairing {
			return err
		}
		if repairing {
			current = nil
		}
		// The token the upload names is checked here, inside the write's own locks and before
		// the replacement is parsed, so no other writer can land between the check and the
		// write, as a conditional edit checks it (ApplyOps). A replacement that names no token
		// is taken unchecked, as every replacement was before #3000: no deployed `dispatch`
		// client can name one on `dispatch artifact`, so refusing it refused every agent's
		// replacement (INFRA-4980). The upload route counts and logs each one it stores (api's
		// noteUnguardedReplacement), and the refusal comes back in a later change, once every
		// deployed client sends the token. A repair turns the check around: the live tree is
		// outside the Proof schema, so it renders no markdown and has no token at all, and this
		// upload is the only way to repair the document, so a repair names no token, and one
		// that names a token names a token this document has never had. That token is refused
		// rather than dropped, since a dropped guard tells the caller its write was conditional
		// when nothing had checked it.
		if repairing {
			if precondition != nil {
				return ErrPreconditionUnavailable
			}
		} else if precondition != nil {
			if _, err := checkEditPrecondition(current, *precondition); err != nil {
				return err
			}
		}
		// The parse's refusal and the render's below are refusals of the markdown alone, which
		// the write answers in their own words (textRefusalError).
		var target *pmdoc.Node
		target, read, err = parseWrittenReplacing(current, markdown)
		if err != nil {
			return &textRefusalError{err}
		}
		// A repair is a whole new document, held to every ask's content rule and to the bound
		// an ask's wording shares, as RebuildDocument holds supplied markdown, and it keeps
		// every open ask block, and every answered one where its writer is not a person.
		if repairing {
			if err := validateWrittenAskBlocks(target); err != nil {
				return &ErrInvalidAskBlock{Reason: err}
			}
			if err := s.refuseDroppedAskBlocks(ctx, artifactID, target, by); err != nil {
				return err
			}
		} else {
			if err := refuseChangedAsks(current, target, readWrittenAskBlockStrictly, newAskMarkdown()); err != nil {
				return &ErrInvalidAskBlock{Reason: err}
			}
			// A writer that is not a person may not take an answered ask's block out of the
			// document or retype it (refuseDroppedAnsweredAsks), and a person's own upload that
			// does records it as their removal (holdRemovals). Only the ask blocks this upload
			// drops are read for one, so an upload that keeps every ask block reads no ask.
			if dropped := droppedAskBlocks(current, target); len(dropped) > 0 {
				if err := answerDroppedAnsweredAsks(ctx, s.queryFrom(ctx), artifactID, target, droppedBlock(dropped), by, false); err != nil {
					return err
				}
			}
			roomRead = current
		}
		var offsets []pmdoc.BlockOffset
		var layout *pmdoc.Layout
		if canonical, offsets, layout, err = renderTreeWithLayout(target); err != nil {
			return &textRefusalError{err}
		}
		written = renderedTree{tree: target, markdown: canonical, offsets: offsets, layout: layout}
		if !repairing && currentMarkdown == canonical {
			unchanged = true
			return nil
		}
		type reanchor struct {
			mark   anchoredMark
			range_ pmdoc.Range
			attrs  pmdoc.MarkAttrs
		}
		reanchors := make([]reanchor, 0, len(anchors))
		if !repairing {
			// One walk reads every row's mark, where one per row would make an upload cost the
			// document once per open anchor.
			keys := make([]pmdoc.MarkRef, len(anchors))
			for index, mark := range anchors {
				keys[index] = mark.markRef()
			}
			marks := pmdoc.FindMarks(current, keys)
			for index, mark := range anchors {
				found, ok := marks[keys[index]]
				if !ok {
					continue
				}
				reanchors = append(reanchors, reanchor{mark: mark, range_: found.Range, attrs: found.Attrs})
			}
		}
		// An upload over open anchors writes the room the target with its anchors already on it,
		// built first in a scratch document no one else sees: the target written there, each open
		// anchor marked again where its quote now stands, and the tree read back. Writing the
		// target to the room without its anchors and marking them again re-formats every anchored
		// run twice, stripping each anchor and adding it back: a tombstone per anchor per upload
		// that the room keeps for the document's life, even where the upload left the anchored text
		// unchanged. pmdoc.Update leaves the text it finds unchanged as it is, so writing the tree
		// with its anchors leaves the anchored text the upload did not touch alone.
		write := target
		if len(reanchors) > 0 {
			scratch := newDocumentCopy()
			scratchFragment := scratch.GetXmlFragment(fragmentName)
			if err := scratch.TransactE(func(txn *crdt.Transaction) error {
				if err := pmdoc.Update(txn, scratchFragment, target); err != nil {
					return err
				}
				// One finder over target and one writer over the scratch fragment serve every row, so
				// the upload flattens target and reads the fragment's text ranges once, not once a row.
				// Both read nothing until the first row needs them. A row whose quote no longer
				// resolves keeps no mark, so its miss is never described. Each row is marked at the
				// occurrence of its quote nearest where it stood, and where that occurrence stands
				// somewhere the schema allows no mark of its type (pmdoc.ErrMarkNotAllowed: an ask's
				// quote in a code block, any anchor's in the front matter), at the next nearest that
				// allows it: an upload that copies anchored text into a code block or the front matter
				// and keeps the original leaves the anchor on the original. Only when no occurrence
				// allows the mark is the upload refused, as its markdown's to fix (reanchorError).
				finder := pmdoc.NewQuoteFinder(target)
				writer := pmdoc.NewMarkWriter(scratchFragment)
			reanchors:
				for _, reanchor := range reanchors {
					occurrences, err := finder.NearestFirst(reanchor.mark.anchor.Quote, reanchor.range_.From)
					if errors.Is(err, pmdoc.ErrTargetNotFound) {
						continue
					}
					if err != nil {
						return reanchorError(reanchor.mark, err)
					}
					mark := pmdoc.Mark{Type: reanchor.mark.markType, Attrs: reanchor.attrs}
					// Every occurrence the schema refuses the mark on is kept, so a quote with
					// nowhere left to stand names each place it stands, and how many places of each
					// kind, rather than the last place tried, and one fix of the markdown resolves
					// the upload.
					var notAllowed []error
					for _, occurrence := range occurrences {
						refused := writer.Mark(txn, occurrence, mark)
						if refused == nil || errors.Is(refused, pmdoc.ErrTargetNotFound) {
							continue reanchors
						}
						if !errors.Is(refused, pmdoc.ErrMarkNotAllowed) {
							return reanchorError(reanchor.mark, refused)
						}
						notAllowed = append(notAllowed, refused)
					}
					return reanchorError(reanchor.mark, notAllowed...)
				}
				var err error
				write, err = pmdoc.ReadInTransaction(txn, scratchFragment)
				return err
			}); err != nil {
				return err
			}
		}
		var updateErr error
		transact(func(transaction *crdt.Transaction) {
			// A repair keeps nothing of the unreadable tree, which pmdoc.Update would otherwise
			// diff against node by node, reading text content - an embed a crafted client wrote
			// into a paragraph, say - that it refuses.
			if length := fragment.Len(); repairing && length > 0 {
				fragment.Delete(transaction, 0, length)
			}
			updateErr = pmdoc.Update(transaction, fragment, write)
		})
		return updateErr
	})
	// A write the document already held makes no change, and is as much a write that read its
	// markdown back as one the fragment took. A refusal of the markdown alone is answered as it
	// stands, as a new document's upload and the round trip answer it (textRefusalError); every
	// other failure is named the replacement's, unless it refuses a write too large to store, which
	// reaches its route in the bound's own words (wrapUnlessTooLarge).
	if err != nil && !(unchanged && errors.Is(err, websocket.ErrNoChanges)) {
		var refused *textRefusalError
		if errors.As(err, &refused) {
			return "", refused.error
		}
		return "", wrapUnlessTooLarge(err, "replace live document")
	}
	// A person's deletion of an answered ask's block in the browser that no settlement has
	// versioned is in the tree this write read already, so the drop above does not see it, and the
	// upload's version lists the uploader alone and clears the room's pending authors, which name
	// that person: it is held as that person's removal before the version is written, as the
	// settlement this version stands in for holds it (holdRoomRemovals).
	if roomRead != nil {
		tx, _ := txFromContext(ctx)
		authors, err := pendingRoomAuthors(ctx, tx, artifactID, joinedLiveWrite(ctx, artifactID))
		if err == nil {
			err = holdRoomRemovals(ctx, tx, artifactID, roomRead, authors)
		}
		if err != nil {
			return "", err
		}
	}
	// The parse read its markdown back already, to refuse a document that reads back otherwise;
	// the rest of the request reads the rendering through that parse rather than making a second
	// one of it (Ledger.ReadBackOf).
	ledgerFrom(ctx).wroteReadBack(artifactID, read)
	return canonical, nil
}

// anchorKinds names, for a person, each mark type an open anchor carries (openAnchoredMarks).
var anchorKinds = map[string]string{
	string(MarkAsk):        "ask",
	string(MarkComment):    "comment",
	string(MarkSuggestion): "suggestion",
}

// reanchorError is an upload's refusal to put an open anchor back, causes being the finder's or the
// mark writer's refusal, and, where every occurrence of the quote refuses the mark, one refusal an
// occurrence, nearest first. A mark the schema allows nowhere the anchor's quote now stands
// (pmdoc.MarkNotAllowedError) is the caller's markdown to fix: ErrInvalidMarkdown, naming the
// anchor's kind and quote, each kind of place its text landed and how many such places, the kinds
// in the order of their first occurrence, so the nearest comes first, and the two ways
// out, holding no cause it wraps, so no route reads it as a document outside its schema. The count
// is what keeps one pass over the markdown enough: a quote left in two code blocks says so, rather
// than reading as one code block and refusing the upload again once its author has moved the first.
// Any other cause, or a mark type no open anchor carries, is a fault of the stored anchor or of
// the server: a plain ErrDocSchema, which the routes answer 500 and log, and never a stored
// document to repair, since the scratch document no peer can reach holds nothing but the caller's
// target.
func reanchorError(mark anchoredMark, causes ...error) error {
	kind, named := anchorKinds[mark.markType]
	places := make([]refusedPlace, 0, len(causes))
	for _, cause := range causes {
		var notAllowed *pmdoc.MarkNotAllowedError
		if !named || !errors.As(cause, &notAllowed) {
			return fmt.Errorf("%w: re-anchor %s %s: %v", ErrDocSchema, mark.markType, mark.anchor.MarkID, errors.Join(causes...))
		}
		place := notAllowed.Place()
		if index := slices.IndexFunc(places, func(seen refusedPlace) bool { return seen.singular == place }); index >= 0 {
			if !slices.Contains(places[index].at, notAllowed.At) {
				places[index].at = append(places[index].at, notAllowed.At)
			}
			continue
		}
		places = append(places, refusedPlace{singular: place, plural: notAllowed.PlacePlural(), at: []int{notAllowed.At}})
	}
	them, distinct := "it", 0
	for _, place := range places {
		distinct += len(place.at)
	}
	if distinct > 1 {
		them = "them"
	}
	counted := make([]string, len(places))
	for index, place := range places {
		counted[index] = place.String()
	}
	return fmt.Errorf("%w: the open %s anchored on %q would land in %s, where its mark is not allowed, and the upload leaves its quote nowhere it may stand; move that text out of %s, or resolve the %s first",
		ErrInvalidMarkdown, kind, mark.anchor.Quote, placeList(counted), them, kind)
}

// refusedPlace is one kind of place an upload left an anchor's quote where its mark is not allowed,
// with where each such place begins (pmdoc.MarkNotAllowedError.At): a quote left in two code blocks
// is one refusedPlace holding two, so the refusal says "two code blocks" and its author moves both
// out in one pass over the markdown, while two occurrences in one code block are one place. singular
// and plural are pmdoc.MarkNotAllowedError's words for the place, the plural empty where the schema
// holds one place of the kind at most.
type refusedPlace struct {
	singular string
	plural   string
	at       []int
}

// String names the place as a person counts it: "a code block" for one, "two code blocks" for two,
// and "the front matter" always, since a document inside the schema holds one.
func (p refusedPlace) String() string {
	count := len(p.at)
	if count < 2 || p.plural == "" {
		return p.singular
	}
	if count < len(spelledCounts) {
		return spelledCounts[count] + " " + p.plural
	}
	return strconv.Itoa(count) + " " + p.plural
}

// spelledCounts are the counts a person reads as a word before a place ("two code blocks"); past
// them the digits read better, and a quote standing in that many places is past counting at a
// glance anyway.
var spelledCounts = [...]string{2: "two", 3: "three", 4: "four", 5: "five", 6: "six", 7: "seven", 8: "eight", 9: "nine", 10: "ten"}

// placeList reads the places a refused anchor's quote stands as a person says them: "a code
// block", "the front matter and two code blocks".
func placeList(places []string) string {
	if len(places) < 2 {
		return strings.Join(places, "")
	}
	return strings.Join(places[:len(places)-1], ", ") + " and " + places[len(places)-1]
}

// personScopeKey marks the context of a write whose request credential holds the person scope
// (WithPersonScope).
type personScopeKey struct{}

// WithPersonScope marks ctx, a document write's context, as a write whose request credential
// holds the person scope, so the write is the person's own (writtenByPerson). A write route records
// a bearer's write as the session the bearer names (api's bearerSessionActor) and drops the
// credential from that actor, so a person's own token and an agent's token give one actor shape:
// only the route, which still holds the credential, can say which it was.
func WithPersonScope(ctx context.Context) context.Context {
	return context.WithValue(ctx, personScopeKey{}, true)
}

// writtenByPerson reports whether a write is a person's own: its actor is a person (kind user: a
// signed-in person at a browser, since a write route records every bearer as a session), or its
// route marked it as the write of a credential holding the person scope (WithPersonScope). Every
// other writer - an agent's session, a pod's service account, the deployment's shared token -
// holds no person scope, and may not take an answered ask's block out of a document
// (refuseDroppedAnsweredAsks).
func writtenByPerson(ctx context.Context, actor model.Actor) bool {
	if actor.Kind == "user" {
		return true
	}
	marked, _ := ctx.Value(personScopeKey{}).(bool)
	return marked
}

// refuseDroppedAskBlocks refuses a write whose result holds no block for an open ask of the
// document: a question a person can still answer is not lost to a write. This is the
// whole-document reading - every open ask row whose block the written tree does not hold - and it
// serves the writers that replace the document whole, an upload repairing one (ReplaceText) and a
// rebuild (RebuildDocument), where every open ask row of the document is that write's own. Those
// two call it directly and nothing gates it: the tree they hand it is the whole document they
// write, so no set of dropped blocks narrows what it reads. An edit batch is held to its own
// blocks instead (refuseBatchDroppedAskBlocks), which the gate of that route, droppedAskBlocks,
// narrows to the blocks the batch dropped itself. A person's own editor is held to neither:
// settlement retracts the open ask of a block that leaves the document there, and records the
// person's removal of an answered one (holdRoomRemovals).
//
// by is who writes it (dropperOf). A write that is not a person's own is refused for an answered
// ask too, whose block the document's block index held and the written tree does not hold as an
// ask block (refuseDroppedAnsweredAsks). The refusal is ErrInvalidAskBlock for an open ask, which
// comes first, and ErrAnsweredAskKept for an answered one. A person's own write is taken, and
// records as that person's removal each answered ask whose block the document's block index held
// and the written tree does not (holdRemovals). The index is what the document held before this
// write, so an ask whose block an earlier write took out is neither refused to an agent nor a
// removal of a person's.
func (s *Service) refuseDroppedAskBlocks(ctx context.Context, artifactID string, target *pmdoc.Node, by dropper) error {
	q := s.queryFrom(ctx)
	open, err := s.openAskBlocks(ctx, artifactID)
	if err != nil {
		return err
	}
	held := openAskBlockIDs(target)
	for id := range held {
		delete(open, id)
	}
	if err := refuseLostAskBlocks(open); err != nil {
		return &ErrInvalidAskBlock{Reason: err}
	}
	return answerDroppedAnsweredAsks(ctx, q, artifactID, target, func(blockID string) bool {
		_, kept := held[blockID]
		return !kept
	}, by, true)
}

// refuseBatchDroppedAskBlocks refuses an edit batch for the open asks of the blocks the batch
// dropped itself, dropped being its gate's own set (droppedAskBlocks). This is the edit route's
// reading (ApplyOps, applyOpsUnconditional): a document can carry an open ask row whose block went
// before this batch ran, and a batch that did not touch that block is not the write that lost it,
// so refusing on it would name the caller a block they never wrote, with advice they cannot act
// on. A batch that is not a person's own (by, dropperOf) is refused for the answered asks of
// those blocks too, after, the tree the batch leaves, being what tells a retyped block from a
// removed one (refuseDroppedAnsweredAsks); a person's own batch records each as that person's
// removal (holdRemovals).
func (s *Service) refuseBatchDroppedAskBlocks(ctx context.Context, artifactID string, dropped map[string]struct{}, after *pmdoc.Node, by dropper) error {
	q := s.queryFrom(ctx)
	open, err := s.openAskBlocks(ctx, artifactID)
	if err != nil {
		return err
	}
	for id := range open {
		if _, batch := dropped[id]; !batch {
			delete(open, id)
		}
	}
	if err := refuseLostAskBlocks(open); err != nil {
		return &ErrInvalidAskBlock{Reason: err}
	}
	return answerDroppedAnsweredAsks(ctx, q, artifactID, after, droppedBlock(dropped), by, false)
}

// droppedBlock answers whether a block is among dropped, the ask blocks a write dropped itself
// (droppedAskBlocks).
func droppedBlock(dropped map[string]struct{}) func(blockID string) bool {
	return func(blockID string) bool {
		_, lost := dropped[blockID]
		return lost
	}
}

// openAskBlocks is the block id of each open ask of the document.
func (s *Service) openAskBlocks(ctx context.Context, artifactID string) (map[string]struct{}, error) {
	rows, err := s.queryFrom(ctx).Query(ctx, `
		select block_id from asks
		where block_artifact_id = $1 and state = 'open' and block_id is not null
	`, artifactID)
	if err != nil {
		return nil, fmt.Errorf("read open ask blocks: %w", err)
	}
	defer rows.Close()
	open := map[string]struct{}{}
	for rows.Next() {
		var blockID string
		if err := rows.Scan(&blockID); err != nil {
			return nil, fmt.Errorf("scan open ask block: %w", err)
		}
		open[blockID] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read open ask blocks: %w", err)
	}
	return open, nil
}

// refuseLostAskBlocks names the blocks a write loses whose asks are open, or nil where it loses
// none, and says what to do before the write.
func refuseLostAskBlocks(lost map[string]struct{}) error {
	if len(lost) == 0 {
		return nil
	}
	blockIDs := make([]string, 0, len(lost))
	for blockID := range lost {
		blockIDs = append(blockIDs, blockID)
	}
	sort.Strings(blockIDs)
	if len(blockIDs) == 1 {
		return fmt.Errorf(
			"this write removes the open ask block %s, whose question a person can still answer; "+
				"answer or resolve its ask, or remove the block in the document editor, before this write",
			blockIDs[0],
		)
	}
	return fmt.Errorf(
		"this write removes the open ask blocks %s, whose questions a person can still answer; "+
			"answer or resolve each ask, or remove the blocks in the document editor, before this write",
		strings.Join(blockIDs, ", "),
	)
}

// ErrAnsweredAskKept refuses a write that is not a person's own (writtenByPerson) when it would
// take the block of an answered ask out of its document, or retype that block: a person's answered
// decision stays in the document they decided it in, and only a person's own write moves it.
// Nothing of the write is written.
type ErrAnsweredAskKept struct {
	// Asks are the answered asks the write would lose, in the order of their block ids.
	Asks []KeptAsk
}

// KeptAsk is one answered ask a refused write would lose: Ask, the address of its node
// (`dispatch://KEY/ask/<id>`); Question, its question as its row holds it; Block, the address of
// its block; and RetypedTo, the type the write gives that block, or "" for a write that removes it.
type KeptAsk struct {
	Ask, Question, Block, RetypedTo string
}

func (e *ErrAnsweredAskKept) Error() string {
	refusals := make([]string, len(e.Asks))
	for index, ask := range e.Asks {
		if ask.RetypedTo != "" {
			refusals[index] = fmt.Sprintf("ask %s, asking %q, is answered; an agent cannot retype its ask block %s to %s",
				ask.Ask, ask.Question, ask.Block, ask.RetypedTo)
			continue
		}
		refusals[index] = fmt.Sprintf("ask %s, asking %q, is answered; an agent cannot remove its ask block %s from this document",
			ask.Ask, ask.Question, ask.Block)
	}
	return strings.Join(refusals, ". ")
}

// refuseDroppedAnsweredAsks refuses a write that is not a person's own with ErrAnsweredAskKept for
// each answered ask of the document whose block the write loses, or answers nil where it loses
// none. lost answers whether the write loses the block of one id. after is the tree the write
// leaves: one that still holds a block under that id, as another type, is a write that retyped the
// block, and the refusal says so. standing narrows it to the asks whose block the document's block
// index holds as an ask block, as it narrows a person's removals (answerDroppedAnsweredAsks), for a
// write that replaces the document whole: an answered ask whose block a person removed earlier, or
// one the decisions step's restore still owes, is no block this write drops. The asks are read
// with their document's address, in the one statement, so the refusal names each ask's node and
// its block's address and quotes its question.
func refuseDroppedAnsweredAsks(ctx context.Context, q Queryer, artifactID string, after *pmdoc.Node, lost func(blockID string) bool, standing bool) error {
	rows, err := q.Query(ctx, `
		select k.id::text, k.block_id, k.question, k.issue_key,
		       d.issue_key, coalesce(d.project_key, ''), d.session_id, d.slug, d.kind, d.is_primary
		from asks k
		join artifacts d on d.id = k.block_artifact_id
		where k.block_artifact_id = $1 and k.state = 'answered' and k.block_id is not null
		  and (not $2 or exists (
			select 1 from document_blocks b
			where b.artifact_id = k.block_artifact_id and b.block_id = k.block_id and b.type = any($3::text[])))
		order by k.block_id
	`, artifactID, standing, pmdoc.WaitingTypes())
	if err != nil {
		return fmt.Errorf("read answered ask blocks: %w", err)
	}
	defer rows.Close()
	var kept []KeptAsk
	var blockIDs []string
	for rows.Next() {
		var askID, blockID, question, project, slug, kind string
		var askIssue, documentIssue, session *string
		var primary bool
		if err := rows.Scan(&askID, &blockID, &question, &askIssue, &documentIssue, &project, &session, &slug, &kind, &primary); err != nil {
			return fmt.Errorf("scan answered ask block: %w", err)
		}
		if !lost(blockID) {
			continue
		}
		ask := text.Ref{Project: project, Document: slug, ID: askID}
		if askIssue != nil {
			ask.IssueKey = *askIssue
		}
		kept = append(kept, KeptAsk{
			Ask:      refs.AskRef(ask),
			Question: question,
			Block:    refs.BlockRef(refs.ArtifactRef(documentIssue, project, session, slug, kind, primary), blockID),
		})
		blockIDs = append(blockIDs, blockID)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read answered ask blocks: %w", err)
	}
	if len(kept) == 0 {
		return nil
	}
	retyped := make(map[string]string, len(blockIDs))
	for _, blockID := range blockIDs {
		retyped[blockID] = ""
	}
	pmdoc.Walk(after, func(node *pmdoc.Node) bool {
		id := node.ID()
		if held, wanted := retyped[id]; wanted && held == "" && !pmdoc.TypeWaitsOnPerson(node.Type) {
			retyped[id] = node.Type
		}
		return true
	})
	for index, blockID := range blockIDs {
		kept[index].RetypedTo = retyped[blockID]
	}
	return &ErrAnsweredAskKept{Asks: kept}
}

// droppedAskBlocks is each ask block before held that after does not, which is what a batch owes
// the asks table a read for: the question of a block the edit's result no longer holds may be one
// a person can still answer (refuseBatchDroppedAskBlocks). Both trees are already in hand, so a
// batch that drops none answers from memory and sends no statement. An ask block carrying no id is
// passed over, as the open asks are read by block id and no row can point at none.
func droppedAskBlocks(before, after *pmdoc.Node) map[string]struct{} {
	kept := openAskBlockIDs(after)
	var dropped map[string]struct{}
	pmdoc.WalkAskBlocks(before, func(id string) {
		if id == "" {
			return
		}
		if _, held := kept[id]; held {
			return
		}
		if dropped == nil {
			dropped = map[string]struct{}{}
		}
		dropped[id] = struct{}{}
	})
	return dropped
}

// Text returns the rendered document the caller sees (readDocument).
func (s *Service) Text(ctx context.Context, artifactID string) (string, error) {
	read, tree, err := s.readDocument(ctx, artifactID)
	switch {
	case err != nil:
		return "", err
	case read != nil:
		return read.markdown, nil
	case tree == nil:
		return "", nil
	}
	return documentMarkdown(tree)
}

// TextWithToken returns canonical markdown and a token over its full Proof tree,
// including inline marks that canonical Markdown does not render. It answers the markdown and
// the token the document's latest version stored, without reading the document, where that
// version is still the document's state (storedText); otherwise it reads the document and
// renders it.
func (s *Service) TextWithToken(ctx context.Context, artifactID string) (string, string, error) {
	markdown, token, served, err := s.storedText(ctx, artifactID)
	if err != nil || served {
		return markdown, token, err
	}
	read, tree, err := s.readDocument(ctx, artifactID)
	switch {
	case err != nil:
		return "", "", err
	case read != nil:
		return read.markdown, read.token, nil
	case tree == nil:
		return "", "", nil
	}
	return renderTokenTree(tree)
}

// readDocument is the document the caller sees, read without loading or writing its room, so it
// also reads a closed issue's document: the tree of the calling transaction's fork or of the
// resident room, or of the stored document when that room is behind the stored head (heldTree),
// else the rendering of the stored document (coldRead), or the stored document's tree where the
// rendering does not take it. A document with no stored state has neither, and no error.
func (s *Service) readDocument(ctx context.Context, artifactID string) (*documentRead, *pmdoc.Node, error) {
	tree, held, err := s.heldTree(ctx, artifactID)
	if err != nil || held {
		return nil, tree, err
	}
	return s.coldRead(ctx, artifactID)
}

// heldTree is the tree of the document where this server holds it, once a failed room's recovery
// is done: the calling transaction's fork's when it has one (joinRead), else the resident room's,
// as of one moment (liveTree). held is false where neither holds it. It is older than neither the
// stored head, read after joinRead and before the room (readStoredHead), nor the room: a resident
// room behind that head - another process stored an update its catch-up has not applied yet - is
// read as the stored document merged with the updates only that room holds (storedWithUpdates),
// which does not fail the room, sound and only behind; the read waits for no catch-up. The merge
// is what keeps such a read from going backwards: the stored document at that head is missing the
// room's own update whose append is still in flight, and no read takes back text the room has
// already sent its browsers.
func (s *Service) heldTree(ctx context.Context, artifactID string) (tree *pmdoc.Node, held bool, err error) {
	if err := s.awaitRoomRecovery(ctx, artifactID); err != nil {
		return nil, false, err
	}
	fork, err := s.joinRead(ctx, artifactID)
	if err != nil {
		return nil, false, err
	}
	if fork != nil {
		tree, err := s.readForkTree(fork)
		return tree.Node(), true, err
	}
	live := s.srv.GetDoc(artifactID)
	if live == nil {
		return nil, false, nil
	}
	head, err := s.readStoredHead(ctx, artifactID)
	if err != nil {
		return nil, false, err
	}
	if !s.roomHoldsHead(live, head) {
		unstored, err := s.unstoredShare(artifactID, live)
		if err != nil {
			return nil, false, err
		}
		tree, err := s.storedWithUpdates(ctx, artifactID, unstored)
		return tree, true, err
	}
	tree, err = s.liveTree(artifactID, live)
	return tree, true, err
}

// loadTree is the tree of the document a socket's admission check reads (heldTree, else the stored
// document decoded), with the durable state it decoded the document from, nil when this server
// holds the document. A durable history that does not decode is ErrDocumentUnloadable and fails
// the room, as ygo's own load of it would.
func (s *Service) loadTree(ctx context.Context, artifactID string) (*pmdoc.Node, *persistence.LoadResult, error) {
	tree, held, err := s.heldTree(ctx, artifactID)
	if err != nil || held {
		return tree, nil, err
	}
	loaded, err := s.persistence.Load(ctx, artifactID)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, nil, err
		}
		s.failRoom(artifactID, err)
		return nil, nil, fmt.Errorf("%w: %w", ErrServiceUnavailable, err)
	}
	if len(loaded.Update) == 0 {
		return nil, &loaded, nil
	}
	doc := newDocumentCopy()
	if err := decodeStoredState(doc, loaded.Update); err != nil {
		// The room carries the decode failure as its cause, which a reader that meets the
		// failed room answers as DOC_SERVICE_UNAVAILABLE; this read met the history itself.
		s.failRoom(artifactID, fmt.Errorf("decode live document: %w", err))
		return nil, nil, fmt.Errorf("%w: decode live document: %w", ErrDocumentUnloadable, err)
	}
	tree, err = treeOf(doc)
	return tree, &loaded, err
}

func renderTokenTree(tree *pmdoc.Node) (string, string, error) {
	markdown, err := documentMarkdown(tree)
	if err != nil {
		return "", "", err
	}
	token, err := nodeToken(tree)
	if err != nil {
		return "", "", err
	}
	return markdown, token, nil
}

// Blocks returns each stamped block and its byte range in canonical markdown.
func (s *Service) Blocks(ctx context.Context, artifactID string) ([]model.ArtifactBlock, error) {
	_, blocks, err := s.TextWithBlocks(ctx, artifactID)
	return blocks, err
}

// TextWithBlocks renders the document the caller sees (readDocument) once and returns its
// canonical markdown beside the blocks whose byte ranges index into it. The blocks are the
// caller's own: it may write into them (References).
func (s *Service) TextWithBlocks(ctx context.Context, artifactID string) (string, []model.ArtifactBlock, error) {
	read, tree, err := s.readDocument(ctx, artifactID)
	switch {
	case err != nil:
		return "", nil, err
	case read != nil:
		return read.markdown, slices.Clone(read.blocks), nil
	case tree == nil:
		return "", nil, nil
	}
	return documentBlocks(tree)
}

// TextWithTokenAndBlocks renders the document the caller sees (readDocument) once and returns its
// canonical markdown, its whole-document token and the blocks whose byte ranges index into it,
// all from that one rendering. A write that lands between two reads cannot leave the blocks
// indexing markdown they were not computed over, which two reads allow. The blocks are the
// caller's own, as TextWithBlocks hands them out. A tree holding a value the document token
// cannot encode is the error TextWithToken gives for it, since this read answers that token.
func (s *Service) TextWithTokenAndBlocks(ctx context.Context, artifactID string) (string, string, []model.ArtifactBlock, error) {
	read, tree, err := s.readDocument(ctx, artifactID)
	switch {
	case err != nil:
		return "", "", nil, err
	case read != nil:
		return read.markdown, read.token, slices.Clone(read.blocks), nil
	case tree == nil:
		return "", "", nil, nil
	}
	rendered, err := renderDocumentTree(tree)
	if err != nil {
		return "", "", nil, err
	}
	if rendered.tokenErr != nil {
		return "", "", nil, rendered.tokenErr
	}
	return rendered.markdown, rendered.token, rendered.blocks, nil
}

// documentBlocks renders tree once into its canonical markdown and the blocks whose byte ranges
// index into it, each with its token and, for a table, the blocks it holds and its rows. It leaves
// out the document's token, which none of its callers reads.
func documentBlocks(tree *pmdoc.Node) (string, []model.ArtifactBlock, error) {
	rendered, err := renderDocumentTree(tree)
	if err != nil {
		return "", nil, err
	}
	return rendered.markdown, rendered.blocks, nil
}

// versionBlockIDNamespace is the namespace of the ids VersionRenderingBlocks mints. It means
// nothing of its own: it only keeps those ids apart from every other name-based id.
var versionBlockIDNamespace = uuid.MustParse("3bd9c1cc-463e-4926-b80f-547a64560898")

// VersionRenderingBlocks is every block of a stored document version, read from that version's
// own markdown rather than the live tree: the version parsed as a rendering with a block-id mint of
// its own (pmdoc.ParseRenderingWithBlockIDs), then rendered once into its markdown and its blocks
// (documentBlocks). The markdown it answers is that rendering, which the blocks' byte ranges index.
// A block whose stored text names its id keeps it, and only a typed block's opening line can name
// one. The mint names the id of every other block from the stored text: its n-th id, n from 0, is
// the name-based UUID (RFC 9562 section 5.5, under versionBlockIDNamespace) of stored's hex
// SHA-256, a line feed and n. So one stored text gives each block the same id on each read, and
// two different stored texts mint different ids. That is what lets an unchanged version's JSON
// with include=blocks keep the same bytes on each read, which api's conditional-read layer answers
// 304 (conditional_reads.go); a new random id on each read would move those bytes every time. The
// mint is the call's own, so reads on other goroutines share nothing, and n grows on each call, so
// it never answers one id twice and ensureBlockIDs, which asks again on a duplicate, gets a new
// one. No id it mints is one a reader knows from elsewhere: a reader that names an untyped block
// gives it an id from a record of its own (api's blocksAtTheCut, for a read of a document at a
// past time, since the live document holds the present only). A version holding an element this
// build does not know is a NewerContentError, any other refusal an OutsideSchemaError
// (documentSchemaError).
func VersionRenderingBlocks(stored string) (string, []model.ArtifactBlock, error) {
	sum := sha256.Sum256([]byte(stored))
	const prefix = 2*sha256.Size + 1
	name := make([]byte, prefix, prefix+20)
	hex.Encode(name, sum[:])
	name[prefix-1] = '\n'
	n := 0
	mint := func() string {
		name = strconv.AppendInt(name[:prefix], int64(n), 10)
		n++
		return uuid.NewSHA1(versionBlockIDNamespace, name).String()
	}
	tree, err := pmdoc.ParseRenderingWithBlockIDs(stored, mint)
	if err != nil {
		return "", nil, documentSchemaError(err)
	}
	return documentBlocks(tree)
}

// VersionBlocks is the typed blocks of a stored document version (VersionRenderingBlocks), with
// the rendering their byte ranges index; it is stored unless a renderer before this build's wrote
// the version otherwise. Only typed blocks are listed, because only a typed block has the same id
// in every read of the version and in every later version that keeps it: an untyped block's id
// is named from the version's text and its place (VersionRenderingBlocks), so it is the same in
// each read of one version and moves with any other change of the text.
func VersionBlocks(stored string) (string, []model.ArtifactBlock, error) {
	markdown, blocks, err := VersionRenderingBlocks(stored)
	if err != nil {
		return "", nil, err
	}
	typed := slices.DeleteFunc(blocks, func(block model.ArtifactBlock) bool {
		return !pmdoc.IsTypedBlock(block.Type)
	})
	return markdown, typed, nil
}

// renderDocumentTree validates tree once, refusing it as pmdoc.TableRows does, and reads it
// thereafter without validating it again: its markdown, its blocks and its document token come
// from that one reading.
func renderDocumentTree(tree *pmdoc.Node) (renderedDocument, error) {
	valid, err := pmdoc.ValidateDocument(tree, "TableRows")
	if err != nil {
		return renderedDocument{}, documentSchemaError(err)
	}
	rows, err := valid.TableRows()
	if err != nil {
		return renderedDocument{}, documentSchemaError(err)
	}
	return renderedBlocks(valid, rows)
}

// renderedDocument is a tree rendered (renderedBlocks): its canonical markdown, its blocks, and
// its document token beside the error that refused that token. A tree holding a value no token can
// encode outside every block still renders, so the document token's error is the caller's to
// weigh rather than the rendering's.
type renderedDocument struct {
	markdown string
	blocks   []model.ArtifactBlock
	token    string
	tokenErr error
}

// renderedBlocks is documentBlocks with each table's rows already listed (pmdoc.TableRows), and the
// document's token, from the same one encoding of the tree as its blocks' tokens (documentTokens).
// It reads tree, validated once by its caller, without validating it again: its descendants, its
// tokens and its rendering (pmdoc.ValidDocument). A table block carries the rows of the table its
// id addresses: where two tables carry one id, the first in document order, the one an edit naming
// that id changes. Its error is a block token's or the rendering's, never the document token's,
// which is tokenErr.
func renderedBlocks(tree pmdoc.ValidDocument, rows map[string][]pmdoc.TableRow) (renderedDocument, error) {
	tableDescendants, err := tree.TableDescendantIDs()
	if err != nil {
		return renderedDocument{}, documentSchemaError(err)
	}
	tokens := documentTokens(tree)
	if tokens.blocksErr != nil {
		return renderedDocument{}, documentSchemaError(tokens.blocksErr)
	}
	markdown, offsets, err := tree.RenderWithBlockOffsets()
	countDocumentRender(markdown)
	if err != nil {
		return renderedDocument{}, documentSchemaError(err)
	}
	tables := make(map[string]*model.BlockTable, len(rows))
	blocks := make([]model.ArtifactBlock, len(offsets))
	for index, offset := range offsets {
		blocks[index] = model.ArtifactBlock{
			ID:            offset.ID,
			Type:          offset.Type,
			From:          offset.From,
			To:            offset.To,
			Token:         tokens.blocks[offset.ID],
			Attributes:    offset.Attributes,
			DescendantIDs: tableDescendants[offset.ID],
		}
		if offset.Type != "table" {
			continue
		}
		table, listed := tables[offset.ID]
		if !listed {
			table = blockTable(rows[offset.ID])
			tables[offset.ID] = table
		}
		blocks[index].Table = table
	}
	return renderedDocument{markdown: markdown, blocks: blocks, token: tokens.document, tokenErr: tokens.documentErr}, nil
}

// blockTable is a table's rows as the API carries them.
func blockTable(rows []pmdoc.TableRow) *model.BlockTable {
	table := &model.BlockTable{Rows: make([]model.BlockTableRow, len(rows))}
	for index, row := range rows {
		cells := make([]model.BlockTableCell, len(row.Cells))
		for column, cell := range row.Cells {
			cells[column] = model.BlockTableCell(cell)
		}
		table.Rows[index] = model.BlockTableRow{ID: row.ID, Index: row.Index, Cells: cells}
	}
	return table
}

// BlockPath is where the block carrying blockID stands in the document the caller sees
// (readDocument): pmdoc.ErrTargetNotFound when no block carries it, a document with no state
// included.
func (s *Service) BlockPath(ctx context.Context, artifactID, blockID string) (model.BlockPath, error) {
	read, tree, err := s.readDocument(ctx, artifactID)
	if err != nil {
		return model.BlockPath{}, err
	}
	if read != nil {
		path, ok := read.paths[blockID]
		if !ok {
			return model.BlockPath{}, fmt.Errorf("%w: block %q", pmdoc.ErrTargetNotFound, blockID)
		}
		return modelBlockPath(path), nil
	}
	if tree == nil {
		return model.BlockPath{}, fmt.Errorf("%w: block %q", pmdoc.ErrTargetNotFound, blockID)
	}
	path, err := pmdoc.BlockPathOf(tree, blockID)
	if err != nil {
		return model.BlockPath{}, err
	}
	return modelBlockPath(path), nil
}

// modelBlockPath is path as the API carries it, in entries of its own. Its table position's row,
// column, header and cells are shared with path, which pmdoc.BlockPathsAndTableRows shares across a table's paths and
// the read cache across every read of one stored head (documentRead); nothing writes them.
func modelBlockPath(path pmdoc.BlockPath) model.BlockPath {
	out := model.BlockPath{ID: path.ID, Type: path.Type, Path: make([]model.BlockPathEntry, len(path.Path))}
	for index, entry := range path.Path {
		out.Path[index] = model.BlockPathEntry(entry)
	}
	if path.Table != nil {
		table := model.TablePosition(*path.Table)
		out.Table = &table
	}
	return out
}

// JoinWrite takes the calling transaction's write to artifactID (joinLiveWrite) and changes
// nothing: it has every other process holding a room of the document store that room's updates
// (flushOtherRooms), takes the document owner's advisory lock and then its writer slot, and
// leaves the transaction's later document calls to find the write already open.
//
// It is where a transaction that reads the document under its advisory lock before it writes
// joins its write: a comment or an ask anchored to a mark the document already holds
// (api/anchors.go, resolveAnchor's mark_id branch), which verifies the mark, joins the write,
// pins the version its anchor names, and, for a comment, writes the comment's margin record into
// the same transaction after that (VerifyMark, JoinWrite, SnapshotVersion, ProjectMark - that
// order).
//
// The join comes after VerifyMark, not before it: VerifyMark waits for a mark whose append is
// still in flight and re-reads the document on each of the room's updates (marks.go), and a
// write joined before it would have the first of those reads take the fork under the document's
// advisory lock (readFork, headUnderDocumentLock) and freeze it, so the wait would read the same
// frozen tree while holding the lock the awaited append waits on.
//
// It comes before SnapshotVersion because that is the first call that takes the lock. Without
// the join the version's capture takes it with no write joined (captureLiveTextAndAuthors,
// headUnderDocumentLock), and the transaction's first join - a comment's margin write
// (applyMargin), or nothing at all on an ask, which pins its version over rooms that were never
// asked to store - then asks for the flush while the transaction holds the lock every other
// process's append waits on, so the flush is skipped and the other process's room is never stored
// (roomQueries.ask). The quote branch needs no call: MarkQuote joins the write before anything
// takes the lock.
//
// The write it opens is a write like any other - it waits for the transaction holding the slot,
// refuses a failed room and a shutting-down document - and it records what the read beside that
// owner lock answered (lockArtifactOwner, liveWrite.ownerClosed), which is what sends a comment's
// anchor on a closed issue down the cold fork (closedIssueCommentMark).
func (s *Service) JoinWrite(ctx context.Context, artifactID string) error {
	if s.shuttingDown(artifactID) {
		return ErrServiceUnavailable
	}
	if _, joined := txFromContext(ctx); !joined {
		return errUnjoined
	}
	_, err := s.joinLiveWrite(ctx, ledgerFrom(ctx), artifactID)
	return err
}

// SnapshotVersion returns the current immutable version, adding an unnamed version only when the
// live content has changed since the previous one. The version a comment's anchor is pinned to
// under WithCommentMarks is taken on a closed issue's document too. A retired document
// (RetireDocument), read under the owner's lock the version write takes, is given no version: the
// write is refused with a RetiredDocumentError (retiredWriteRefusal).
func (s *Service) SnapshotVersion(ctx context.Context, artifactID string, actor model.Actor) (VersionResult, error) {
	return s.snapshotVersion(ctx, artifactID, actor, false, decisionStepCases{})
}

// SettleVersion is SnapshotVersion written as the document's settlement writes its version
// (settlement.commitVersion), inside the caller's joined transaction and under the owner lock it
// holds: the version moves the open approval request as a settlement's does, keeping it with the
// person where it holds the text that person was asked about (MoveApprovalAsk's bySettlement,
// restoresApprovedText): byte for byte, or, where another renderer version stored that text or
// none stamped it, as stored text this build reads as the version's text (readsAs);
// on a closed issue it moves no request and carries no approval
// (versionWrite.closedIssue); and it opens, moves or deletes the edit notice as a settlement's
// version does (settledEditNotice). Under a context its caller marked as a comment's writes
// (WithCommentMarks) it runs owner-verified, so a closed issue's document takes it. It writes the
// version in the caller's transaction, after that transaction's own writes to the document, so
// every store built from the latest version - the block index and its block texts, the mentions'
// excerpts, and document_search and the issue's search vector, which the version's insert
// triggers - holds the document as those writes leave it when the transaction commits, where the
// settlement those writes arm would write the same version a settle delay later.
//
// It is that same version. The settlement versions the document when an update since the latest
// version changed its content and the latest version does not hold the rendering
// (latestVersionRow.holds: byte for byte, or, for a version another renderer version wrote or
// none stamped, as markdown this build reads as that rendering); a snapshot when the latest
// version does not hold the rendering and, where this renderer version wrote that version, an
// update since changed the content or its markdown does not read as the rendering
// (snapshotVersion). For a transaction that changed the content itself, both rules come to the
// latest version not holding the rendering. A renderer change alone writes no version under
// either rule, since the latest version holds the same tree in another renderer version's
// spelling (TestSettlementWritesNoVersionForAnotherRendererVersionsSpellingOfTheSameTree).
// It names no version, and keeps no editor of a closed issue's
// (versionWrite.keptEditor): the version credits this transaction's writer, whose change it holds,
// so its credit is never only a kept editor (settlementVersionCredit.kept). Its approval move and
// carry are the ones the settlement's version of the same text would make. The settlement
// the transaction's writes armed still runs: it finds no content changed since this version
// (contentChangedSinceVersion) and writes none, and it keeps what this leaves to it - the block-id
// stamp, the ask blocks' repairs and the document's pending-settlement row, with the editor a
// closed issue keeps past it (clearSettlementPending).
func (s *Service) SettleVersion(ctx context.Context, artifactID string, actor model.Actor) (VersionResult, error) {
	return s.snapshotVersion(ctx, artifactID, actor, true, decisionStepCases{})
}

// snapshotVersion is SnapshotVersion, and SettleVersion where settles is set. steps names the
// phases of the decisions step whose own write the version is (versionWrite.steps): the step's own
// version write passes them (issueRestore.writeVersion), and every other caller the zero value.
func (s *Service) snapshotVersion(ctx context.Context, artifactID string, actor model.Actor, settles bool, steps decisionStepCases) (VersionResult, error) {
	ctx = commentMarkOperation(ctx)
	tx, joined := txFromContext(ctx)
	if !joined {
		return VersionResult{}, errUnjoined
	}
	rendered, capture, err := s.captureLiveTextAndAuthors(ctx, artifactID, nil)
	if err != nil {
		return VersionResult{}, err
	}
	latest, err := latestVersion(ctx, tx, artifactID)
	if err != nil {
		return VersionResult{}, err
	}
	if latest.holds(rendered.markdown) {
		return VersionResult{Version: latest.Version}, nil
	}
	// A latest version another renderer version wrote holds that renderer's spelling of the
	// document: during a release two builds serve one database, and a renderer change
	// (pmdoc.RendererVersion) leaves every version stored before it in the spelling it had. Such a
	// version, and one no renderer version stamps, holds this rendering where its markdown reads as
	// it (holds, readsAs), whatever changed since, so an edit typed and undone after it writes no
	// version of a render change alone. A latest version this renderer version wrote holds it where
	// no update since changed the content (contentChangedSinceVersion), as settlement's test has
	// it, and its markdown reads as this rendering too, since an edit the room holds that its
	// persistence has not stored yet is in no update row. Either way the line feeds the two end in
	// do not count (pmdoc.SameRendering).
	if !pmdoc.OtherRenderer(latest.rendererVersion) {
		changed, err := contentChangedSinceVersion(ctx, tx, artifactID, latest.docUpdateVersion)
		if err != nil {
			return VersionResult{}, err
		}
		if !changed && readsAs(latest.markdown, rendered.markdown) {
			return VersionResult{Version: latest.Version}, nil
		}
	}
	mergeAuthor(capture.authors, actor)
	// The owner's lock holds the issue's state under this write, and a closed issue refuses it -
	// except the version a comment's anchor is pinned to, which a closed issue takes like the
	// comment itself (WithCommentMarks, commentMarkOperation above), and the version a comment's
	// delete settles, which a closed issue takes like the delete. A retired document is refused
	// whatever its issue.
	owner, open, err := lockArtifactOwner(ctx, tx, artifactID)
	if err != nil {
		return VersionResult{}, err
	}
	if err := retiredWriteRefusal(ctx, tx, artifactID, owner); err != nil {
		return VersionResult{}, err
	}
	if !open && !isOwnerVerified(ctx) {
		return VersionResult{}, ErrIssueClosed
	}
	// A person's deletion of an answered ask's block in the browser that no settlement has
	// versioned is in the room this version takes: it is held as the removal of the person among
	// the room's authors, as the settlement this version stands in for holds it, against the room
	// as the transaction read it before its own operations (holdRoomRemovals, roomReadTree).
	if err := holdRoomRemovals(ctx, tx, artifactID, roomReadTree(ctx, artifactID, rendered.tree), capture.roomAuthors()); err != nil {
		return VersionResult{}, err
	}
	closedIssue := settles && !open
	result, err := s.writeVersionTx(ctx, tx, artifactID, rendered, actor, &versionWrite{
		authors:          actorSlice(capture.authors),
		capture:          &capture,
		docUpdateVersion: rendered.head,
		steps:            steps, // kept for one release: decisions-step
		closedIssue:      closedIssue,
		settlement:       settles,
	})
	if err != nil {
		return VersionResult{}, err
	}
	if err := s.settledEditNotice(ctx, tx, artifactID, closedIssue, result.version.Number, actorSlice(capture.authors), capture.latest); err != nil {
		return VersionResult{}, err
	}
	return VersionResult{Version: result.version, Wrote: true, Changes: result.changes, Blocks: result.blocks}, nil
}

// readsAs reports whether stored, a version's markdown that any build may have rendered, reads as
// the document whose rendering is markdown: this build reads stored and renders it again
// (renderAgain, which counts the render), and the two are one rendering (pmdoc.SameRendering).
// It is the one rule a whole document is compared by; a fragment cut from one is compared by
// pmdoc.FragmentReadsAs.
func readsAs(stored, markdown string) bool {
	again, rendered := renderAgain(stored)
	return rendered && pmdoc.SameRendering(again, markdown)
}

// renderAgain is what this build renders stored, a version's markdown that any build may have
// rendered, as (pmdoc.RenderingOf), and false where stored reads as no document or its tree does
// not render. The render it makes is recorded as every render of a whole document is
// (countDocumentRender).
func renderAgain(stored string) (string, bool) {
	again, read, err := pmdoc.RenderingOf(stored)
	if read {
		countDocumentRender(again)
	}
	return again, err == nil
}

// holdsRendering reports whether stored, a version's markdown stamped stamp (renderer_version),
// holds rendering, the document as this build renders it: byte for byte, or, for a version another
// renderer version wrote or none stamped (pmdoc.OtherRenderer), as markdown this build reads as
// that rendering (readsAs). The read is made only for such a version and only once the bytes
// differ, so a version this renderer version wrote pays nothing for it.
func holdsRendering(stored string, stamp *int, rendering string) bool {
	return stored == rendering || pmdoc.OtherRenderer(stamp) && readsAs(stored, rendering)
}

// prevalidateLiveOperations performs database-backed table-anchor checks
// before the Yjs transaction, retaining the table-mark snapshots the
// transaction re-derives before it writes.
func (s *Service) prevalidateLiveOperations(ctx context.Context, artifactID string, ops []model.EditOp) ([]tableAnchorSnapshot, error) {
	tree, err := s.prevalidationTree(ctx, artifactID)
	if err != nil {
		return nil, err
	}
	return s.prevalidateOperations(ctx, artifactID, tree, ops)
}

// prevalidationTree is the tree a conditional edit's table check reads. The check waits on rows
// other transactions hold, so while the edit's write has not read the document it reads the
// document as it stands - the resident room's, else the stored document's - rather than taking the
// write's read (forkLive), which would fix the document the batch applies to before that wait: the
// write reads it once the check is done (applyLive), its precondition is checked there, and the
// transaction re-derives the table marks on it (verifyTableAnchorSnapshots). A write that has read
// the document already checks its fork.
func (s *Service) prevalidationTree(ctx context.Context, artifactID string) (*pmdoc.Node, error) {
	if write := joinedLiveWrite(ctx, artifactID); write == nil || write.fork != nil || len(write.updates) > 0 {
		return s.docTree(ctx, artifactID)
	}
	if live := s.srv.GetDoc(artifactID); live != nil {
		return s.liveTree(artifactID, live)
	}
	return s.storedTree(ctx, artifactID)
}

// tableAskAnchorsQuery and tableCommentAnchorsQuery read each row of their table that is
// anchored on the document bound to $1 and records one of the marks bound to $2. Each finds its
// rows through its table's anchor index (anchorTarget.anchoredOn), so the read goes by the
// document's anchors rather than by the table; the text of each is built once, as the edit
// validation's statements are. Their caller's doc says why they take no row lock
// (checkTableAnchorRows).
var (
	tableAskAnchorsQuery = `
		select id::text, anchor->>'mark_id', state
		from asks
		where ` + asksAnchorTarget.anchoredOn() + ` and anchor->>'mark_id' = any($2::text[])
	`
	tableCommentAnchorsQuery = `
		select id::text, anchor->>'mark_id', resolved
		from comments
		where ` + commentsAnchorTarget.anchoredOn() + ` and anchor->>'mark_id' = any($2::text[])
	`
)

// checkTableAnchorRows refuses a table edit that would remove a row or column holding an open
// ask's or an unresolved comment's anchor, reading those rows as they stand. It takes no row
// lock: the caller holds the document owner's lock (joinLiveWrite), and every writer of an
// anchored ask or comment - its transitions, resolution, reopening, anchor refresh - takes that
// lock first, so what this reads holds still until the edit commits.
func checkTableAnchorRows(ctx context.Context, tx pgx.Tx, artifactID string, snapshots []tableAnchorSnapshot) error {
	byMark := make(map[string]tableAnchorSnapshot)
	for _, snapshot := range snapshots {
		for _, markID := range snapshot.markIDs {
			byMark[markID] = snapshot
		}
	}
	if len(byMark) == 0 {
		return nil
	}
	markIDs := make([]string, 0, len(byMark))
	for markID := range byMark {
		markIDs = append(markIDs, markID)
	}
	sort.Strings(markIDs)
	seen := make(map[string]struct{}, len(markIDs))
	var active []string
	rows, err := tx.Query(ctx, tableAskAnchorsQuery, artifactID, markIDs)
	if err != nil {
		return fmt.Errorf("read table ask anchors: %w", err)
	}
	for rows.Next() {
		var id, markID, state string
		if err := rows.Scan(&id, &markID, &state); err != nil {
			rows.Close()
			return fmt.Errorf("scan table ask anchor: %w", err)
		}
		seen[markID] = struct{}{}
		if state == "open" {
			active = append(active, "ask "+id+" (anchor "+markID+")")
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate table ask anchors: %w", err)
	}
	rows.Close()

	rows, err = tx.Query(ctx, tableCommentAnchorsQuery, artifactID, markIDs)
	if err != nil {
		return fmt.Errorf("read table comment anchors: %w", err)
	}
	for rows.Next() {
		var id, markID string
		var resolved bool
		if err := rows.Scan(&id, &markID, &resolved); err != nil {
			rows.Close()
			return fmt.Errorf("scan table comment anchor: %w", err)
		}
		seen[markID] = struct{}{}
		if !resolved {
			active = append(active, "comment "+id+" (anchor "+markID+")")
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate table comment anchors: %w", err)
	}
	rows.Close()
	for _, markID := range markIDs {
		if _, found := seen[markID]; !found {
			snapshot := byMark[markID]
			return &ErrInvalidOp{Field: "index", Reason: fmt.Sprintf("%s index %d has unindexed anchor mark: %s", snapshot.axis, snapshot.index, markID)}
		}
	}
	if len(active) == 0 {
		return nil
	}
	sort.Strings(active)
	first := byMark[markIDs[0]]
	return &ErrInvalidOp{Field: "index", Reason: fmt.Sprintf("%s index %d would remove active anchors: %s", first.axis, first.index, strings.Join(active, ", "))}
}

func (s *Service) warmLiveDocument(ctx context.Context, artifactID string) error {
	err := s.srv.Apply(ctx, artifactID, func(_ *crdt.Doc, _ func(func(*crdt.Transaction))) {})
	if err != nil && !errors.Is(err, websocket.ErrNoChanges) {
		return err
	}
	return nil
}

// currentToken is the whole-document token of the document the caller sees, for an edit that
// applies no operation and so writes no tree of its own to take one from.
func (s *Service) currentToken(ctx context.Context, artifactID string) (string, error) {
	tree, err := s.docTree(ctx, artifactID)
	if err != nil {
		return "", err
	}
	return nodeToken(tree)
}

// ApplyOps resolves every requested operation against the document's one Yjs
// transaction. A conditional edit checks its precondition, resolves the batch,
// and writes the plan inside that transaction, so no live writer can enter the
// check-to-apply window.
func (s *Service) ApplyOps(ctx context.Context, artifactID string, ops []model.EditOp, actor model.Actor, precondition *model.EditPrecondition) (EditOutcome, error) {
	tx, joined := txFromContext(ctx)
	if !joined {
		return EditOutcome{}, errUnjoined
	}
	if precondition == nil {
		return s.applyOpsUnconditional(ctx, artifactID, ops, actor)
	}
	// The live document's locks, in their order (see liveWrite): its owner's lock and, unless the
	// room has failed, its writer slot; then its advisory lock, held from before the table anchor
	// rows are locked. The write's read of the document takes the lock again with the head
	// (forkLive), after the table check, so the precondition is checked on the document the batch
	// is applied to. A document no room holds is forked from the store under that lock (coldFork),
	// which loads no room while the lock is held.
	if _, err := s.joinLiveWrite(ctx, ledgerFrom(ctx), artifactID); err != nil {
		return EditOutcome{}, err
	}
	if err := lockDocumentRoom(ctx, tx, artifactID); err != nil {
		return EditOutcome{}, err
	}
	if len(ops) == 0 {
		// No operation to apply, so the document this check read is the document the caller's
		// next edit meets: its token is that edit's precondition.
		tree, err := s.docTree(ctx, artifactID)
		if err != nil {
			return EditOutcome{}, err
		}
		token, err := checkEditPrecondition(tree, *precondition)
		if err != nil {
			return EditOutcome{}, err
		}
		return EditOutcome{Token: token}, nil
	}
	var (
		err       error
		outcome   EditOutcome
		snapshots []tableAnchorSnapshot
	)
	if hasTableAnchorMutation(ops) {
		snapshots, err = s.prevalidateLiveOperations(ctx, artifactID, ops)
		if err != nil {
			return EditOutcome{}, fmt.Errorf("prevalidate live document operations: %w", err)
		}
	}
	if err := checkTableAnchorRows(ctx, tx, artifactID, snapshots); err != nil {
		return EditOutcome{}, err
	}
	err = s.applyLive(ctx, artifactID, actor, func(doc *crdt.Doc, current pmdoc.ValidDocument, transact func(func(*crdt.Transaction))) error {
		fragment := doc.GetXmlFragment(fragmentName)
		// Read before the Yjs transaction opens: the state vector takes the document lock.
		since := authoredClock(ctx, artifactID, doc)
		var mutationErr error
		transact(func(transaction *crdt.Transaction) {
			start, err := editTree(current, func() (*pmdoc.Node, error) { return treeOfTransaction(transaction, fragment) })
			if err != nil {
				mutationErr = err
				return
			}
			tree := start.node
			// The token of the document the check read, which the batch takes as the token it
			// started from: the stamp below mints only block ids, which the token leaves out, so
			// the two runs of the batch encode nothing again.
			before, err := checkEditPrecondition(tree, *precondition)
			if err != nil {
				mutationErr = adviseRemovedPreconditionBlock(start, ops, err)
				return
			}
			if len(snapshots) > 0 {
				if err := verifyTableAnchorSnapshots(tree, ops, snapshots, before); err != nil {
					mutationErr = err
					return
				}
			}
			// Block addressing (delete/move by id, whole-text delete) needs every block
			// identified; a browser-authored block the closer has not yet stamped gets its id
			// here, and the same ids persist through the update below.
			stamped := stampAskBlockIDs(tree)
			batch, err := applyBatch(start, ops, nil, before)
			if err != nil {
				mutationErr = err
				return
			}
			unguarded, err := requirePreconditionCoverage(start, ops, *precondition, before)
			if err != nil {
				mutationErr = err
				return
			}
			var written pmdoc.ValidDocument
			if outcome, written, mutationErr = s.finishBatch(ctx, artifactID, tree, batch, len(ops), dropperOf(ctx, actor)); mutationErr != nil {
				return
			}
			outcome.UnguardedBlocks = unguarded
			mutationErr = recordInsertedText(ctx, artifactID, "", fragment, since, batch.writes, func() error {
				if err := pmdoc.UpdateDocument(transaction, fragment, written); err != nil {
					return err
				}
				s.registerStampedAskBlocks(ctx, artifactID, stamped)
				return nil
			})
		})
		if mutationErr != nil {
			return mutationErr
		}
		return nil
	})
	if err != nil {
		// A batch that resolved and wrote nothing is not a failure: it is the verdict the route
		// mints no version for.
		if errors.Is(err, websocket.ErrNoChanges) {
			return outcome, nil
		}
		err = invalidBlockPointerOp(err)
		if isEditRefusal(err) {
			return EditOutcome{}, err
		}
		return EditOutcome{}, fmt.Errorf("apply live document operations: %w", err)
	}
	return outcome, nil
}

// finishBatch is the tail both edit routes run once their batch has applied (ApplyOps,
// applyOpsUnconditional): the block ids the result still lacks, the ask rules it is held to, and
// the outcome the route answers with, read back where the batch changed the document. tree is the
// document the batch started from, the one this edit stamped the missing ask block ids on, and the
// document returned is the one the route stores. by is who writes the batch (dropperOf): one that
// is not a person's own may not drop or retype an answered ask's block either, and a person's own
// records each it drops or retypes as their removal (refuseBatchDroppedAskBlocks).
func (s *Service) finishBatch(ctx context.Context, artifactID string, tree *pmdoc.Node, batch editBatch, ops int, by dropper) (EditOutcome, pmdoc.ValidDocument, error) {
	next := batch.tree
	pmdoc.EnsureBlockIDs(next)
	if err := validateEditedAskBlocks(tree, next); err != nil {
		return EditOutcome{}, pmdoc.ValidDocument{}, &ErrInvalidAskBlock{Reason: err}
	}
	if dropped := droppedAskBlocks(batch.beforeTree, next); len(dropped) > 0 {
		if err := s.refuseBatchDroppedAskBlocks(ctx, artifactID, dropped, next, by); err != nil {
			return EditOutcome{}, pmdoc.ValidDocument{}, err
		}
	}
	outcome, written, err := batch.outcome(ops)
	if err != nil {
		return EditOutcome{}, pmdoc.ValidDocument{}, err
	}
	// A batch that left the document as it was wrote nothing to read back, so it pays for no
	// render of the document.
	if outcome.Changed {
		if outcome.Written, err = batch.readBack(written); err != nil {
			return EditOutcome{}, pmdoc.ValidDocument{}, err
		}
	}
	return outcome, written, nil
}

// applyOpsUnconditional preserves the precondition-free edit path's existing
// validation and live-mutation behavior. Its mutate callback below reads and writes applyLive's
// own fork, never the live room directly: applyLive refuses an unjoined context (errUnjoined) and
// always hands mutate a fork, a structural guarantee rather than a rule this function keeps.
func (s *Service) applyOpsUnconditional(ctx context.Context, artifactID string, ops []model.EditOp, actor model.Actor) (EditOutcome, error) {
	if len(ops) == 0 {
		// Nothing to apply: the caller still gets the token of the document as it stands, the
		// precondition its next edit passes.
		token, err := s.currentToken(ctx, artifactID)
		if err != nil {
			return EditOutcome{}, err
		}
		return EditOutcome{Token: token}, nil
	}
	var outcome EditOutcome
	err := s.applyLive(ctx, artifactID, actor, func(doc *crdt.Doc, current pmdoc.ValidDocument, transact func(func(*crdt.Transaction))) error {
		fragment := doc.GetXmlFragment(fragmentName)
		since := authoredClock(ctx, artifactID, doc)
		start, err := editTree(current, func() (*pmdoc.Node, error) { return treeOf(doc) })
		if err != nil {
			return err
		}
		tree := start.node
		stamped := stampAskBlockIDs(tree)
		batch, err := s.applyOperations(ctx, artifactID, start, ops)
		if err != nil {
			return err
		}
		var written pmdoc.ValidDocument
		if outcome, written, err = s.finishBatch(ctx, artifactID, tree, batch, len(ops), dropperOf(ctx, actor)); err != nil {
			return err
		}
		return recordInsertedText(ctx, artifactID, "", fragment, since, batch.writes, func() error {
			var updateErr error
			transact(func(transaction *crdt.Transaction) {
				if updateErr = pmdoc.UpdateDocument(transaction, fragment, written); updateErr != nil {
					return
				}
				s.registerStampedAskBlocks(ctx, artifactID, stamped)
			})
			return updateErr
		})
	})
	if err != nil {
		if errors.Is(err, websocket.ErrNoChanges) {
			return outcome, nil
		}
		err = invalidBlockPointerOp(err)
		if isEditRefusal(err) {
			return EditOutcome{}, err
		}
		return EditOutcome{}, fmt.Errorf("apply live document operations: %w", err)
	}
	return outcome, nil
}

// startTree is the tree a mutate starts from: current, applyLive's own read of the fork, or, when
// that tree is outside the schema (nil), the fork read again, for the refusal its caller answers
// or the repair it makes.
func startTree(current pmdoc.ValidDocument, doc *crdt.Doc) (pmdoc.ValidDocument, error) {
	if current.Node() != nil {
		return current, nil
	}
	return treeOfUnshared(doc)
}

// editTree is the tree an edit batch starts from: current (startTree), which the batch's
// operations copy rather than change, unless a block lacks its id. The ids an edit stamps
// (stampAskBlockIDs) go on a tree read for the edit, since current is applyLive's to compare with.
//
// A batch that starts from current takes applyLive's validation of it with it: the stamp that
// follows mints no id on a tree whose ids are all there (BlockIDRepairCount is EnsureBlockIDsCount's
// own walk, pmdoc/block_ids.go), so it leaves that tree, and its validity, as they are. A tree read
// for the repair is validated by the batch's first step that needs it.
func editTree(current pmdoc.ValidDocument, read func() (*pmdoc.Node, error)) (*batchTree, error) {
	if current.Node() != nil && pmdoc.BlockIDRepairCount(current.Node()) == 0 {
		return validatedBatchTree(current), nil
	}
	tree, err := read()
	if err != nil {
		return nil, err
	}
	return newBatchTree(tree), nil
}

// KeepAskBlockInStep writes ask's state, as the answer, resolve and decline routes leave it, into
// the ask's own block, in the transaction ctx joined, as the release before writes it, at once
// rather than at the document's next settlement, so the settlement the write arms writes a
// version showing it. While another build serves (anotherBuildServes), whose pages read an ask's
// state from its block, it writes the attributes the roll window keeps in step with the asks row
// (rollWindowAskAttributes); an answer the document has no room for, by what one upload may hold
// (answerHasRoom), is written without its words - the block says who answered and when
// (rollWindowAskAttributesWithheld) - and the ask keeps it whole, as the release before writes
// such a block. Once the fleet is one build it writes the ones a version keeps (keptAskState): the
// state, and for an answer who answered and when, which the release before's readers of a stored
// version read the ask's state from, and never the answer's words. An ask with no block, and a
// block the document no longer holds as an ask, are written nothing, and so is a block whose
// document is retired (RetireDocument), read under the document owner's lock
// (retiredUnderOwnerLock): the answer, resolution or decline is taken, and the retired document,
// which takes no new text, gets none. It serves the roll window's write and the form a version
// keeps (root-deletes.txt lists it under stored-ask-state), so it goes with the last of those.
//
// kept for one release: roll-window-attributes
// kept for one release: stored-ask-state
func (s *Service) KeepAskBlockInStep(ctx context.Context, ask model.Ask, actor model.Actor) error {
	if ask.BlockID == nil {
		return nil
	}
	if ask.BlockArtifactID == nil {
		return fmt.Errorf("ask %q has block id without block artifact", ask.ID)
	}
	tx, joined := txFromContext(ctx)
	if !joined {
		return errUnjoined
	}
	retired, err := retiredUnderOwnerLock(ctx, tx, *ask.BlockArtifactID)
	if err != nil || retired {
		return err
	}
	twoBuilds, err := anotherBuildServes(ctx, tx)
	if err != nil {
		return err
	}
	// Once the fleet is one build, ask holds what the route states on the ask's node in this
	// transaction, its writes queued behind this one, so the block is written from the node as the
	// commit leaves it.
	keep := fleetAskAttributes(twoBuilds, ask, "")
	err = s.applyLive(ctx, *ask.BlockArtifactID, actor, func(doc *crdt.Doc, current pmdoc.ValidDocument, transact func(func(*crdt.Transaction))) error {
		valid, err := startTree(current, doc)
		if err != nil {
			return err
		}
		tree := valid.Node()
		var block *pmdoc.Node
		pmdoc.Walk(tree, func(node *pmdoc.Node) bool {
			if node.ID() == *ask.BlockID {
				block = node
			}
			return block == nil
		})
		if block == nil || !pmdoc.TypeWaitsOnPerson(block.Type) {
			return nil
		}
		kept := attributesOf(block)
		if !keep(kept) {
			return nil
		}
		if holdsAnswerWords(kept) {
			room, err := answerHasRoom(tree, block, kept.Attrs)
			if err != nil {
				return err
			}
			if !room {
				s.log().Warn("dispatch: an answer is left out of its block", "room", *ask.BlockArtifactID, "block", *ask.BlockID, "ask", ask.ID)
				kept = attributesOf(block)
				if !rollWindowAskAttributesWithheld(ask, "")(kept) {
					return nil
				}
			}
		}
		names := pmdoc.ServerAttributesInMarkdown(kept.Type)
		attributes := make(pmdoc.BlockValues, len(names))
		for _, name := range names {
			attributes[name] = kept.Attrs.Block[name]
		}
		next, err := pmdoc.SetBlockAttributes(tree, *ask.BlockID, attributes)
		if err != nil {
			return err
		}
		// The fragment is taken before the transaction: the doc's lock the transaction holds is the
		// one taking the fragment would wait for.
		fragment := doc.GetXmlFragment(fragmentName)
		var updateErr error
		transact(func(transaction *crdt.Transaction) {
			updateErr = pmdoc.Update(transaction, fragment, next)
		})
		return updateErr
	})
	if err != nil && !errors.Is(err, websocket.ErrNoChanges) {
		return wrapUnlessTooLarge(err, "keep an ask block in step with its ask")
	}
	return nil
}

// NamedVersion records the live document as a deliberately named immutable version. Like
// SeedText and SnapshotVersion it runs inside the caller's joined transaction, which credits
// its authors and publishes its events when it commits (Ledger.Commit). It takes the document
// owner's lock first, the lock its capture's read takes (joinRead) and holds to the version's
// write, and refuses there a closed issue's document (ErrIssueClosed) and a retired document
// (RetireDocument), which takes no new text, with a RetiredDocumentError (retiredWriteRefusal):
// neither is read, so no room of a retired document is loaded for it, and neither is versioned.
func (s *Service) NamedVersion(ctx context.Context, artifactID, summary string, actor model.Actor) (VersionResult, error) {
	tx, joined := txFromContext(ctx)
	if !joined {
		return VersionResult{}, errUnjoined
	}
	owner, open, err := lockArtifactOwner(ctx, tx, artifactID)
	if err != nil {
		return VersionResult{}, err
	}
	if err := retiredWriteRefusal(ctx, tx, artifactID, owner); err != nil {
		return VersionResult{}, err
	}
	if !open {
		return VersionResult{}, ErrIssueClosed
	}
	rendered, capture, err := s.captureLiveTextAndAuthors(ctx, artifactID, &actor)
	if err != nil {
		return VersionResult{}, err
	}
	// The room's removals no settlement holds yet, as SnapshotVersion holds them (holdRoomRemovals).
	if err := holdRoomRemovals(ctx, tx, artifactID, roomReadTree(ctx, artifactID, rendered.tree), capture.roomAuthors()); err != nil {
		return VersionResult{}, err
	}
	result, err := s.writeVersionTx(ctx, tx, artifactID, rendered, actor, &versionWrite{
		named:            true,
		summary:          new(summary),
		authors:          actorSlice(capture.authors),
		capture:          &capture,
		docUpdateVersion: rendered.head,
	})
	if err != nil {
		return VersionResult{}, err
	}
	// A person's credit in this version opens the edit notice: the owner lock this transaction
	// holds keeps the sweep's lock order (sendEditNotice).
	if err := s.recordEditNotice(ctx, tx, artifactID, result.version.Number, actorSlice(capture.authors), capture.latest); err != nil {
		return VersionResult{}, err
	}
	return VersionResult{Version: result.version, Wrote: true, Changes: result.changes, Blocks: result.blocks}, nil
}

// serviceTransact wraps Server.Apply's transact so the room's update observer can tell the
// service's own repairs - the sweep of marks no row records - from browser peers' edits, and
// credits their changes to no one: the Apply call's origin is registered in serviceOrigins on the
// first transaction and forgotten by release. Observers fire before a transaction returns, so
// release is safe once the Apply callback is done with transact.
func (s *Service) serviceTransact(transact func(func(*crdt.Transaction))) (wrapped func(func(*crdt.Transaction)), release func()) {
	var origin any
	wrapped = func(inner func(*crdt.Transaction)) {
		transact(func(txn *crdt.Transaction) {
			if origin == nil {
				origin = txn.Origin
				s.serviceOrigins.Store(origin, struct{}{})
			}
			if s.inServiceTransaction != nil {
				s.inServiceTransaction(txn)
			}
			inner(txn)
		})
	}
	release = func() {
		if origin != nil {
			s.serviceOrigins.Delete(origin)
		}
	}
	return wrapped, release
}

// stampAskBlockIDs stamps tree's block ids (EnsureBlockIDs) and returns each ask whose id it
// renamed, pairing the tree's ask-block order before and after. It runs eagerly, since the stamp
// must happen before the edit's own operations read tree's ids, but registering the rename into
// the room's bookkeeping waits until the write that ran it is certain to land
// (registerStampedAskBlocks): an earlier-looking success here does not mean the edit's later
// operations, validation or outcome will not still fail before the stamp's rename ever reaches
// the document.
func stampAskBlockIDs(tree *pmdoc.Node) []stampedAsk {
	before := askBlockOrder(tree)
	pmdoc.EnsureBlockIDs(tree)
	if len(before) == 0 {
		return nil
	}
	return stampedAskBlocks(before, askBlockOrder(tree))
}

// registerStampedAskBlocks stages, on the write's own liveWrite (joinedLiveWrite - every caller
// is joined, applyLive refuses otherwise before the mutate closure this always runs inside ever
// starts), every id the stamp (stampAskBlockIDs) renamed - for applyLive's own before/after diff
// to exclude, via write.renamedAskBlockIDs - and the author carried forward for each one that has
// a recorded author to carry (carriedAskAuthors, the same rule a settlement's or the backfill's
// own suppressed stamp applies), via write.carriedAskAuthors. Neither is written into the room's
// own bookkeeping here: Ledger.creditRooms registers both only once the write they belong to
// actually commits, the same point it already registers write.addedAskBlockIDs, since a write
// refused after this call returns (growth, a later validation failure) must not leave the room
// holding a trace of it (LEGION-503). Call once stampAskBlockIDs has run.
func (s *Service) registerStampedAskBlocks(ctx context.Context, room string, stamped []stampedAsk) {
	if len(stamped) == 0 {
		return
	}
	write := joinedLiveWrite(ctx, room)
	renamed := make(map[string]struct{}, len(stamped))
	for _, ask := range stamped {
		renamed[ask.minted] = struct{}{}
	}
	mergeInto(&write.renamedAskBlockIDs, renamed)

	state := s.lockState(room)
	carried := state.carriedAskAuthors(stamped)
	s.unlockState(room, state)
	mergeInto(&write.carriedAskAuthors, carried)
}

// captureLiveTextAndAuthors is the tree a version records and whom it lists, its authors taken
// under the document's advisory lock. A transaction with a write of its own versions that write's
// state (captureWrite). Without one, it takes the document's locks in their order (see liveWrite)
// before anything else: the owner's lock and the writer slot, the room loaded, then the advisory
// lock, which every write to the pending authors and every in-flight credit's landing hold, so the
// authors it reads stay where it read them until the version's transaction ends. It reads the room
// at an exact commit position (readPoint) and stores every update of the room through it that no
// writer has stored yet before the version (Ledger.flushThrough), then takes the head those
// appends leave (transactionHead), which the version records as its doc_update_version, so that
// cursor holds every update the version's text does.
// It lists the pending authors it reads after those appends, which wrote the authors of the
// updates they stored, and the in-flight credits observed before its read: a credit observed
// after, for a change the version does not hold, stays pending for the next version.
// The room is read inside the Apply that loads it, as docTree reads it: a room looked up again
// once that Apply returned can have been evicted in between.
//
// A version is never rendered from a room behind the durable head (the gate's derived rule,
// appendDerived): with two envoy-dispatch processes on one Postgres, that room can lack what the
// other process appended until its catch-up takes it in, and the version would record that
// update's cursor over text missing it, so no later settlement would version those words either
// (INFRA-218). A room found behind the head inside the Apply, under the document's advisory lock
// this transaction holds, is versioned from the stored document instead, as a write behind the
// head forks from it (coldFork), and stores nothing of the room. That holds no change still in
// flight in the room, so the version lists none of the room's in-flight credits
// (withoutInflight): a credit whose append lands later is owed then, and one whose append the gate
// refuses is credited again when its browser resends the edit.
//
// The other version taken from the stored document, storing nothing of the room, is a comment's
// anchor on a closed issue (closedIssueCommentAnchor), whose room holds updates the store will
// never take. It is decided before the room is read, because such a version reads none of it,
// and before anything is stored rather than from a refused flush: the gate cuts a flush of the
// room's run at the first update its closed issue no longer admits, and a flush cut that way
// answers ErrIssueClosed and records nothing, so a version that learned of the close there would
// roll its transaction back and take the comment with it (Service.flushThrough). Decided first,
// the transaction appends nothing of the room at all, and the read of the pool that owns loads is
// exact: this transaction holds the document's advisory lock from the head it read
// (headUnderDocumentLock), so the store stands at that head and no append can move it
// (storedWithUpdates). The mark such a version pins is the store's too: VerifyMark reads the
// same stored tree for it, so a mark only the room holds is no anchor at all
// (closedIssueCommentAnchor).
func (s *Service) captureLiveTextAndAuthors(ctx context.Context, room string, actor *model.Actor) (renderedTree, authorCapture, error) {
	tx, _ := txFromContext(ctx)
	if write := joinedLiveWrite(ctx, room); write != nil {
		return s.captureWrite(ctx, tx, room, write, actor)
	}
	if _, err := s.joinRead(ctx, room); err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	if err := s.warmLiveDocument(ctx, room); err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	// The warmed-read hook deliberately evicts a loaded room in tests. It runs before this
	// transaction takes the document lock: CloseRoom flushes a room's persistence, which may
	// need that lock, so invoking it from the tree read while we hold the lock would be a cycle.
	if s.afterReadWarm != nil {
		s.afterReadWarm(room)
	}
	// The head under the document's advisory lock, which this transaction holds from here to its
	// end: every append, this process's own included, waits for it, so no room's cursor moves and
	// the head stays where it is read until this transaction's own appends move it.
	head, err := headUnderDocumentLock(ctx, tx, room)
	if err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	// An update observer credits a change only once the room holds it, so each in-flight credit
	// observed by now is for a change the read below holds.
	state := s.lockState(room)
	through := state.creditSeq.Load()
	s.unlockState(room, state)
	if s.afterCaptureAuthorsTake != nil {
		s.afterCaptureAuthorsTake(room)
	}
	// fromStore is a version taken from the stored document, storing none of the room's updates:
	// a comment's anchor on a closed issue (closedIssueCommentAnchor), decided before the room is
	// read at all, since such a version reads none of it, and a room standing behind the durable
	// head, which only that read can tell.
	fromStore, err := s.closedIssueCommentAnchor(ctx, tx, room)
	if err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	var read []byte
	var point roomPoint
	if !fromStore {
		var readErr error
		err = s.srv.Apply(ctx, room, func(live *crdt.Doc, _ func(func(*crdt.Transaction))) {
			if cursor := s.cursorOf(live); cursor != nil && cursor.heldThrough() != head {
				fromStore = true
				return
			}
			read, point, _, readErr = s.readPoint(room, live)
		})
		if readErr != nil {
			return renderedTree{}, authorCapture{}, readErr
		}
		if err != nil && !errors.Is(err, websocket.ErrNoChanges) {
			return renderedTree{}, authorCapture{}, fmt.Errorf("warm live document: %w", err)
		}
	}
	var tree *pmdoc.Node
	if fromStore {
		tree, err = s.storedTree(ctx, room)
	} else if err = ledgerFrom(ctx).flushThrough(ctx, tx, room, point); err == nil {
		tree, err = stateTree(read)
	}
	if err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	// The head the version records, read past the appends above so the cursor it keeps holds every
	// update its text does. The version takes it from here (renderedTree.head) rather than reading
	// the head again where it is written (queueVersionInsert).
	stored, err := transactionHead(ctx, tx, room)
	if err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	capture, err := s.capturePendingAuthors(ctx, tx, room, nil, actor, through)
	if err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	if fromStore {
		capture = capture.withoutInflight(actor)
	}
	if tree, err = storableVersionTree(ctx, tx, room, tree); err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	markdown, offsets, err := documentMarkdownWithOffsets(tree)
	if err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	return renderedTree{tree: tree, markdown: markdown, offsets: offsets, head: &stored}, capture, nil
}

// storableVersionTree is tree, the document artifactID a version write takes without settling it
// first (NamedVersion, SnapshotVersion and so the edit route's version, captureLiveTextAndAuthors
// and captureWrite), as a version stores it: once the fleet is one build (anotherBuildServes), each
// ask block that has no ask row and is no copy of an ask has every attribute a version can store
// taken off (withoutStoredAskAttributes), as settlement takes them off it
// (unindexedAskResolution): it keeps none of the eight (R10), whatever state its live tree gives
// it, the state="resolved" a closed issue's settlement or the close's sweep wrote while another
// build served among them. Each ask block that has an ask (keptAskBlocks) has only what no version
// written then holds taken off, the answer's words and selection and an open state
// (withoutUnkeptAskAttributes), as the document's next settlement takes them off the live tree
// (askReadableWrite), and keeps the state of an ask that is not open, the answerer and time and a
// copy's provenance as the live tree holds them, which every write of an ask's state keeps in step
// with it (keptAskState: KeepAskBlockInStep, WriteIssueAskStates, settlement). Each container on
// the way to a block it changes and each such block is a fresh node, and tree itself is left as it
// is. It is tree where no ask block holds an attribute a version can store, and where another
// build serves, whose pages read the attributes, which settlement keeps in step with each ask
// meanwhile. The fleet is read only for a tree holding one (holdsStoredAskAttribute).
//
// The strip is R10's and stays. The roll window's read of the fleet goes with it, and the lighter
// strip of a block that has an ask goes with the form a version keeps.
func storableVersionTree(ctx context.Context, tx pgx.Tx, artifactID string, tree *pmdoc.Node) (*pmdoc.Node, error) {
	// kept for one release: roll-window-attributes
	if !holdsStoredAskAttribute(tree) {
		return tree, nil
	}
	// kept for one release: roll-window-attributes
	if twoBuilds, err := anotherBuildServes(ctx, tx); err != nil || twoBuilds {
		return tree, err
	}
	// kept for one release: stored-ask-state
	withAsk, err := keptAskBlocks(ctx, tx, artifactID, tree)
	if err != nil {
		return tree, err
	}
	return withAskBlocks(tree, func(node *pmdoc.Node) (*pmdoc.Node, bool) {
		taken := attributesOf(node)
		strip := withoutStoredAskAttributes
		// kept for one release: stored-ask-state
		if withAsk[node.ID()] {
			strip = withoutUnkeptAskAttributes
		}
		if !strip(taken) {
			return node, false
		}
		copied := *node
		copied.Attrs = taken.Attrs
		return &copied, true
	}), nil
}

// holdsStoredAskAttribute reports whether an ask block of tree holds an attribute a version can
// store (pmdoc.ServerAttributesInMarkdown): the one tree storableVersionTree reads the fleet for, since it
// stores every other as it is.
//
// kept for one release: roll-window-attributes
func holdsStoredAskAttribute(tree *pmdoc.Node) bool {
	held := false
	pmdoc.Walk(tree, func(node *pmdoc.Node) bool {
		held = pmdoc.TypeWaitsOnPerson(node.Type) && slices.ContainsFunc(pmdoc.ServerAttributesInMarkdown(node.Type), func(name string) bool {
			_, present := node.Attrs.Block[name]
			return present
		})
		return !held
	})
	return held
}

// keptAskBlocks is askBlocksWithAnAsk for tree where one of its ask blocks holds what a version
// keeps of an ask (holdsKeptAskAttribute), and nil where none does: such a tree's blocks hold
// none but the attributes withoutUnkeptAskAttributes takes off whatever ask a block has, so the
// rows and copies its blocks have are not read for it (storableVersionTree).
//
// kept for one release: stored-ask-state
func keptAskBlocks(ctx context.Context, tx pgx.Tx, artifactID string, tree *pmdoc.Node) (map[string]bool, error) {
	kept := false
	pmdoc.Walk(tree, func(node *pmdoc.Node) bool {
		kept = pmdoc.TypeWaitsOnPerson(node.Type) && holdsKeptAskAttribute(node)
		return !kept
	})
	if !kept {
		return nil, nil
	}
	return askBlocksWithAnAsk(ctx, tx, artifactID, tree)
}

// captureWrite is captureLiveTextAndAuthors for a transaction with a write of its own to room: the
// version records the write's own state, its fork as the write's last operation left it, which
// holds the room as the write's one read found it (forkLive) and nothing the room committed after
// that read. The write stores that read's room updates ahead of its own (Ledger.flushThrough), so the
// state is the fold of the stored updates through the write's last, the version's
// doc_update_version (the head this transaction's queued writes leave, whose last append is the
// write's, read where the version is written: queueVersionInsert). A browser edit the room
// committed after the read is in no update stored before the write's, so it is in this version
// neither: the settlement that follows the write's publish versions it.
//
// It lists the pending authors this transaction reads, the write's own, and the in-flight credits
// observed by the write's read (captureAuthors). It reads the authors after the write's room
// updates are stored, so the authors those appends wrote are among them, and deleted by the
// version's commit with the rest.
//
// A browser change the room committed after the read, on this process or another, can still have
// removed the text the write inserted, and the write must not be versioned as applied then
// (refuseLostWrite).
func (s *Service) captureWrite(ctx context.Context, tx pgx.Tx, room string, write *liveWrite, actor *model.Actor) (renderedTree, authorCapture, error) {
	fork, err := s.forkLive(ctx, write)
	if err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	if err := ledgerFrom(ctx).flushThrough(ctx, tx, room, write.point); err != nil {
		return renderedTree{}, authorCapture{}, fmt.Errorf("store the room's updates ahead of a version: %w", err)
	}
	capture, err := s.capturePendingAuthors(ctx, tx, room, write, actor, write.forkSeq)
	if err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	if err := s.refuseLostWrite(ctx, room, write, actor); err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	if s.afterCaptureFork != nil {
		s.afterCaptureFork(room)
	}
	if write.cold {
		capture = capture.withoutInflight(actor)
	}
	if rendering, reused := s.reuseRendering(write, fork, "capture"); reused {
		tree, err := storableVersionTree(ctx, tx, room, rendering.tree)
		if err != nil || tree == rendering.tree {
			return rendering, capture, err
		}
		markdown, offsets, err := documentMarkdownWithOffsets(tree)
		if err != nil {
			return renderedTree{}, authorCapture{}, err
		}
		return renderedTree{tree: tree, markdown: markdown, offsets: offsets}, capture, nil
	}
	valid, err := s.readForkTree(fork)
	if err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	tree, err := storableVersionTree(ctx, tx, room, valid.Node())
	if err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	markdown, offsets, err := documentMarkdownWithOffsets(tree)
	if err != nil {
		return renderedTree{}, authorCapture{}, err
	}
	return renderedTree{tree: tree, markdown: markdown, offsets: offsets}, capture, nil
}

// storedTree is the tree of artifactID's stored document at its head, for a version whose room
// stands behind that head (captureLiveTextAndAuthors, prevalidationTree with no room resident).
func (s *Service) storedTree(ctx context.Context, artifactID string) (*pmdoc.Node, error) {
	return s.storedWithUpdates(ctx, artifactID, nil)
}

// storedWithUpdates is the tree of artifactID's stored document at its head with unstored merged
// into it: the updates a resident room behind that head holds that the store may not
// (unstoredShare), which a read of such a room takes (heldTree, docTree) so that it is older than
// neither the store nor the room - the store holds what another process committed, and the merge
// holds the keystroke whose append is still in flight. The caller reads that share before this
// load, so an append landing between the two only repeats here what the store already took. With
// no such update this is the stored document itself, which is a version's (storedTree).
//
// It is read on the pool that owns loads (LoadDocument), as a cold write's fork reads the stored
// document (coldFork), never through the caller's transaction or a second connection of the
// shared pool, and the document it merges into is that load's own, which nothing else holds, so
// no room is read or written here. A version's caller holds the document's advisory lock, so no
// append lands between the head it compared against and this read; a read's holds nothing, and
// its load reads a head at or past the one it compared against. A load that fails does not fail
// the room, where coldFork's does: coldFork reads the store in place of a room, so its failure is
// the document's, while here the room is sound and only behind, and its catch-up brings it to the
// head (roomCatchUps). The caller answers ErrServiceUnavailable instead, and its caller retries.
func (s *Service) storedWithUpdates(ctx context.Context, artifactID string, unstored []byte) (*pmdoc.Node, error) {
	loaded, err := s.persistence.LoadDocument(ctx, artifactID)
	if err != nil {
		if errors.Is(err, ErrDocumentUnloadable) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %w", ErrServiceUnavailable, err)
	}
	doc := loaded.Doc
	if doc == nil {
		doc = newDocumentCopy()
	}
	if len(unstored) > 0 {
		if err := crdt.ApplyUpdateV1(doc, unstored, nil); err != nil {
			return nil, fmt.Errorf("%w: merge a room's not-yet-stored updates into the stored document: %w", ErrServiceUnavailable, err)
		}
	}
	return treeOf(doc)
}

// latestVersionRow is a document's latest version as a write reads it to decide whether to write
// the next: the version, its stored markdown, the update its write recorded (doc_update_version),
// and the renderer version that wrote that markdown (renderer_version), nil where no write
// stamped one.
type latestVersionRow struct {
	model.Version
	markdown         string
	docUpdateVersion int64
	rendererVersion  *int
}

// holds reports whether the version holds rendering, the document as this build renders it, by
// holdsRendering's rule: byte for byte, or, for a version another renderer version wrote or none
// stamped, as markdown this build reads as that rendering (readsAs). A version a renderer change
// alone left in another spelling of the same tree is unchanged by that rule, so no version is
// written for the change, and a document whose latest version this renderer version wrote pays
// nothing for the read.
func (v latestVersionRow) holds(rendering string) bool {
	return holdsRendering(v.markdown, v.rendererVersion, rendering)
}

// latestVersion is artifactID's latest version as tx sees it: the last one this transaction has
// queued and not yet written, when it has one (writeVersionTx), else the stored one. A queued
// version carries the renderer version its row stores, nil where its write stored no render stamp
// (queueVersionInsert), so it reads as that row will once written.
func latestVersion(ctx context.Context, tx pgx.Tx, artifactID string) (latestVersionRow, error) {
	if ledger := queueFor(ctx, tx); ledger != nil {
		if pending, queued := ledger.latest[artifactID]; queued {
			return pending, nil
		}
	}
	var version latestVersionRow
	var authors []byte
	if err := tx.QueryRow(ctx, `
		select v.number, v.named, v.summary, v.authors, v.created_at, `+model.VersionSize+`, v.markdown, v.doc_update_version, v.renderer_version
		from artifact_versions v where v.artifact_id = $1
		order by v.number desc limit 1
	`, artifactID).Scan(&version.Number, &version.Named, &version.Summary, &authors, &version.CreatedAt, &version.Size, &version.markdown, &version.docUpdateVersion, &version.rendererVersion); err != nil {
		return version, fmt.Errorf("read latest document version: %w", err)
	}
	if err := json.Unmarshal(authors, &version.Authors); err != nil {
		return version, fmt.Errorf("decode latest document version authors: %w", err)
	}
	return version, nil
}

// contentChangedSinceVersion reports whether an update past cursor changed the document's content,
// as tx sees the history: the appends tx's ledger has queued (pendingRoom), every one past cursor,
// and the stored rows, less those a queued prune recovery deletes. A queued rebuild's seed is a
// content change itself.
func contentChangedSinceVersion(ctx context.Context, tx pgx.Tx, artifactID string, cursor int64) (bool, error) {
	pending := pendingRoomOf(ctx, tx, artifactID)
	var ceiling *int64
	if pending != nil {
		if pending.changed {
			return true, nil
		}
		ceiling = pending.recovered
	}
	var changed bool
	if err := tx.QueryRow(ctx, `
		select exists(
			select 1 from doc_updates
			where artifact_id = $1 and version > $2 and content_changed
			  and ($3::bigint is null or version <= $3)
		)
	`, artifactID, cursor, ceiling).Scan(&changed); err != nil {
		return false, fmt.Errorf("check content updates since version: %w", err)
	}
	return changed, nil
}

// versionWriteResult is a written version together with the counted reference targets its body
// moved: the caller that appends the version event names them, so a reader holding those
// nodes' batched backlink counts refreshes exactly their rows. blocks is what the version's
// block index stated in the node and tuple store, which that same caller appends under the
// event it appends (graphstore.Caused).
type versionWriteResult struct {
	version model.Version
	changes model.ReferenceChanges
	blocks  graphstore.Uncaused
}

// renderedTree is a document tree with its canonical markdown and each identified block's byte
// range in that markdown, all from one render (pmdoc.RenderWithBlockOffsets), so a version write
// stores the markdown and indexes its blocks and cuts its mentions' excerpts from that render
// rather than rendering the tree again for them. An upload that changes the document renders it
// twice: ReplaceText renders the document as it stands, to tell whether the upload changes it,
// and renders the replacement it parsed, which it answers its caller with; applyLive takes that
// second rendering for the tree the write left, where the fork reads back as that very tree
// (writtenRendering), and the blocks and excerpts are cut from it, which
// IndexDocumentReferences checks is the version's markdown.
//
// layout is the pmdoc.Layout of that same render, recorded only by a write that hands its
// rendering to the operation it writes through (applyLiveOperation's upload), since a warm
// operation offers the room's update observer a rendering and its layout together
// (replicaRendering); every other rendered tree leaves it nil.
type renderedTree struct {
	tree     *pmdoc.Node
	markdown string
	offsets  []pmdoc.BlockOffset
	layout   *pmdoc.Layout
	// head is the head of the document's stored history the capture read the tree at under the
	// document's advisory lock (captureLiveTextAndAuthors without a write of its own), which the
	// version records as its update cursor; nil when the capture read none.
	head *int64
}

// writeVersionTx is the only path that changes the durable version protocol:
// version writes index references and blocks, move open approval asks to the new version, carry
// the document's newest approval to the version by carryApproval's rules (every ask block of the
// version agrees with its node, and the version holds the approved text byte for byte or every
// difference from it is one of the carry cases, carryVerdict), refresh anchors, and retain their
// author capture until the enclosing transaction commits. A nil spec records no version but keeps
// a transactional tree mutation's anchors in the same path. A settlement's version of a closed
// issue's document (versionWrite.closedIssue) neither moves an approval request nor carries an
// approval: each appends an event that reaches a person, and that settlement wakes nobody.
//
// Everything the version is decided on runs where it is called: its number and time
// (versionSlot), the update cursor it records, the row it returns, the index's plans, the move's
// and the carry's reads and the anchor refresh's walk. Its writes go through write in this order -
// the version's insert, the task counts, the index, the move, the carry, the anchors - so a
// transaction whose writes are queued runs them in its write phase, and the ledger records the
// version as it will stand (latestVersion).
func (s *Service) writeVersionTx(ctx context.Context, tx pgx.Tx, artifactID string, rendered renderedTree, actor model.Actor, spec *versionWrite) (versionWriteResult, error) {
	markdown, tree := rendered.markdown, rendered.tree
	if spec == nil {
		return versionWriteResult{}, s.refreshAnchors(ctx, tx, artifactID, tree, actor)
	}

	// What the version's markdown was rendered from, so a text read of a document still standing
	// there serves it rather than rendering the document again (storedText).
	version, err := queueVersionInsert(ctx, tx, artifactID, markdown, spec.authors, spec.named, spec.summary, spec.docUpdateVersion, renderStampOf(s.logger, artifactID, tree))
	if err != nil {
		return versionWriteResult{}, err
	}
	// The markdown this row holds is a stored text, so its display tree is stored once the
	// transaction commits (collectVersionText): every version write passes here, and the routes
	// above hold the version's number rather than its text.
	collectVersionText(ctx, artifactID, markdown)
	// The version's tree is the one the issue's task counts are read from, so they are written
	// with it (LEGION-542).
	if err := RecordTaskProgress(ctx, tx, artifactID, tree); err != nil {
		return versionWriteResult{}, err
	}
	// The version's references, its mentions' excerpts and its blocks are indexed from the render
	// this version's markdown came from, in its own transaction, so GET /api/v1/references serves
	// them without rendering the document. What the index states carries the removals a person's
	// own write of this transaction made of answered asks' blocks, which wait for the event that
	// records this version with the rest of it (removalsOf).
	changes, blocks, err := s.indexDocument(ctx, tx, artifactID, version.Number, version.CreatedAt, markdown, rendered, spec.settled)
	if err != nil {
		return versionWriteResult{}, err
	}
	if !spec.closedIssue {
		// The open approval request follows the document version without leaving its thread or
		// opening another Inbox row. The request then waits on its agent until it is handed back,
		// unless this is a settlement's version (versionWrite.settlement), the request waited on
		// the person and this version holds the text it named (restoresApprovedText: byte for
		// byte, or, for a version another renderer version stored, as this build renders it), or
		// differs from it in the server-owned attributes of its ask blocks alone, which keeps it
		// with the person (MoveApprovalAsk). A move over versions written while the issue was
		// closed names the editor a closed issue's settlement kept, where this version names
		// SettlementActor only because it adds none of that editor's text
		// (versionWrite.keptEditor).
		if err := moveApprovalAsk(ctx, tx, s.events, artifactID, version, markdown, tree, actor, spec.keptEditor, spec.settlement, s.origins); err != nil {
			return versionWriteResult{}, err
		}
		// The document's newest approval carries to the version this writes by carryApproval's
		// rules: every ask block of the version agrees with its node, and the version holds the
		// approved text again or every difference from it is one of the carry cases
		// (carryVerdict). It runs after the move, so an open request already names this version
		// when the carry answers it in the approver's name.
		if err := s.carryApproval(ctx, tx, artifactID, version, rendered, spec.steps, eventSink(ctx)); err != nil {
			return versionWriteResult{}, err
		}
	}
	// The transaction's own live operation already refreshed this tree's anchors
	// (recordLiveOperation); refreshing the same tree twice reads and re-derives every open anchor
	// for no change.
	// Neither call goes: this is the only refresh a version written without a live write of its
	// own gets - settlement and a standalone named version - and the spec == nil arm above is
	// the only one a mark-only write, which writes no version, gets at all.
	if live := joinedLiveWrite(ctx, artifactID); live == nil || live.anchorsTree != tree {
		if err := s.refreshAnchors(ctx, tx, artifactID, tree, actor); err != nil {
			return versionWriteResult{}, err
		}
	}
	if spec.capture != nil {
		if ledger := ledgerFrom(ctx); ledger != nil && ledger.tx == tx {
			ledger.recordVersion(artifactID, version, *spec.capture)
		}
	}
	return versionWriteResult{version: version, changes: changes, blocks: blocks}, nil
}

// queueVersionInsert is how every document version is written: it numbers and dates the next
// version of artifactID (versionSlot), records the update cursor the version is written against -
// docUpdateVersion when the caller names one, else the head this transaction's queued writes leave
// the document's stored history at (transactionHead), which every caller that names none reads
// under the document's advisory lock it holds to the end, so it is the head the insert meets -
// and queues the insert in tx's write phase (write). The ledger that queues tx's writes records
// the version as it will stand, so the reads that follow in this transaction take it from there
// rather than from a table that holds the row only once the write phase has run (latestVersion,
// PendingVersionMarkdown).
func queueVersionInsert(ctx context.Context, tx pgx.Tx, artifactID, markdown string, authors []model.Actor, named bool, summary *string, docUpdateVersion *int64, stamp RenderStamp) (model.Version, error) {
	number, createdAt, err := versionSlot(ctx, tx, artifactID)
	if err != nil {
		return model.Version{}, err
	}
	var cursor int64
	if docUpdateVersion != nil {
		cursor = *docUpdateVersion
	} else if cursor, err = transactionHead(ctx, tx, artifactID); err != nil {
		return model.Version{}, err
	}
	version, insert, err := versionInsert(artifactID, markdown, authors, number, createdAt, named, summary, cursor, stamp)
	if err != nil {
		return model.Version{}, err
	}
	if err := write(ctx, tx, insert); err != nil {
		return model.Version{}, err
	}
	if ledger := queueFor(ctx, tx); ledger != nil {
		ledger.queuedVersion(artifactID, latestVersionRow{Version: version, markdown: markdown, docUpdateVersion: cursor, rendererVersion: stamp.Renderer})
	}
	return version, nil
}

// versionInsert is a document version's row as its insert leaves it - its size is its markdown's
// (model.VersionSize), its authors what they decode to - and the step that inserts it. stamp is
// what the markdown was rendered from, stored with the head this insert meets, so a text read of
// a document still standing there serves the stored markdown rather than rendering the document
// again (storedText): the head and the transaction standing at it are read in the insert itself,
// which the write phase runs after the appends this transaction queued before it.
func versionInsert(artifactID, markdown string, authors []model.Actor, number int, createdAt time.Time, named bool, summary *string, docUpdateVersion int64, stamp RenderStamp) (model.Version, WriteStep, error) {
	encodedAuthors, err := json.Marshal(authors)
	if err != nil {
		return model.Version{}, nil, fmt.Errorf("encode document version authors: %w", err)
	}
	size := len(markdown)
	version := model.Version{Number: number, Named: named, Summary: summary, CreatedAt: createdAt, Size: &size}
	if err := json.Unmarshal(encodedAuthors, &version.Authors); err != nil {
		return model.Version{}, nil, fmt.Errorf("decode document version authors: %w", err)
	}
	return version, execStep("write document version", RenderStampHead+`
		insert into artifact_versions (artifact_id, number, markdown, authors, named, summary, doc_update_version, created_at, `+RenderStampColumns+`)
		values ($1, $2, $3, $4, $5, $6, $7, $8, `+RenderStampValues+`, $9, $10)
	`, artifactID, number, markdown, encodedAuthors, named, summary, docUpdateVersion, createdAt, stamp.Token, stamp.Renderer), nil
}

// versionSlot numbers and dates the next version of artifactID tx writes: through the ledger tx's
// writes are queued on (Ledger.NextVersion), which counts the versions it has queued and not yet
// written, or else read at once, one past the latest stored version at the transaction's now(),
// the time the row's own default would give it.
func versionSlot(ctx context.Context, tx pgx.Tx, artifactID string) (int, time.Time, error) {
	if ledger := queueFor(ctx, tx); ledger != nil {
		return ledger.NextVersion(ctx, artifactID)
	}
	latest, at, err := latestStoredVersion(ctx, tx, artifactID)
	if err != nil {
		return 0, time.Time{}, err
	}
	return latest + 1, at, nil
}

// latestStoredVersion is the number of artifactID's latest stored version, 0 for none, with the
// transaction's now().
func latestStoredVersion(ctx context.Context, q Queryer, artifactID string) (int, time.Time, error) {
	var number int
	var at time.Time
	if err := q.QueryRow(ctx, `
		select coalesce(max(number), 0), now() from artifact_versions where artifact_id = $1
	`, artifactID).Scan(&number, &at); err != nil {
		return 0, time.Time{}, fmt.Errorf("number the document's next version: %w", err)
	}
	return number, at, nil
}

func actorKey(actor model.Actor) string {
	return actor.Kind + "\x00" + actor.ID
}

// mergeAuthor puts actor into authors, a map keyed by actorKey that a version's author list is
// read from. One writer can reach the map more than once - a write whose credential proved its
// session and another that only named it - and the entry is Proven only when every write merged
// into it was (model.Actor.Proven), in whichever order they came: a session that claimed a write
// must not read as proven because a proven write of the same session sits beside it. Every
// other field is the later actor's, as a plain assignment leaves it.
func mergeAuthor(authors map[string]model.Actor, actor model.Actor) {
	key := actorKey(actor)
	if held, merged := authors[key]; merged {
		actor.Proven = actor.Proven && held.Proven
	}
	authors[key] = actor
}

// mergeAuthors merges every author of from into authors (mergeAuthor).
func mergeAuthors(authors, from map[string]model.Actor) {
	for _, actor := range from {
		mergeAuthor(authors, actor)
	}
}

func actorSlice(actors map[string]model.Actor) []model.Actor {
	keys := make([]string, 0, len(actors))
	for key := range actors {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]model.Actor, 0, len(keys))
	for _, key := range keys {
		result = append(result, actors[key])
	}
	return result
}

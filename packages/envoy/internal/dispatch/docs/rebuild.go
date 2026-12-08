package docs

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/processes"
)

// RebuildReport describes the durable history a rebuild replaced. SourceVersion is the artifact
// version whose markdown the fresh document state holds - the latest saved one, with a closed
// issue's ask states written into it (RebuildDocument), or the one a rebuild from supplied
// markdown that changed the document wrote; Head is the new monotonic update version.
type RebuildReport struct {
	Head               int64  `json:"head"`
	RemovedCheckpoints int64  `json:"removed_checkpoints"`
	RemovedSnapshots   int64  `json:"removed_snapshots"`
	RemovedUpdates     int64  `json:"removed_updates"`
	SourceVersion      int    `json:"source_version"`
	ValidationError    string `json:"validation_error"`
}

// RebuildDocument replaces a history ygo cannot load with one fresh update built from its latest
// saved markdown, or supplied markdown, inside the transaction the context's ledger joined. It is
// deliberately never a load fallback: a history that loads can contain unsettled edits newer than
// its latest version and is refused unchanged.
//
// Every refusal comes before the first write: a room resident in this server, or resident or still
// loading in another envoy-dispatch process (a holds query, holdRoomForRebuild, which says why the
// two differ), a history that loads, a history another
// rebuild or an append moved past the one this rebuild loaded (RebuildTx), a closed issue (for
// supplied markdown, which changes the document), a latest version holding an element this build
// does not know (ErrDocNewerContent, as every read of it answers), and markdown that is not a
// Proof document, drops an open ask block, introduces a check block that breaks a rule of a check
// CI proves or of `ci_repo` (refuseCICheckText, refuseCICheckBlocks), a block pointer at a block
// the attribute may not name (refuseBlockPointers), or a reading in an ask that holds no answer
// (refuseReadingsWithoutAnswers), each against the latest version. Supplied markdown is caller
// text: it is parsed as an upload is, and its rendering is weighed as a new document's is
// (SeedText). The latest version is the server's own rendering of the document, read back as
// every stored rendering is (pmdoc.ParseRendering), so a document whose version is past what one
// write may make - stored before that bound, or grown past it by browser edits - still rebuilds,
// and so does one holding an element this build reads but may not create yet, which the seed puts
// back rather than creates (encodeDocumentTreeHolding). Supplied markdown that differs from the
// latest version is a document change, so the same transaction writes its version, which moves
// the open approval request to it (writeVersionTx, MoveApprovalAsk); the VersionResult is what
// the caller's artifact.version event names. A rebuild of a closed issue's document from its
// latest version writes the close's ask states into the tree it seeds, as the close's final sweep
// writes them into the issue's other documents (closedIssueAskState), and marks the document
// owing the settlement those writes leave owed, so no ask block the close withdrew reads open
// again once the rebuild commits. A failure anywhere rolls the whole rebuild back with the
// transaction. The room refuses loads until that transaction ends
// (Ledger.holdRebuild): a load before the commit would read the old history, and a second rebuild
// would preflight against it. That is also why the close's states go into the seed rather than
// through a live write after it (WriteIssueAskStates): such a write's fork is refused while the
// rebuild holds the room, and would read the old history through the pool that owns loads.
func (s *Service) RebuildDocument(ctx context.Context, artifactID string, markdown *string, actor model.Actor) (RebuildReport, VersionResult, error) {
	tx, joined := txFromContext(ctx)
	if !joined {
		return RebuildReport{}, VersionResult{}, errUnjoined
	}
	// A room still loading is not resident yet. It reads the same history the check below reads,
	// so it can only fail on a history that cannot load, and its successor load is refused
	// (holdRoomForRebuild). A load that starts after this check reads the history this
	// transaction has not yet replaced and fails on it, since it cannot load, or, once the rebuild
	// commits, reads the rebuilt head: versions only increase, so its room holds the rebuilt update
	// and none it would mistake for it. For the same reason a member that does not answer cannot
	// be serving this history, so the check goes on past it.
	cause, err := s.holdRoomForRebuild(ctx, tx, artifactID, func(room string) bool { return s.srv.GetDoc(room) != nil }, false)
	if err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	if cause != "" {
		return RebuildReport{}, VersionResult{}, liveRebuildRefusal(ctx, tx, artifactID, cause, askAfterTwoMinutes)
	}
	// The head of the history the refusal below judges. RebuildTx replaces that history only
	// while the head is still this one, and Load answers no head when it fails, which is the
	// case this route exists for, so it is read here instead - as Load reads it, and before the
	// load, so an append that lands between the two leaves the head behind the history judged
	// and the rebuild refused rather than let through over a history nothing judged.
	loadedHead, err := s.persistence.Head(ctx, artifactID)
	if err != nil {
		return RebuildReport{}, VersionResult{}, fmt.Errorf("%w: read the document's head before rebuild: %v", ErrServiceUnavailable, err)
	}
	// The pre-load is only how a history that loads, which this refuses, is told from one that
	// does not: the rebuild's source is the latest saved version or the supplied markdown, never
	// the stored updates. So a load that fails because the history does not load is that same
	// answer, and the rebuild goes on, as it does for a history that loads into nothing a reader
	// can use. That is every ErrDocumentUnloadable: a state that does not decode, and one ygo
	// refuses from its clocks, which will not even merge, so Load itself fails rather than
	// returning an update validateUpdate can refuse (mergedThrough). The load error is then what
	// the report names as the history's fault. Any other load failure is the store's, not the
	// document's, and the caller may retry past it.
	var validationErr error
	loaded, err := s.persistence.Load(ctx, artifactID)
	switch {
	case errors.Is(err, ErrDocumentUnloadable):
		validationErr = err
	case err != nil:
		return RebuildReport{}, VersionResult{}, fmt.Errorf("%w: load document before rebuild: %v", ErrServiceUnavailable, err)
	default:
		validationErr = validateUpdate(loaded.Update, s.maxPendingItems)
		loadedHead = loaded.Version
	}
	if validationErr == nil {
		latest, err := savedVersionNumber(ctx, tx, artifactID)
		if err != nil {
			return RebuildReport{}, VersionResult{}, err
		}
		return RebuildReport{}, VersionResult{}, fmt.Errorf("%w (document %s, latest saved version %d)", ErrDocumentLoads, artifactID, latest)
	}
	// The owner's lock before the room lock the write below takes, as every writer that takes both
	// does (lockDocumentRoom). Held, it also keeps the open asks the replacement must keep, and
	// the approval request the version moves, from changing under this transaction. A retired
	// document, which takes no new text, read beside that lock, is refused (retiredWriteRefusal):
	// its history is not replaced and no version is written.
	owner, open, err := lockArtifactOwner(ctx, tx, artifactID)
	if err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	if err := retiredWriteRefusal(ctx, tx, artifactID, owner); err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	latest, err := latestVersion(ctx, tx, artifactID)
	if err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	// stored is the latest version's own tree, as the version holds it, when the rebuild seeds from
	// that version: the seed puts back what the version holds, so an element this build reads and
	// may not create yet is held already, not created (pmdoc.UpdateHolding). It is nil for supplied
	// markdown, which creates every element it holds.
	var tree, stored *pmdoc.Node
	if markdown == nil {
		// The version's markdown is the server's own, not the caller's, so an element this build
		// does not know in it is newer content, as every read of the document answers it, not
		// invalid markdown.
		parsed, parseErr := pmdoc.ParseRendering(latest.markdown)
		if newer := documentSchemaError(parseErr); errors.Is(newer, ErrDocNewerContent) {
			return RebuildReport{}, VersionResult{}, newer
		}
		// uploadedInput copies parsed, so the close's states written into tree below leave
		// stored as the version holds it.
		tree, err = uploadedInput(parsed, parseErr)
		stored = parsed
	} else {
		if !open {
			return RebuildReport{}, VersionResult{}, ErrIssueClosed
		}
		tree, err = parseInput(*markdown)
	}
	if err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	// A caller's markdown is markdown written in whole, so an ask written with its options and no
	// question is refused (validateWrittenAskBlocks), as the markdown of such an ask was before
	// both parsers read the empty paragraph the schema fills in ahead of its options. The latest
	// version's own markdown is held to the tree rule instead (validateStoredAskBlocks): a
	// person's edit can empty an ask's question in the live document, which this package keeps
	// and repairs through that question (refuseEmptyQuestionEdit), and a document the product
	// stores must be one a rebuild can restore - refusing it here would leave it with no way
	// back. Both doors hold every ask to the wording bound it shares.
	content := validateWrittenAskBlocks
	if markdown == nil {
		content = validateStoredAskBlocks
	}
	if err := content(tree); err != nil {
		return RebuildReport{}, VersionResult{}, &ErrInvalidAskBlock{Reason: err}
	}
	// A rebuild is a person's own write: its route needs the person scope (api's routeScopes).
	if err := s.refuseDroppedAskBlocks(ctx, artifactID, tree, dropper{person: true, remover: personOf(actor), actor: actor}); err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	// A closed issue's document shows its asks as the close left them, and the tree read from the
	// latest version need not: no settlement versions a document whose history does not load,
	// the one history a rebuild replaces, so that version can predate the close, and the close's
	// live writes to the document either never reached it, its history not loading then, or are
	// in the history this replaces. So the close's final sweep is written into the tree here
	// (closedIssueAskState): every resolved ask's block and copy, and every answered ask's copy,
	// from the rows as they stand under the issue's owner lock this transaction holds, and every
	// readable ask block with no ask row marked resolved. The sweep is written as the fleet stands
	// (anotherBuildServes), as the close writes it: while another build serves, each block gets the
	// attributes that build's pages read its state from, from the rows; once the fleet is one build,
	// each gets the ones a version keeps, which the release before's readers of a stored version
	// read its state from, written from its ask's node, or from its row where the node is behind it,
	// and none of the rest of the seven (readIssueAskStateWrites, keptAskState, keptFromItsNode). The ask
	// rows are taken before RebuildTx takes the document's advisory lock, the order the close's own
	// write takes them in (WriteIssueAskStates). Once this transaction commits, the rebuilt document
	// reads as the issue's other documents do.
	var closedStates *issueAskStateWrites
	if !open {
		// kept for one release: roll-window-attributes
		// kept for one release: stored-ask-state
		twoBuilds, err := anotherBuildServes(ctx, tx)
		if err != nil {
			return RebuildReport{}, VersionResult{}, err
		}
		closedStates, err = readIssueAskStateWrites(ctx, tx, artifactID, owner, tree, closedIssueAskState, true, twoBuilds)
		if err != nil {
			return RebuildReport{}, VersionResult{}, err
		}
		if !closedStates.apply(tree) {
			closedStates = nil
		}
	}
	canonical, offsets, err := renderTreeWithOffsets(tree)
	if err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	if markdown != nil {
		if err := weighRendering("", canonical); err != nil {
			return RebuildReport{}, VersionResult{}, err
		}
		// Supplied markdown is a caller's write, so a block pointer, a check block or a reading it
		// introduces over the latest version is checked: the rules that read a check block alone
		// first, then those that read the database. That version is read back as the tree before
		// the write; one that does not read back holds no pointer, no check block and no reading.
		// The check blocks the write introduces are found once, for both refusals that read them.
		var prior *pmdoc.Node
		if latestTree, err := pmdoc.ParseRendering(latest.markdown); err == nil {
			prior = latestTree
		}
		introduced := introducedCIChecks(tree, prior)
		if err := refuseCICheckText(introduced); err != nil {
			return RebuildReport{}, VersionResult{}, err
		}
		if err := refuseBlockPointers(ctx, tx, artifactID, tree, prior, offsets); err != nil {
			return RebuildReport{}, VersionResult{}, err
		}
		if err := refuseCICheckBlocks(ctx, tx, artifactID, introduced); err != nil {
			return RebuildReport{}, VersionResult{}, err
		}
		if err := refuseReadingsWithoutAnswers(ctx, tx, artifactID, tree, prior); err != nil {
			return RebuildReport{}, VersionResult{}, err
		}
	}
	seed, err := encodeDocumentTreeHolding(tree, stored, nil)
	if err != nil {
		return RebuildReport{}, VersionResult{}, fmt.Errorf("seed rebuilt document tree: %w", err)
	}

	// RebuildTx replaces the history only if its head is still the one loaded above, which is the
	// history validated as one that cannot load: a second rebuild of the document on another
	// process that loaded the same history waits on the owner lock above until this one commits,
	// then finds the head moved and is refused.
	report, err := s.persistence.RebuildTx(ctx, tx, artifactID, loadedHead, seed)
	if err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	report.SourceVersion = latest.Number
	report.ValidationError = validationErr.Error()
	if closedStates != nil {
		// markdown is nil here: a closed issue refuses supplied markdown above. The seed differs
		// from the latest version by the close's states, as each of the issue's documents the
		// close wrote differs from its own, so it owes the settlement those writes leave owed
		// (updateOwedStatement). That settlement versions the document whether or not the issue
		// is closed. While the issue is closed it keeps each block marked resolved here with no
		// ask row resolved and opens no ask for it (reconcileAskBlocks), and a settlement after
		// the reopen indexes it as a new open ask. RebuildTx holds the document's advisory lock,
		// which the mark is ordered by. The writes credit no one, as the close's do (the zero
		// owedUpdates): no pending author is added, and the latest edit source the row names is
		// kept.
		owed, err := updateOwedStatement(artifactID, owedUpdates{})
		if err != nil {
			return RebuildReport{}, VersionResult{}, err
		}
		if err := owed.exec(ctx, tx); err != nil {
			return RebuildReport{}, VersionResult{}, err
		}
		// kept for one release: roll-window-attributes
		logUnindexedAskBlocks(s.logger, *owner.IssueKey, closedStates.marked)
	}
	// Supplied markdown whose rendering the latest version holds - byte for byte, or as another
	// renderer version's spelling of the same tree (latestVersionRow.holds) - writes no version.
	if markdown == nil || latest.holds(canonical) {
		return report, VersionResult{Version: latest.Version}, nil
	}
	// RebuildTx holds the document's advisory lock until this transaction ends, so the pending
	// authors read here are the ones the version's commit deletes.
	capture, err := s.capturePendingAuthors(ctx, tx, artifactID, nil, &actor, everyCredit)
	if err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	written, err := s.writeVersionTx(ctx, tx, artifactID, renderedTree{tree: tree, markdown: canonical, offsets: offsets}, actor, &versionWrite{
		authors: actorSlice(capture.authors),
		capture: &capture,
	})
	if err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	// A rebuild replaces the document's content with markdown its own actor wrote, so that actor
	// made the document's latest change, whatever edit the broken history still had pending. It is
	// recorded as the latest edit source for the versions that follow, and names this version's
	// edit notice (recordEditNotice), which goes when that actor is a person.
	if err := recordLatestEditSource(ctx, tx, artifactID, &actor); err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	if err := s.recordEditNotice(ctx, tx, artifactID, written.version.Number, actorSlice(capture.authors), &actor); err != nil {
		return RebuildReport{}, VersionResult{}, err
	}
	report.SourceVersion = written.version.Number
	return report, VersionResult{Version: written.version, Wrote: true, Changes: written.changes, Blocks: written.blocks}, nil
}

// holdRoomForRebuild marks artifactID as rebuilding for the transaction ctx joined, so every load
// of its room in this process is refused until that transaction ends (Ledger.holdRebuild,
// refuseIfRebuilding), and answers the cause that a room of the document may be open, or "" for
// none: roomOpenHere where open finds one in this process, roomOpenElsewhere where another
// envoy-dispatch process answers that it holds one, resident or loading (roomQueries.query), and,
// where every process must be heard from (every), roomUnanswered where a member did not answer or
// where the live processes (server_processes) outnumber the members that can be asked, and
// roomOtherBuild where a live process serves another build. A document another rebuild holds is
// refused, ErrDocumentLive, and leaves that rebuild's mark in place; a failed read of the members
// or of the live processes is ErrServiceUnavailable.
//
// Both rebuild paths take it, and their checks differ. A person's rebuild (RebuildDocument)
// replaces a history that cannot load, so no room anywhere can serve it: it tests this process by
// resident rooms alone, and goes on past a process it could not ask. An automatic rebuild
// (rebuildUpload) replaces a history that loads and that a room in any process may serve, and the
// edits such a room acknowledges after the rebuild reach no store: it tests this process by every
// room resident or loading (roomHeld), and is refused unless every live process is a member that
// answered. A member is a process whose room-sync listener is connected (roomSyncMembership), so a
// process whose listener is redialing or not yet up is live and no member, and a process of another
// build may answer by an older rule (a room it is still loading answered as none) and refuses no
// retired client: a deploy that rolls between builds holds an automatic rebuild off until it has
// ended.
// Members and live processes are compared by count, each member counted once however many listener
// connections it holds (roomQueryMembersStatement), since a member names its document service's
// process id and a live process its registry instance: a member that no longer counts as live (a
// process whose heartbeat stopped while its listener stays connected) can hide one live process
// that is no member.
//
// A room stays resident for roomIdleTimeout after its last editor leaves, and ygo's idle sweep
// that then evicts it runs every 30 seconds, so a refusal names two minutes. A room that starts
// to load in another process after that process answered reads the history this transaction has
// not yet replaced; the rebuild does not fence it. RebuildTx replaces the whole history with one
// update at head+1 and announces it, so that instance finds its stored history replaced
// (historyReplaced): its catch-up closes and reloads the room (roomCatchUps.closeReplaced), and
// until then its settlement and its browser's append are refused (ErrRoomBehindHead) and lead to
// the same close, and the reload reads the rebuilt document. An edit such a room takes from that
// process's answer until the close is not stored.
func (s *Service) holdRoomForRebuild(ctx context.Context, tx pgx.Tx, artifactID string, open func(room string) bool, every bool) (string, error) {
	if _, loaded := s.rebuilding.LoadOrStore(artifactID, struct{}{}); loaded {
		return "", fmt.Errorf("%w: document %s is already being rebuilt", ErrDocumentLive, artifactID)
	}
	ledgerFrom(ctx).holdRebuild(artifactID)
	if open(artifactID) {
		return roomOpenHere, nil
	}
	answers, members, unanswered, err := s.roomQueries.askMembers(ctx, tx, artifactID, roomQueryHolds)
	if err != nil {
		return "", fmt.Errorf("%w: ask the other processes whether they hold the document: %v", ErrServiceUnavailable, err)
	}
	for _, answer := range answers {
		if answer.holds {
			return roomOpenElsewhere, nil
		}
	}
	if !every {
		return "", nil
	}
	if len(unanswered) > 0 {
		return roomUnanswered, nil
	}
	live, err := processes.Live(ctx, tx)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrServiceUnavailable, err)
	}
	for _, process := range live {
		if process.Commit != s.buildCommit {
			return roomOtherBuild, nil
		}
	}
	if len(live) > len(members) {
		return roomUnanswered, nil
	}
	return "", nil
}

// The shared causes of person-directed and automatic rebuild refusals, and the next steps of
// liveRebuildRefusal and uploadRebuildRefused.
const (
	roomOpenHere       = "is open in this Dispatch process, or its last editor left it less than two minutes ago"
	roomOpenElsewhere  = "is open in another Dispatch process, or its last editor left it less than two minutes ago"
	roomUnanswered     = "may be open in another Dispatch process, which did not answer whether it holds it"
	roomOtherBuild     = "may be open in a Dispatch process of another build, which a deploy runs beside this one"
	roomRebuilding     = "is being rebuilt by another request now"
	askAfterTwoMinutes = "Stop. Ask a person whether to rebuild the document after two minutes"
	readAgainFirst     = "Another rebuild may already have repaired the document: read it again, and ask a person whether to rebuild it only if it still does not load"
	closeThenUpload    = "Close it in every browser, then upload again after two minutes"
	uploadAfterAnswer  = "Upload again after two minutes"
	uploadAfterDeploy  = "Upload again once the deploy has ended, in a few minutes"
	readThenUpload     = "Read the document again, then upload again"
)

// liveRebuildRefusal is every ErrDocumentLive refusal of a rebuild that names what a rebuild would
// discard: why Dispatch refused (cause), the latest saved version a rebuild from it would go back
// to, read on tx, and what the caller does next (next). One builder, so no refusal keeps advice
// another has dropped. The one ErrDocumentLive refusal it does not build is "already being
// rebuilt" (holdRoomForRebuild), which says only that a rebuild is running and offers no repair.
func liveRebuildRefusal(ctx context.Context, tx pgx.Tx, artifactID, cause, next string) error {
	latest, err := savedVersionNumber(ctx, tx, artifactID)
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: document %s %s, so Dispatch refused the rebuild. A rebuild from the latest saved version, %d, discards every edit made after it. %s",
		ErrDocumentLive, artifactID, cause, latest, next)
}

// savedVersionNumber is the number of artifactID's latest saved version, read in q: the version a
// refused rebuild names, since a rebuild discards every edit made after it, and the one a refused
// write into a retired document names (RetiredDocumentError). A retired document takes no new
// version, so its number stays the latest, and the version's own address
// (GET /api/v1/artifacts/{id}/versions/{number}) answers a read of it.
func savedVersionNumber(ctx context.Context, q Queryer, artifactID string) (int, error) {
	var number int
	if err := q.QueryRow(ctx, `
		select coalesce(max(number), 0) from artifact_versions where artifact_id = $1
	`, artifactID).Scan(&number); err != nil {
		return 0, fmt.Errorf("read latest document version number: %w", err)
	}
	return number, nil
}

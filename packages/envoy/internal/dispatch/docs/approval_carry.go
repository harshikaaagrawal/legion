package docs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/asks"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

// A person's answer is held once, on the ask's node, and the text a person approves is the
// document's words and blocks. What changes the bytes beside them is the answer's old second copy:
// the server-owned attributes of every ask block, which the release
// before wrote into every version. While two builds serve, the roll window keeps all of them in
// step with each ask (rollWindowAskAttributes); once the whole fleet runs this build, every write
// takes the answer's words and selection off, and an open ask's state, and keeps the state of an
// ask that is not open, its answerer and time and a copy's provenance (keptAskState), and every
// change of an ask's state rewrites those. Each rewrites bytes a person approved, on blocks nobody
// edited: the first accepted write once the fleet is one build does so on every document holding
// an ask block, open or answered, whose stored opener the release before wrote, since `state="open"` is
// written on every open ask. So a version whose only change from the approved one is in those
// attributes carries the approval (R10).
//
// The approval carried is the document's newest review, an approval of version A; the version
// written is N. N carries it when every difference between the two falls under one of the carry
// cases (carryCases), each of which takes out of a tree what it may change - the cases compose, so
// one version that holds several of them carries where its every difference is one of theirs -
// and nothing else differs: A's stored text and N's rendering, each taken through every case, are
// byte for byte the same (carryVerdict). The comparison is against the text the person approved,
// which an earlier release stored: A's stored markdown must be what this build renders A's tree to,
// or, for an A another renderer version stored or none stamped (pmdoc.OtherRenderer), A's tree is
// A's text as this build renders it, as the restore compares it (restoresApprovedText,
// approvedVersion), so a renderer change between A and N is no difference a case must carry. Every
// ask block of N must also agree with its node (asksAgreeWithTheirNodes: backed by a row of this document, read
// by settlement, showing no answer state other than its row's and no wording other than a decided
// row's), since a block that shows a decision nobody made, or one under words nobody decided,
// carries nothing however its bytes compare. And every block id A holds must still stand in N,
// but for the readings a case takes out.
//
// The first case is the answer carry the release before held, which the Design keeps (answerCase,
// LEGION-573): a person who approved the document and then answered one of its ask blocks has
// agreed to what that block holds, so the ask blocks whose asks the approver answered after the
// approval are no change to anything they approved, a block added since the approval among them.
// An architect adds a question after the approval, the person answers it, and that answer is the
// whole change since the version they approved, which carries their approval rather than asking
// them to approve again what they just decided. An answer counts only where the approver could
// have approved with it: at a browser, or under a credential holding the approve scope.
//
// An issue's close and its reopen keep the carry the release before held for them too. The close
// writes each open ask's block resolved, and the settlement on the closed issue that versions it
// carries no approval (versionWrite.closedIssue). The reopen writes those blocks open again, and
// the version the settlement after it writes differs from the closed issue's version in the
// server-owned attributes of those blocks alone: R10's case carries an approval of the closed
// issue's version to it, and an approval of the version from before the close carries to it
// where it holds that version's text again (restoresApprovedText).
//
// The other cases are R2's, R10's, the check marks' case, R7's and R9's. A reading never
// changes the decision it reads, so the readings of a version's decisions and of its answered
// asks, added, edited or removed, are no change to anything its reviewer approved (readingCase):
// the version a session writes when it adds its reading of a person's decision still reads
// approved, at the version it wrote. The server-owned ask attributes are R10's
// (attributeRemovalCase). An edit that only adds a check's marks, subject or program, where the
// approved block held neither does not reword the check (checkMarksCase). The answered asks the
// restore returns to the spec's `## Decisions` part, in place of the part's pointer line, are R7's
// (restoreCase): the restore changes where an ask's block stands and not its words. The decisions
// the conversion of an issue's decisions document writes into that part, and the links it gives
// an answered ask as `shaped` pointers, are R9's (conversionCase): a decision and its ties are
// outside what a spec's approval covers. Those two hold for the decisions step's own write alone
// (decisionStepCases), and take out only what that write added: an agent's upload or edit that
// makes the same change carries nothing by them, and neither does an agent's change the step's
// version keeps - a decision whose words it rewrote, a pointer it gave an ask, a block it wrote
// into the part.
//
// A version whose text is the approved text carries that approval too, before any case is weighed
// (restoresApprovedText). The document's newest review approves version A; a later version, N, is
// stored with A's text - an accidental edit undone exactly, or a version a route wrote over a
// document that changed nothing - and each ask block of N agrees with its node, so no block in it
// shows other than what was decided. Such an N holds nothing its reviewer has not agreed to, so
// Dispatch records that reviewer's approval of N in their name and of their review's own kind, in
// the transaction that writes N, rather than asking them to approve A's text again: the newest
// review of a plan.md is the plan review that approved A, so a restored plan version reads
// approved by that plan review and not by the session whose write restored it. Only the newest
// review carries: when it requests changes no approval stands, and an older approval was
// superseded by it. N holds A's text when N's markdown is A's stored markdown byte for byte. An A
// that another renderer version stored, or that no renderer version stamped (pmdoc.OtherRenderer),
// is compared as this build renders it: a renderer change (pmdoc.RendererVersion) leaves every
// version stored before it in its renderer's spelling of its tree, so N also holds A's text when
// A's markdown, read and rendered again by this build, is N's (readsAs), though N's diff against A
// shows the spelling the change made. An A this renderer version wrote is compared byte for byte
// alone.

// CarriedReviewReasonPrefix opens the reason of every review Dispatch carries forward to a later
// version: the number that follows it is the version the person approved. The reason is for a
// reader, and no code of Dispatch tells a carry by it: a person's own reason can hold the same
// words, so the carry is recorded on the review itself (carries_version, writeCarriedReview). The
// rule of migration 20261130181700 spells the sentences the releases before carries_version wrote,
// for the rows only those releases write, so a change of their words here changes no row. The
// Legion daemon reads the same words from its own module (intake.CarriedApprovalReasonPrefix),
// which no import can share.
const CarriedReviewReasonPrefix = "Carried forward from the approval of version "

// restoreReason is the reason a review carried to a version restoring the approved text records,
// naming the version of the approval it stands for (approvalOrigin), where that version's text is
// the text restored. Like every carried reason, it is written from CarriedReviewReasonPrefix
// rather than spelling that opening itself.
const restoreReason = CarriedReviewReasonPrefix + "%d: this version's text is that version's, unchanged."

// restoreCarriedReason is restoreReason where the approval restored is itself a carry: it names the
// version the person approved (approvalOrigin), then the version whose text is restored, the one
// that approval was carried to (restoredReason).
const restoreCarriedReason = CarriedReviewReasonPrefix + "%d: this version's text is version %d's, unchanged, which that approval was carried to."

// carriedReasonPrefix opens the reason of every review a carry case records, naming the version
// of the approval it stands for (approvalOrigin): CarriedReviewReasonPrefix and the version. The
// changes of the cases that carried follow it, joined, and carriedReasonEnd closes it, or
// carriedChainReasonEnd where that approval had been carried to the version compared with.
const carriedReasonPrefix = CarriedReviewReasonPrefix + "%d: "

// carriedReasonEnd closes a carried reason after the changes it names (carryVerdict) where the
// person approved the version the changes are compared with: "it" is the approval the opening
// names, and its version is that one.
const carriedReasonEnd = ", were the whole change since it."

// carriedChainReasonEnd is carriedReasonEnd where the approval the opening names had been carried
// to the version the changes are compared with, A, which is not the version the person approved
// (carryInput.carriedTo): the changes are those since A alone, so it names A, the version that
// approval was carried to, as restoreCarriedReason names the version whose text is restored.
const carriedChainReasonEnd = ", were the whole change since version %d, which that approval was carried to."

// FormGate is the form gate of The Spec (R49) as a carry asks it: whether the approval the carry
// would write in the person's name - of document, at its version, answering request, the approval
// request open on it, or nil when none is - breaks the form. An approval that answers a request
// covers each document the request names, so the gate judges each of them, as it judges the
// person's own Approve of that request. The API package's form is the one implementation
// (api.SpecForm, whose gate api.NewSpecForm sets): one function gives the documents an approval
// covers and judges each, and it reads nothing more for a document that no root of The Spec
// covers. A carry writes no approval in the person's name, and answers no open request with
// Approve, when the gate finds a break: the person's own Approve then gets the gate's refusal.
type FormGate func(ctx context.Context, tx pgx.Tx, request *model.AskApproval, document model.AskApprovalDocument) (bool, error)

// SetFormGate is the gate each carry of this service's version writes asks before it writes an
// approval (writeCarriedReview). A service built without one carries no approval at all. Its one
// caller is api.NewSpecForm: the server's boot sets the gate before its restoration settles a
// document, and each backfill command sets it on the service it writes through, so each of their
// settlements carries an approval through the same gate.
func (s *Service) SetFormGate(gate FormGate) {
	s.formGate.Store(&gate)
}

// gate is the form gate SetFormGate set, or nil, with which no carry writes anything.
func (s *Service) gate() FormGate {
	if gate := s.formGate.Load(); gate != nil {
		return *gate
	}
	return nil
}

// errApprovalCarriedTwice is the refusal a carry returns when the transaction it runs in has
// carried an approval for the same document already (refuseSecondCarry). One carry for one
// document in one transaction is what the carry's stored reads are right on: it reads the
// document's newest review (NewestReview), whose stored carry gives the approval a carried review
// names (approvalOrigin), and the approved version's text and tree (restoresApprovedText,
// approvedVersion) from the tables, and a carry earlier in the same transaction has queued a newer
// review of that document and a newer version of it than any of those reads can see, so a second
// carry would decide on a review this transaction has already moved past and record an approval
// in a person's name from it, with nothing to show for the mistake. The ledger is built to take
// several versions of one artifact in one transaction (Ledger.NextVersion), so nothing but this
// refusal holds the rule.
//
// A route that trips it is a programming error, not a user's: no caller can provoke it, and the
// refusal fails the write rather than reporting anything to a person. A route that must write
// two versions of one document in one transaction has to give the carry a read of that
// transaction's queued review (Ledger.PendingReview) and of its queued version's text
// (latestVersion) in place of the stored reads before it can carry twice.
var errApprovalCarriedTwice = errors.New("a transaction carries one document's approval at most once")

// refuseSecondCarry refuses the carry when the ledger queueing tx's writes already holds a
// pending review of artifactID (Ledger.PendingReview): writeCarriedReview alone records one
// (recordPendingReview), so its presence means this transaction has carried an approval for this
// document already (errApprovalCarriedTwice). A transaction no ledger queues holds no pending
// review and passes.
func refuseSecondCarry(ctx context.Context, tx pgx.Tx, artifactID string) error {
	if _, carried := queueFor(ctx, tx).PendingReview(artifactID); carried {
		return fmt.Errorf("carry the approval of document %s twice in one transaction: %w", artifactID, errApprovalCarriedTwice)
	}
	return nil
}

// carryApproval carries the document's newest approval to version, just written from rendered,
// when version's text is the approved text, or when every difference from it is one of the carry
// cases (the rules above). It hands sink the events it appends - the open approval request's
// ask.answered, when one is open and this carry leaves every document it names approved
// (NamedDocumentsApproved), then artifact.approved - and appends nothing when the version carries
// no approval. A version approved that holds an element this build does not know is a
// NewerContentError, which fails the version write (skipUnreadableVersion). It reads rendered.tree
// and never changes it: the tree is the live document's. steps names the decisions step's phases
// whose own write the version is (versionWrite.steps): the cases of carryCases that hold for that
// write alone weigh only for those phases (decisionStepCases).
//
// Every read and every rule run where it is called, the transaction's read phase: the newest
// review, whose stored carry gives the approval a carried review names (approvalOrigin), the ask
// rows and the copies' sources the version's blocks are held to (asksAgreeWithTheirNodes), the
// approved version's text and tree, and the request and the reviews of the other documents it
// names (writeCarriedReview). The newest review and the approved version are stored reads, which
// are right only under the rule refuseSecondCarry holds, that one transaction carries one
// document's approval at most once; the ask rows and the request are read as this transaction's
// own queued writes leave them (loadAskBlocks, openApprovalAsk). The answer and the review are
// written through write, so a transaction whose writes are queued runs them in its write phase,
// after the version they carry to.
func (s *Service) carryApproval(ctx context.Context, tx pgx.Tx, artifactID string, version model.Version, rendered renderedTree, steps decisionStepCases, sink func(model.Event)) error {
	if err := refuseSecondCarry(ctx, tx, artifactID); err != nil {
		return err
	}
	// Every version write runs this: anything past the newest review is read only once a carry is
	// possible at all, which needs an approval still standing.
	newest, err := NewestReview(ctx, tx, artifactID)
	if err != nil || newest == nil || newest.State != "approved" {
		return err
	}
	return s.carryStandingApproval(ctx, tx, artifactID, version.Number, rendered, *newest, steps, sink)
}

// carryStandingApproval is carryApproval once newest, the document's newest review, is known to be
// an approval (carryNewestApproval). It hands sink the events it appends, as carryApproval does.
func (s *Service) carryStandingApproval(ctx context.Context, tx pgx.Tx, artifactID string, number int, rendered renderedTree, newest model.ArtifactReview, steps decisionStepCases, sink func(model.Event)) error {
	return carryNewestApproval(ctx, s.logger, tx, s.events, s.gate(), artifactID, number, rendered.markdown, rendered.tree, newest, s.origins, steps, sink)
}

// CarryUploadedApproval is carryApproval for the route that writes a document version itself
// rather than through writeVersionTx - an upload that replaces a document (the api package's
// storeArtifact) - once that version, number, is queued with markdown (Ledger.QueueVersion) and
// the open approval request has moved to it (MoveApprovalAsk). tree is markdown's read-back, which
// the caller holds when its write left one, and nil otherwise, when markdown is parsed here. The
// upload runs the same rules as every other version write but the decisions step's: an upload
// that adds, edits or removes the readings of its decisions and answered asks, or that drops the
// server-owned attributes of an ask block, as every upload does, carries its approval where those
// are the whole change, and an upload that makes the change of the restore or of the conversion
// carries nothing by their cases (restoreCase, conversionCase), which no route can reach. Its
// reads run where it is called, the route's read phase, and its writes are queued there, as
// carryApproval's are; the events it appends reach the ledger of the transaction it runs in
// (eventSink), which publishes them after its Commit, beside the version move's own. gate judges
// the version's form, as every carry's (writeCarriedReview). Its lines go to the logger of that
// ledger's service (Ledger.logger).
func CarryUploadedApproval(ctx context.Context, tx pgx.Tx, broker *events.Broker, gate FormGate, artifactID string, number int, markdown string, tree *pmdoc.Node, origins text.Origins) error {
	if err := refuseSecondCarry(ctx, tx, artifactID); err != nil {
		return err
	}
	newest, err := NewestReview(ctx, tx, artifactID)
	if err != nil || newest == nil || newest.State != "approved" {
		return err
	}
	logger := ledgerFrom(ctx).logger()
	if tree == nil {
		if tree, err = pmdoc.ParseRendering(markdown); err != nil {
			return skipUnreadableVersion(logger, artifactID, number, err)
		}
	}
	return carryNewestApproval(ctx, logger, tx, broker, gate, artifactID, number, markdown, tree, *newest, origins, decisionStepCases{}, eventSink(ctx))
}

// carryNewestApproval carries newest, the document's newest review and an approval of version A,
// to version number of artifactID, written as markdown from tree: when every ask block of the
// version agrees with its node (asksAgreeWithTheirNodes), and then either the version's text is
// A's stored text byte for byte (restoresApprovedText), or every difference from it is one of the
// carry cases (carryVerdict). It appends nothing otherwise, and hands sink what it appends, as
// carryApproval does. The carry cases read A (approvedVersion) only for a version holding an ask
// block, a decision or a check block that holds a mark (holdsCheckMark): every case is a
// difference in one of those blocks, and a version holding none of them holds no mark a check
// could have gained, and either holds A's text, which restoresApprovedText has read, or holds none
// of A's decisions and ask blocks, which still have to stand. steps names the decisions step's
// phases whose own write the version is, and what that write added, and is zero for every other
// write: the cases of carryCases that hold for that write alone weigh only for those phases
// (decisionStepCases).
// The carried reason names the version the person approved (approvalOrigin), and, where newest is
// itself a carry to A of an earlier version's approval, A, the version the cases compared with
// (carryInput.carriedTo, carriedChainReasonEnd), as restoredReason does for a restore. So
// approvalOrigin, which reads newest's stored carry alone, is read before the verdict, which closes
// the reason. gate is the form gate every carry asks (writeCarriedReview), and logger the carrying
// service's, which its lines go to (logTo).
func carryNewestApproval(ctx context.Context, logger *slog.Logger, tx pgx.Tx, broker *events.Broker, gate FormGate, artifactID string, number int, markdown string, tree *pmdoc.Node, newest model.ArtifactReview, origins text.Origins, steps decisionStepCases, sink func(model.Event)) error {
	shown, agrees, err := asksAgreeWithTheirNodes(ctx, tx, artifactID, tree)
	if err != nil || !agrees {
		return err
	}
	restored, err := restoresApprovedText(ctx, tx, artifactID, newest.Version, markdown)
	if err != nil {
		return err
	}
	if restored {
		reason, origin := restoredReason(newest)
		return writeCarriedReview(ctx, logger, tx, broker, gate, artifactID, number, newest, reason, origin, origins, sink)
	}
	if len(shown.nodes) == 0 && !holdsDecision(tree) && !holdsCheckMark(tree) {
		return nil
	}
	approved, approvedText, otherRenderer, readable, err := approvedVersion(ctx, logger, tx, artifactID, newest.Version)
	if err != nil || !readable {
		return err
	}
	answered, err := answeredAskBlocks(ctx, tx, shown, approved)
	if err != nil {
		return err
	}
	input := carryInput{
		approved: approved, approvedText: approvedText, approvedOtherRenderer: otherRenderer, version: tree,
		approverAnswered: approverAnswers(shown, newest), answered: answered,
		// kept for one release: decisions-step
		decided: decidedAskBlocks(shown), steps: steps,
	}
	// kept for one release: decisions-step
	if steps.restore {
		input.restored = restoredAskBlocks(approved, tree, steps.restored, steps.restoredShaped)
	}
	origin := approvalOrigin(newest)
	if origin != newest.Version {
		input.carriedTo = newest.Version
	}
	change, carried, err := carryVerdict(input)
	if err != nil {
		return skipUnreadableVersion(logger, artifactID, number, err)
	}
	if !carried {
		return nil
	}
	return writeCarriedReview(ctx, logger, tx, broker, gate, artifactID, number, newest, fmt.Sprintf(carriedReasonPrefix, origin)+change, origin, origins, sink)
}

// restoredReason is the reason of the carry of newest, the approval of version A, to a version
// whose text is A's stored text byte for byte (restoresApprovedText), and the version that reason
// names, the version of the approval newest stands for (approvalOrigin), which the carried review
// records: restoreReason where newest is the person's own approval of A, and restoreCarriedReason
// where newest is a carry to A of the approval of an earlier version, whose text the restored
// version need not hold.
func restoredReason(newest model.ArtifactReview) (string, int) {
	origin := approvalOrigin(newest)
	if origin == newest.Version {
		return fmt.Sprintf(restoreReason, newest.Version), origin
	}
	return fmt.Sprintf(restoreCarriedReason, origin, newest.Version), origin
}

// approvalOrigin is the version of the approval newest, an approval the document carries to a
// later version, stands for, which the carried reason names and the carried review records
// (carries_version): where newest is itself a carry, the version its own row records
// (CarriesVersion), and otherwise newest's own version, where a person, or a plan review, gave it.
// Every stored carries_version is the version the person approved, so a carry of a carried
// approval names that version however many carries stand between. A carry is told by that stored
// field alone, never by newest's reason, and nothing else is read: a reason a person or an agent
// wrote in a carry's words is the reason of a review that records no carry, and newest's own
// version stands. The comparison itself is with newest's own version, whose text the carry stands
// on (restoresApprovedText, approvedVersion), and which the reason names beside the person's where
// the two differ (restoreCarriedReason, carriedChainReasonEnd). The Legion daemon reads a carried
// reason's opening alone (intake.CarriedApprovalReasonPrefix), never its number.
func approvalOrigin(newest model.ArtifactReview) int {
	if newest.CarriesVersion != nil {
		return *newest.CarriesVersion
	}
	return newest.Version
}

// versionAsks is what asksAgreeWithTheirNodes read of a version's ask blocks: each one by block id
// (askNodes), the asks of the document that index them (loadAskBlocks), what the node of each of
// those asks holds of its answer (askNodeAnswers), by ask id, and, of each block no such ask
// indexes, the ask of another document it is a copy of (readCopiedAskSources), by block id. The
// answer case reads through the rows and their nodes which asks the approver answered
// (approverAnswers), and the reading case reads through the rows and the sources whether the ask a
// block shows holds an answer (answeredAskBlocks), as settlement does.
type versionAsks struct {
	nodes   map[string]*pmdoc.Node
	rows    map[string]model.Ask
	answers map[string]askNodeAnswer
	sources map[string]copiedSource
}

// asksAgreeWithTheirNodes is every ask block of a version, tree, by block id (askNodes), and
// whether each agrees with its node: a block the row of artifactID indexes agrees with that row and
// with its ask's node as the transaction reads it (askAgreesWithItsNode, askNodeAnswers), or with
// the row alone where the row names no node, its answer's only record (onItsNode), and a block no
// row of this document indexes is a copy of an ask on another document of its owner
// (readBlockAsks, settlement's own classification) that agrees with its source and its source's
// node, or its source's row where that row names none (copyAgreesWithItsSource). A version
// holding no ask block agrees; one holding a block id twice, which settlement reads no block under
// (askNodes), or a block neither indexed nor a copy - one forged on the socket, or one whose
// update the room has not credited yet - does not, and leaves its decisions unknown to every carry
// rule. The rows, the sources and their nodes are read only for a version holding an ask block,
// and the owner only for one holding a block no row indexes; the carry opens no ask from what it
// reads, so it takes no copy lock. What it read of the blocks is answered beside the verdict
// (versionAsks).
func asksAgreeWithTheirNodes(ctx context.Context, tx pgx.Tx, artifactID string, tree *pmdoc.Node) (versionAsks, bool, error) {
	nodes, readable := askNodes(tree)
	if !readable || len(nodes) == 0 {
		return versionAsks{}, readable, nil
	}
	blocks := make([]askBlock, 0, len(nodes))
	for _, node := range nodes {
		if block, err := parseAskBlock(node); err == nil {
			blocks = append(blocks, block)
		}
	}
	read, err := readBlockAsks(ctx, tx, artifactID, nil, blocks, readCopiedAskSources)
	if err != nil {
		return versionAsks{}, false, err
	}
	// The nodes' answers are what each block is held to beside its row or its source, and what
	// the answer case reads (approverAnswers).
	// kept for one release: stored-ask-state
	answers, err := askNodeAnswers(ctx, tx, read.askIDs())
	if err != nil {
		return versionAsks{}, false, err
	}
	for id, node := range nodes {
		if ask, indexed := read.rows[id]; indexed {
			if !askAgreesWithItsNode(node, ask, onItsNode(ask, answers)) {
				return versionAsks{}, false, nil
			}
			continue
		}
		// A block that does not parse is no copy (readBlockAsks reads none for it).
		source, copied := read.sources[id]
		if !copied || !copyAgreesWithItsSource(node, source, onItsNode(source.ask, answers)) {
			return versionAsks{}, false, nil
		}
	}
	return versionAsks{nodes: nodes, rows: read.rows, answers: answers, sources: read.sources}, true, nil
}

// approverAnswers is each ask block of a version, read as asksAgreeWithTheirNodes read it (shown),
// whose ask is a row of the version's own document that its node holds answered by the person who
// gave newest, the document's newest review, after newest was given: the blocks answerCase takes
// out of both versions, by block id. The answer is the node's, laid over the row as every read of
// an answer lays it (asks.NodeAnswer.ApplyTo), which keeps the row's act where the row holds the
// node's own answer; a node that holds no answer state reads open, as asksAgreeWithTheirNodes reads
// it (onItsNode). Each answer must also be one the person could have approved with, as the release
// before held it: made at a browser, where they acted themselves (no act), or by an agent of
// theirs under a credential holding the approve scope (model.ScopeApprove). An approval is theirs
// to settle, and a credential they narrowed to the person scope alone cannot settle what they
// settle; the scopes read are the act's own, written when the answer was made, so narrowing a
// token now changes nothing it did then. A review no person gave holds no answer of its
// reviewer's, and a copy of another document's ask is no block of this document's own, so neither
// carries by it.
func approverAnswers(shown versionAsks, newest model.ArtifactReview) map[string]bool {
	if newest.Actor.Kind != "user" {
		return nil
	}
	approver := model.CanonicalLogin(newest.Actor.ID)
	var answered map[string]bool
	for id := range shown.nodes {
		ask, indexed := shown.rows[id]
		if !indexed {
			continue
		}
		// An ask whose row names no node is absent from the answers, and reads as its row holds it
		// (asks.NodeAnswer.ApplyTo).
		shown.answers[ask.ID].ApplyTo(&ask)
		answer := ask.Answer
		if ask.State != asks.StateAnswered || answer == nil || model.CanonicalLogin(answer.User) != approver ||
			!answer.At.After(newest.CreatedAt) || !answer.Act.Holds(model.ScopeApprove) {
			continue
		}
		if answered == nil {
			answered = map[string]bool{}
		}
		answered[id] = true
	}
	return answered
}

// answeredAskBlocks is each ask block of a version, read as asksAgreeWithTheirNodes read it
// (shown), whose ask holds an answer, by block id, among those that close with a reading in that
// version or in approved, the version its reviewer approved: the blocks whose readings read a
// person's decision (readingCase). Whether a block's ask holds an answer is settlement's own
// decision (readingAnswers), over the ask its own document's row indexes or, for a copy, its
// source. A version none of whose ask blocks closes with a reading, in either version, reads no
// ask.
func answeredAskBlocks(ctx context.Context, tx pgx.Tx, shown versionAsks, approved *pmdoc.Node) (map[string]bool, error) {
	var before map[string]*pmdoc.Node
	read := false
	var ids []string
	for id, node := range shown.nodes {
		if !closesWithReadings(node) {
			if !read {
				before, _ = askNodes(approved)
				read = true
			}
			if held, approvedHeld := before[id]; !approvedHeld || !closesWithReadings(held) {
				continue
			}
		}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	answers, err := readingAnswers(ctx, tx, ids, shown.rows, shown.sources)
	if err != nil {
		return nil, err
	}
	answered := make(map[string]bool, len(answers))
	for id, answer := range answers {
		if answer.answered {
			answered[id] = true
		}
	}
	return answered, nil
}

// closesWithReadings reports whether node, a decision or an ask block, closes with a block its
// type admits after its own content: a reading (pmdoc.TypedContent).
func closesWithReadings(node *pmdoc.Node) bool {
	_, admitted := pmdoc.TypedContent(node)
	return len(admitted) > 0
}

// holdsDecision reports whether tree holds a decision block anywhere.
func holdsDecision(tree *pmdoc.Node) bool {
	held := false
	pmdoc.Walk(tree, func(node *pmdoc.Node) bool {
		held = held || node.Type == decisionType
		return !held
	})
	return held
}

// copyAgreesWithItsSource reports whether node, a copy of source's ask on another document,
// agrees with it: settlement reads it (no `invalid`), and it shows no state of the source other
// than the source's, as its row or its node (onNode) holds it (showsItsAsksState with the source's
// document). Its wording is the source's by the classification that found it.
func copyAgreesWithItsSource(node *pmdoc.Node, source copiedSource, onNode model.Ask) bool {
	if _, flagged := pmdoc.AskOf(node).Invalid(); flagged {
		return false
	}
	return showsItsAsksState(node, source.ask, onNode, source.document)
}

// askAgreesWithItsNode reports whether node, an ask block of a version, agrees with ask, the row of
// its document that indexes it, and with onNode, that row with its state and answer as the ask's
// node holds them (onItsNode): settlement reads it (it carries no `invalid`); it shows no answer
// state other than the row's or the node's (showsItsAsksState), so a forged or stale state,
// answerer, time, selection or answer, or a copy's provenance on a block of this document's own,
// disagrees; and, for a row that is not open, it asks the wording the row was decided on
// (askBlock.asks, settlement's own test), which settlement writes back over a decided block. An
// open row's body is free: its question is still being written, and the row takes it.
func askAgreesWithItsNode(node *pmdoc.Node, ask, onNode model.Ask) bool {
	if _, flagged := pmdoc.AskOf(node).Invalid(); flagged {
		return false
	}
	if !showsItsAsksState(node, ask, onNode, "") {
		return false
	}
	if ask.State == asks.StateOpen {
		return true
	}
	block, err := parseAskBlock(node)
	return err == nil && block.asks(model.NewAskEditPrevious(ask))
}

// showsItsAsksState reports whether node, an ask block of a version, shows no answer state other
// than ask's - its own ask's row, or where copied names the source's document, the source's, its
// provenance among it - as one of the writes that put them there leaves it, so that it changes
// nothing: none of the seven attributes a version can store, as a version an upload wrote holds;
// the ones a version keeps once the fleet is one build (keptAskState), written from onNode, the
// ask as its node holds it (onItsNode), as every write on a fleet of one build writes them; the
// same ones written from the row, as such a write keeps them where the node is behind the row
// (keptFromItsNode), while the decisions step's catch-up has not yet stated on the node what a
// process of the release before wrote into the row - among them an open row, which that release
// reopened while the node still holds the answer, whose copy shows its provenance and no state;
// the roll window's write without the answer's words (rollWindowAskAttributesWithheld) from the
// row; or the roll window's write with them (rollWindowAskAttributes) from the row, as a version
// written while two builds serve, or by the release before, holds. Only a block every one of them
// would change shows a state neither the row nor the node holds. Its first form is R10's, which
// stays; each other goes with the kept thing that writes it.
func showsItsAsksState(node *pmdoc.Node, ask, onNode model.Ask, copied string) bool {
	return !withoutStoredAskAttributes(attributesOf(node)) ||
		// kept for one release: stored-ask-state
		!keptAskState(onNode, copied)(attributesOf(node)) ||
		// kept for one release: stored-ask-state
		// kept for one release: catch-up
		!keptAskState(ask, copied)(attributesOf(node)) ||
		// kept for one release: roll-window-attributes
		!rollWindowAskAttributesWithheld(ask, copied)(attributesOf(node)) ||
		// kept for one release: roll-window-attributes
		!rollWindowAskAttributes(true, ask, copied)(attributesOf(node))
}

// attributesOf is a node of node's type holding a copy of its attributes alone, for a write to an
// ask block's attributes to be tried on without changing node.
func attributesOf(node *pmdoc.Node) *pmdoc.Node {
	attributes := node.Attrs
	attributes.Block = maps.Clone(attributes.Block)
	return &pmdoc.Node{Type: node.Type, Attrs: attributes}
}

// writeCarriedReview writes the carry of review to version number of artifactID with reason, which
// names carries, the version of the approval review stands for (approvalOrigin): the open approval
// request's answer, Approve in the approver's name, when one is open and this carry leaves every
// document it names approved, then the approved review and its artifact.approved. It
// hands sink those events in that order, once the write phase has appended them. The carry records
// the kind of the review it carries, since it is that review's approval it follows: a plan version
// restored to the text its plan review approved stays approved by that plan review, not by the
// session that wrote the version (ReviewKindPlanReview). A row read from artifact_reviews always
// names its kind, and a review that names none is a person's, as the column's default says. The
// carry also records carries on the review it writes (carries_version), the one mark that tells
// Dispatch's carry from a review the person gave: this release sets it here alone (queueReview's
// carriesVersion), and a row the release before writes takes it from the insert trigger of
// migration 20261130181700, by the rule that reads that release's carries. It holds no document
// service: every write it makes is a package function over tx and the broker, which is what the
// upload's own caller outside this package holds (CarryUploadedApproval), and its review's warning
// goes to logger, the carrying service's (queueReview).
// Every kind of carry writes here, so the form gate judges the approval first - this version, and
// each other document of the open request the carried review is given against - and an approval
// that breaks the form carries nothing, and nothing is written or queued in anyone's name. With
// no gate, nothing is carried either.
func writeCarriedReview(ctx context.Context, logger *slog.Logger, tx pgx.Tx, broker *events.Broker, gate FormGate, artifactID string, number int, review model.ArtifactReview, reason string, carries int, origins text.Origins, sink func(model.Event)) error {
	if gate == nil {
		return nil
	}
	var askID *string
	// The request as the version write's own move left it (MoveApprovalAsk), which names this
	// version already.
	open, err := openApprovalAsk(ctx, tx, artifactID)
	if err != nil {
		return err
	}
	var request *model.AskApproval
	if open != nil {
		request = open.Approval
	}
	if breaks, err := gate(ctx, tx, request, model.AskApprovalDocument{ArtifactID: artifactID, Version: number}); err != nil || breaks {
		return err
	}
	artifact, spec, err := reviewedArtifact(ctx, tx, artifactID)
	if err != nil {
		return err
	}
	// A request that names one document - every request but one opened over a spec and its
	// issue's Verification document - is answered by this carry, as it always was. One that names
	// two is answered only once both stand approved at the versions it names, which this review
	// settles for this document; the request stays open for the other, and the carried review
	// records the request it was given against either way. The gate above judged both.
	if open != nil {
		// This document's own review, the one this carry queues, is never read back: the carry
		// hands its verdict over (carriedAtNamedVersion), which is what known is for. Every
		// other document the request names is read as this transaction's queued writes leave its
		// reviews: a review of one of them stands queued and unwritten where a carry of that
		// document ran earlier in this transaction - the reopen's follow carries each document
		// of the issue in one transaction (FollowClosedIssueVersions) - since writeCarriedReview
		// is the one writer that records a review on the ledger (recordPendingReview,
		// Ledger.PendingReview), and the table answers for every other document. A version write
		// carries once, for its own document: a copied ask's other documents are settled in
		// transactions of their own (SettleCopiesOf marks them owed), and an answer route's
		// reviews of the other named documents are queued after the block write, which writes no
		// version.
		closes, err := namedDocumentsApproved(ctx, tx, open.Approval.Documents, artifactID, carriedAtNamedVersion(open, artifactID, number), queueFor(ctx, tx))
		if err != nil {
			return err
		}
		if closes {
			if err := answerApprovalAsk(ctx, tx, broker, artifactID, open, review.Actor, reason, spec, origins, sink); err != nil {
				return err
			}
		}
		askID = &open.ID
	}
	// The carried review keeps the kind of the review it follows, which QueueReview writes into
	// the row; a review read from a row that names no kind is a person's.
	kind := cmp.Or(review.Kind, ReviewKindPerson)
	if err := write(ctx, tx, func(b *store.WriteBatch) error {
		return queueReview(logger, b, broker, artifact, number, "approved", kind, review.Actor, &reason, askID, &carries, func(_ model.ArtifactReview, event model.Event) {
			sink(event)
		})
	}); err != nil {
		return err
	}
	// The carry's own approval is this document's newest review from here on, and no read of the
	// table sees it until the write phase runs, so the read of the newest review that the write
	// advice makes later in this transaction (supersededApprovalAdvice, the standing review a
	// question's advice names) takes it off the ledger. The carry makes no such read itself: it
	// runs at most once for a document in a transaction (refuseSecondCarry).
	//
	// The ledger's review is dated with tx's now() (recordPendingReview, Ledger.Now), and the row
	// QueueReview inserts is dated by its column's default, now() (artifact_reviews.created_at,
	// migration 0014_artifact_reviews). Postgres holds now() at the transaction's start for the
	// whole transaction, and the insert runs in tx, so the two are one value: a reader before the
	// write phase names the carry at the time the stored row carries.
	return recordPendingReview(ctx, tx, artifactID, model.ArtifactReview{
		ArtifactID:     artifactID,
		Version:        number,
		State:          "approved",
		Kind:           kind,
		CarriesVersion: &carries,
		Actor:          review.Actor,
		Reason:         &reason,
		AskID:          askID,
	})
}

// restoresApprovedText reports whether markdown, the text a new version of artifactID is written
// with, holds the stored text of its version earlier, the one a person approved, by the rule a
// latest version holds a rendering (holdsRendering): byte for byte, or, where another renderer
// version stored that text or none stamped it (pmdoc.OtherRenderer), as stored text this build
// reads and renders again as markdown (readsAs), so a renderer change between the two versions
// leaves the text held. A version that stores no markdown, a file's, holds no text and compares
// false. The text compared against it is the caller's own, which it holds already - the version it
// just wrote or queued - so only the earlier version is read, and that version is a stored one by
// construction: the version of a review NewestReview read from artifact_reviews, or the version an
// open approval request names for a settlement's move (MoveApprovalAsk). One read takes the stored
// text's stamp, and the text itself only where its size is markdown's (octet_length, which reads a
// stored text's size without decompressing it) or another renderer version stored it or none
// stamped it: a version this renderer version wrote is read only for a text of its size, so the
// write of any other text reads no document, and the version of another renderer version is
// parsed and rendered only once its bytes are not markdown's. It writes nothing, so a
// transaction whose writes are queued runs it in its read phase, and that parse and render hold
// no transaction id.
func restoresApprovedText(ctx context.Context, tx pgx.Tx, artifactID string, earlier int, markdown string) (bool, error) {
	var stored *string
	var stamp *int
	err := tx.QueryRow(ctx, `
		select case when octet_length(markdown) = $3 or renderer_version is distinct from $4 then markdown end, renderer_version
		from artifact_versions
		where artifact_id = $1 and number = $2 and markdown is not null
	`, artifactID, earlier, len(markdown), pmdoc.RendererVersion).Scan(&stored, &stamp)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read document version %d: %w", earlier, err)
	}
	return stored != nil && holdsRendering(*stored, stamp, markdown), nil
}

// carriedAtNamedVersion reports whether the version this carry approves is the version the open
// request names for the carried document. A request that does not name it at all is decided by
// its other documents alone, as it always was.
func carriedAtNamedVersion(open *model.Ask, carried string, version int) bool {
	named := open.Approval.Document(carried)
	return named == nil || named.Version == version
}

// skipUnreadableVersion is carryApproval's answer to a version this parser or renderer refuses. A
// version holding an element this build does not know (pmdoc.ErrUnknownElement) is one a newer
// build wrote while two builds serve one database: this build cannot tell whether the approval
// carries, so the refusal is a NewerContentError naming the version and the element, and the
// version write fails with it - settlement writes no version and leaves the document owed, for a
// build that reads the element (skipUnreadableSettlement). Any other schema refusal is a version
// an earlier release stored, which is not this write's to fail for: the approval is not carried
// and the refusal is logged, to logger (logTo). Any other error is the write's.
func skipUnreadableVersion(logger *slog.Logger, artifactID string, number int, err error) error {
	if errors.Is(err, pmdoc.ErrUnknownElement) {
		return newerContent(fmt.Errorf("version %d: %w", number, err))
	}
	if !errors.Is(err, pmdoc.ErrSchema) {
		return err
	}
	logTo(logger).Warn("dispatch: skip carrying an approval over a document version outside the Proof schema",
		"room", artifactID, "version", number, "error", err)
	return nil
}

// askNodes is every ask node tree holds, by block id, wherever it stands: in a blockquote, a list
// item or another typed block; and whether each id is held once. A repeated id is one settlement
// reads no block under (collectAskBlocksForSettlement), so the nodes are not returned, and the
// caller carries nothing; a nil tree holds none. A version's tree is read through it
// (asksAgreeWithTheirNodes).
func askNodes(tree *pmdoc.Node) (map[string]*pmdoc.Node, bool) {
	var nodes map[string]*pmdoc.Node
	repeated := false
	pmdoc.Walk(tree, func(node *pmdoc.Node) bool {
		if !pmdoc.TypeWaitsOnPerson(node.Type) {
			return true
		}
		id := node.ID()
		if _, repeated = nodes[id]; repeated {
			return false
		}
		if nodes == nil {
			nodes = map[string]*pmdoc.Node{}
		}
		nodes[id] = node
		return true
	})
	if repeated {
		return nil, false
	}
	return nodes, true
}

// approvedVersion is the tree of the stored version number of artifactID, the markdown it is
// stored with, whether another renderer version stored that markdown or none stamped it
// (pmdoc.OtherRenderer), and whether that version could be read: a version outside the Proof
// schema is logged, to logger, and not readable, a number below 1, before the document's first
// version, is no version and not readable either, and a version holding an element this build does
// not know is an error (skipUnreadableVersion). A version that stores no markdown is not readable:
// a document holds one from before an upload made a file or an image that document (the api
// package's storeArtifact), and an approval of it - a plan review of a plan stored as a file -
// approved no text, so it carries nothing.
func approvedVersion(ctx context.Context, logger *slog.Logger, q Queryer, artifactID string, number int) (tree *pmdoc.Node, markdown string, otherRenderer, readable bool, err error) {
	if number < 1 {
		return nil, "", false, false, nil
	}
	var stored *string
	var stamp *int
	if err := q.QueryRow(ctx, `select markdown, renderer_version from artifact_versions where artifact_id = $1 and number = $2`, artifactID, number).Scan(&stored, &stamp); err != nil {
		return nil, "", false, false, fmt.Errorf("read document version %d: %w", number, err)
	}
	if stored == nil {
		return nil, "", false, false, nil
	}
	if tree, err = pmdoc.ParseRendering(*stored); err != nil {
		return nil, "", false, false, skipUnreadableVersion(logger, artifactID, number, err)
	}
	return tree, *stored, pmdoc.OtherRenderer(stamp), true, nil
}

// answerApprovalAsk answers the open approval request ask of artifactID with Approve in actor's
// name, giving reason as the answer's text, as a human's answer through the answer route is
// written, and hands sink the ask.answered event it appends on the ask's owner. The answer goes
// through the one writer of an ask's answer state (asks.PlanSettle, asks.Settled.Queue), on the
// ask's node and then its row, and what it states on the node is appended under that
// ask.answered, right after it (graphstore.QueueCaused). The write names the open state it
// answers from: a request that is no longer open is an error, not a second answer, which the
// update's guard returns (asks.ErrStateMoved), so the write phase stops there. The answer's time
// is the transaction's now() (transactionNow), as the answer route's is: each process's host
// keeps its own clock, and this one is the created_at of the ask.answered event appended here and
// of the review the carry writes beside it, and the time the answer's part is written at
// (planAskPartsCounted).
// The update, the parts, the append, the stamp and the answer's facts are one step (write); the
// event carries the row as the step leaves it, after the move this version write queued before
// it, which set the request's edited_at (RewriteApprovalAsk).
func answerApprovalAsk(ctx context.Context, tx pgx.Tx, broker *events.Broker, artifactID string, ask *model.Ask, actor model.Actor, reason, spec string, origins text.Origins, sink func(model.Event)) error {
	answeredAt, err := transactionNow(ctx, tx)
	if err != nil {
		return err
	}
	answer := model.AskAnswer{User: actor.ID, Selected: []string{ApprovalOptionApprove}, Text: &reason, At: answeredAt.UTC()}
	var held graphstore.Uncaused
	change := asks.Answered(answer)
	change.From, change.Who, change.At, change.Held = asks.StateOpen, actor, answer.At, &held
	settled, err := planSettle(ctx, tx, ask.ID, change)
	if err != nil {
		return fmt.Errorf("answer approval ask: %w", err)
	}
	// The row the update below leaves: the event carries it and the parts are read from it, so a
	// later rewording of the same request in this transaction reaches neither.
	answered := *ask
	answered.State, answered.Answer, answered.Resolution = settled.Ask.State, settled.Ask.Answer, settled.Ask.Resolution
	// The answer is a part of the request, so its text reaches the graph with it, and the
	// ask.answered below names what it moved. The parts are read through a reader of the ask's
	// own (refs.NewReader), planned here and written in the step below, after the update whose
	// row they describe. A version write that moved the request first has planned its parts
	// already, and this plan runs against what that one leaves, so the answer takes a revision
	// of its own. The answer holds the parts alone, so the step reconciles the question's
	// references after them too and settles the forms queue there (questionReconciled false).
	changes, parts, err := planAskPartsCounted(ctx, tx, refs.NewReader(ctx, tx, ask.Author, "ask", ask.ID, origins),
		answered, answer.At, false, model.ReferenceChanges{})
	if err != nil {
		return fmt.Errorf("index the parts of approval ask %s: %w", ask.ID, err)
	}
	// The request as this transaction's queued writes leave it, which is answered and no longer
	// the agent's to hand back: the move recorded the row it left (recordPendingApproval,
	// MoveApprovalAsk), and a reader of the ledger between this answer and the write phase - the
	// write's own report of the request its version moved (api.movedApprovalRequestAdvice) -
	// must see this answer rather than that move.
	recordPendingApproval(ctx, tx, artifactID, &answered)
	return write(ctx, tx, func(b *store.WriteBatch) error {
		if err := settled.Queue(b); err != nil {
			return fmt.Errorf("answer approval ask: %w", err)
		}
		if err := parts(b); err != nil {
			return fmt.Errorf("index the parts of approval ask %s: %w", ask.ID, err)
		}
		// The ask's thread_logins are read by the event's insert, after the answer's update.
		if err := broker.QueueAppendWithLogins(b, model.Event{
			IssueKey: ask.IssueKey, ArtifactID: ask.ArtifactID,
			Type: "ask.answered", Actor: actor,
			Payload: model.AskAnsweredEventPayload{AskEventPayload: model.NewAskEventPayload(answered, changes, refs.AskScopeOf(answered, spec))},
		}, events.ThreadLoginsOf(ask.ID), sink); err != nil {
			return fmt.Errorf("append approval ask answer: %w", err)
		}
		// The answer's part edges are new rows of this transaction, so they take the id of the
		// event queued just above and a ?since= read lists them.
		refs.QueueStamp(b, "ask", ask.ID)
		// What the answer states on the ask's node is appended under that same event, which no
		// statement between them appends another of (graphstore.LatestEvent).
		graphstore.QueueCaused(b, settled.Held, graphstore.LatestEvent)
		ask.State, ask.Answer, ask.Resolution = answered.State, answered.Answer, answered.Resolution
		return nil
	})
}

// WithoutAskBlocks is a copy of node's tree with every ask block left out, wherever it stands, for
// a reader that compares two versions apart from their ask blocks, as the change set of two
// versions does (GET /api/v1/artifacts/{id}/changes). A container the cut empties - a blockquote
// or a callout that held only ask blocks - is left holding one empty paragraph, which is what both
// parsers read an empty container as (withoutBlocksFilled). Each container on the way to an ask
// block is a fresh node; every other node is the parsed tree's own, which nothing here changes.
func WithoutAskBlocks(node *pmdoc.Node) *pmdoc.Node {
	cut, _ := withoutBlocksFilled(node, func(child *pmdoc.Node) bool { return pmdoc.TypeWaitsOnPerson(child.Type) })
	return cut
}

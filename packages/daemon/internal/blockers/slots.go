package blockers

import (
	"slices"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// KeptWaits is what a slot holder waits on and keeps its slot through, under the slot rule the
// facts carry (record.LineFacts.Rule): the Dispatch issues it is blocked by that are not done
// (Unfinished) and the open children its first phase waits for (record.LineFacts.ChildWaits),
// less the waits the rule gives the slot back for (waitsOf), each named once. It is what the
// holder state `issue` reads (record.HolderFacts.WaitsOnIssue), and what the admission pass marks
// the start of on the slot (admit's markSlotWaits).
//
// It is not record.LineFacts.Waits, which holds the waits that give the slot back and so names a
// started issue the release is about to free, never one that keeps its row. Under the daemon's own
// rule a link wait and a children wait both give the slot back, so a holder keeps its slot through
// a wait only where waitsOf answers nothing for it: a root waiting on a person, a tree's own root
// whose design gate has never opened, and a root that arrived carrying the row of the tree it
// left. A rule whose link wait keeps the slot (record.SlotRule.LinkWaitGivesBack false) makes
// every holder that waits on a link a holder of this kind.
func KeptWaits(rows map[string]Row, issue record.Issue, facts record.LineFacts) []string {
	given := waitsOf(rows, issue, facts)
	var kept []string
	keep := func(key string) {
		if !slices.Contains(given, key) && !slices.Contains(kept, key) {
			kept = append(kept, key)
		}
	}
	for _, key := range Unfinished(rows, issue.Key) {
		keep(key)
	}
	for _, child := range facts.ChildWaits[issue.Key].Open {
		keep(child.Key)
	}
	return kept
}

// SlotsInputs is everything one project's slots reading is read from, every part of it a read
// or a judgement the caller has already made for its line, so the reading costs no query of its
// own: the admission pass's tick (admit's tickRead) and the state's projection (projection.Project)
// each hand in what they hold.
type SlotsInputs struct {
	// Cap is the project's admission cap.
	Cap int
	// Issues are the records the line was judged from.
	Issues []record.Issue
	// Slots are the slots of the line's judgement; a slot whose issue Issues does not hold is no
	// holder of this project's.
	Slots []record.Slot
	// Rows, Facts and Line are what JudgeLine answered: the mirror rows, the facts with the held
	// set, the child waits and the started issues' waits filled, and the line.
	Rows  map[string]Row
	Facts record.LineFacts
	Line  []record.LineEntry
	// Blocked is the state's `admission.blocked` over that same judgement (Blocked).
	Blocked []record.BlockedIssue
	// Claims are the roles of the moment as a holder's state reads them (record.HolderClaim),
	// each with what of it is on its way, and Stranded the claims among them nothing will wake
	// (workflow.Stranded).
	Claims   []record.HolderClaim
	Stranded []supervise.Claim
}

// SlotsReading is the project's slots reading (record.SlotsReadingOf) over what in holds, and
// each holder by its key, with the state it is in and the time it entered it: the reading the
// state serves as `admission.slots` and the tick notice carries as `slots`, and the state and time
// each holder's `slot` carries. Each holder is read by slotHolderState, so the two callers read
// one holder alike. The first issue that waits for a slot and the holders below it are the
// decision's, only where the decision is current (record.LineFacts.RankCurrent), which JudgeLine
// judges over the issues that wait for a slot now (SlotWaiters). A started parent awaiting its
// children without a slot counts as started work without a slot, not as waiting only for a slot.
func SlotsReading(in SlotsInputs) (record.SlotsReading, map[string]record.SlotHolder) {
	byKey := make(map[string]record.Issue, len(in.Issues))
	for _, issue := range in.Issues {
		byKey[issue.Key] = issue
	}
	stranded := make(map[claim.Token]bool, len(in.Stranded))
	for _, stopped := range in.Stranded {
		stranded[stopped.Token] = true
	}
	// Each holder's claims are its issue's, gathered once here rather than walked for every
	// holder; the order within an issue is the order the claims were read in.
	claimsOf := make(map[string][]record.HolderClaim)
	for _, c := range in.Claims {
		claimsOf[c.Issue] = append(claimsOf[c.Issue], c)
	}

	holders := make([]record.SlotHolder, 0, len(in.Slots))
	byHolder := make(map[string]record.SlotHolder, len(in.Slots))
	for _, slot := range in.Slots {
		issue, own := byKey[slot.Issue]
		if !own {
			continue
		}
		state, since := slotHolderState(issue, slot, claimsOf[issue.Key], stranded, in.Rows, in.Facts)
		holder := record.SlotHolder{Issue: issue, State: state, Since: since}
		holders = append(holders, holder)
		byHolder[issue.Key] = holder
	}

	waiters := SlotWaiters(in.Line, in.Blocked)
	waits := make(map[string]bool, len(waiters))
	for _, key := range waiters {
		waits[key] = true
	}
	members := make([]record.SlotsLineMember, len(in.Line))
	for i, entry := range in.Line {
		members[i] = record.SlotsLineMember{Entry: entry, WaitsAlone: waits[entry.Issue.Key]}
	}
	var waitingParents []record.Issue
	for _, issue := range in.Issues {
		if _, holds := byHolder[issue.Key]; !holds && issue.Phase == phase.AwaitingChildren {
			waitingParents = append(waitingParents, issue)
		}
	}
	var decision *record.RankDecision
	if in.Facts.RankCurrent {
		decision = in.Facts.RankState.Decision
	}
	return record.SlotsReadingOf(in.Cap, holders, members, waitingParents, decision), byHolder
}

// SlotWaiters is the keys of the members of line that wait for a slot alone, in key order: a
// member that holds no slot and stands in no row of blocked (`admission.blocked`, Blocked), read
// over the same judgement of the line (JudgeLine). Blocked names each member a wait holds back
// (LineWaitsOn), and `admission.held` names no member of the line (record.HeldList), so no other
// row can take a member out. It is the one statement of that rule: the delivery rank ask sends
// these keys as `waiting` (admit's rankAskOf), and a decision is current only while they are the
// keys it was read for (record.RankDecision.CoversWaiting), where its answer is applied (admit's
// applyRankRead) and where the line is judged (JudgeLine). SlotsReading uses these keys for
// reading (a) (`waitOnlyForSlot`), which counts the returned members among them. Dispatch
// names the first of these keys in the decision's line, and the slots reading counts the
// holders below it (record.BelowFirstWaiting).
func SlotWaiters(line []record.LineEntry, blocked []record.BlockedIssue) []string {
	stands := make(map[string]struct{}, len(blocked))
	for _, row := range blocked {
		stands[row.Issue] = struct{}{}
	}
	var waiting []string
	for _, entry := range line {
		if _, named := stands[entry.Issue.Key]; named || entry.Holds {
			continue
		}
		waiting = append(waiting, entry.Issue.Key)
	}
	slices.Sort(waiting)
	return waiting
}

// slotHolderState is the state issue, holding slot, stands in as the slots reading reads a holder,
// and the time it entered it (record.HolderStateOf), from the facts gathered here: its roles
// (claims, its issue's own, record.HolderClaimFacts, with the tokens nothing will wake in
// stranded), which carry each start of them on its way, its hold, its root's wait on a person
// that nobody has answered, and the waits it keeps its slot through (KeptWaits, over rows and
// facts). The slots reading reads each holder by it.
//
// A start the issue owes (record.LineFacts.Owed) is a start row its roles' read already holds
// (record.HolderClaim.StartQueuedAt), and is not read a second time here: that read knows the
// role the row starts, so a start of a claim nothing will wake is none on its way.
func slotHolderState(issue record.Issue, slot record.Slot, claims []record.HolderClaim, stranded map[claim.Token]bool,
	rows map[string]Row, facts record.LineFacts,
) (record.HolderState, *time.Time) {
	holder := record.HolderFacts{Issue: issue, AdmittedAt: slot.AdmittedAt, WaitSince: slot.WaitsSince}
	record.HolderClaimFacts(&holder, claims, stranded)
	if issue.Hold != nil {
		holder.HeldSince = issue.Hold.Since
	}
	if issue.AwaitingPerson() && !issue.Answered() && claim.IsTreeRoot(issue.Key, issue.Tree) {
		holder.Person = true
		holder.PersonSince = record.KnownTime(issue.Awaiting.Since.At)
	}
	holder.WaitsOnIssue = len(KeptWaits(rows, issue, facts)) > 0
	return record.HolderStateOf(holder)
}

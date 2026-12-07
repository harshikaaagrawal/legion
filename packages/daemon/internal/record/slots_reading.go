package record

import (
	"fmt"
	"strings"
	"time"
)

// StateCount is how many slot holders, or members of the waiting line, one count of the slots
// reading names, and the oldest time among them: the time each entered the state the count is of.
type StateCount struct {
	Count int `json:"count"`
	// Oldest is the oldest of the times known among the counted, nil where the record holds a
	// time for none of them (HolderStateOf's time, a returned member's place in the line).
	Oldest *time.Time `json:"oldest,omitempty"`
}

// BelowFirstWaiting is how many slot holders rank below the first issue that waits for a slot,
// and which issue that is (blockers.SlotWaiters says which issues wait for a slot). Both come from
// the current delivery rank decision: First is the decision's First, and a holder counts where the
// decision says it is below First (RankHolder.BelowFirst). With no current decision the reading
// has none (SlotsReading.BelowFirstWaiting is nil).
type BelowFirstWaiting struct {
	Count int `json:"count"`
	// First is the key of the first issue that waits for a slot, "" where none waits.
	First string `json:"first,omitempty"`
}

// SlotsReading is what the slots in use are spent on, as `legion state`, its JSON body
// (api.Admission.Slots) and the controller's tick notice (Notice.Slots) all give it: the slots in
// use and the cap, how many of those holders are P0, the holders counted by state (HolderState),
// the two readings of started work that waits without a slot, and the holders that rank below the
// first issue that waits for a slot. Line is the same reading as one sentence (SlotsLine), so the
// three surfaces print one text.
//
// Every holder is a slot in use and in one of the five states, a P0 holder too, so InUse can be
// more than Cap and the five states add up to InUse.
type SlotsReading struct {
	InUse int `json:"inUse"`
	Cap   int `json:"cap"`
	// P0 is how many of the holders are P0: the holders admission treats as P0, which start and
	// hold their slot outside the cap (Issue.StartsNow). It is counted by SlotHolders.Add, which
	// counts HoldersOf's P0 into `admission.p0Holders`, so the two numbers are one count of one
	// record.
	P0      int        `json:"p0"`
	Working StateCount `json:"working"`
	Stopped StateCount `json:"stopped"`
	Person  StateCount `json:"person"`
	Issue   StateCount `json:"issue"`
	Idle    StateCount `json:"idle"`
	// WaitOnlyForSlot is reading (a): the members of the line's returned part that hold no slot
	// and stand in no row of admission.blocked, a member released for a wait whose wait has ended
	// among them although its kind stays waiting_on_issue until its promotion.
	WaitOnlyForSlot StateCount `json:"waitOnlyForSlot"`
	// StartedWithoutSlot is reading (b): every started issue before its review that holds no slot,
	// its waits on other issues included: each member of the line's returned part that holds no
	// slot, and each started parent that waits in awaiting_children holding none, which stands in
	// no line.
	StartedWithoutSlot StateCount `json:"startedWithoutSlot"`
	// BelowFirstWaiting is nil, and absent on the wire, exactly where no current delivery rank
	// decision orders the line: the count waits for Dispatch's decision.
	BelowFirstWaiting *BelowFirstWaiting `json:"belowFirstWaiting,omitempty"`
	// Line is the reading as the one sentence SlotsLine writes, and nothing else writes.
	Line string `json:"line"`
}

// SlotsLineMember is a waiting line entry and whether it waits for a slot alone (blockers.SlotWaiters).
type SlotsLineMember struct {
	Entry      LineEntry
	WaitsAlone bool
}

// SlotHolder is an issue holding a slot, with its state and the time it entered it.
type SlotHolder struct {
	Issue Issue
	State HolderState
	Since *time.Time
}

// SlotsReadingOf is the slots reading of a project whose admission cap is cap, whose slot holders
// are holders, whose waiting line is line, in the line's own order, whose started parents that
// wait in awaiting_children holding no slot are waitingParents, and whose current delivery rank
// decision is decision, nil where the line has none. Every reader of the reading builds
// it here, the state projection and the admission pass's tick alike, so the text, the JSON and the
// tick notice give the same numbers. Every holder counts in InUse and in one of the five states,
// and P0 counts the holders that start outside the cap by the one rule that counts
// `admission.p0Holders` (SlotHolders.Add). The first issue that waits for a slot and the holders
// below it are the decision's (BelowFirstWaiting).
//
// Each count's oldest time is the oldest of its members' known times: a holder's is the time it
// entered its state (SlotHolder.Since), a member of the line's is the moment its work came back
// (LineEntry.Since), and a waiting parent's is the moment its wait on its children began
// (ChildrenWait.Since). Reading (a) counts returned members without slots whose WaitsAlone is
// true, regardless of kind: a member released for a wait whose wait has ended keeps the kind
// waiting_on_issue until its promotion. Reading (a) does not count waiting parents: their next
// start waits on their open children.
func SlotsReadingOf(cap int, holders []SlotHolder, line []SlotsLineMember, waitingParents []Issue, decision *RankDecision) SlotsReading {
	reading := SlotsReading{InUse: len(holders), Cap: cap}
	counts := map[HolderState]*StateCount{
		HolderWorking: &reading.Working, HolderStopped: &reading.Stopped, HolderPerson: &reading.Person,
		HolderIssue: &reading.Issue, HolderIdle: &reading.Idle,
	}
	var held SlotHolders
	for _, holder := range holders {
		held.Add(holder.Issue)
		if count, known := counts[holder.State]; known {
			count.add(holder.Since)
		}
	}
	reading.P0 = held.P0
	for _, member := range line {
		if member.Entry.Holds || member.Entry.Part != PartReturned {
			continue
		}
		since := KnownTime(member.Entry.Since)
		reading.StartedWithoutSlot.add(since)
		if member.WaitsAlone {
			reading.WaitOnlyForSlot.add(since)
		}
	}
	for _, parent := range waitingParents {
		var since *time.Time
		if parent.ChildrenWait != nil {
			since = KnownTime(parent.ChildrenWait.Since)
		}
		reading.StartedWithoutSlot.add(since)
	}
	if decision != nil {
		reading.BelowFirstWaiting = &BelowFirstWaiting{First: decision.First}
		if decision.First != "" {
			below := make(map[string]bool, len(decision.Holders))
			for _, holder := range decision.Holders {
				below[holder.Issue] = holder.BelowFirst
			}
			for _, holder := range holders {
				if below[holder.Issue.Key] {
					reading.BelowFirstWaiting.Count++
				}
			}
		}
	}
	reading.Line = SlotsLine(reading)
	return reading
}

// add counts one more member whose time is at, nil where the record holds none, keeping the
// oldest known time.
func (c *StateCount) add(at *time.Time) {
	c.Count++
	if at != nil && (c.Oldest == nil || at.Before(*c.Oldest)) {
		utc := at.UTC()
		c.Oldest = &utc
	}
}

// slotsLineMinute is how the slots line prints a time: UTC, to the minute.
const slotsLineMinute = "2006-01-02T15:04Z"

// SlotsLine is the slots reading as one sentence, the line `legion state` prints after its
// admission count line and the reading carries as Line:
//
//	slots: <inUse> of <cap> in use (<p0> P0): <n> working (oldest <t>), <n> stopped (oldest <t>), <n> person (oldest <t>), <n> issue (oldest <t>), <n> idle (oldest <t>). Started work without a slot: <n> wait only for a slot (oldest <t>), <n> in all (oldest <t>). <n> holders rank below <KEY>, which waits for a slot.
//
// The number of P0 holders follows the slots in use and is always printed, `(0 P0)` among them,
// as each of the five states prints its number when it is 0. Each of the five states prints its
// number and the oldest time in it. A count with no known time prints no oldest, a time prints as
// 2006-01-02T15:04Z, one holder reads "1 holder ranks below", where no current delivery rank
// decision orders the line the last sentence reads "The count of holders below the first waiting
// issue waits for Dispatch's delivery rank decision.", and where no issue waits for a slot it
// reads "No issue waits for a slot."
func SlotsLine(r SlotsReading) string {
	var line strings.Builder
	fmt.Fprintf(&line, "slots: %d of %d in use (%d P0): %s, %s, %s, %s, %s. ", r.InUse, r.Cap, r.P0,
		r.Working.said("working"), r.Stopped.said("stopped"), r.Person.said("person"), r.Issue.said("issue"),
		r.Idle.said("idle"))
	fmt.Fprintf(&line, "Started work without a slot: %s, %s. ", r.WaitOnlyForSlot.said("wait only for a slot"),
		r.StartedWithoutSlot.said("in all"))
	switch below := r.BelowFirstWaiting; {
	case below == nil:
		line.WriteString("The count of holders below the first waiting issue waits for Dispatch's delivery rank decision.")
	case below.First == "":
		line.WriteString("No issue waits for a slot.")
	case below.Count == 1:
		fmt.Fprintf(&line, "1 holder ranks below %s, which waits for a slot.", below.First)
	default:
		fmt.Fprintf(&line, "%d holders rank below %s, which waits for a slot.", below.Count, below.First)
	}
	return line.String()
}

// said is one count as the slots line prints it: the number, what it counts, and the oldest time
// where the count has members and a time is known for one of them.
func (c StateCount) said(what string) string {
	if c.Count == 0 || c.Oldest == nil {
		return fmt.Sprintf("%d %s", c.Count, what)
	}
	return fmt.Sprintf("%d %s (oldest %s)", c.Count, what, c.Oldest.UTC().Format(slotsLineMinute))
}

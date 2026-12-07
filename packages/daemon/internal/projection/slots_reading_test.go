package projection

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// slotsProject is the Dispatch project every slots reading test records its issues under.
const slotsProject = "ACME"

// slotsAt is the instant the slots reading tests project at, and every time of their records is
// counted back from it.
var slotsAt = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

// slotsBefore is the instant minutes before slotsAt.
func slotsBefore(minutes int) time.Time {
	return slotsAt.Add(-time.Duration(minutes) * time.Minute)
}

// slotsBeforePtr is slotsBefore as the pointer a time the record may not hold is carried in.
func slotsBeforePtr(minutes int) *time.Time {
	at := slotsBefore(minutes)
	return &at
}

// slotsRoot is a root of its own tree under slotsProject, built by lineIssue, this package's one
// builder of a record with the fields each judgement of the pass reads.
func slotsRoot(key, status string, stands phase.Phase, rank string) record.Issue {
	issue := lineIssue(key, key, status, stands, rank)
	issue.Project = slotsProject
	return issue
}

// slotsChild is a child of the root tree, hanging directly under it.
func slotsChild(key, tree, status string, stands phase.Phase, rank string) record.Issue {
	issue := lineIssue(key, tree, status, stands, rank)
	issue.Project = slotsProject
	issue.Parent = record.ParentOf(tree)
	return issue
}

// linkWaitKeepsTheSlot is the daemon's own rule with one choice changed: a started issue that
// waits on an unfinished Dispatch blocked_by link keeps its slot through the wait, which is the
// rule under which a slot holder waits on another issue and the holder state `issue` is read.
func linkWaitKeepsTheSlot() record.SlotRule {
	rule := record.MainRule
	rule.Name = "main with a link wait that keeps the slot"
	rule.KeepsSlotIn = slices.Clone(rule.KeepsSlotIn)
	rule.LinkWaitGivesBack = false
	return rule
}

// slotsFixture is one project's records as the projection reads them, built issue by issue: the
// store, the claims of the moment, the claims the daemon judges nothing will wake, the slot rule
// and the admission cap.
type slotsFixture struct {
	store    projectionStore
	claims   []supervise.Claim
	stranded []supervise.Claim
	rule     record.SlotRule
	cap      int
}

// runs opens tree: its lifecycle stands open under the workflow and its root's design gate
// stands open, approved ten hours before slotsAt, unless the fixture gave that root a gate of
// its own already.
func (f *slotsFixture) runs(tree string) {
	if !slices.Contains(f.store.lifecycles, tree) {
		f.store.lifecycles = append(f.store.lifecycles, tree)
	}
	if f.store.gates == nil {
		f.store.gates = map[string]map[record.DesignStep]record.DesignGate{}
	}
	if _, gated := f.store.gates[tree]; !gated {
		f.store.gates[tree] = openGate(tree, slotsBefore(600))
	}
}

// add records issue, holding no slot.
func (f *slotsFixture) add(issue record.Issue) {
	f.store.issues = append(f.store.issues, issue)
}

// hold records issue as a slot holder: its record, its slot taken at admitted and its tree
// running (runs).
func (f *slotsFixture) hold(issue record.Issue, admitted time.Time) {
	f.add(issue)
	f.store.slots = append(f.store.slots, record.Slot{Issue: issue.Key, Index: len(f.store.slots), AdmittedAt: admitted})
	f.runs(issue.Tree)
}

// waitsOn records that issue, already recorded, is blocked_by blocker on Dispatch, its own row at
// the status its record shows Dispatch, and blocker's row at status.
func (f *slotsFixture) waitsOn(issue, blocker, status string) {
	own := ""
	for _, recorded := range f.store.issues {
		if recorded.Key == issue {
			own = recorded.DispatchStatus
		}
	}
	f.store.mirror = append(f.store.mirror,
		record.DispatchIssueRow{Key: issue, Project: slotsProject, Status: own, Blockers: []string{blocker}})
	for _, row := range f.store.mirror {
		if row.Key == blocker {
			return
		}
	}
	f.store.mirror = append(f.store.mirror, record.DispatchIssueRow{Key: blocker, Project: slotsProject, Status: status})
}

// owes records that issue owes its worker a start whose row was written at created.
func (f *slotsFixture) owes(issue string, created time.Time) {
	f.store.owed = append(f.store.owed, record.OwedStart{Issue: issue, ID: int64(len(f.store.owed) + 1), CreatedAt: created})
}

// claim records the claim of role on issue in state, shaped by shape where it is not nil.
func (f *slotsFixture) claim(t *testing.T, issue, tree string, role claim.Role, state supervise.ClaimState, shape func(*supervise.Claim)) supervise.Claim {
	t.Helper()
	project, err := claim.ProjectToken(slotsProject)
	if err != nil {
		t.Fatal(err)
	}
	token, err := claim.NewToken(project, issue, role)
	if err != nil {
		t.Fatal(err)
	}
	current := supervise.Claim{Token: token, Project: project, Tree: tree, Issue: issue, Role: role, Generation: 1,
		TreeEpoch: 1, State: state, Session: "ses_" + string(token)}
	if shape != nil {
		shape(&current)
	}
	f.claims = append(f.claims, current)
	return current
}

// project is the state Project builds from the fixture at slotsAt, its holders' claims read from
// the fixture's whole claims (record.HolderClaimsOf).
func (f *slotsFixture) project(t *testing.T) api.State {
	t.Helper()
	state, err := Project(context.Background(), Inputs{Store: f.store, Project: slotsProject, Claims: f.claims,
		HolderClaims: record.HolderClaimsOf(f.claims), Stranded: f.stranded, Now: slotsAt, SlotRule: f.rule, Cap: f.cap})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	return state
}

// slotsReadingOf is the state's slots reading, failing the test where the state carries none.
func slotsReadingOf(t *testing.T, state api.State) record.SlotsReading {
	t.Helper()
	if state.Admission.Slots == nil {
		t.Fatalf("the state carries no admission.slots: the projection reads no slots (admission.active %v, admission.waiting %v)",
			state.Admission.Active, state.Admission.Waiting)
	}
	return *state.Admission.Slots
}

// countSaid is one count of the reading as a failure message reads it.
func countSaid(count record.StateCount) string {
	if count.Oldest == nil {
		return fmt.Sprintf("%d with no oldest time", count.Count)
	}
	return fmt.Sprintf("%d, oldest %s", count.Count, count.Oldest.Format(time.RFC3339))
}

// countsEqual says whether two counts of a reading are the same number with the same oldest time.
func countsEqual(a, b record.StateCount) bool {
	return a.Count == b.Count && sameInstant(a.Oldest, b.Oldest)
}

// sinceSaid is a holder's time as a failure message reads it.
func sinceSaid(at *time.Time) string {
	if at == nil {
		return "no time"
	}
	return at.Format(time.RFC3339)
}

// stateCounts is the five holder-state counts of a reading, by state.
func stateCounts(reading record.SlotsReading) map[record.HolderState]record.StateCount {
	return map[record.HolderState]record.StateCount{
		record.HolderWorking: reading.Working,
		record.HolderStopped: reading.Stopped,
		record.HolderPerson:  reading.Person,
		record.HolderIssue:   reading.Issue,
		record.HolderIdle:    reading.Idle,
	}
}

// Every slot in use is counted under exactly one of the five holder states,
// so the five numbers add up to the slots in use, which is every issue `admission.active` names,
// beside the cap, and a P0 holder is one of them, so the slots in use can be more than the cap.
// The reading also gives how many of those holders are P0, the number `admission.p0Holders`
// gives (record.SlotHolders.Add, which reads record.Issue.StartsNow), so the two are one count.
// Five projects: one holder in each state with a slot left free, every holder at work under a
// full cap, no holder at all while a root waits, P0 holders within the cap (one by its own
// priority, one by the priority Dispatch resolves, and a child of a P0 tree root that Dispatch
// resolves to nothing, which is no P0), and P0 holders that put the slots in use above the cap.
func TestTheFiveStatesAddUpToTheSlotsInUse(t *testing.T) {
	for _, tc := range []struct {
		name   string
		build  func(t *testing.T, f *slotsFixture)
		cap    int
		wantP0 int
		want   map[record.HolderState]int
	}{
		{
			name: "one holder in each state, a slot left free",
			cap:  6,
			build: func(t *testing.T, f *slotsFixture) {
				f.hold(slotsRoot("ACME-1", "in_progress", phase.Implementing, "a"), slotsBefore(180))
				f.claim(t, "ACME-1", "ACME-1", claim.RoleImplementer, supervise.StateWorking, func(c *supervise.Claim) {
					c.LastTurnStart = slotsBefore(30)
				})
				held := slotsRoot("ACME-2", "in_progress", phase.Held, "b")
				held.Hold = &record.Hold{From: phase.Implementing}
				f.hold(held, slotsBefore(180))
				asking := slotsRoot("ACME-3", "in_progress", phase.AwaitingPerson, "c")
				asking.Awaiting = &record.Awaiting{Ask: "ask-3", Since: record.EventMark{Seq: 5, At: slotsBefore(120)}}
				f.hold(asking, slotsBefore(180))
				f.hold(slotsRoot("ACME-4", "in_progress", phase.Implementing, "d"), slotsBefore(180))
				f.waitsOn("ACME-4", "ACME-90", "in_progress")
				f.hold(slotsRoot("ACME-5", "in_progress", phase.Implementing, "e"), slotsBefore(180))
			},
			want: map[record.HolderState]int{record.HolderWorking: 1, record.HolderStopped: 1, record.HolderPerson: 1,
				record.HolderIssue: 1, record.HolderIdle: 1},
		},
		{
			name: "every holder at work, the cap full",
			cap:  3,
			build: func(t *testing.T, f *slotsFixture) {
				for i, key := range []string{"ACME-11", "ACME-12", "ACME-13"} {
					f.hold(slotsRoot(key, "in_progress", phase.Implementing, key), slotsBefore(180))
					f.claim(t, key, key, claim.RoleImplementer, supervise.StateWorking, func(c *supervise.Claim) {
						c.LastTurnStart = slotsBefore(10 * (i + 1))
					})
				}
				f.add(slotsRoot("ACME-14", "todo", phase.Admitted, "z"))
			},
			want: map[record.HolderState]int{record.HolderWorking: 3},
		},
		{
			name: "no holder while a root waits",
			cap:  2,
			build: func(t *testing.T, f *slotsFixture) {
				f.add(slotsRoot("ACME-21", "todo", phase.Admitted, "a"))
			},
			want: map[record.HolderState]int{},
		},
		{
			name:   "P0 holders within the cap, and a child of a P0 root that is no P0",
			cap:    5,
			wantP0: 2,
			build: func(t *testing.T, f *slotsFixture) {
				// A root that is P0 by its own priority, at work.
				ownP0 := slotsRoot("ACME-31", "in_progress", phase.Implementing, "a")
				ownP0.Priority = record.P0
				f.hold(ownP0, slotsBefore(180))
				f.claim(t, "ACME-31", "ACME-31", claim.RoleImplementer, supervise.StateWorking, func(c *supervise.Claim) {
					c.LastTurnStart = slotsBefore(30)
				})
				// A root with no priority of its own that Dispatch resolves to P0 from another issue.
				resolvedP0 := slotsRoot("ACME-32", "in_progress", phase.Implementing, "b")
				resolvedP0.Resolved = record.Resolved{Priority: record.P0, From: "OTHER-9", Known: true}
				f.hold(resolvedP0, slotsBefore(180))
				// A child of the P0 root with no priority that Dispatch resolves to nothing: no P0,
				// since admission never reads its root's priority (record.Issue.StartsNow).
				f.hold(slotsChild("ACME-33", "ACME-31", "in_progress", phase.Implementing, "c"), slotsBefore(180))
			},
			want: map[record.HolderState]int{record.HolderWorking: 1, record.HolderIdle: 2},
		},
		{
			name:   "P0 holders put the slots in use above the cap",
			cap:    2,
			wantP0: 3,
			build: func(t *testing.T, f *slotsFixture) {
				// Two holders that the cap counts, which fill it.
				f.hold(slotsRoot("ACME-41", "in_progress", phase.Implementing, "a"), slotsBefore(180))
				f.claim(t, "ACME-41", "ACME-41", claim.RoleImplementer, supervise.StateWorking, func(c *supervise.Claim) {
					c.LastTurnStart = slotsBefore(40)
				})
				held := slotsRoot("ACME-42", "in_progress", phase.Held, "b")
				held.Hold = &record.Hold{From: phase.Implementing}
				f.hold(held, slotsBefore(180))
				// Three P0 holders outside it: an own P0 at work, an own P0 that Dispatch resolves
				// to P0 too, which waits on a person, and one resolved from another issue.
				ownP0 := slotsRoot("ACME-43", "in_progress", phase.Implementing, "c")
				ownP0.Priority = record.P0
				f.hold(ownP0, slotsBefore(180))
				f.claim(t, "ACME-43", "ACME-43", claim.RoleImplementer, supervise.StateWorking, func(c *supervise.Claim) {
					c.LastTurnStart = slotsBefore(20)
				})
				asking := slotsRoot("ACME-44", "in_progress", phase.AwaitingPerson, "d")
				asking.Priority = record.P0
				asking.Resolved = record.Resolved{Priority: record.P0, Known: true}
				asking.Awaiting = &record.Awaiting{Ask: "ask-44", Since: record.EventMark{Seq: 5, At: slotsBefore(90)}}
				f.hold(asking, slotsBefore(180))
				resolvedP0 := slotsRoot("ACME-45", "in_progress", phase.Implementing, "e")
				resolvedP0.Resolved = record.Resolved{Priority: record.P0, From: "OTHER-9", Known: true}
				f.hold(resolvedP0, slotsBefore(180))
			},
			want: map[record.HolderState]int{record.HolderWorking: 2, record.HolderStopped: 1, record.HolderPerson: 1,
				record.HolderIdle: 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &slotsFixture{rule: linkWaitKeepsTheSlot(), cap: tc.cap}
			tc.build(t, f)
			state := f.project(t)
			holders := 0
			for _, n := range tc.want {
				holders += n
			}
			if len(state.Admission.Active) != holders {
				t.Fatalf("fixture: admission.active = %v, want the %d holders the fixture records", state.Admission.Active, holders)
			}

			reading := slotsReadingOf(t, state)
			if reading.InUse != len(state.Admission.Active) || reading.Cap != tc.cap {
				t.Errorf("the reading says %d of %d in use, want %d of %d: every issue admission.active names, of the cap",
					reading.InUse, reading.Cap, len(state.Admission.Active), tc.cap)
			}
			if reading.P0 != tc.wantP0 {
				t.Errorf("the reading says %d P0 holders, want %d: the holders admission treats as P0 (record.Issue.StartsNow)",
					reading.P0, tc.wantP0)
			}
			if held := state.Admission.P0Holders; held == nil {
				t.Errorf("admission.p0Holders is absent, want the reading's %d P0 holders beside it", reading.P0)
			} else if reading.P0 != *held {
				t.Errorf("the reading says %d P0 holders and admission.p0Holders says %d: one count of one record", reading.P0, *held)
			}
			if want := fmt.Sprintf("slots: %d of %d in use (%d P0): ", holders, tc.cap, tc.wantP0); !strings.HasPrefix(reading.Line, want) {
				t.Errorf("the reading's line is %q, want it to open %q", reading.Line, want)
			}
			sum := 0
			counts := stateCounts(reading)
			for _, holderState := range record.HolderStates {
				count := counts[holderState]
				sum += count.Count
				if count.Count != tc.want[holderState] {
					t.Errorf("%s = %s, want %d", holderState, countSaid(count), tc.want[holderState])
				}
			}
			if sum != reading.InUse {
				t.Errorf("the five states count %d holders and the reading %d slots in use: each holder is in exactly one state", sum, reading.InUse)
			}
		})
	}
}

// Readings (a) and (b) of started work that waits without a slot, each with its
// number and its oldest time. Reading (a) is the members of the line's returned part that hold no
// slot and stand in no row of admission.blocked: here an owed start, and a root released for a
// wait whose wait has ended, which keeps the kind waiting_on_issue until its promotion, so the
// kind does not decide it. Reading (b) is every member of the returned part that holds no slot:
// those two and a root released for a wait that still waits on a link. A root a person answered
// that holds its slot is a returned member in neither; an issue past its review owing a start is
// in no line and in neither, and so are the members of the starting part. The oldest time of each
// reading is the place in the line of its oldest member, which the issue past its review would
// move if it were counted.
func TestReadingsOfStartedWorkWithoutASlot(t *testing.T) {
	f := &slotsFixture{cap: 4}
	// A running tree whose root holds a slot at work, its child owing its tester a start, and a
	// second child whose first phase waits in the starting part.
	f.hold(slotsRoot("ACME-10", "in_progress", phase.Implementing, "b"), slotsBefore(400))
	f.add(slotsChild("ACME-12", "ACME-10", "testing", phase.Testing, "d"))
	f.owes("ACME-12", slotsBefore(180))
	f.add(slotsChild("ACME-11", "ACME-10", "todo", phase.Admitted, "c"))
	// A root a person answered, holding the slot its wait kept.
	answeredAt := slotsBefore(150)
	answered := slotsRoot("ACME-20", "in_progress", phase.AwaitingPerson, "e")
	answered.Awaiting = &record.Awaiting{Ask: "ask-20", Since: record.EventMark{Seq: 5, At: slotsBefore(300)},
		AnsweredAt: &answeredAt, AnsweredBy: record.AnsweredByAsk}
	f.hold(answered, slotsBefore(400))
	// A root released for a wait on a link that has since finished, and one whose link is still
	// open.
	ended := slotsRoot("ACME-30", "in_progress", phase.Implementing, "f")
	ended.ReleasedForWaitAt = slotsBeforePtr(240)
	f.add(ended)
	f.runs("ACME-30")
	f.waitsOn("ACME-30", "ACME-91", "done")
	waiting := slotsRoot("ACME-40", "in_progress", phase.Implementing, "g")
	waiting.ReleasedForWaitAt = slotsBeforePtr(300)
	f.add(waiting)
	f.runs("ACME-40")
	f.waitsOn("ACME-40", "ACME-92", "in_progress")
	// An issue past its review that owes a start, older than every member of the line.
	f.add(slotsRoot("ACME-50", "needs_review", phase.Merging, "h"))
	f.runs("ACME-50")
	f.owes("ACME-50", slotsBefore(360))
	// A root waiting for its tree to be opened.
	f.add(slotsRoot("ACME-60", "todo", phase.Admitted, "z"))

	state := f.project(t)
	for key, want := range map[string]string{
		"ACME-12": "returned returning holds no slot",
		"ACME-20": "returned answered holds a slot",
		"ACME-30": "returned waiting_on_issue holds no slot",
		"ACME-40": "returned waiting_on_issue holds no slot",
		"ACME-11": "starting first_phase holds no slot",
		"ACME-60": "starting queued_root holds no slot",
	} {
		view := state.Issues[key].WaitingLine
		if view == nil {
			t.Fatalf("fixture: %s stands in no line (admission.waiting %v), want %s", key, state.Admission.Waiting, want)
		}
		holds := "holds no slot"
		if view.HoldsSlot != nil && *view.HoldsSlot {
			holds = "holds a slot"
		}
		if got := view.Part + " " + view.Kind + " " + holds; got != want {
			t.Fatalf("fixture: %s stands in the line as %q, want %q", key, got, want)
		}
	}
	if state.Issues["ACME-50"].WaitingLine != nil {
		t.Fatalf("fixture: ACME-50, past its review, stands in the line: %v", state.Admission.Waiting)
	}
	blocked := map[string]bool{}
	for _, row := range state.Admission.Blocked {
		blocked[row.Issue] = true
	}
	if !blocked["ACME-40"] || blocked["ACME-30"] {
		t.Fatalf("fixture: admission.blocked = %v, want ACME-40, whose link is open, and not ACME-30, whose link finished", state.Admission.Blocked)
	}

	reading := slotsReadingOf(t, state)
	if want := (record.StateCount{Count: 2, Oldest: slotsBeforePtr(240)}); !countsEqual(reading.WaitOnlyForSlot, want) {
		t.Errorf("reading (a), waitOnlyForSlot = %s, want %s: the owed start ACME-12 and ACME-30, released for a wait that has ended",
			countSaid(reading.WaitOnlyForSlot), countSaid(want))
	}
	if want := (record.StateCount{Count: 3, Oldest: slotsBeforePtr(300)}); !countsEqual(reading.StartedWithoutSlot, want) {
		t.Errorf("reading (b), startedWithoutSlot = %s, want %s: ACME-12, ACME-30 and ACME-40, which still waits on its link",
			countSaid(reading.StartedWithoutSlot), countSaid(want))
	}
}

// The count of holders below the first issue that waits for a slot, and that issue's key, both
// from the stored decision: First names the issue, and a holder counts where the decision says it
// is below First. An issue waits for a slot where it is a member of the line, in either part,
// that holds no slot and stands in no row of admission.blocked (blockers.SlotWaiters), and the
// decision is current only while it was read for exactly those issues. Each case names them, so a
// case whose decision is current shows which members wait. A case that stores no order of its own
// reads under one that keeps the line's order (waitingOrder). Where the stored decision is not
// current — the line changed, the holders changed, the issues that wait for a slot changed, or it
// expired — the reading gives no belowFirstWaiting, and its line says the count waits for
// Dispatch's decision.
func TestHoldersBelowTheFirstWaitingIssue(t *testing.T) {
	// line81 is a project whose one waiting issue is ACME-81 and whose one holder is ACME-82.
	line81 := func(f *slotsFixture) {
		f.add(slotsRoot("ACME-81", "todo", phase.Admitted, "a"))
		f.hold(slotsRoot("ACME-82", "in_progress", phase.Implementing, ""), slotsBefore(180))
	}
	for _, tc := range []struct {
		name  string
		build func(f *slotsFixture)
		// waiting is the fixture's issues that wait for a slot, first the decision's First, and
		// below the holders the decision puts below First.
		waiting []string
		first   string
		below   []string
		// spoil changes the decision after the case built it, and unread is why that leaves the
		// stored decision not current, "" where it is.
		spoil  func(d *record.RankDecision)
		unread string
	}{
		{
			name: "a returned issue and a queued root",
			build: func(f *slotsFixture) {
				f.add(slotsRoot("ACME-20", "testing", phase.Testing, "m"))
				f.runs("ACME-20")
				f.owes("ACME-20", slotsBefore(60))
				f.hold(slotsRoot("ACME-21", "in_progress", phase.Implementing, ""), slotsBefore(180))
				f.hold(slotsRoot("ACME-22", "in_progress", phase.Implementing, ""), slotsBefore(180))
				f.add(slotsRoot("ACME-24", "todo", phase.Admitted, "u"))
			},
			waiting: []string{"ACME-20", "ACME-24"},
			first:   "ACME-20",
			below:   []string{"ACME-22"},
		},
		{
			name: "a first-phase child, beside a member a link holds back",
			build: func(f *slotsFixture) {
				// The tree whose child waits: its root holds a slot at admitted under an open
				// gate, and a second child of it holds one at work.
				f.hold(slotsRoot("ACME-30", "in_progress", phase.Admitted, ""), slotsBefore(180))
				f.add(slotsChild("ACME-31", "ACME-30", "todo", phase.Admitted, "p"))
				f.hold(slotsChild("ACME-32", "ACME-30", "in_progress", phase.Implementing, ""), slotsBefore(180))
				// A returned member a link holds back, and a root waiting for its tree.
				released := slotsRoot("ACME-37", "in_progress", phase.Implementing, "b")
				released.ReleasedForWaitAt = slotsBeforePtr(100)
				f.add(released)
				f.runs("ACME-37")
				f.waitsOn("ACME-37", "ACME-93", "in_progress")
				f.add(slotsRoot("ACME-39", "todo", phase.Admitted, "s"))
			},
			waiting: []string{"ACME-31", "ACME-39"},
			first:   "ACME-31",
			below:   []string{"ACME-32"},
		},
		{
			name: "a queued root, and a first-phase child of a holder",
			build: func(f *slotsFixture) {
				f.add(slotsRoot("ACME-41", "todo", phase.Admitted, "k"))
				f.hold(slotsRoot("ACME-42", "in_progress", phase.Implementing, ""), slotsBefore(180))
				f.hold(slotsRoot("ACME-45", "in_progress", phase.Admitted, ""), slotsBefore(180))
				f.add(slotsChild("ACME-46", "ACME-45", "todo", phase.Admitted, "o"))
			},
			waiting: []string{"ACME-41", "ACME-46"},
			first:   "ACME-41",
			below:   []string{"ACME-42", "ACME-45"},
		},
		{
			name: "Dispatch's First, not the line's own order, names the first waiter",
			build: func(f *slotsFixture) {
				f.add(slotsRoot("ACME-71", "todo", phase.Admitted, "z"))
				f.add(slotsRoot("ACME-72", "todo", phase.Admitted, "m"))
				f.hold(slotsRoot("ACME-73", "in_progress", phase.Implementing, ""), slotsBefore(180))
				f.store.rank = record.RankState{Decision: &record.RankDecision{
					Project: slotsProject, Setting: record.BoardRankAlone, ReadAt: slotsAt,
					Bands: []record.RankBand{{Band: record.BandAll, Starting: []string{"ACME-72", "ACME-71"}}},
				}}
			},
			waiting: []string{"ACME-71", "ACME-72"},
			first:   "ACME-72",
			below:   []string{"ACME-73"},
		},
		{
			name: "no issue waits, so the count is zero and the line names none",
			build: func(f *slotsFixture) {
				f.add(slotsRoot("ACME-61", "todo", phase.Admitted, "d"))
				f.waitsOn("ACME-61", "ACME-95", "in_progress")
				f.hold(slotsRoot("ACME-62", "in_progress", phase.Implementing, ""), slotsBefore(180))
			},
		},
		{
			name:    "a current decision of the line",
			build:   line81,
			waiting: []string{"ACME-81"},
			first:   "ACME-81",
			below:   []string{"ACME-82"},
		},
		{
			name:    "a decision of a line that changed since",
			build:   line81,
			waiting: []string{"ACME-81"},
			first:   "ACME-81",
			below:   []string{"ACME-82"},
			spoil:   func(d *record.RankDecision) { d.Bands[0].Starting = append(d.Bands[0].Starting, "ACME-89") },
			unread:  record.RankReasonLineChanged,
		},
		{
			name:    "a decision of holders that changed since",
			build:   line81,
			waiting: []string{"ACME-81"},
			first:   "ACME-81",
			below:   []string{"ACME-82"},
			spoil: func(d *record.RankDecision) {
				d.Holders = append(d.Holders, record.RankHolder{Issue: "ACME-88", BelowFirst: true})
			},
			unread: record.RankReasonHoldersChanged,
		},
		{
			// Read while a link held ACME-81 back, which has since finished.
			name:    "a decision read before an issue started to wait for a slot",
			build:   line81,
			waiting: []string{"ACME-81"},
			first:   "ACME-81",
			below:   []string{"ACME-82"},
			spoil:   func(d *record.RankDecision) { d.First, d.Waiting = "", nil },
			unread:  record.RankReasonWaitingChanged,
		},
		{
			name:    "a decision with hidden inputs past its deadline",
			build:   line81,
			waiting: []string{"ACME-81"},
			first:   "ACME-81",
			below:   []string{"ACME-82"},
			spoil: func(d *record.RankDecision) {
				d.HiddenInputs, d.RequestedAt = true, slotsAt.Add(-record.HiddenRankTTL)
			},
			unread: record.RankReasonExpired,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &slotsFixture{cap: 8}
			tc.build(f)
			if f.store.rank.Decision == nil {
				f.store.rank.Decision = &record.RankDecision{Project: slotsProject, Setting: record.BoardRankAlone, ReadAt: slotsAt,
					Bands: []record.RankBand{waitingOrder(t, f)}}
			}
			d := f.store.rank.Decision
			d.First, d.Waiting = tc.first, tc.waiting
			for _, band := range d.Bands {
				d.Returned = append(d.Returned, band.Returned...)
			}
			for _, slot := range f.store.slots {
				d.Holders = append(d.Holders, record.RankHolder{Issue: slot.Issue, BelowFirst: slices.Contains(tc.below, slot.Issue)})
			}
			if tc.spoil != nil {
				tc.spoil(d)
			}
			state := f.project(t)
			var unread string
			if rank := state.Admission.Rank; rank != nil && rank.Unread != nil {
				unread = rank.Unread.Reason
			}
			if unread != tc.unread {
				t.Fatalf("fixture: admission.rank.unread says %q, want %q (admission.waiting %v, admission.blocked %v)",
					unread, tc.unread, state.Admission.Waiting, state.Admission.Blocked)
			}

			var want *record.BelowFirstWaiting
			if tc.unread == "" {
				want = &record.BelowFirstWaiting{Count: len(tc.below), First: tc.first}
			}
			reading := slotsReadingOf(t, state)
			if !reflect.DeepEqual(reading.BelowFirstWaiting, want) {
				t.Errorf("belowFirstWaiting = %+v, want %+v (admission.waiting %v, admission.active %v)",
					reading.BelowFirstWaiting, want, state.Admission.Waiting, state.Admission.Active)
			}
			if reading.Line == "" || reading.Line != record.SlotsLine(reading) {
				t.Errorf("the reading's line is %q, want the line record.SlotsLine writes of it, %q", reading.Line, record.SlotsLine(reading))
			}
			switch {
			case tc.unread != "":
				if !strings.HasSuffix(reading.Line, ". The count of holders below the first waiting issue waits for Dispatch's delivery rank decision.") {
					t.Errorf("the line %q does not say that the count waits for Dispatch's decision", reading.Line)
				}
			case tc.first == "":
				if !strings.Contains(reading.Line, "No issue waits for a slot.") || strings.Contains(reading.Line, "which waits for a slot") {
					t.Errorf("the line %q names an issue that waits for a slot, want it to say no issue waits", reading.Line)
				}
			case !strings.Contains(reading.Line, " "+tc.first+", which waits for a slot."):
				t.Errorf("the line %q does not name %s as the issue that waits for a slot", reading.Line, tc.first)
			}
		})
	}
}

// waitingOrder is the line f projects with no stored decision, in its own order, as the one band
// of a board-rank-alone decision: its returned members, then its starting ones.
func waitingOrder(t *testing.T, f *slotsFixture) record.RankBand {
	t.Helper()
	state := f.project(t)
	band := record.RankBand{Band: record.BandAll, Returned: []string{}, Starting: []string{}}
	for _, key := range state.Admission.Waiting {
		if view := state.Issues[key].WaitingLine; view != nil && view.Part == record.PartReturned.String() {
			band.Returned = append(band.Returned, key)
		} else {
			band.Starting = append(band.Starting, key)
		}
	}
	return band
}

// Each holder's state and time, one holder for each way the spec dates a holder's state,
// read from the projected state as a reader of it reads them: on each holder's `slot` as `state`
// and `since`, and counted in `admission.slots` with each state's oldest time. Two rows' times
// are times the record does not hold yet — when a hold began, and when a holder's wait on another
// issue began — so those two holders carry their state and no time, and the stopped count's
// oldest is the stranded claim's stop, the oldest time known. The project runs a rule under which
// a link wait keeps the slot, which is what makes a holder that waits on an issue a holder.
func TestHolderStatesInTheState(t *testing.T) {
	f := &slotsFixture{rule: linkWaitKeepsTheSlot(), cap: 12}
	admitted := slotsBefore(180)
	implementing := func(key, rank string) record.Issue {
		return slotsRoot(key, "in_progress", phase.Implementing, rank)
	}
	type holder struct {
		key   string
		state record.HolderState
		since *time.Time
	}
	var holders []holder

	// A role's claim working: the oldest lastTurnStart of the two claims in a turn.
	f.hold(implementing("ACME-1", "a"), admitted)
	f.claim(t, "ACME-1", "ACME-1", claim.RoleArchitect, supervise.StateWorking, func(c *supervise.Claim) { c.LastTurnStart = slotsBefore(20) })
	f.claim(t, "ACME-1", "ACME-1", claim.RoleImplementer, supervise.StateWorking, func(c *supervise.Claim) { c.LastTurnStart = slotsBefore(50) })
	holders = append(holders, holder{"ACME-1", record.HolderWorking, slotsBeforePtr(50)})

	// No claim in a turn and a start of one of its roles queued: a claim still launching, queued
	// its task fifteen minutes ago.
	f.hold(implementing("ACME-2", "b"), admitted)
	f.claim(t, "ACME-2", "ACME-2", claim.RoleImplementer, supervise.StateLaunching, func(c *supervise.Claim) {
		c.Pending = &supervise.Delivery{ID: "task-2", Task: "Implement ACME-2.", Generation: 1, Entry: 1, Phase: phase.Implementing,
			QueuedAt: slotsBefore(15)}
		c.Handshake = supervise.EntryHandshake{Entry: 1, Generation: 1, QueuedAt: slotsBefore(15)}
	})
	holders = append(holders, holder{"ACME-2", record.HolderWorking, slotsBeforePtr(15)})

	// No turn and a claim holding a task no turn has taken, its last turn long over.
	f.hold(implementing("ACME-3", "c"), admitted)
	f.claim(t, "ACME-3", "ACME-3", claim.RoleImplementer, supervise.StateIdle, func(c *supervise.Claim) {
		c.LastTurnStart, c.LastTurnEnd = slotsBefore(70), slotsBefore(65)
		c.Pending = &supervise.Delivery{ID: "task-3", Task: "Implement ACME-3.", Generation: 1, Entry: 2, Phase: phase.Implementing,
			QueuedAt: slotsBefore(10)}
	})
	holders = append(holders, holder{"ACME-3", record.HolderWorking, slotsBeforePtr(10)})

	// Phase held, its hold's start a time the record does not hold yet.
	held := slotsRoot("ACME-4", "in_progress", phase.Held, "d")
	held.Hold = &record.Hold{From: phase.Implementing}
	f.hold(held, admitted)
	holders = append(holders, holder{"ACME-4", record.HolderStopped, nil})

	// A claim stranded, claim_stopped in the issue's why, no turn: the claim failed and nothing
	// will wake it.
	f.hold(implementing("ACME-5", "e"), admitted)
	f.stranded = append(f.stranded, f.claim(t, "ACME-5", "ACME-5", claim.RoleImplementer, supervise.StateFailed, func(c *supervise.Claim) {
		c.FailedAt = slotsBefore(35)
	}))
	holders = append(holders, holder{"ACME-5", record.HolderStopped, slotsBeforePtr(35)})

	// A root in awaiting_person on an ask, and one on its design gate, neither in a turn.
	asking := slotsRoot("ACME-6", "in_progress", phase.AwaitingPerson, "f")
	asking.Awaiting = &record.Awaiting{Ask: "ask-6", Since: record.EventMark{Seq: 5, At: slotsBefore(120)}}
	f.hold(asking, admitted)
	holders = append(holders, holder{"ACME-6", record.HolderPerson, slotsBeforePtr(120)})
	gated := slotsRoot("ACME-7", "in_progress", phase.AwaitingPerson, "g")
	gated.Awaiting = &record.Awaiting{GateVersion: 2, Artifact: "artifact-ACME-7", Since: record.EventMark{Seq: 6, At: slotsBefore(90)}}
	f.store.gates["ACME-7"] = shutGate("ACME-7")
	f.hold(gated, admitted)
	holders = append(holders, holder{"ACME-7", record.HolderPerson, slotsBeforePtr(90)})

	// A holder with an unfinished blocker, keeping its slot under the rule, no turn: when its
	// wait began is a time the record does not hold yet.
	f.hold(implementing("ACME-8", "h"), admitted)
	f.waitsOn("ACME-8", "ACME-98", "in_progress")
	holders = append(holders, holder{"ACME-8", record.HolderIssue, nil})

	// A holder in a turn that also waits on an issue.
	f.hold(implementing("ACME-9", "i"), admitted)
	f.waitsOn("ACME-9", "ACME-98", "in_progress")
	f.claim(t, "ACME-9", "ACME-9", claim.RoleImplementer, supervise.StateWorking, func(c *supervise.Claim) { c.LastTurnStart = slotsBefore(5) })
	holders = append(holders, holder{"ACME-9", record.HolderWorking, slotsBeforePtr(5)})

	// A held holder whose claim is in a turn.
	heldAtWork := slotsRoot("ACME-10", "in_progress", phase.Held, "j")
	heldAtWork.Hold = &record.Hold{From: phase.Implementing}
	f.hold(heldAtWork, admitted)
	f.claim(t, "ACME-10", "ACME-10", claim.RoleImplementer, supervise.StateWorking, func(c *supervise.Claim) { c.LastTurnStart = slotsBefore(3) })
	holders = append(holders, holder{"ACME-10", record.HolderWorking, slotsBeforePtr(3)})

	// None of the above and its turns ended: the newest lastTurnEnd of its two claims.
	f.hold(implementing("ACME-11", "k"), admitted)
	f.claim(t, "ACME-11", "ACME-11", claim.RoleArchitect, supervise.StateIdle, func(c *supervise.Claim) {
		c.LastTurnStart, c.LastTurnEnd = slotsBefore(55), slotsBefore(45)
	})
	f.claim(t, "ACME-11", "ACME-11", claim.RoleImplementer, supervise.StateIdle, func(c *supervise.Claim) {
		c.LastTurnStart, c.LastTurnEnd = slotsBefore(80), slotsBefore(60)
	})
	holders = append(holders, holder{"ACME-11", record.HolderIdle, slotsBeforePtr(45)})

	// None of the above and no turn yet: its slot's admittedAt.
	f.hold(implementing("ACME-12", "l"), admitted)
	holders = append(holders, holder{"ACME-12", record.HolderIdle, &admitted})

	state := f.project(t)
	if len(state.Admission.Active) != len(holders) {
		t.Fatalf("fixture: admission.active = %v, want the %d holders the fixture records", state.Admission.Active, len(holders))
	}
	for _, want := range holders {
		slot := state.Issues[want.key].Slot
		if slot == nil {
			t.Fatalf("fixture: %s carries no slot", want.key)
		}
		if slot.State != string(want.state) || !sameInstant(slot.Since, want.since) {
			t.Errorf("%s's slot = state %q since %s, want state %q since %s", want.key, slot.State, sinceSaid(slot.Since),
				want.state, sinceSaid(want.since))
		}
	}

	reading := slotsReadingOf(t, state)
	if reading.InUse != 12 || reading.Cap != 12 {
		t.Errorf("the reading says %d of %d in use, want 12 of 12", reading.InUse, reading.Cap)
	}
	wants := map[record.HolderState]record.StateCount{
		record.HolderWorking: {Count: 5, Oldest: slotsBeforePtr(50)},
		record.HolderStopped: {Count: 2, Oldest: slotsBeforePtr(35)},
		record.HolderPerson:  {Count: 2, Oldest: slotsBeforePtr(120)},
		record.HolderIssue:   {Count: 1},
		record.HolderIdle:    {Count: 2, Oldest: &admitted},
	}
	counts := stateCounts(reading)
	for _, holderState := range record.HolderStates {
		if got := counts[holderState]; !countsEqual(got, wants[holderState]) {
			t.Errorf("%s = %s, want %s", holderState, countSaid(got), countSaid(wants[holderState]))
		}
	}
}

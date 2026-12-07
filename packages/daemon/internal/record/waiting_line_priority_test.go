package record

import (
	"reflect"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
)

// openGate is a tree's design gate approved at version 1 at the moment opened, as a gate whose
// spec a person approved reads.
func openGate(root string, opened time.Time) TreeGate {
	approved := 1
	return TreeGate{Rows: map[DesignStep]DesignGate{DesignStepSpec: {Issue: root, Step: DesignStepSpec, LatestVersion: 1,
		ApprovedVersion: &approved, ApprovedMark: EventMark{Seq: 7, At: opened}, EverOpened: true}}}
}

// Waiting returns work that came back first. OrderLine can put a starting issue in a higher
// band ahead of it, whichever priorities and board ranks the issue records hold.
func TestOrderLineUsesDispatchBandsAcrossParts(t *testing.T) {
	base := time.Date(2026, 11, 24, 6, 0, 0, 0, time.UTC)
	opened, owedAt := base.Add(-3*time.Hour), base.Add(-time.Hour)
	// A running P1 tree, its gate open, its root holding the row of its run and waiting on its
	// open child (the children-first wait), so the root itself stands in no line; and its
	// released P0 child, waiting for its first phase.
	treeRoot := withPriority(linePartIssue("LEGION-10", "LEGION-10", "in_progress", phase.Admitted, "M"), P1)
	child := withPriority(linePartIssue("LEGION-11", "LEGION-10", "todo", phase.Admitted, "N"), P0)
	parent := treeRoot.Key
	child.Parent = &parent
	// A P1 root of a tree of its own whose work came back: its implementer's start waits for a
	// slot, which it gave back.
	returned := withPriority(linePartIssue("LEGION-20", "LEGION-20", "in_progress", phase.Implementing, "B"), P1)
	// A P2 root that never ran, ranked first on the board.
	first := withPriority(linePartIssue("LEGION-30", "LEGION-30", "todo", phase.Admitted, "A"), P2)
	issues := []Issue{treeRoot, child, returned, first}
	facts := LineFacts{
		Lifecycles: map[string]treelifecycle.Lifecycle{
			"LEGION-10": {Tree: "LEGION-10", Authority: treelifecycle.AuthorityWorkflow},
			"LEGION-20": {Tree: "LEGION-20", Authority: treelifecycle.AuthorityWorkflow},
		},
		Gates:      map[string]TreeGate{"LEGION-10": openGate("LEGION-10", opened), "LEGION-20": openGate("LEGION-20", opened)},
		Owed:       map[string]OwedStart{"LEGION-20": {Issue: "LEGION-20", ID: 42, CreatedAt: owedAt}},
		ChildWaits: map[string]ChildWait{"LEGION-10": {Parent: "LEGION-10", Open: []OpenChild{{Key: "LEGION-11", Status: "todo", Released: true}}}},
	}
	slots := []Slot{{Issue: "LEGION-10", Index: 0, AdmittedAt: opened}}

	line, _ := Waiting(issues, slots, facts)
	if got, want := keysOf(WaitingIssues(line)), []string{"LEGION-20", "LEGION-11", "LEGION-30"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Waiting = %v, want age order then key order %v", got, want)
	}
	line, ok := OrderLine(line, RankDecision{Setting: PriorityFirst, Bands: []RankBand{
		{Band: "P0", Starting: []string{"LEGION-30"}},
		{Band: "P1", Returned: []string{"LEGION-20"}},
		{Band: "P2", Starting: []string{"LEGION-11"}},
	}})
	if !ok {
		t.Fatal("OrderLine refused a decision that covered the line")
	}
	if got, want := keysOf(WaitingIssues(line)), []string{"LEGION-30", "LEGION-20", "LEGION-11"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ordered line = %v, want Dispatch's band order %v", got, want)
	}
	// Each entry keeps the part and kind the line gives it today, says the priority that placed
	// it, and counts its place within its own band and part.
	want := []struct {
		priority Priority
		part     LinePart
		kind     LineKind
		place    int
	}{
		{P0, PartStarting, LineQueuedRoot, 1},
		{P1, PartReturned, LineReturning, 1},
		{P2, PartStarting, LineFirstPhase, 1},
	}
	for i, entry := range line {
		if w := want[i]; entry.Priority != w.priority || entry.Part != w.part || entry.Kind != w.kind || entry.PartPlace != w.place {
			t.Errorf("%s stands at %v in part %v as %v, place %d; want %v in part %v as %v, place %d",
				entry.Issue.Key, entry.Priority, entry.Part, entry.Kind, entry.PartPlace, w.priority, w.part, w.kind, w.place)
		}
	}
}

// A child with no priority can take any band Dispatch assigns. Two starts in one band
// use the decision's order, even when it contradicts the board ranks on their records.
func TestOrderLineUsesDispatchOrderWithinAStartingBand(t *testing.T) {
	opened := time.Date(2026, 11, 24, 3, 0, 0, 0, time.UTC)
	// A running P0 tree ranked in the middle of the board, its root waiting on its open child,
	// and that child, released with no priority of its own.
	treeRoot := withPriority(linePartIssue("LEGION-40", "LEGION-40", "in_progress", phase.Admitted, "M"), P0)
	child := linePartIssue("LEGION-41", "LEGION-40", "todo", phase.Admitted, "N")
	parent := treeRoot.Key
	child.Parent = &parent
	issues := []Issue{
		treeRoot, child,
		// Roots that never ran: two P1 roots ranked low, a P3 root and a root with no priority
		// ranked first on the board.
		withPriority(linePartIssue("LEGION-50", "LEGION-50", "todo", phase.Admitted, "Z"), P1),
		withPriority(linePartIssue("LEGION-80", "LEGION-80", "todo", phase.Admitted, "Y"), P1),
		withPriority(linePartIssue("LEGION-70", "LEGION-70", "todo", phase.Admitted, "B"), P3),
		linePartIssue("LEGION-60", "LEGION-60", "todo", phase.Admitted, "A"),
	}
	facts := LineFacts{
		Lifecycles: map[string]treelifecycle.Lifecycle{"LEGION-40": {Tree: "LEGION-40", Authority: treelifecycle.AuthorityWorkflow}},
		Gates:      map[string]TreeGate{"LEGION-40": openGate("LEGION-40", opened)},
		ChildWaits: map[string]ChildWait{"LEGION-40": {Parent: "LEGION-40", Open: []OpenChild{{Key: "LEGION-41", Status: "todo", Released: true}}}},
	}
	slots := []Slot{{Issue: "LEGION-40", Index: 0, AdmittedAt: opened}}

	line, _ := Waiting(issues, slots, facts)
	line, ok := OrderLine(line, RankDecision{Setting: PriorityFirst, Bands: []RankBand{
		{Band: "P0", Starting: []string{"LEGION-41"}},
		{Band: "P1", Starting: []string{"LEGION-50", "LEGION-80"}},
		{Band: "P3", Starting: []string{"LEGION-70"}},
		{Band: "none", Starting: []string{"LEGION-60"}},
	}})
	if !ok {
		t.Fatal("OrderLine refused a decision that covered the line")
	}
	want := []string{"LEGION-41", "LEGION-50", "LEGION-80", "LEGION-70", "LEGION-60"}
	if got := keysOf(WaitingIssues(line)); !reflect.DeepEqual(got, want) {
		t.Fatalf("ordered line = %v, want Dispatch's order %v", got, want)
	}
	// The band's priority does not modify the issue's own or grant the P0 exception.
	for _, entry := range line {
		switch entry.Issue.Key {
		case "LEGION-41":
			if entry.Band != "P0" || entry.Priority != P0 || entry.Issue.Priority != NoPriority || entry.Issue.StartsNow() {
				t.Errorf("LEGION-41: got %+v, want placed in P0 without granting the P0 exception", entry)
			}
		case "LEGION-80", "LEGION-50":
			if wantPlace := map[string]int{"LEGION-50": 1, "LEGION-80": 2}[entry.Issue.Key]; entry.PartPlace != wantPlace {
				t.Errorf("%s is place %d of its band and part, want %d", entry.Issue.Key, entry.PartPlace, wantPlace)
			}
		case "LEGION-60":
			if entry.Priority != NoPriority || entry.PartPlace != 1 {
				t.Errorf("LEGION-60 stands at %v, place %d, want no priority, place 1 of its band", entry.Priority, entry.PartPlace)
			}
		}
	}
}

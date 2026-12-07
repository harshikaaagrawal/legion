package record

import (
	"github.com/sjawhar/legion/daemon/internal/phase"
	"testing"
)

// Issue.StartsNow and HoldersOf are the two functions the replay of cybermonklabs/legion#4771
// calls in place of copies of its own (dispatch://INFRA-5636/comment/52b47ca7-ed69-48e0-8256-aeaed2957444):
// whether an issue starts outside the admission cap, and the count of one project's slot holders as
// the cap and the P0 bound count them. Their names and signatures are the seam, so this test holds
// each through a value of its exact type, which stops compiling when either changes, and pins the
// input contract the replay relies on: HoldersOf counts a slot whose issue is among the records it is
// given and no other (decision 7 of the plan).
func TestStartsNowAndHoldersOfAreTheReplaysSeam(t *testing.T) {
	var (
		startsNow func(Issue) bool                  = Issue.StartsNow
		holdersOf func([]Issue, []Slot) SlotHolders = HoldersOf
		add       func(*SlotHolders, Issue)         = (*SlotHolders).Add
		resolved                                    = func(p Priority, from string) Resolved { return Resolved{Priority: p, From: from, Known: true} }
	)
	rows := []struct {
		name   string
		own    Priority
		got    Resolved
		starts bool
	}{
		{name: "own P0 with no resolved field", own: P0, starts: true},
		{name: "inherited P0 with own null", got: resolved(P0, "OTHER-5"), starts: true},
		{name: "known null", got: Resolved{Known: true}},
		{name: "resolved P1 with own none", got: resolved(P1, "OTHER-5")},
		{name: "resolved P2 with own none", got: resolved(P2, "OTHER-5")},
		{name: "resolved P3 with own none", got: resolved(P3, "OTHER-5")},
		{name: "no priority and no resolved field"},
	}
	var issues []Issue
	var slots []Slot
	var want SlotHolders
	for i, row := range rows {
		issue := linePartIssue("LEGION-"+string(rune('A'+i)), "LEGION-"+string(rune('A'+i)), "in_progress", phase.Implementing, "M")
		issue.Priority, issue.Resolved = row.own, row.got
		if got := startsNow(issue); got != row.starts {
			t.Errorf("%s: StartsNow = %t, want %t", row.name, got, row.starts)
		}
		// Add counts one holder as HoldersOf counts the same holder alone.
		var one SlotHolders
		add(&one, issue)
		if alone := holdersOf([]Issue{issue}, []Slot{{Issue: issue.Key}}); one != alone {
			t.Errorf("%s: Add counts %+v, HoldersOf of the issue and its slot alone counts %+v", row.name, one, alone)
		}
		issues = append(issues, issue)
		slots = append(slots, Slot{Issue: issue.Key, Index: i})
		if row.starts {
			want.P0++
		} else {
			want.Capped++
		}
	}
	// An issue among the records that holds no slot is no holder, whatever its priority.
	waiting := withPriority(linePartIssue("LEGION-W", "LEGION-W", "todo", phase.Admitted, "N"), P0)
	issues = append(issues, waiting)
	// A slot whose issue the records do not hold, and a slot of another project's issue whose
	// record is that project's, are counted nowhere: the replay's caller owns an incomplete
	// snapshot, and a project counts its own holders alone.
	other := linePartIssue("OTHER-3", "OTHER-3", "in_progress", phase.Implementing, "M")
	other.Project, other.Priority = "OTHER", P0
	slots = append(slots, Slot{Issue: "LEGION-99", Index: len(slots)}, Slot{Issue: other.Key, Index: len(slots) + 1})

	got := holdersOf(issues, slots)
	if got != want {
		t.Fatalf("HoldersOf counts %+v, want %+v: one P0 holder for each row that starts now and one capped holder for each other row", got, want)
	}
	if got.Total() != len(rows) {
		t.Fatalf("Total = %d, want %d, the slots of the project's own records", got.Total(), len(rows))
	}
	var added SlotHolders
	for _, issue := range issues[:len(rows)] {
		add(&added, issue)
	}
	if added != got {
		t.Fatalf("Add over every holder counts %+v, HoldersOf counts %+v", added, got)
	}
	if theirs := holdersOf([]Issue{other}, slots); theirs != (SlotHolders{P0: 1}) {
		t.Fatalf("HoldersOf over the other project's records counts %+v, want its one P0 holder", theirs)
	}
}

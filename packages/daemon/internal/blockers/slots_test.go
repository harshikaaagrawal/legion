package blockers

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
)

// slotsAdmitted is the moment every slot of the slots reading's fixture was taken.
var slotsAdmitted = time.Date(2026, 11, 25, 6, 0, 0, 0, time.UTC)

// slotsIssue is one root of the slots reading's fixture under the project ACME.
func slotsIssue(key, status string, stands phase.Phase) record.Issue {
	return record.Issue{Key: key, Tree: key, Project: "ACME", Title: key, Phase: stands, Generation: 1,
		Status: status, DispatchStatus: status, HandedOver: true,
		Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets"}
}

// slotsLine is one project's records as the slots reading reads them: the issues, the slots and
// the facts the line is built from.
type slotsLine struct {
	issues []record.Issue
	slots  []record.Slot
	facts  record.LineFacts
}

// add records issue, holding no slot.
func (f *slotsLine) add(issue record.Issue) {
	f.issues = append(f.issues, issue)
}

// hold records issue as a slot holder: its record, its slot, and its tree's lifecycle open under
// the workflow.
func (f *slotsLine) hold(issue record.Issue) {
	f.add(issue)
	f.slots = append(f.slots, record.Slot{Issue: issue.Key, Index: len(f.slots), AdmittedAt: slotsAdmitted})
	f.facts.Lifecycles[issue.Tree] = treelifecycle.Lifecycle{Tree: issue.Tree, Authority: treelifecycle.AuthorityWorkflow}
}

// SlotsReading names the current decision's First as the first issue that waits for a slot, and
// counts the holders the decision says are below it. With no current decision it gives no
// belowFirstWaiting at all, and its line says the count waits for Dispatch's decision.
func TestTheSlotsReadingUsesDispatchsHolderComparisons(t *testing.T) {
	for _, tc := range []struct {
		name    string
		first   string
		below   map[string]bool
		current bool
		want    *record.BelowFirstWaiting
		said    string
	}{
		{
			name:    "a current decision",
			first:   "ACME-1",
			below:   map[string]bool{"ACME-3": true},
			current: true,
			want:    &record.BelowFirstWaiting{Count: 1, First: "ACME-1"},
			said:    "1 holder ranks below ACME-1, which waits for a slot.",
		},
		{
			name:    "a current decision with no first",
			current: true,
			want:    &record.BelowFirstWaiting{},
			said:    "No issue waits for a slot.",
		},
		{
			name:  "a stored decision that is not current",
			first: "ACME-1",
			below: map[string]bool{"ACME-3": true, "ACME-4": true},
			said:  "The count of holders below the first waiting issue waits for Dispatch's delivery rank decision.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &slotsLine{facts: record.LineFacts{Rule: record.MainRule, Lifecycles: map[string]treelifecycle.Lifecycle{},
				Gates: map[string]record.TreeGate{}, Roots: map[string]record.Issue{}, ChildWaits: map[string]record.ChildWait{}}}
			f.add(slotsIssue("ACME-1", "todo", phase.Admitted))
			f.hold(slotsIssue("ACME-3", "in_progress", phase.Implementing))
			f.hold(slotsIssue("ACME-4", "in_progress", phase.Implementing))

			line, _ := record.Waiting(f.issues, f.slots, f.facts)
			d := &record.RankDecision{First: tc.first}
			for _, slot := range f.slots {
				d.Holders = append(d.Holders, record.RankHolder{Issue: slot.Issue, BelowFirst: tc.below[slot.Issue]})
			}
			f.facts.RankState.Decision, f.facts.RankCurrent = d, tc.current
			reading, _ := SlotsReading(SlotsInputs{Cap: 4, Issues: f.issues, Slots: f.slots, Facts: f.facts, Line: line})
			if !reflect.DeepEqual(reading.BelowFirstWaiting, tc.want) {
				t.Errorf("belowFirstWaiting = %+v, want %+v (the decision's first %q and holders %+v)",
					reading.BelowFirstWaiting, tc.want, d.First, d.Holders)
			}
			if !strings.HasSuffix(reading.Line, ". "+tc.said) {
				t.Errorf("the slots line is %q, want it to end %q", reading.Line, tc.said)
			}
		})
	}
}

// SlotWaiters names, in key order, each member of the line that holds no slot and stands in no row
// of `admission.blocked`, which names each member a wait holds back (Blocked over the same line).
func TestSlotWaitersIsTheLinesMembersThatWaitForASlotAlone(t *testing.T) {
	entry := func(key string) record.LineEntry {
		return record.LineEntry{Issue: record.Issue{Key: key}, Kind: record.LineWaitingOnIssue}
	}
	holding, heldBack := entry("ACME-5"), entry("ACME-2")
	holding.Holds, heldBack.Waits = true, []string{"ACME-9"}
	line := []record.LineEntry{entry("ACME-6"), holding, heldBack, entry("ACME-1")}
	got := SlotWaiters(line, Blocked(nil, nil, line, record.LineFacts{}))
	if want := []string{"ACME-1", "ACME-6"}; !slices.Equal(got, want) {
		t.Fatalf("SlotWaiters = %v, want %v", got, want)
	}
	if got := SlotWaiters(nil, nil); len(got) != 0 {
		t.Fatalf("SlotWaiters of no line = %v, want none", got)
	}
}

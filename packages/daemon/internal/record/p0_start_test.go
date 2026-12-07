package record

import (
	"slices"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/phase"
)

// ruleWith is MainRule under name with change applied to it, its phases a copy so no change
// reaches MainRule's own: the one way a test of this package builds a rule other than the daemon's.
func ruleWith(name string, change func(*SlotRule)) SlotRule {
	rule := MainRule
	rule.Name = name
	rule.KeepsSlotIn = slices.Clone(MainRule.KeepsSlotIn)
	change(&rule)
	return rule
}

// beforeP0 is MainRule with no issue started outside the cap (StartsNow off).
func beforeP0() SlotRule {
	return ruleWith("before-p0", func(rule *SlotRule) { rule.StartsNow = false })
}

// An issue starts outside the cap only under a rule whose field says so (StartsNow), and only by
// its own resolved Dispatch priority. A child placed in the P0 band by the decision can still
// start under the cap. A rule that names none is the daemon's own, whose field is on.
func TestAnIssueStartsOutsideTheCapByItsOwnP0UnderARuleThatSaysSo(t *testing.T) {
	root := withPriority(linePartIssue("ACME-1", "ACME-1", "in_progress", phase.Implementing, "a"), P0)
	child := linePartIssue("ACME-2", "ACME-1", "todo", phase.Admitted, "b")
	urgent := withPriority(linePartIssue("ACME-3", "ACME-3", "todo", phase.Admitted, "c"), P0)
	high := withPriority(linePartIssue("ACME-4", "ACME-4", "todo", phase.Admitted, "d"), P1)
	none := linePartIssue("ACME-5", "ACME-5", "todo", phase.Admitted, "e")
	line, ok := OrderLine([]LineEntry{{Issue: child, Part: PartStarting}}, RankDecision{
		Setting: PriorityFirst, Bands: []RankBand{{Band: "P0", Starting: []string{child.Key}}},
	})
	if !ok || line[0].Priority != P0 {
		t.Fatalf("the decision must place the child in the P0 band: %v", line)
	}
	for _, tc := range []struct {
		rule SlotRule
		want map[string]bool
	}{
		{MainRule, map[string]bool{"ACME-1": true, "ACME-2": false, "ACME-3": true, "ACME-4": false, "ACME-5": false}},
		{beforeP0(), map[string]bool{"ACME-1": false, "ACME-2": false, "ACME-3": false, "ACME-4": false, "ACME-5": false}},
		{SlotRule{}, map[string]bool{"ACME-1": true, "ACME-2": false, "ACME-3": true, "ACME-4": false, "ACME-5": false}},
	} {
		for _, issue := range []Issue{root, line[0].Issue, urgent, high, none} {
			if got := tc.rule.StartsOutsideCap(issue); got != tc.want[issue.Key] {
				t.Errorf("under the rule %q, %s at its own priority %q starts outside the cap: %t, want %t",
					tc.rule.Name, issue.Key, issue.Priority, got, tc.want[issue.Key])
			}
		}
	}
}

// The cap counts every slot holder but the ones that started outside it, and a P0 bound counts
// those: under a rule that starts a P0 outside the cap, a holder whose own priority is P0 is a P0
// holder, and a holder below P0, a P0 root's child with none of its own among them, is the cap's.
// A slot whose issue the project's records do not hold is counted nowhere, as HoldersOf, the one
// count of the holders, counts it. Under a rule that starts no P0 outside the cap, every holder is
// the cap's. Counting the project's holders one by one (SlotHolders.Add) gives what the count of
// the slots gives.
func TestTheCapCountsTheHoldersBelowP0AndTheP0BoundTheRest(t *testing.T) {
	root := withPriority(linePartIssue("ACME-1", "ACME-1", "in_progress", phase.Implementing, "a"), P0)
	child := linePartIssue("ACME-2", "ACME-1", "in_progress", phase.Implementing, "b")
	urgent := withPriority(linePartIssue("ACME-3", "ACME-3", "in_progress", phase.Implementing, "c"), P0)
	high := withPriority(linePartIssue("ACME-4", "ACME-4", "in_progress", phase.Implementing, "d"), P1)
	waiting := withPriority(linePartIssue("ACME-6", "ACME-6", "todo", phase.Admitted, "f"), P0)
	issues := []Issue{root, child, urgent, high, waiting}
	own := []Slot{{Issue: "ACME-1", Index: 1}, {Issue: "ACME-2", Index: 2}, {Issue: "ACME-3", Index: 3}, {Issue: "ACME-4", Index: 4},
		{Issue: "ACME-7", Index: 5}}
	for _, tc := range []struct {
		rule SlotRule
		want SlotHolders
	}{
		{MainRule, SlotHolders{Capped: 2, P0: 2}},
		{beforeP0(), SlotHolders{Capped: 4}},
	} {
		if got := countedUnder(tc.rule, HoldersOf(issues, own)); got != tc.want {
			t.Errorf("under the rule %q the holders count %+v, want %+v", tc.rule.Name, got, tc.want)
		}
		var added SlotHolders
		for _, issue := range []Issue{root, child, urgent, high} {
			added.Add(issue)
		}
		if got := countedUnder(tc.rule, added); got != tc.want {
			t.Errorf("under the rule %q the holders added one by one count %+v, want %+v as HoldersOf counts them", tc.rule.Name, got, tc.want)
		}
		if empty := countedUnder(tc.rule, HoldersOf(issues, nil)); empty != (SlotHolders{}) {
			t.Errorf("under the rule %q no slot counts %+v holders, want none", tc.rule.Name, empty)
		}
	}
	lowered := withPriority(urgent, P2)
	if got := countedUnder(MainRule, HoldersOf([]Issue{root, child, lowered, high}, own[:4])); got != (SlotHolders{Capped: 3, P0: 1}) {
		t.Errorf("with ACME-3 lowered to P2 while it holds its slot, the holders count %+v under main, want 3 of the cap's and 1 P0", got)
	}
}

// countedUnder is held as the cap and a P0 bound count it under rule: the holders the cap counts
// (SlotRule.CapCounted), and the rest, the P0 holders that started outside it. It is no heldUnder,
// which names the outbox's lease test in store.go.
func countedUnder(rule SlotRule, held SlotHolders) SlotHolders {
	capped := rule.CapCounted(held)
	return SlotHolders{Capped: capped, P0: held.Total() - capped}
}

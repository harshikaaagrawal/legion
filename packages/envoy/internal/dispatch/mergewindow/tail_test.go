package mergewindow_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
)

// building is a merge queue that holds pull requests numbers, front first, each at the position
// GitHub gives its place and with a head commit g<n> that the snapshot holds as an open merge
// group, as the queue read records every entry's; GitHub builds a merge group for each entry whose
// number is in built (AWAITING_CHECKS), and the others wait to be built (QUEUED).
func building(numbers []int, built ...int) mergewindow.Snapshot {
	entries := inQueue(numbers...)
	var groups []string
	for k, n := range numbers {
		entries[k].Group, entries[k].State, entries[k].Position = fmt.Sprintf("g%d", n), "QUEUED", k+1
		if slices.Contains(built, n) {
			entries[k].State = "AWAITING_CHECKS"
		}
		groups = append(groups, entries[k].Group)
	}
	s := capped(3, entries, queuedPulls(numbers...)...)
	s.MergeGroups = groups
	return s
}

// placesOf is the place and number of each entry of places, in order.
func placesOf(places []mergewindow.QueuePlace) []string {
	var named []string
	for _, p := range places {
		named = append(named, fmt.Sprintf("%d:#%d", p.Place, p.Number))
	}
	return named
}

// requirePlan fails the test unless plan removes exactly remove, tail first, names building as
// the entries whose merge group is being built, front first, and refuses as refused ("" for no
// refusal).
func requirePlan(t *testing.T, plan mergewindow.TailPlan, remove, building []string, refused string) {
	t.Helper()
	if !slices.Equal(placesOf(plan.Remove), remove) || !slices.Equal(placesOf(plan.Building), building) || plan.Refused != refused {
		t.Fatalf("plan removes %v, building %v, refused %q; want %v, %v, %q", placesOf(plan.Remove), placesOf(plan.Building), plan.Refused, remove, building, refused)
	}
}

// The plan of the one tail removal lists every entry behind the hindmost entry GitHub builds a
// merge group for, by the entry's state, tail first, each with its place, and the entries being
// built: none at or ahead of a building entry, whatever the queue's length or the cap. An entry's
// head commit says nothing of it: the queue read records every entry's as an open merge group.
func TestTailRemovalsListsEveryEntryBehindTheHindmostMergeGroupBeingBuilt(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name             string
		built            []int
		remove, building []string
	}{
		{"two groups built at the front", []int{1, 2}, []string{"5:#5", "4:#4", "3:#3"}, []string{"1:#1", "2:#2"}},
		{"a group built behind one that is not", []int{1, 3}, []string{"5:#5", "4:#4"}, []string{"1:#1", "3:#3"}},
		{"the tail's group built", []int{5}, nil, []string{"5:#5"}},
		{"no group built, though each entry has a head commit", nil, []string{"5:#5", "4:#4", "3:#3", "2:#2", "1:#1"}, nil},
	} {
		t.Run(row.name, func(t *testing.T) {
			requirePlan(t, mergewindow.TailRemovals(building([]int{1, 2, 3, 4, 5}, row.built...)), row.remove, row.building, "")
		})
	}
}

// Every state of an entry GitHub builds a merge group in, or may, protects it and every entry
// ahead of it: AWAITING_CHECKS, MERGEABLE, LOCKED, UNMERGEABLE (taken as built, the safe side),
// and a state GitHub names that the window does not know. Only QUEUED is taken as not built.
// The plan carries each entry's state.
func TestTailRemovalsProtectsEveryStateButQueued(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"AWAITING_CHECKS", "MERGEABLE", "LOCKED", "UNMERGEABLE", "A_STATE_GITHUB_ADDS_LATER"} {
		t.Run(state, func(t *testing.T) {
			s := building([]int{1, 2, 3})
			s.Queue[1].State = state
			plan := mergewindow.TailRemovals(s)
			requirePlan(t, plan, []string{"3:#3"}, []string{"2:#2"}, "")
			if plan.Building[0].State != state || plan.Remove[0].State != "QUEUED" {
				t.Fatalf("the plan's states are %q and %q, want %q and QUEUED", plan.Building[0].State, plan.Remove[0].State, state)
			}
		})
	}
}

// An entry GitHub names no pull request for is listed by its place, with no number.
func TestTailRemovalsListsAnEntryWithNoPullRequestByItsPlace(t *testing.T) {
	t.Parallel()
	s := building([]int{1, 2}, 1)
	s.Queue = append(s.Queue, mergewindow.QueueEntry{Head: "h99", State: "QUEUED", Position: 3})
	requirePlan(t, mergewindow.TailRemovals(s), []string{"3:#0", "2:#2"}, []string{"1:#1"}, "")
}

// The plan lists nothing for a repository with no cap, nothing while the snapshot's GitHub facts
// are unread as a whole, nothing before a read of the queue is recorded, nothing while an
// entry's state is not recorded, and nothing where the recorded order and GitHub's positions
// disagree, as a read torn across pages would leave them, saying why.
func TestTailRemovalsRefusesWithNoCapOrWithGitHubUnread(t *testing.T) {
	t.Parallel()
	noCap := building([]int{1, 2, 3}, 1)
	noCap.QueueCap = 0
	requirePlan(t, mergewindow.TailRemovals(noCap), nil, nil, "acme/widgets has no queue cap")

	unread := building([]int{1, 2, 3}, 1)
	unread.Unread = "GitHub not read since 2026-12-05T12:00:00Z"
	requirePlan(t, mergewindow.TailRemovals(unread), nil, nil, "GitHub not read since 2026-12-05T12:00:00Z")

	never := capped(3, nil)
	never.QueueUnread = "the merge queue of acme/widgets"
	requirePlan(t, mergewindow.TailRemovals(never), nil, nil, "the merge queue of acme/widgets not read")

	stateless := building([]int{1, 2, 3}, 1)
	stateless.Queue[2].State = ""
	requirePlan(t, mergewindow.TailRemovals(stateless), nil, nil, "the state of the merge queue entry at place 3 was not recorded")

	for _, position := range []int{0, 4} {
		torn := building([]int{1, 2, 3}, 1)
		torn.Queue[2].Position = position
		requirePlan(t, mergewindow.TailRemovals(torn), nil, nil, fmt.Sprintf("the recorded order and GitHub's positions disagree: the entry at place 3 is at position %d", position))
	}
}

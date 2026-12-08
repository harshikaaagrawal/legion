// search_as_of_walk_rules_test.go holds the rules of the walk's acceptance by which a search at a
// past time is held to main's (cutWalkRules, cutStageProblems), over what each side gives a meaning
// arm, and the controls that plant each rule's fault on a copy of the head's side and require the
// rule's checker to find it (cutControl). The tests of search_as_of_oracle_test.go run them over
// each case.
package api

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// cutRuleProblem is one break of the walk's acceptance that cutWalkRules, cutStageProblems or
// cutReadsCostProblems found: rule is the rule it breaks, 1 to 6, or cutFixtureFault, and text
// names that rule, the arm or stage, and the distance and windows, rows or blocks that differ.
type cutRuleProblem struct {
	rule int
	text string
}

// cutFixtureFault is the rule of a problem of the fixture rather than of the head: main's own list
// holds a run of more than one owner that crosses the limit (cutWalkRules).
const cutFixtureFault = 0

// cutWalkSide is what one side gives one meaning arm, as cutWalkRules reads it: rows, the walk's
// own rows in its order (cutWalkWindows); eligible, how many windows of each distance pass the
// arm's test (cutWalkEligible); and representatives, each owner's representative window
// (cutWalkRepresentatives).
type cutWalkSide struct {
	rows            []string
	eligible        map[string]int
	representatives map[string]string
}

// clone is s with rows and representatives of its own, which a control may change.
func (s cutWalkSide) clone() cutWalkSide {
	return cutWalkSide{rows: slices.Clone(s.rows), eligible: s.eligible, representatives: maps.Clone(s.representatives)}
}

// representativeRows is s's representative windows in their owners' order, the rows rule 5 holds
// equal (cutStageProblems).
func (s cutWalkSide) representativeRows() []string {
	rows := make([]string, 0, len(s.representatives))
	for _, owner := range slices.Sorted(maps.Keys(s.representatives)) {
		rows = append(rows, s.representatives[owner])
	}
	return rows
}

// cutWalkRun is a run of one side's list (cutWalkRuns): the identities of every window the side
// keeps at one exact distance, in the list's order wherever they stand in it, how many of them
// each owner holds (cutWalkOwner), and whether the run crosses the limit.
type cutWalkRun struct {
	members []string
	owners  map[string]int
	crosses bool
}

// cutWalkRules holds the walk of one meaning arm, of kind, on the head's side (the live statement,
// searchAsOfMeaningScopedQuery) to main's (the frozen oracle, cutMainMeaningQuery) by rules 1 to 4
// of the walk's acceptance, and answers each break it finds, or none. limit is the arm's window
// limit (cutWalkLimit). main sorts the windows by distance alone, so it gives no order among
// windows of one exact distance, and no rule compares the order a list gives them in. A run is
// every window a side keeps at one exact distance, wherever it stands in the list; it crosses the
// limit where the side's list is full and fewer windows of its distance are kept than are eligible
// (cutWalkRuns).
//
//  1. Both sides keep the same count of each exact distance.
//  2. A run that crosses the limit on neither side holds the same windows on both.
//  3. A run that crosses the limit keeps the same count on both sides, and holds the same windows,
//     or else every window it holds on either side has one owner, and that owner's representative
//     window is the same on both.
//  4. A run that crosses the limit, has more than one owner and holds other windows on each side
//     fails; it is never passed as unknown.
//  5. Every stage after the walk is the same on both sides (cutStageProblems).
//  6. Each historical arm meets the current present-time budget: at most 1.5x after the
//     extra-candidate-walk allowance, or the per-window budget for tiny post tables
//     (cutReadsCostProblems). Candidate depth, the cosine floor, reach and visibility stay fixed.
//
// The fixture holds no run of more than one owner that crosses the limit, since rule 4 would then
// judge two accidents of main's sort; such a run on main's side is a fault of the fixture
// (cutFixtureFault).
func cutWalkRules(kind string, limit int, head, main cutWalkSide) []cutRuleProblem {
	headRuns, mainRuns := cutWalkRuns(head, limit), cutWalkRuns(main, limit)
	distances := slices.Collect(maps.Keys(headRuns))
	for distance := range mainRuns {
		if _, held := headRuns[distance]; !held {
			distances = append(distances, distance)
		}
	}
	slices.Sort(distances)
	var problems []cutRuleProblem
	found := func(rule int, format string, args ...any) {
		problems = append(problems, cutRuleProblem{rule: rule, text: fmt.Sprintf(format, args...)})
	}
	for _, distance := range distances {
		headRun, mainRun := headRuns[distance], mainRuns[distance]
		headMembers, mainMembers := cutWalkCounts(headRun.members), cutWalkCounts(mainRun.members)
		onlyHead, onlyMain := cutWalkMissing(headMembers, mainMembers), cutWalkMissing(mainMembers, headMembers)
		differ := len(onlyHead) > 0 || len(onlyMain) > 0
		if len(headRun.members) != len(mainRun.members) {
			found(1, "rule 1: the %s arm keeps %d windows at distance %s on the head's side and %d on main's; only the head's side keeps %q, only main's %q",
				kind, len(headRun.members), distance, len(mainRun.members), onlyHead, onlyMain)
		}
		if mainRun.crosses && len(mainRun.owners) > 1 {
			found(cutFixtureFault, "fixture fault: main's %s arm keeps a run of %d windows of %d owners at distance %s that crosses the limit of %d, which rule 4 would judge by an accident of main's sort; its owners: %v",
				kind, len(mainRun.members), len(mainRun.owners), distance, limit, mainRun.owners)
		}
		if !headRun.crosses && !mainRun.crosses {
			if differ {
				found(2, "rule 2: the %s arm's run at distance %s does not cross the limit of %d and holds other windows on each side; only the head's side keeps %q, only main's %q",
					kind, distance, limit, onlyHead, onlyMain)
			}
			continue
		}
		if len(headRun.members) != len(mainRun.members) {
			found(3, "rule 3: the %s arm's run at distance %s crosses the limit of %d and keeps %d windows on the head's side and %d on main's",
				kind, distance, limit, len(headRun.members), len(mainRun.members))
		}
		if !differ {
			continue
		}
		owners := make(map[string]int)
		for _, run := range []cutWalkRun{headRun, mainRun} {
			for owner, count := range run.owners {
				owners[owner] += count
			}
		}
		if len(owners) > 1 {
			found(4, "rule 4: the %s arm's run at distance %s crosses the limit of %d, has %d owners and holds other windows on each side; only the head's side keeps %q, only main's %q",
				kind, distance, limit, len(owners), onlyHead, onlyMain)
			continue
		}
		for owner := range owners {
			if head.representatives[owner] != main.representatives[owner] {
				found(3, "rule 3: the %s arm's run at distance %s crosses the limit of %d with the one owner %s and holds other windows on each side (only the head's side keeps %q, only main's %q), and that owner's representative window differs: the head's %s, main's %s",
					kind, distance, limit, owner, onlyHead, onlyMain, head.representatives[owner], main.representatives[owner])
			}
		}
	}
	return problems
}

// cutWalkRuns is each run of side's list, by its exact distance: a run crosses limit where the
// list is full, as long as limit, and keeps fewer windows than side.eligible holds for its
// distance.
func cutWalkRuns(side cutWalkSide, limit int) map[string]cutWalkRun {
	runs := make(map[string]cutWalkRun)
	for _, row := range side.rows {
		identity, distance := cutWalkWindow(row)
		run := runs[distance]
		if run.owners == nil {
			run.owners = make(map[string]int)
		}
		run.members = append(run.members, identity)
		run.owners[cutWalkOwner(identity)]++
		runs[distance] = run
	}
	full := len(side.rows) == limit
	for distance, run := range runs {
		run.crosses = full && len(run.members) < side.eligible[distance]
		runs[distance] = run
	}
	return runs
}

// cutWalkCrossing is the run of side's list, the first by distance, that crosses limit with one
// owner, and false where none does.
func cutWalkCrossing(side cutWalkSide, limit int) (string, cutWalkRun, bool) {
	runs := cutWalkRuns(side, limit)
	for _, distance := range slices.Sorted(maps.Keys(runs)) {
		if run := runs[distance]; run.crosses && len(run.owners) == 1 {
			return distance, run, true
		}
	}
	return "", cutWalkRun{}, false
}

// cutStageProblems holds one stage after the walk, on the head's side and main's, by rule 5 of the
// walk's acceptance (cutWalkRules): each stage's rows come in an order its keys give in full, so
// the two sides hold the same rows, row for row. It answers one problem for a stage whose rows
// differ, naming how many and the first, or none.
func cutStageProblems(stage string, head, main []string) []cutRuleProblem {
	differ, first := 0, -1
	for at := range max(len(head), len(main)) {
		if cutRowAt(head, at) != cutRowAt(main, at) {
			differ++
			if first < 0 {
				first = at
			}
		}
	}
	if differ == 0 {
		return nil
	}
	return []cutRuleProblem{{rule: 5, text: fmt.Sprintf("rule 5: %s differs at %d rows, of %d on the head's side and %d on main's, the first at row %d: the head's %s, main's %s",
		stage, differ, len(head), len(main), first, cutRowAt(head, first), cutRowAt(main, first))}}
}

// cutRowAt is rows' row at, or "(end)" past its last.
func cutRowAt(rows []string, at int) string {
	if at < len(rows) {
		return rows[at]
	}
	return "(end)"
}

// cutWalkWindow splits a row of a walk (cutWalkWindows) into its window's identity and its exact
// distance, at its last colon: no distance holds one.
func cutWalkWindow(row string) (identity, distance string) {
	at := strings.LastIndexByte(row, ':')
	if at < 0 {
		return row, ""
	}
	return row[:at], row[at+1:]
}

// cutWalkOwner is the item a window of identity belongs to: its window id up to #, all of an issue
// window's id, which is the issue's key.
func cutWalkOwner(identity string) string {
	window, _, _ := strings.Cut(identity, ":")
	owner, _, _ := strings.Cut(window, "#")
	return owner
}

// cutWalkCounts is how many times members holds each of its members.
func cutWalkCounts(members []string) map[string]int {
	counts := make(map[string]int, len(members))
	for _, member := range members {
		counts[member]++
	}
	return counts
}

// cutWalkDistances is how many of rows, rows of a walk (cutWalkWindows), stand at each distance.
func cutWalkDistances(rows []string) map[string]int {
	counts := make(map[string]int)
	for _, row := range rows {
		_, distance := cutWalkWindow(row)
		counts[distance]++
	}
	return counts
}

// cutWalkMissing is each member of want that got holds fewer times, sorted, with how many times
// fewer where that is more than one.
func cutWalkMissing(want, got map[string]int) []string {
	var missing []string
	for _, member := range slices.Sorted(maps.Keys(want)) {
		switch short := want[member] - got[member]; {
		case short == 1:
			missing = append(missing, member)
		case short > 1:
			missing = append(missing, fmt.Sprintf("%s (%d times)", member, short))
		}
	}
	return missing
}

// cutWalkOrderBreaks is each place where rows, rows of a walk (cutWalkWindows), give a distance
// below the one before it. No rule fails one: the walk runs under hnsw.iterative_scan =
// relaxed_order (searchMeaningScan), which may give one, and cutWalksHold logs them.
func cutWalkOrderBreaks(rows []string) []string {
	var breaks []string
	previous, previousText := math.Inf(-1), ""
	for at, row := range rows {
		_, text := cutWalkWindow(row)
		distance, _ := strconv.ParseFloat(text, 64)
		if distance < previous {
			breaks = append(breaks, fmt.Sprintf("row %d at %s after %s", at, text, previousText))
		}
		previous, previousText = distance, text
	}
	return breaks
}

// cutWalkArm is one meaning arm of a case on the head's side and main's (cutWalkArmOf): its kind,
// its window limit (cutWalkLimit), each side, and unlimited, the rows of main's walk of the arm
// with its limit removed where cutWalkEligible read them, nil where the raw counts decided.
type cutWalkArm struct {
	kind       string
	limit      int
	head, main cutWalkSide
	unlimited  []string
}

// cutStageHolds fails the test on each rule 5 problem of stage (cutStageProblems), and logs both
// sides' rows of a stage that differs.
func cutStageHolds(t *testing.T, stage string, head, main []string) {
	t.Helper()
	problems := cutStageProblems(stage, head, main)
	for _, problem := range problems {
		t.Errorf("%s", problem.text)
	}
	if len(problems) > 0 {
		t.Logf("%s on the head's side: %s", stage, asJSON(t, head))
		t.Logf("%s on main's side: %s", stage, asJSON(t, main))
	}
}

// cutControl fails the test unless problems, what a checker found where a control planted one
// fault (plant names it), hold a problem of rule, the rule that fault breaks.
func cutControl(t *testing.T, rule int, plant string, problems []cutRuleProblem) {
	t.Helper()
	found := make([]string, len(problems))
	for at, problem := range problems {
		if problem.rule == rule {
			t.Logf("the control of rule %d planted %s, and the checker found it: %s", rule, plant, problem.text)
			return
		}
		found[at] = problem.text
	}
	t.Errorf("the control of rule %d planted %s, and the checker found no problem of rule %d; it found %q", rule, plant, rule, found)
}

// cutControlTies plants the faults of rules 1 and 2 on copies of what the head's side gave the
// arm's tie group, the run at the least distance of its list (newCutReadsCorpus's forty tied
// windows), and fails the test unless cutWalkRules finds each (cutControl). For rule 1, one window
// of the group moves to the distance of the list's first window beyond the group. For rule 2,
// that window and the one beyond swap places, each keeping its row's distance, so that the group,
// which does not cross the limit, holds a window main's does not.
func cutControlTies(t *testing.T, arm cutWalkArm) {
	t.Helper()
	least, tie := math.Inf(1), ""
	for _, row := range arm.head.rows {
		_, text := cutWalkWindow(row)
		if distance, _ := strconv.ParseFloat(text, 64); distance < least {
			least, tie = distance, text
		}
	}
	if len(cutWalkRuns(arm.head, arm.limit)[tie].members) < 2 {
		t.Errorf("the %s arm's list on the head's side holds no tie group at its least distance %s: the controls of rules 1 and 2 have nothing to plant on", arm.kind, tie)
		return
	}
	member, beyond := -1, -1
	for at, row := range arm.head.rows {
		switch _, distance := cutWalkWindow(row); {
		case distance == tie && member < 0:
			member = at
		case distance != tie && beyond < 0:
			beyond = at
		}
	}
	if beyond < 0 {
		t.Errorf("the %s arm's list on the head's side holds no window beyond its tie group at %s: the controls of rules 1 and 2 have nothing to plant on", arm.kind, tie)
		return
	}
	memberIdentity, _ := cutWalkWindow(arm.head.rows[member])
	beyondIdentity, beyondDistance := cutWalkWindow(arm.head.rows[beyond])

	moved := arm.head.clone()
	moved.rows[member] = memberIdentity + ":" + beyondDistance
	cutControl(t, 1, fmt.Sprintf("the %s arm's window %s moved from distance %s to %s on the head's side", arm.kind, memberIdentity, tie, beyondDistance),
		cutWalkRules(arm.kind, arm.limit, moved, arm.main))

	swapped := arm.head.clone()
	swapped.rows[member], swapped.rows[beyond] = beyondIdentity+":"+tie, memberIdentity+":"+beyondDistance
	cutControl(t, 2, fmt.Sprintf("the %s arm's window %s of the tie group at distance %s swapped with %s at %s on the head's side", arm.kind, memberIdentity, tie, beyondIdentity, beyondDistance),
		cutWalkRules(arm.kind, arm.limit, swapped, arm.main))
}

// cutControlCrossing plants the faults of rules 3 and 4 on copies of what the head's side gave the
// arm's run of one owner that crosses the limit (cutWalkCrossing; cutReadsCrossingFixture's
// message), and fails the test unless cutWalkRules finds each (cutControl). Both take the window
// they plant from main's walk of the arm without its limit (cutWalkArm.unlimited), one that
// neither side keeps. For rule 3, a window of the run's distance takes the place of one the head
// kept, and the owner's representative window moves to it: rule 3 judges a representative only
// where the run's windows differ. For rule 4, a window of another owner takes that place, so that
// the head's run has two owners and holds a window main's does not, while main's own run keeps its
// one owner.
func cutControlCrossing(t *testing.T, arm cutWalkArm) {
	t.Helper()
	distance, run, crossing := cutWalkCrossing(arm.head, arm.limit)
	if !crossing {
		t.Errorf("the %s arm's list on the head's side holds no run of one owner that crosses the limit of %d: the controls of rules 3 and 4 have nothing to plant on", arm.kind, arm.limit)
		return
	}
	owner := cutWalkOwner(run.members[0])
	kept := make(map[string]bool, len(arm.head.rows)+len(arm.main.rows))
	for _, row := range slices.Concat(arm.head.rows, arm.main.rows) {
		identity, _ := cutWalkWindow(row)
		kept[identity] = true
	}
	var substitute, stranger string
	for _, row := range arm.unlimited {
		identity, at := cutWalkWindow(row)
		if kept[identity] {
			continue
		}
		if substitute == "" && at == distance {
			substitute = identity
		}
		if stranger == "" && cutWalkOwner(identity) != owner {
			stranger = identity
		}
	}
	if substitute == "" || stranger == "" {
		t.Errorf("main's %s arm without its limit holds no window that neither side keeps at distance %s (%q) or of an owner other than %s (%q): the controls of rules 3 and 4 have nothing to plant",
			arm.kind, distance, substitute, owner, stranger)
		return
	}
	first := slices.IndexFunc(arm.head.rows, func(row string) bool {
		_, at := cutWalkWindow(row)
		return at == distance
	})
	replaced, _ := cutWalkWindow(arm.head.rows[first])

	moved := arm.head.clone()
	moved.rows[first] = substitute + ":" + distance
	representative := moved.representatives[owner]
	var shown struct {
		WindowID string `json:"window_id"`
	}
	if err := json.Unmarshal([]byte(representative), &shown); err != nil {
		t.Fatalf("read the representative window of %s, %q: %v", owner, representative, err)
	}
	window, _, _ := strings.Cut(substitute, ":")
	moved.representatives[owner] = strings.Replace(representative, `"`+shown.WindowID+`"`, `"`+window+`"`, 1)
	if moved.representatives[owner] == representative {
		t.Errorf("the representative window of %s, %s, does not move to %s: the control of rule 3 plants nothing", owner, representative, window)
		return
	}
	cutControl(t, 3, fmt.Sprintf("the %s arm's window %s, which neither side keeps, in place of %s at distance %s, and %s's representative window moved to it, on the head's side",
		arm.kind, substitute, replaced, distance, owner), cutWalkRules(arm.kind, arm.limit, moved, arm.main))

	mixed := arm.head.clone()
	mixed.rows[first] = stranger + ":" + distance
	cutControl(t, 4, fmt.Sprintf("the %s arm's window %s, of another owner, in place of %s at distance %s on the head's side", arm.kind, stranger, replaced, distance),
		cutWalkRules(arm.kind, arm.limit, mixed, arm.main))
}

// cutControlPage plants the fault of rule 5 on a copy of what the head's side gave one routed page,
// its first result's rank one float64 step higher, and fails the test unless cutStageProblems finds
// it (cutControl).
func cutControlPage(t *testing.T, page cutRoutedPage) {
	t.Helper()
	if len(page.head.Results) == 0 {
		t.Errorf("the %s holds no result on the head's side: the control of rule 5 has nothing to plant on", page.stage)
		return
	}
	planted := page.head
	planted.Results = slices.Clone(page.head.Results)
	planted.Results[0].Rank = math.Nextafter(planted.Results[0].Rank, math.Inf(1))
	cutControl(t, 5, fmt.Sprintf("the rank of the first result of the %s one float64 step higher on the head's side", page.stage),
		cutStageProblems(page.stage, cutResponseRows(t, planted), cutResponseRows(t, page.main)))
}

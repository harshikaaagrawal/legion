package admit

import (
	"fmt"
	"log/slog"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/testlog"
)

// A root that waits on unfinished Dispatch issues is logged waiting once for each set of issues it
// waits on, not on every pass that passes over it: a second pass over the same wait writes
// nothing, and a blocker added and a blocker done each change the set and write the line again,
// naming the issues it waits on now. The pass that promotes it once every blocker is done writes
// the end of its wait once, naming the issue it last waited on, and a pass after that writes
// neither line (logWaits, waitsLogged).
func TestAWaitIsLoggedOncePerSetOfBlockersAndOnceAtItsEnd(t *testing.T) {
	t.Parallel()
	const (
		root   = "LEGION-ROOT"
		first  = "LEGION-FIRST"
		second = "LEGION-SECOND"
		waits  = waitMessage
		ended  = waitEndMessage
	)
	var logged testlog.Buffer
	pool, admission := rootWaiting(t, &logged, root, []string{first, second}, first)
	// names says whether line, a line of the log, names root as its issue and blockers, in whatever
	// order, as its blockers.
	names := func(line map[string]any, blockers ...string) bool { return namesWait(line, root, blockers...) }

	tick(t, pool, admission, "tick-1")
	tick(t, pool, admission, "tick-2")

	if got := loggedAs(t, &logged, waits); len(got) != 1 || !names(got[0], first) {
		t.Fatalf("two passes over %s waiting on %s wrote %v, want one line naming both: the wait did not change: %s", root, first, got, logged.String())
	}

	applyMirrored(t, pool, admission, "second-blocker", intake.DispatchIssue{Key: root, ResolvedRepo: "acme/widgets", Seq: 2,
		Type: "issue.updated", Status: "todo", Title: root, Rank: "A", HandedOver: handed, Blockers: []string{first, second}}, engineStub{})

	if got := loggedAs(t, &logged, waits); len(got) != 2 || !names(got[1], first, second) {
		t.Fatalf("the wait lines after %s gained the blocker %s = %v, want a second line naming %s and %s: %s", root, second, got, first, second, logged.String())
	}

	dispatchEvent(t, pool, admission, "first-done", first, "done")

	if got := loggedAs(t, &logged, waits); len(got) != 3 || !names(got[2], second) {
		t.Fatalf("the wait lines after %s is done = %v, want a third line naming %s alone, which %s still waits on: %s", first, got, second, root, logged.String())
	}
	if got := loggedAs(t, &logged, ended); len(got) != 0 {
		t.Fatalf("the end lines while %s still waits on %s = %v, want none: %s", root, second, got, logged.String())
	}

	dispatchEvent(t, pool, admission, "second-done", second, "done")

	assertSlots(t, pool, []record.Slot{{Issue: root, Index: 0, AdmittedAt: fixedNow}})
	if got := loggedAs(t, &logged, ended); len(got) != 1 || !names(got[0], second) {
		t.Fatalf("the end lines once every blocker of %s is done = %v, want one naming %s and %s, what it waited on: %s", root, got, root, second, logged.String())
	}

	tick(t, pool, admission, "tick-after")

	if got, end := loggedAs(t, &logged, waits), loggedAs(t, &logged, ended); len(got) != 3 || len(end) != 1 {
		t.Fatalf("a pass after the wait ended brought the wait lines to %d and the end lines to %d, want 3 and 1: the wait is over: %s", len(got), len(end), logged.String())
	}
}

// waitMessage and waitEndMessage are the messages of the two lines logWaits writes: the wait of a
// root on the issues it names, and the end of that wait.
const (
	waitMessage    = "admission waits for what this issue waits on"
	waitEndMessage = "admission no longer waits for what this issue waited on"
)

// namesWait says whether line, a line of the log, names issue as its issue and blockers as its
// blockers, in whatever order but each key as often as blockers names it.
func namesWait(line map[string]any, issue string, blockers ...string) bool {
	listed, _ := line["blockers"].([]any)
	got := make([]string, 0, len(listed))
	for _, blocker := range listed {
		key, _ := blocker.(string)
		got = append(got, key)
	}
	slices.Sort(got)
	return line["issue"] == issue && slices.Equal(got, slices.Sorted(slices.Values(blockers)))
}

// rootWaiting is where each rule below starts: an admission of one slot that logs JSON into
// logged, root waiting in todo on blockers, in the order Dispatch lists them and with its repeats,
// and each issue of open in progress.
func rootWaiting(t *testing.T, logged *testlog.Buffer, root string, open []string, blockers ...string) (*pgxpool.Pool, *Admission) {
	t.Helper()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, slog.New(slog.NewJSONHandler(logged, nil)))
	seedWaiting(t, pool, root, "A")
	seedMirror(t, pool, root, "todo", blockers...)
	for _, key := range open {
		seedMirror(t, pool, key, "in_progress")
	}
	return pool, admission
}

// listBlockers applies what Dispatch now lists root, still in todo, as waiting on, in its order
// and with its repeats, at seq, through the daemon's own handler order (applyMirrored).
func listBlockers(t *testing.T, pool *pgxpool.Pool, admission *Admission, eventID, root string, seq int64, blockers ...string) {
	t.Helper()
	applyMirrored(t, pool, admission, eventID, intake.DispatchIssue{Key: root, ResolvedRepo: "acme/widgets", Seq: seq,
		Type: "issue.updated", Status: "todo", Title: root, Rank: "A", HandedOver: handed, Blockers: blockers}, engineStub{})
}

// A wait is the set of issues its root waits on, whatever the order Dispatch lists them in and
// however often it lists one (blockers.UnfinishedOf keeps the repeats of Dispatch's blocked_by): a
// reading that lists the logged issues again in another order, or with one repeated, writes no
// line, and a reading that names an issue the logged wait did not writes a new line, even where
// the two lists are as long as each other (sameIssues).
func TestAWaitIsTheSetOfIssuesItsRootWaitsOn(t *testing.T) {
	t.Parallel()
	const (
		root   = "LEGION-ROOT"
		first  = "LEGION-FIRST"
		second = "LEGION-SECOND"
	)
	t.Run("the same issues in another order or with a repeat", func(t *testing.T) {
		var logged testlog.Buffer
		pool, admission := rootWaiting(t, &logged, root, []string{first, second}, first, second)

		tick(t, pool, admission, "tick")

		for i, listed := range [][]string{{second, first}, {first, second, first}} {
			listBlockers(t, pool, admission, fmt.Sprintf("listed-%d", i), root, int64(i+2), listed...)
			if got := loggedAs(t, &logged, waitMessage); len(got) != 1 || !namesWait(got[0], root, first, second) {
				t.Fatalf("the wait lines after Dispatch listed %s as waiting on %v = %v, want only the first, naming %s and %s: the wait did not change: %s", root, listed, got, first, second, logged.String())
			}
		}
	})
	t.Run("a repeat, then another issue", func(t *testing.T) {
		var logged testlog.Buffer
		pool, admission := rootWaiting(t, &logged, root, []string{first, second}, first, first)

		tick(t, pool, admission, "tick")

		// The repeat reaches the wait the pass reads (blockers.LineWaitsOn), which the line names.
		if got := loggedAs(t, &logged, waitMessage); len(got) != 1 || !namesWait(got[0], root, first, first) {
			t.Fatalf("the wait lines of %s, which Dispatch lists as waiting on %s twice, = %v, want one naming %s twice: %s", root, first, got, first, logged.String())
		}

		listBlockers(t, pool, admission, "second-blocker", root, 2, first, second)

		if got := loggedAs(t, &logged, waitMessage); len(got) != 2 || !namesWait(got[1], root, first, second) {
			t.Fatalf("the wait lines after %s, logged waiting on %s twice, came to wait on %s and %s = %v, want a second line naming both: it waits on %s now too: %s", root, first, first, second, got, second, logged.String())
		}
	})
}

// A hold stops the pass at the waiting root, before the pass reads its wait (passWaits.stop), so
// that pass neither ends the logged wait nor logs it again, and the pass after the hold's release,
// which finds the wait as it was logged, writes nothing either.
func TestAPassAHoldStopsAtAWaitingRootLeavesItsWaitAsLogged(t *testing.T) {
	t.Parallel()
	const (
		root  = "LEGION-ROOT"
		first = "LEGION-FIRST"
	)
	var logged testlog.Buffer
	pool, admission := rootWaiting(t, &logged, root, []string{first}, first)

	tick(t, pool, admission, "tick")

	if got := loggedAs(t, &logged, waitMessage); len(got) != 1 || !namesWait(got[0], root, first) {
		t.Fatalf("the wait lines of %s waiting on %s = %v, want one naming %s: %s", root, first, got, first, logged.String())
	}

	admission.HoldForCatchUp(root)
	tick(t, pool, admission, "tick-held")

	if got, end := loggedAs(t, &logged, waitMessage), loggedAs(t, &logged, waitEndMessage); len(got) != 1 || len(end) != 0 {
		t.Fatalf("a pass the boot's catch-up stopped at %s brought the wait lines to %d and the end lines to %d, want 1 and 0: the pass read nothing of the wait: %s", root, len(got), len(end), logged.String())
	}

	admission.ReleaseCatchUp(root)
	tick(t, pool, admission, "tick-released")

	if got, end := loggedAs(t, &logged, waitMessage), loggedAs(t, &logged, waitEndMessage); len(got) != 1 || len(end) != 0 {
		t.Fatalf("the pass after the hold on %s was released brought the wait lines to %d and the end lines to %d, want 1 and 0: it still waits on %s alone: %s", root, len(got), len(end), first, logged.String())
	}
}

// A root that leaves the waiting line ends its wait: the pass that finds it in no line logs the end
// once, naming the issue it waited on, though that pass read nothing of it, and a pass after that
// writes neither line (logWaits reads the ends from waitsLogged, not from the line).
func TestARootThatLeavesTheLineEndsItsWaitOnce(t *testing.T) {
	t.Parallel()
	const (
		root  = "LEGION-ROOT"
		first = "LEGION-FIRST"
	)
	var logged testlog.Buffer
	pool, admission := rootWaiting(t, &logged, root, []string{first}, first)

	tick(t, pool, admission, "tick")

	if got := loggedAs(t, &logged, waitMessage); len(got) != 1 || !namesWait(got[0], root, first) {
		t.Fatalf("the wait lines of %s waiting on %s = %v, want one naming %s: %s", root, first, got, first, logged.String())
	}

	dispatchEvent(t, pool, admission, "root-to-backlog", root, "backlog", first)

	assertWaiting(t, pool, nil)
	if end := loggedAs(t, &logged, waitEndMessage); len(end) != 1 || !namesWait(end[0], root, first) {
		t.Fatalf("the end lines after %s left the line for the backlog = %v, want one naming %s, what it waited on: %s", root, end, first, logged.String())
	}

	tick(t, pool, admission, "tick-after")

	if got, end := loggedAs(t, &logged, waitMessage), loggedAs(t, &logged, waitEndMessage); len(got) != 1 || len(end) != 1 {
		t.Fatalf("a pass after the wait of %s ended brought the wait lines to %d and the end lines to %d, want 1 and 1: the wait is over: %s", root, len(got), len(end), logged.String())
	}
}

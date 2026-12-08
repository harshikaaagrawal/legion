package main

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
	mergecancel "github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// Two real Dispatch binaries serve one Postgres and one NATS, each with the merge window off and
// DISPATCH_MERGE_GROUP_CANCELS naming the one workflow, beside the primary App and the cancel App,
// both on one loopback GitHub that records every request with the App and installation it went as.
// The test publishes the listener's merge_group envelopes on the stream and reads what each process
// asked GitHub and what each logged:
//
//   - B asks checks of a newer group of pull request 7, and the older group A's run and its
//     replacement are force-cancelled, each once across both processes, after one process alone
//     looked for B's run; every read and write of the cancel goes as the cancel App, on its
//     installation, never as the primary App, whose own webhook redelivery sweep still goes as the
//     primary App.
//   - D, destroyed because it merged, makes no request at all.
//   - C (dequeued) and F (no reason) are destroyed with their branches already gone. Once each has
//     its first snapshot persisted, the process that took C's is stopped, mid-wait; the other takes
//     C's second snapshot ten seconds after the first, and F's, from the persisted state, repeating
//     no read the first snapshot made, and force-cancels each group's run once.
//   - B2 asks checks of a newer group still, after the stop: the process left force-cancels B's run
//     and asks nothing for A's two runs, whose force-cancels the durable record holds accepted
//     already, whichever process made them.
//
// Each process logs the cancel's start line with the entry, the cancel App's ID and the build
// commit. Across both processes the cancel logs one decision line for each run an event judged and
// one outcome line for each event, and each process one request line for each request the fake
// answered it as the cancel App, with the rate headers it answered with. Both processes start with
// the lease pool's reservations exactly its 33 connections: a process whose reservations were not
// (store.LeaseCallers.Complete) refuses to serve.
func TestMergeGroupCancelInTwoDispatchProcesses(t *testing.T) {
	t.Parallel()
	run := startGroupCancelRun(t, true, groupCancelProcesses...)
	if store.LeasePoolSize != 33 || store.ConnectionsPerProcess != 124 {
		t.Errorf("store.LeasePoolSize = %d and store.ConnectionsPerProcess = %d, want 33 and 124: the cancel's worker takes no lease",
			store.LeasePoolSize, store.ConnectionsPerProcess)
	}
	for _, name := range groupCancelProcesses {
		run.requireStarted(t, name)
	}

	// B and D, with both processes serving. GitHub answers the lookup of B's run a second late
	// (groupCancelLookupLatency), so both processes are woken by B's record while one of them holds
	// it: the other looks for a claim and must make no request for B.
	run.publish(t, eventB, eventD)
	run.awaitEvents(t, "B and D decided", func(rows map[string]groupCancelEventRow) bool {
		return rows[eventB.delivery].decided != nil && rows[eventD.delivery].decided != nil
	})
	askedB := run.github.where(func(r groupCancelRequest) bool { return r.Kind == "list" && r.Query.Get("branch") == groupB.branch() })
	if len(askedB) != 1 {
		t.Errorf("B's run was looked for %d times, want once across both processes: %v", len(askedB), askedB)
	}
	for _, id := range []int64{7001, 7002} {
		if posts := run.github.where(func(r groupCancelRequest) bool { return r.Kind == "cancel" && r.Run == id }); len(posts) != 1 {
			t.Errorf("once B was decided, run %d had been force-cancelled %d times, want once across both processes: %v", id, len(posts), posts)
		}
	}

	// C and F, until both hold their first snapshot, each waiting for its second under the claim of
	// the process that took the first; then the process that took C's first snapshot stops,
	// mid-wait.
	run.publish(t, eventC, eventF)
	rows := run.awaitEvents(t, "C's and F's first snapshots persisted", func(rows map[string]groupCancelEventRow) bool {
		for _, event := range []groupCancelEvent{eventC, eventF} {
			if row := rows[event.delivery]; row.first == nil || row.decided != nil {
				return false
			}
		}
		return true
	})
	if second := rows[eventC.delivery].second; second != nil {
		t.Fatalf("C held its second snapshot (%s) before the stop, so no stop could come between its two snapshots", second)
	}
	firstReads := run.github.where(func(r groupCancelRequest) bool { return r.Kind == "ref" && r.branch() == groupC.branch() })
	if len(firstReads) != 1 {
		t.Fatalf("C's branch was read %d times before the stop, want once, by the first snapshot: %v", len(firstReads), firstReads)
	}
	stoppedName := firstReads[0].Process
	if !slices.Contains(groupCancelProcesses, stoppedName) {
		t.Fatalf("C's first branch read came from no process the fake knows: %s", firstReads[0])
	}
	survivorName := groupCancelProcesses[0]
	if stoppedName == survivorName {
		survivorName = groupCancelProcesses[1]
	}
	stopped, survivor := run.processes[stoppedName], run.processes[survivorName]
	stoppedAt := stopped.Terminate(t)
	stopped.WaitExit(t, "SIGTERM")
	t.Logf("%s took C's first snapshot and was stopped at %s; %s carries on", stoppedName, stoppedAt.Format(time.RFC3339Nano), survivorName)

	// B2, published once only the process left serves, so that process alone can work it.
	run.github.add(groupCancelRun{ID: 7004, Branch: groupB2.branch(), Head: groupB2.head, Status: "in_progress", Created: time.Now().Add(-time.Second)})
	run.publish(t, eventB2)
	rows = run.awaitEvents(t, "B2, C and F decided", func(rows map[string]groupCancelEventRow) bool {
		return rows[eventB2.delivery].decided != nil && rows[eventC.delivery].decided != nil && rows[eventF.delivery].decided != nil
	})
	select {
	case <-survivor.Exited:
		t.Fatalf("%s exited while it finished the events:\n%s", survivorName, survivor.Output.String())
	default:
	}

	for event, want := range map[groupCancelEvent]string{eventB: "cancelled", eventD: "kept", eventC: "cancelled", eventF: "cancelled", eventB2: "cancelled"} {
		if got := rows[event.delivery].outcome; got != want {
			t.Errorf("%s was decided %q, want %q", event.delivery, got, want)
		}
	}

	sent := run.github.sent()
	t.Logf("GitHub was sent %d requests", len(sent))

	// Each run the decisions give was force-cancelled once across both processes, and no other run
	// was.
	posts := map[int64][]groupCancelRequest{}
	for _, r := range sent {
		if r.Kind == "cancel" {
			posts[r.Run] = append(posts[r.Run], r)
		}
	}
	for _, id := range []int64{7001, 7002, 7003, 9001, 13001} {
		if len(posts[id]) != 1 {
			t.Errorf("run %d was force-cancelled %d times, want once across both processes: %v", id, len(posts[id]), posts[id])
		}
	}
	if len(posts) != 5 {
		t.Errorf("the force-cancels named runs %v, want 7001, 7002, 7003, 9001 and 13001 alone", slices.Sorted(maps.Keys(posts)))
	}

	// B2's run was looked for by one process alone, as B's was: a second process working the event
	// would have looked again.
	askedB2 := run.github.where(func(r groupCancelRequest) bool { return r.Kind == "list" && r.Query.Get("branch") == groupB2.branch() })
	if len(askedB2) != 1 {
		t.Errorf("B2's run was looked for %d times, want once: %v", len(askedB2), askedB2)
	}
	if len(askedB) == 1 {
		for _, id := range []int64{7001, 7002} {
			if len(posts[id]) == 1 && posts[id][0].Process != askedB[0].Process {
				t.Errorf("run %d was force-cancelled by %s, but %s looked for B's run", id, posts[id][0].Process, askedB[0].Process)
			}
		}
		t.Logf("%s worked B and force-cancelled A's two runs", askedB[0].Process)
	}
	if len(posts[7003]) == 1 && posts[7003][0].Process != survivorName {
		t.Errorf("B's run was force-cancelled by %s, which had stopped; want %s", posts[7003][0].Process, survivorName)
	}

	// Every request of the cancel went as the cancel App, on its installation, with the token its
	// route needs, and none as the primary App.
	for _, r := range sent {
		switch r.Kind {
		case "list", "run", "ref", "compare", "cancel":
			want := "read"
			if r.Kind == "cancel" {
				want = "write"
			}
			if r.App != "cancel" || r.Installation != groupCancelAppInstallation || r.Auth != "installation_token" || r.Set != want {
				t.Errorf("%s went as %s %s on installation %d with a %q token, want the cancel App's %s token on installation %d",
					r, r.App, r.Auth, r.Installation, r.Set, want, groupCancelAppInstallation)
			}
		case "installation", "grant", "mint":
			if r.App == "primary" {
				t.Errorf("%s went as the primary App, which the cancel never calls as", r)
			}
			if r.App == "cancel" && r.Kind != "installation" && r.Installation != groupCancelAppInstallation {
				t.Errorf("%s went as the cancel App for installation %d, want its own, %d", r, r.Installation, groupCancelAppInstallation)
			}
		}
		if r.App == "cancel" && !slices.Contains([]string{"installation", "grant", "mint", "list", "run", "ref", "compare", "cancel"}, r.Kind) {
			t.Errorf("%s went as the cancel App, which only reads the runs, refs and compares of its repository and force-cancels", r)
		}
	}

	// The primary App stays configured, and its webhook redelivery sweep still goes as the primary
	// App.
	sweeps := run.awaitRequests(t, "the webhook redelivery sweep's listing", func(r groupCancelRequest) bool { return r.Kind == "sweep" })
	for _, r := range sweeps {
		if r.App != "primary" || r.Auth != "app_jwt" {
			t.Errorf("%s went as %s %s, want the primary App's JWT", r, r.App, r.Auth)
		}
	}
	for _, name := range groupCancelProcesses {
		if line := `msg="dispatch: redelivering the GitHub App webhook's failed deliveries" client_id=` + groupCancelPrimaryClientID; !strings.Contains(run.processes[name].Output.String(), line) {
			t.Errorf("%s did not log %s", name, line)
		}
	}

	// D merged: no request named its branch or its head (checkLogs reads that no line of the cancel
	// named its delivery but its outcome).
	for _, r := range sent {
		if r.Query.Get("branch") == groupD.branch() || r.Query.Get("head_sha") == groupD.head ||
			strings.Contains(r.Path, groupD.branch()) || strings.Contains(r.Path, groupD.head) {
			t.Errorf("%s names the merged group D", r)
		}
	}

	// C was force-cancelled after both snapshots, the second ten seconds after the first, each
	// reading the branch gone and the base at main's commit.
	c := rows[eventC.delivery]
	if c.first == nil || c.second == nil || c.second.Sub(*c.first) < 10*time.Second {
		t.Errorf("C's snapshots were taken at %v and %v, want the second at least ten seconds after the first", c.first, c.second)
	}
	if c.firstBranch != "" || c.secondBranch != "" || c.firstBase != groupCancelMainSHA || c.secondBase != groupCancelMainSHA {
		t.Errorf("C's snapshots read the branch at %q and %q and the base at %q and %q, want the branch gone and the base at %s both times",
			c.firstBranch, c.secondBranch, c.firstBase, c.secondBase, groupCancelMainSHA)
	}

	// The process left finished C and F from their persisted state: each branch and each base was
	// read twice in all, once by each snapshot, the first by the process stopped before its stop
	// (F's by whichever took it) and the second by the process left, which alone listed the group's
	// runs, compared its head with the base and force-cancelled its run.
	for _, removed := range []struct {
		event groupCancelEvent
		run   int64
	}{{eventC, 9001}, {eventF, 13001}} {
		group := removed.event.group
		branchReads := run.github.where(func(r groupCancelRequest) bool { return r.Kind == "ref" && r.branch() == group.branch() })
		baseReads := run.github.where(func(r groupCancelRequest) bool { return r.Kind == "ref" && r.branch() == group.base })
		for what, reads := range map[string][]groupCancelRequest{"branch": branchReads, "base": baseReads} {
			if len(reads) != 2 {
				t.Errorf("%s's %s was read %d times, want twice, once by each snapshot: %v", removed.event.delivery, what, len(reads), reads)
				continue
			}
			if !reads[0].At.Before(stoppedAt) || reads[1].Process != survivorName || reads[1].At.Before(stoppedAt) {
				t.Errorf("%s's %s reads were %v, want the first before %s stopped and the second after it, by %s",
					removed.event.delivery, what, reads, stoppedName, survivorName)
			}
			if removed.event == eventC && reads[0].Process != stoppedName {
				t.Errorf("C's first %s read was %s's, want %s's", what, reads[0].Process, stoppedName)
			}
		}
		if len(branchReads) == 2 && len(posts[removed.run]) == 1 && !posts[removed.run][0].At.After(branchReads[1].At) {
			t.Errorf("run %d was force-cancelled at %s, before the second snapshot's read at %s", removed.run, posts[removed.run][0].At, branchReads[1].At)
		}
		later := run.github.where(func(r groupCancelRequest) bool {
			return (r.Kind == "list" && r.Query.Get("head_sha") == group.head) || (r.Kind == "compare" && strings.Contains(r.Path, group.head)) ||
				(r.Kind == "cancel" && r.Run == removed.run)
		})
		if len(later) != 4 {
			t.Errorf("%s's runs were listed, compared and force-cancelled in %d requests, want 4 (two listings, a compare and a force-cancel): %v",
				removed.event.delivery, len(later), later)
		}
		for _, r := range later {
			if r.Process != survivorName {
				t.Errorf("%s was %s's, want every request after the second snapshot to be %s's", r, r.Process, survivorName)
			}
		}
	}

	// The durable record of the force-cancels: each run once, under the delivery whose pass asked,
	// GitHub's 202 recorded.
	wantCalls := map[int64]string{
		7001: eventB.delivery + " answered 202", 7002: eventB.delivery + " answered 202", 7003: eventB2.delivery + " answered 202",
		9001: eventC.delivery + " answered 202", 13001: eventF.delivery + " answered 202",
	}
	if calls := groupCancelCalls(t, run.database); !maps.Equal(calls, wantCalls) {
		t.Errorf("the recorded force-cancels are %v, want %v", calls, wantCalls)
	}

	run.checkLogs(t, stoppedName, survivorName, stoppedAt)
}

// With DISPATCH_MERGE_GROUP_CANCELS unset, and no cancel App, a process of the harness takes the
// envelopes: once the delivery intake has acknowledged every one, the fake was sent no request on
// a route the cancel reads or writes, the cancel's tables hold no row, and the process logged
// neither the cancel's start line nor any line of the cancel.
func TestMergeGroupCancelDisabledMakesNoCalls(t *testing.T) {
	t.Parallel()
	run := startGroupCancelRun(t, false, "p1")
	last := run.publish(t, eventB, eventD, eventC, eventF, eventB2)
	testwait.Until(t, "the delivery intake to acknowledge every merge group envelope", func() (withOutput[string], bool) {
		info, err := run.publisher.JS().ConsumerInfo(bus.Stream, bus.DispatchDeliveryDurable)
		if err != nil {
			return readWith(err.Error(), run.outputs()), false
		}
		return readWith(fmt.Sprintf("ack floor %d, %d pending, last published %d", info.AckFloor.Stream, info.NumAckPending, last), run.outputs()),
			info.AckFloor.Stream >= last && info.NumAckPending == 0
	})

	for _, r := range run.github.sent() {
		if slices.Contains([]string{"list", "run", "ref", "compare", "cancel"}, r.Kind) {
			t.Errorf("%s reached GitHub with the cancel off", r)
		}
	}
	for _, table := range []string{"merge_group_cancel_events", "merge_group_cancel_calls"} {
		var rows int
		if err := run.database.Pool.QueryRow(t.Context(), `select count(*) from `+table).Scan(&rows); err != nil {
			t.Fatalf("count the rows of %s: %v", table, err)
		}
		if rows != 0 {
			t.Errorf("%s holds %d rows with the cancel off, want none", table, rows)
		}
	}
	for _, name := range run.names {
		if lines := run.processes[name].Output.Lines("merge group cancel"); lines != "" {
			t.Errorf("%s logged lines of the merge-group cancel with the cancel off:\n%s", name, lines)
		}
	}
}

// With DISPATCH_MERGE_GROUP_CANCELS and the cancel App set but no primary App key, the delivery
// intakes are idle and record no merge group event, so the cancel is off: the process logs the
// cancel's off line, naming its entry and why, and never its start line, and starts no worker, so
// an event already due in its table stays unclaimed and the fake is sent no request as the cancel
// App and none on a route the cancel reads or writes.
func TestMergeGroupCancelOffWithoutThePrimaryAppKey(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	_, natsURL := testnats.Start(t)
	primaryKey, _ := githubapptest.Key(t)
	cancelKey, cancelPEM := githubapptest.Key(t)
	github := startGroupCancelGitHub(t, &primaryKey.PublicKey, &cancelKey.PublicKey)
	due := mergecancel.Delivery{
		Key: "github." + eventB.delivery, GUID: eventB.delivery, Repo: groupCancelRepo, Workflow: groupCancelWorkflow,
		Action: mergecancel.ChecksRequested, HeadRef: "refs/heads/" + groupB.branch(), HeadSHA: groupB.head,
		BaseRef: "refs/heads/" + groupB.base, BaseSHA: groupB.parent, IssuedAt: time.Now(),
	}
	if _, err := mergecancel.RecordEvent(t.Context(), database.Pool, due, time.Now()); err != nil {
		t.Fatalf("record an event due at once: %v", err)
	}
	process := startDispatchProcessWith(t, database.Pool.Config().ConnString(), dispatchOptions{
		NATSURL: natsURL, SigningKey: groupCancelSigningKey,
		Binary: cmdtest.BuildStamped(t, "envoy-dispatch-merge-group-cancel", groupCancelCommit),
		Env: map[string]string{
			"DISPATCH_GITHUB_API_BASE":      github.server.URL + "/p1",
			"DISPATCH_MERGE_GROUP_CANCELS":  groupCancelRepo + "/" + groupCancelWorkflow,
			"DISPATCH_CANCEL_APP_CLIENT_ID": groupCancelAppClientID,
			"DISPATCH_CANCEL_APP_ID":        strconv.Itoa(groupCancelAppID),
			"DISPATCH_CANCEL_APP_PEM_B64":   cancelPEM,
		},
	})
	process.waitHealthy(t)

	output := process.Output.String()
	off := groupCancelLines(output, "dispatch: merge group cancel off: the delivery intake that records its events needs the GitHub App private key")
	if want := map[string]string{"entries": "[" + groupCancelRepo + "/" + groupCancelWorkflow + "]"}; len(off) != 1 || !groupCancelHolds(off[0], want) {
		t.Errorf("the cancel's off lines are %v, want one holding %v", off, want)
	}
	if started := groupCancelLines(output, "dispatch: merge group cancel on"); len(started) != 0 {
		t.Errorf("the process logged the cancel's start without the primary App key: %v", started)
	}
	if idle := groupCancelLines(output, "dispatch delivery: no GitHub App key — the intakes are idle"); len(idle) != 1 {
		t.Errorf("the process logged %d lines of idle intakes, want one", len(idle))
	}
	var owner string
	if err := database.Pool.QueryRow(t.Context(), `select coalesce(owner_token, '') from merge_group_cancel_events where source_guid = $1`, due.GUID).Scan(&owner); err != nil || owner != "" {
		t.Errorf("the due event is held by %q (%v), want by none: no worker claims it", owner, err)
	}
	for _, r := range github.sent() {
		if r.App == "cancel" || slices.Contains([]string{"list", "run", "ref", "compare", "cancel"}, r.Kind) {
			t.Errorf("%s reached GitHub with the cancel off", r)
		}
	}
}

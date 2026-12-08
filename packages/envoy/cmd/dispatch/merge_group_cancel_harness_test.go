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
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The repository and workflow of the merge-group cancel's process tests, and the two GitHub Apps
// both processes hold: the primary App, the one every other part of Dispatch calls GitHub as
// (DISPATCH_APP_*), and the cancel App, the merge-group cancel's own (DISPATCH_CANCEL_APP_*). Each
// App is installed on the repository under an installation of its own, so a request the fake
// records names its App by its installation as well as by the key that signed for it.
const (
	groupCancelOwner    = "acme"
	groupCancelName     = "widgets"
	groupCancelRepo     = groupCancelOwner + "/" + groupCancelName
	groupCancelRepoPath = "/repos/" + groupCancelRepo
	groupCancelRepoID   = 5150
	groupCancelWorkflow = "ci.yaml"

	groupCancelPrimaryClientID     = "Iv1.group-cancel-primary"
	groupCancelPrimaryAppID        = 101
	groupCancelPrimaryInstallation = 111
	groupCancelAppClientID         = "Iv1.group-cancel"
	groupCancelAppID               = 202
	groupCancelAppInstallation     = 222

	// groupCancelSigningKey is DISPATCH_SIGNING_KEY for both processes, which serve one database at
	// once: a process refuses to join a live peer whose key set it does not share (registry.go).
	groupCancelSigningKey = "merge-group-cancel-signing-key"
	// groupCancelCommit is the commit both processes' binary is stamped with, as the image build
	// stamps one, so the cancel's start line names a build commit (buildCommit).
	groupCancelCommit = "6c6c6c6c6c6c6c6c6c6c6c6c6c6c6c6c6c6c6c6c"
	// groupCancelRateLimit is the X-RateLimit-Limit the fake answers every request with. Each
	// answer's X-RateLimit-Remaining is one less than the one before, so the remaining count a
	// request line names is the one request the fake answered with it.
	groupCancelRateLimit = 15000
	// groupCancelLookupLatency is how late the fake answers the lookup of B's run, as a slow GitHub
	// answers: long enough that both processes, woken by B's record, look for a claim on B while the
	// one that took it still works it.
	groupCancelLookupLatency = time.Second
)

// The base branches' commits: every group of the tests is queued onto main but F, onto release, so
// the two removals' base reads are told apart by their path.
var (
	groupCancelMainSHA    = strings.Repeat("9a", 20)
	groupCancelReleaseSHA = strings.Repeat("9b", 20)
)

// groupCancelGroup is one merge group of the repository: its pull request, its head commit, the
// commit it was queued on and the branch it merges into.
type groupCancelGroup struct {
	pr           int
	head, parent string
	base         string
}

// branch is the group's gh-readonly-queue branch, as a run names it (no refs/heads/).
func (g groupCancelGroup) branch() string {
	return "gh-readonly-queue/" + g.base + "/pr-" + strconv.Itoa(g.pr) + "-" + g.parent
}

// The groups. A, B and B2 are three groups of pull request 7, each newer than the one before; the
// others are groups of pull requests of their own.
var (
	groupA     = groupCancelGroup{pr: 7, head: strings.Repeat("a1", 20), parent: strings.Repeat("a0", 20), base: "main"}
	groupB     = groupCancelGroup{pr: 7, head: strings.Repeat("b1", 20), parent: strings.Repeat("b0", 20), base: "main"}
	groupB2    = groupCancelGroup{pr: 7, head: strings.Repeat("b3", 20), parent: strings.Repeat("b2", 20), base: "main"}
	groupOther = groupCancelGroup{pr: 8, head: strings.Repeat("e1", 20), parent: strings.Repeat("e0", 20), base: "main"}
	groupC     = groupCancelGroup{pr: 9, head: strings.Repeat("c1", 20), parent: strings.Repeat("c0", 20), base: "main"}
	groupD     = groupCancelGroup{pr: 11, head: strings.Repeat("d1", 20), parent: strings.Repeat("d0", 20), base: "main"}
	groupF     = groupCancelGroup{pr: 13, head: strings.Repeat("f1", 20), parent: strings.Repeat("f0", 20), base: "release"}
)

// groupCancelEvent is one merge_group webhook: its delivery GUID, its action, GitHub's reason ("" for
// a payload that carries none) and its group.
type groupCancelEvent struct {
	delivery, action, reason string
	group                    groupCancelGroup
}

// The webhooks both tests publish: B asks checks of the newer group of pull request 7; D, C and F
// are destroyed, D because it merged, C dequeued, and F with no reason, as an older listener's
// payload carries none; B2 asks checks of a group newer still.
var (
	eventB  = groupCancelEvent{delivery: "group-cancel-b-checks-requested", action: "checks_requested", group: groupB}
	eventD  = groupCancelEvent{delivery: "group-cancel-d-merged", action: "destroyed", reason: "merged", group: groupD}
	eventC  = groupCancelEvent{delivery: "group-cancel-c-dequeued", action: "destroyed", reason: "dequeued", group: groupC}
	eventF  = groupCancelEvent{delivery: "group-cancel-f-destroyed", action: "destroyed", group: groupF}
	eventB2 = groupCancelEvent{delivery: "group-cancel-b2-checks-requested", action: "checks_requested", group: groupB2}
)

// envelope is the one envelope the listener publishes of the webhook: contracts' normalize output
// for a merge_group event, on the repository's merge_group topic.
func (e groupCancelEvent) envelope(t *testing.T) contracts.Envelope {
	t.Helper()
	body := map[string]any{
		"action": e.action,
		"merge_group": map[string]any{
			"head_sha": e.group.head, "head_ref": "refs/heads/" + e.group.branch(),
			"base_sha": e.group.parent, "base_ref": "refs/heads/" + e.group.base,
		},
		"repository": map[string]any{"full_name": groupCancelRepo, "name": groupCancelName, "owner": map[string]any{"login": groupCancelOwner}},
	}
	if e.reason != "" {
		body["reason"] = e.reason
	}
	envelopes := contracts.GithubEnvelopes(contracts.GithubEnvelopeInput{
		Event: "merge_group", Delivery: e.delivery, EventID: "event-" + e.delivery, TraceID: "trace-" + e.delivery, Body: body,
	}, "@legion")
	if topic := contracts.GithubSubject(groupCancelOwner, groupCancelName, "merge_group"); len(envelopes) != 1 || envelopes[0].Topic != topic {
		t.Fatalf("the merge group %s of %s published %+v, want one envelope on %s", e.action, e.delivery, envelopes, topic)
	}
	return envelopes[0]
}

// groupCancelRuns are the workflow's runs before B2 is queued: A's merge-group run and its
// replacement dispatch, both unfinished; B's run, the run B's event asks for; an unfinished run of
// every other group; and a dispatch on main that is no replacement and no queue branch's run.
func groupCancelRuns(now time.Time) []groupCancelRun {
	return []groupCancelRun{
		{ID: 7001, Branch: groupA.branch(), Head: groupA.head, Status: "in_progress", Created: now.Add(-20 * time.Minute)},
		{ID: 7002, Event: "workflow_dispatch", Branch: groupA.branch(), Head: groupA.head, Status: "queued", Created: now.Add(-15 * time.Minute),
			Title: "CI replacement: run 7001, work ci, attempt 1, head " + groupA.head, Actor: "github-actions[bot]"},
		{ID: 7003, Branch: groupB.branch(), Head: groupB.head, Status: "in_progress", Created: now.Add(-time.Minute)},
		{ID: 8001, Branch: groupOther.branch(), Head: groupOther.head, Status: "in_progress", Created: now.Add(-30 * time.Minute)},
		{ID: 9001, Branch: groupC.branch(), Head: groupC.head, Status: "in_progress", Created: now.Add(-5 * time.Minute)},
		{ID: 11001, Branch: groupD.branch(), Head: groupD.head, Status: "in_progress", Created: now.Add(-4 * time.Minute)},
		{ID: 13001, Branch: groupF.branch(), Head: groupF.head, Status: "in_progress", Created: now.Add(-3 * time.Minute)},
		{ID: 5001, Event: "workflow_dispatch", Branch: "main", Head: groupCancelMainSHA, Status: "in_progress", Created: now.Add(-2 * time.Minute),
			Title: "CI", Actor: "octocat"},
	}
}

// groupCancelProcesses names the two processes of the two-process test. Each process's
// DISPATCH_GITHUB_API_BASE is the fake's address under its name, a path a GitHub Enterprise base
// keeps and every client of the process asks under, so the fake records which process sent each
// request.
var groupCancelProcesses = []string{"p1", "p2"}

// groupCancelHarness is Dispatch processes on one database and one NATS, the fake GitHub each
// asks, and a publisher on the stream.
type groupCancelHarness struct {
	github    *groupCancelGitHub
	database  *store.Store
	publisher *bus.Client
	// names are the processes, by name, in the order they started.
	names     []string
	processes map[string]*dispatchProcess
}

// startGroupCancelRun starts a process for each of names, each with the primary App and, where
// enabled, the cancel list and the cancel App, every one serving once it returns, with the
// delivery intake bound. No process is given DISPATCH_MERGE_WINDOW_REPOS: the window is off in
// each.
func startGroupCancelRun(t *testing.T, enabled bool, names ...string) *groupCancelHarness {
	t.Helper()
	dispatchSlots.reserve(t, len(names))
	database := storetest.Open(t)
	_, natsURL := testnats.Start(t)
	primaryKey, primaryPEM := githubapptest.Key(t)
	cancelKey, cancelPEM := githubapptest.Key(t)
	github := startGroupCancelGitHub(t, &primaryKey.PublicKey, &cancelKey.PublicKey)
	binary := cmdtest.BuildStamped(t, "envoy-dispatch-merge-group-cancel", groupCancelCommit)
	run := &groupCancelHarness{github: github, database: database, names: names, processes: map[string]*dispatchProcess{}}
	for _, name := range names {
		env := map[string]string{
			"DISPATCH_APP_CLIENT_ID":   groupCancelPrimaryClientID,
			"DISPATCH_APP_ID":          strconv.Itoa(groupCancelPrimaryAppID),
			"DISPATCH_APP_PEM_B64":     primaryPEM,
			"DISPATCH_GITHUB_API_BASE": github.server.URL + "/" + name,
		}
		if enabled {
			env["DISPATCH_MERGE_GROUP_CANCELS"] = groupCancelRepo + "/" + groupCancelWorkflow
			env["DISPATCH_CANCEL_APP_CLIENT_ID"] = groupCancelAppClientID
			env["DISPATCH_CANCEL_APP_ID"] = strconv.Itoa(groupCancelAppID)
			env["DISPATCH_CANCEL_APP_PEM_B64"] = cancelPEM
		}
		run.processes[name] = startDispatchProcessWith(t, database.Pool.Config().ConnString(), dispatchOptions{
			NATSURL: natsURL, SigningKey: groupCancelSigningKey, Binary: binary, Env: env,
		})
	}
	for _, name := range names {
		run.processes[name].waitHealthy(t)
	}
	publisher, err := bus.Connect([]string{natsURL})
	if err != nil {
		t.Fatalf("connect the webhook publisher: %v", err)
	}
	t.Cleanup(publisher.Close)
	run.publisher = publisher
	testwait.Until(t, "a process to bind the delivery intake", func() (withOutput[string], bool) {
		info, err := publisher.JS().ConsumerInfo(bus.Stream, bus.DispatchDeliveryDurable)
		if err != nil {
			return readWith(err.Error(), run.outputs()), false
		}
		return readWith(fmt.Sprintf("push bound %t", info.PushBound), run.outputs()), info.PushBound
	})
	return run
}

// outputs is every process's output, for a failure to print.
func (h *groupCancelHarness) outputs() outputs {
	var all outputs
	for _, name := range h.names {
		all = append(all, labelledProcess{label: name, process: h.processes[name]})
	}
	return all
}

// publish publishes each event's envelope on the stream, as the listener does, and answers the
// stream sequence of the last.
func (h *groupCancelHarness) publish(t *testing.T, events ...groupCancelEvent) uint64 {
	t.Helper()
	var last uint64
	for _, event := range events {
		ack, err := h.publisher.PublishAckWithin(t.Context(), event.envelope(t))
		if err != nil {
			t.Fatalf("publish the merge group %s of %s: %v", event.action, event.delivery, err)
		}
		last = ack.Sequence
	}
	return last
}

// requireStarted requires the process named name to have logged the cancel's start line with its one
// entry, the cancel App's ID and the build commit, and the merge window off.
func (h *groupCancelHarness) requireStarted(t *testing.T, name string) {
	t.Helper()
	output := h.processes[name].Output.String()
	started := groupCancelLines(output, "dispatch: merge group cancel on")
	want := map[string]string{"entries": "[" + groupCancelRepo + "/" + groupCancelWorkflow + "]", "app_id": strconv.Itoa(groupCancelAppID), "commit": groupCancelCommit}
	if len(started) != 1 || !groupCancelHolds(started[0], want) {
		t.Errorf("%s logged the cancel's start as %v, want one line holding %v", name, started, want)
	}
	if strings.Contains(output, `msg="dispatch: merge window on"`) {
		t.Errorf("%s logged the merge window on", name)
	}
}

// groupCancelEventRow is one row of merge_group_cancel_events, as the tests read it.
type groupCancelEventRow struct {
	outcome, owner                                   string
	decided, first, second                           *time.Time
	firstBranch, firstBase, secondBranch, secondBase string
}

func (r groupCancelEventRow) String() string {
	at := func(t *time.Time) string {
		if t == nil {
			return "none"
		}
		return t.Format(time.RFC3339Nano)
	}
	return fmt.Sprintf("outcome %q held %t decided %s first %s (%q, %q) second %s (%q, %q)", r.outcome, r.owner != "", at(r.decided),
		at(r.first), r.firstBranch, r.firstBase, at(r.second), r.secondBranch, r.secondBase)
}

// events reads every row of merge_group_cancel_events by its delivery GUID.
func (h *groupCancelHarness) events(t *testing.T) map[string]groupCancelEventRow {
	t.Helper()
	rows, err := h.database.Pool.Query(t.Context(), `select source_guid, coalesce(outcome, ''), coalesce(owner_token, ''), decided_at,
		first_snapshot_at, second_snapshot_at, coalesce(first_branch_sha, ''), coalesce(first_base_sha, ''),
		coalesce(second_branch_sha, ''), coalesce(second_base_sha, '') from merge_group_cancel_events`)
	if err != nil {
		t.Fatalf("read the merge group cancel's events: %v", err)
	}
	defer rows.Close()
	events := map[string]groupCancelEventRow{}
	for rows.Next() {
		var guid string
		var row groupCancelEventRow
		if err := rows.Scan(&guid, &row.outcome, &row.owner, &row.decided, &row.first, &row.second,
			&row.firstBranch, &row.firstBase, &row.secondBranch, &row.secondBase); err != nil {
			t.Fatalf("read the merge group cancel's events: %v", err)
		}
		events[guid] = row
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the merge group cancel's events: %v", err)
	}
	return events
}

// awaitEvents waits until the events' rows satisfy enough, and answers them.
func (h *groupCancelHarness) awaitEvents(t *testing.T, what string, enough func(map[string]groupCancelEventRow) bool) map[string]groupCancelEventRow {
	t.Helper()
	var rows map[string]groupCancelEventRow
	testwait.Until(t, what, func() (withOutput[map[string]groupCancelEventRow], bool) {
		rows = h.events(t)
		return readWith(rows, h.outputs()), enough(rows)
	})
	return rows
}

// awaitRequests waits until the fake was sent a request keep holds, and answers every such request.
func (h *groupCancelHarness) awaitRequests(t *testing.T, what string, keep func(groupCancelRequest) bool) []groupCancelRequest {
	t.Helper()
	var kept []groupCancelRequest
	testwait.Until(t, what, func() (withOutput[string], bool) {
		kept = h.github.where(keep)
		return readWith(fmt.Sprintf("%d such requests", len(kept)), h.outputs()), len(kept) > 0
	})
	return kept
}

// groupCancelCalls reads every row of merge_group_cancel_calls as "<delivery GUID> <state> <status>",
// by run.
func groupCancelCalls(t *testing.T, database *store.Store) map[int64]string {
	t.Helper()
	rows, err := database.Pool.Query(t.Context(), `select run_id, delivery_guid, state, coalesce(http_status, 0) from merge_group_cancel_calls`)
	if err != nil {
		t.Fatalf("read the merge group cancel's force-cancels: %v", err)
	}
	defer rows.Close()
	calls := map[int64]string{}
	for rows.Next() {
		var (
			id          int64
			guid, state string
			status      int
		)
		if err := rows.Scan(&id, &guid, &state, &status); err != nil {
			t.Fatalf("read the merge group cancel's force-cancels: %v", err)
		}
		calls[id] = fmt.Sprintf("%s %s %d", guid, state, status)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the merge group cancel's force-cancels: %v", err)
	}
	return calls
}

// checkLogs holds both processes' lines of the cancel to what the fake recorded: one decision line
// for each run each event judged and one outcome line for each event, across both processes; one
// request line for each request the fake answered a process as the cancel App, in that process's
// own output, naming the App, installation, authentication, call, method, path template, answer
// and the rate headers the fake answered with; the merged group's delivery in its outcome line
// alone; C's outcome in the process left, with the first snapshot the stopped process took; B2's
// skip of A's runs, whose force-cancels were recorded accepted; and no token in any line.
func (h *groupCancelHarness) checkLogs(t *testing.T, stoppedName, survivorName string, stoppedAt time.Time) {
	t.Helper()
	outputs := map[string]string{}
	for _, name := range groupCancelProcesses {
		outputs[name] = h.processes[name].Output.String()
		if strings.Contains(outputs[name], "ghs_") {
			t.Errorf("%s logged an installation token", name)
		}
	}
	both := outputs[groupCancelProcesses[0]] + outputs[groupCancelProcesses[1]]

	// One decision line for each run each event judged, with its verdict. B and B2 judge every
	// unfinished merge-group run of the workflow and every unfinished dispatch on a queue branch;
	// C and F judge the runs of their own branch and head; D, merged, judges none.
	judged := map[string]map[string]string{}
	for _, line := range groupCancelLines(both, "dispatch: merge group cancel decision") {
		guid := line["delivery_guid"]
		if judged[guid] == nil {
			judged[guid] = map[string]string{}
		}
		if _, again := judged[guid][line["run_id"]]; again {
			t.Errorf("run %s of %s was judged twice: %v", line["run_id"], guid, line)
		}
		judged[guid][line["run_id"]] = line["verdict"]
	}
	keepAll := func(verdicts map[string]string, runs ...string) map[string]string {
		for _, id := range runs {
			verdicts[id] = "keep"
		}
		return verdicts
	}
	wantJudged := map[string]map[string]string{
		eventB.delivery:  keepAll(map[string]string{"7001": "cancel", "7002": "cancel"}, "7003", "8001", "9001", "11001", "13001"),
		eventB2.delivery: keepAll(map[string]string{"7001": "cancel", "7002": "cancel", "7003": "cancel"}, "7004", "8001", "9001", "11001", "13001"),
		eventC.delivery:  {"9001": "cancel"},
		eventF.delivery:  {"13001": "cancel"},
	}
	if !maps.EqualFunc(judged, wantJudged, maps.Equal) {
		t.Errorf("the decision lines judged %v, want %v", judged, wantJudged)
	}

	// One outcome line for each event.
	outcomes := map[string][]map[string]string{}
	for _, line := range groupCancelLines(both, "dispatch: merge group cancel outcome") {
		outcomes[line["delivery_guid"]] = append(outcomes[line["delivery_guid"]], line)
	}
	for event, want := range map[groupCancelEvent]map[string]string{
		eventB:  {"outcome": "cancelled", "action": "checks_requested", "reason": "absent", "answers": "[7001=202 7002=202]", "asking_run_id": "7003"},
		eventD:  {"outcome": "kept", "action": "destroyed", "reason": "merged", "first_snapshot": "none", "second_snapshot": "none"},
		eventC:  {"outcome": "cancelled", "action": "destroyed", "reason": "dequeued", "answers": "[9001=202]"},
		eventF:  {"outcome": "cancelled", "action": "destroyed", "reason": "absent", "answers": "[13001=202]"},
		eventB2: {"outcome": "cancelled", "action": "checks_requested", "reason": "absent", "answers": "[7001=202 recorded 7002=202 recorded 7003=202]", "asking_run_id": "7004"},
	} {
		if lines := outcomes[event.delivery]; len(lines) != 1 || !groupCancelHolds(lines[0], want) {
			t.Errorf("the outcome lines of %s are %v, want one holding %v", event.delivery, lines, want)
		}
	}
	if len(outcomes) != 5 {
		t.Errorf("outcome lines name %d deliveries, want the five events'", len(outcomes))
	}

	// C's outcome is the process left's, with both snapshots: the first the stopped process took
	// before its stop, the second the process left took.
	cOutcome := groupCancelLines(outputs[survivorName], "dispatch: merge group cancel outcome")
	cOutcome = slices.DeleteFunc(cOutcome, func(line map[string]string) bool { return line["delivery_guid"] != eventC.delivery })
	if len(cOutcome) != 1 {
		t.Errorf("%s logged %d outcome lines of C, want its one", survivorName, len(cOutcome))
	} else {
		line := cOutcome[0]
		first, err := time.Parse(time.RFC3339Nano, line["first_snapshot.at"])
		snapshots := map[string]string{"first_snapshot.branch": "gone", "first_snapshot.base": groupCancelMainSHA,
			"second_snapshot.branch": "gone", "second_snapshot.base": groupCancelMainSHA}
		if err != nil || !first.Before(stoppedAt) || !groupCancelHolds(line, snapshots) {
			t.Errorf("C's outcome line is %v, want its first snapshot from before %s stopped at %s and both snapshots holding %v",
				line, stoppedName, stoppedAt.Format(time.RFC3339Nano), snapshots)
		}
	}
	waited := slices.DeleteFunc(groupCancelLines(outputs[stoppedName], "dispatch: merge group cancel waits"),
		func(line map[string]string) bool { return line["delivery_guid"] != eventC.delivery })
	if len(waited) != 1 {
		t.Errorf("%s logged %d lines of C waiting for its second snapshot, want one", stoppedName, len(waited))
	}

	// B2 asked nothing for A's two runs, whose force-cancels were recorded accepted under B.
	skipped := map[string]string{}
	for _, line := range groupCancelLines(outputs[survivorName], "dispatch: merge group cancel: the run's force-cancel is recorded as accepted already; no call is made") {
		if line["delivery_guid"] == eventB2.delivery {
			skipped[line["run_id"]] = line["by_delivery_guid"]
		}
	}
	if want := map[string]string{"7001": eventB.delivery, "7002": eventB.delivery}; !maps.Equal(skipped, want) {
		t.Errorf("B2's pass skipped %v as recorded accepted, want %v", skipped, want)
	}

	// D, merged, made no request: no request line names its delivery.
	for _, line := range groupCancelLines(both, "dispatch: merge group cancel request") {
		if line["delivery_guid"] == eventD.delivery {
			t.Errorf("a request line names the merged group D: %v", line)
		}
	}

	// One request line for each request the fake answered the process as the cancel App.
	templates := map[string]string{
		"installation": "/repos/{owner}/{repo}/installation", "grant": "/app/installations/{installation}",
		"mint": "/app/installations/{installation}/access_tokens", "list": "/repos/{owner}/{repo}/actions/workflows/{workflow}/runs",
		"run": "/repos/{owner}/{repo}/actions/runs/{id}", "ref": "/repos/{owner}/{repo}/git/ref/heads/{branch}",
		"compare": "/repos/{owner}/{repo}/compare/{range}", "cancel": "/repos/{owner}/{repo}/actions/runs/{id}/force-cancel",
	}
	calls := map[string][]string{
		"installation": {"token"}, "grant": {"token"}, "mint": {"token"}, "list": {"asking_lookup", "run_list"}, "run": {"run_read"},
		"ref": {"branch_ref", "base_ref"}, "compare": {"compare"}, "cancel": {"force_cancel"},
	}
	for _, name := range groupCancelProcesses {
		lines := map[string][]map[string]string{}
		requestLines := groupCancelLines(outputs[name], "dispatch: merge group cancel request")
		for _, line := range requestLines {
			lines[line["rate_remaining"]] = append(lines[line["rate_remaining"]], line)
		}
		answered := h.github.where(func(r groupCancelRequest) bool { return r.Process == name && r.App == "cancel" })
		if len(requestLines) != len(answered) {
			t.Errorf("%s logged %d request lines, and the fake answered it %d requests as the cancel App", name, len(requestLines), len(answered))
		}
		for _, r := range answered {
			remaining := strconv.FormatInt(r.Remaining, 10)
			installation := "unknown"
			if r.Installation != 0 {
				installation = strconv.FormatInt(r.Installation, 10)
			}
			want := map[string]string{
				"app_id": strconv.Itoa(groupCancelAppID), "installation": installation, "auth": r.Auth, "method": r.Method,
				"template": templates[r.Kind], "answer": strconv.Itoa(r.Status), "rate_resource": "core",
				"rate_limit": strconv.Itoa(groupCancelRateLimit), "rate_remaining": remaining,
				"rate_used": strconv.FormatInt(groupCancelRateLimit-r.Remaining, 10), "rate_reset": strconv.FormatInt(h.github.reset, 10),
			}
			if matched := lines[remaining]; len(matched) != 1 || !groupCancelHolds(matched[0], want) || !slices.Contains(calls[r.Kind], matched[0]["call"]) {
				t.Errorf("%s's request lines naming rate_remaining=%s are %v; want one for %s, holding %v and a call among %v",
					name, remaining, matched, r, want, calls[r.Kind])
			}
		}
		if scope := groupCancelLines(outputs[name], "dispatch: merge group cancel token scope"); len(answered) > 0 && len(scope) == 0 {
			t.Errorf("%s made requests as the cancel App and logged no token scope line", name)
		}
	}
}

// groupCancelHolds reports whether line holds every field of want.
func groupCancelHolds(line, want map[string]string) bool {
	for key, value := range want {
		if line[key] != value {
			return false
		}
	}
	return true
}

// groupCancelLines is every line of output whose message is msg, each as its fields, oldest first.
func groupCancelLines(output, msg string) []map[string]string {
	var lines []map[string]string
	for line := range strings.Lines(output) {
		if !strings.HasPrefix(line, "time=") {
			continue
		}
		if fields := groupCancelLogFields(strings.TrimRight(line, "\n")); fields["msg"] == msg {
			lines = append(lines, fields)
		}
	}
	return lines
}

// groupCancelLogFields reads one line of the process's log as slog's text handler writes it:
// key=value pairs separated by spaces, a value quoted (strconv.Quote) where it holds a space, a
// quote, an equals sign or a byte it cannot print, and a group's keys prefixed with its name and a
// dot.
func groupCancelLogFields(line string) map[string]string {
	fields := map[string]string{}
	for rest := strings.TrimSpace(line); rest != ""; rest = strings.TrimLeft(rest, " ") {
		key, value, ok := strings.Cut(rest, "=")
		if !ok || key == "" || strings.Contains(key, " ") {
			break
		}
		if strings.HasPrefix(value, `"`) {
			quoted, err := strconv.QuotedPrefix(value)
			if err != nil {
				break
			}
			fields[key], _ = strconv.Unquote(quoted)
			rest = value[len(quoted):]
			continue
		}
		fields[key], rest, _ = strings.Cut(value, " ")
	}
	return fields
}

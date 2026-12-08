package cancel_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
)

const (
	groupsAnHour  = 170
	hourThreshold = 12000
	hourLimit     = 15000
)

// The most attempts one event of each mode sent over the shared table's cases, and the most of
// them charged to the installation's core budget: TestEverySharedCaseCountsCancelRequests counts
// them and holds them here, and TestCancelCallBudgetBoundaries projects them. A change that adds a
// call to a mode's costliest case fails it.
const (
	sharedMostStarted               = 16
	sharedMostRemoved               = 12
	sharedMostStartedOnInstallation = 13
	sharedMostRemovedOnInstallation = 9
)

// sharedMostKinds is the most attempts of each kind one event of each mode sent over the shared
// table's cases, so a change that adds a kind of call, or one more of a kind to the case that
// sends the most of it, fails TestEverySharedCaseCountsCancelRequests whichever case is costliest.
// It holds no grant read: the installation lookup's answer carries the installation's grant, which
// the client keeps beside the installation (githubapp's installationsCacheTTL), so a mint reads no
// grant of its own.
var sharedMostKinds = map[string]map[string]int{
	"started": {
		"installation_lookup": 1, "token_mint": 2,
		"asking_list": 13, "run_list": 10, "run_read": 1, "force_cancel": 2,
	},
	"removal": {
		"installation_lookup": 1, "token_mint": 2,
		"branch_ref_read": 2, "base_ref_read": 2, "run_list": 2, "run_read": 1, "compare": 1, "force_cancel": 2,
	},
}

// attempt is one HTTP attempt a worker sent: the fake's record of it, and the request line the
// worker's request observer (githubapp.RequestAnswer, written by pass.requestLine) gave it.
type attempt struct {
	sent request
	line map[string]any
}

// fakeEndpoints is the method and path template the request observer names for each kind of
// request the fake records.
var fakeEndpoints = map[string]string{
	"installation": "GET /repos/{owner}/{repo}/installation",
	"grant":        "GET /app/installations/{installation}",
	"mint":         "POST /app/installations/{installation}/access_tokens",
	"list":         "GET /repos/{owner}/{repo}/actions/workflows/{workflow}/runs",
	"run":          "GET /repos/{owner}/{repo}/actions/runs/{id}",
	"ref":          "GET /repos/{owner}/{repo}/git/ref/heads/{branch}",
	"compare":      "GET /repos/{owner}/{repo}/compare/{range}",
	"cancel":       "POST /repos/{owner}/{repo}/actions/runs/{id}/force-cancel",
}

// observedAuth is the authentication a request line names for each identity the fake records.
var observedAuth = map[string]string{"jwt": "app_jwt", "read": "installation_token", "write": "installation_token"}

// attempts pairs each request the fake recorded with the request line of the same attempt. The
// workers of these rows send one request at a time, so the fake's record and the observer's lines
// hold one sequence; the row fails unless they hold as many attempts and agree on each one's
// endpoint, worker, authentication and answer, and unless each line names the cancel App, the
// installation of an attempt made with a token, and, for an attempt GitHub answered, the rate
// resource, limit and remaining count the answer carried.
func (r *rig) attempts() []attempt {
	r.t.Helper()
	sent, lines := r.gh.sent(), r.lines(requestLine, "")
	if len(sent) != len(lines) {
		r.t.Fatalf("the fake recorded %d requests and the request observer %d attempts:\n%s", len(sent), len(lines), r.sentText())
	}
	attempts := make([]attempt, len(sent))
	for i, req := range sent {
		line := lines[i]
		answer := any("unknown")
		if req.Status != 0 {
			answer = float64(req.Status)
		}
		auth := observedAuth[req.Auth]
		if fmt.Sprint(line["method"], " ", line["template"]) != fakeEndpoints[req.Kind] || line["worker"] != req.Worker ||
			line["auth"] != auth || line["answer"] != answer {
			r.t.Fatalf("attempt %d: the fake recorded %s (%s), and the request observer %v", i+1, req, req.Kind, line)
		}
		if line["app_id"] != float64(testAppID) || auth == "installation_token" && line["installation"] != float64(testInstallation) {
			r.t.Fatalf("attempt %d's request line names no cancel App, or no installation for a token: %v", i+1, line)
		}
		for _, header := range []string{"rate_resource", "rate_limit", "rate_remaining"} {
			if v, ok := line[header]; req.Status != 0 && (!ok || v == "unknown") {
				r.t.Fatalf("attempt %d, answered %d, has a request line with no %s: %v", i+1, req.Status, header, line)
			}
		}
		attempts[i] = attempt{sent: req, line: line}
	}
	return attempts
}

// kind is what an attempt asked for, by the names the counts carry: the installation lookup, the
// grant read and a token's mint, each under the cancel App's JWT; the asking run's listing and the
// listings of the runs the decision judges, each later page apart from the first; a run's read by
// its ID; the removed branch's and the base's ref reads; a compare; and a force-cancel.
func (a attempt) kind() string {
	switch a.sent.Kind {
	case "installation":
		return "installation_lookup"
	case "grant":
		return "grant_read"
	case "mint":
		return "token_mint"
	case "list":
		kind := "run_list"
		if a.line["call"] == "asking_lookup" {
			kind = "asking_list"
		}
		if a.sent.Query.Get("page") != "1" {
			kind += "_next_page"
		}
		return kind
	case "run":
		return "run_read"
	case "ref":
		return fmt.Sprint(a.line["call"], "_read")
	case "cancel":
		return "force_cancel"
	}
	return a.sent.Kind
}

// identity is the App, installation and authentication an attempt went under, as its request line
// names them ("unknown" for the installation of a lookup that finds it).
func (a attempt) identity() string {
	return fmt.Sprintf("app %v, installation %v, %v", a.line["app_id"], a.line["installation"], a.line["auth"])
}

// budget is the rate budget an attempt is charged to, by the resource GitHub's answer named: the
// cancel App's own for a call under its JWT, which the client holds and records under the App's
// scope (githubapp.AppIDScope), and the installation's for one with a token
// (githubapp.InstallationScope).
func (a attempt) budget() string {
	if a.line["auth"] == "app_jwt" {
		return fmt.Sprintf("app %v %v", a.line["app_id"], a.line["rate_resource"])
	}
	return fmt.Sprintf("installation %v %v", a.line["installation"], a.line["rate_resource"])
}

// installationCore is the budget of the installation's core resource, whose hourly limit the
// projections compare with.
var installationCore = fmt.Sprintf("installation %d core", testInstallation)

// eventCalls is what one event's attempts came to: each attempt by kind and by identity, the ones
// GitHub charges by the budget it charges, and how many it charged, how many it answered 304 Not
// Modified, which it charges nothing for, and how many were sent in all. An attempt with any other
// answer, or with none, counts as charged.
type eventCalls struct {
	Kinds       map[string]int `json:"kinds"`
	Identities  map[string]int `json:"identities"`
	Budgets     map[string]int `json:"charged_by_budget"`
	Charged     int            `json:"charged"`
	NotModified int            `json:"not_modified"`
	Total       int            `json:"total"`
}

func (c *eventCalls) add(a attempt) {
	c.Kinds[a.kind()]++
	c.Identities[a.identity()]++
	c.Total++
	if a.sent.Status == http.StatusNotModified {
		c.NotModified++
		return
	}
	c.Charged++
	c.Budgets[a.budget()]++
}

// callsOf is the attempts the rig's workers sent for the event of delivery guid, by the delivery
// GUID each request line names.
func (r *rig) callsOf(guid string) eventCalls {
	r.t.Helper()
	calls := eventCalls{Kinds: map[string]int{}, Identities: map[string]int{}, Budgets: map[string]int{}}
	for _, a := range r.attempts() {
		if a.line["delivery_guid"] == guid {
			calls.add(a)
		}
	}
	return calls
}

// countedLine is the machine-readable record of one counted event: a shared case's
// (cancel_case_calls) or a boundary's (cancel_boundary_calls).
type countedLine struct {
	Case     string `json:"case,omitempty"`
	Boundary string `json:"boundary,omitempty"`
	Mode     string `json:"mode"`
	Event    string `json:"event,omitempty"`
	eventCalls
}

func jsonText(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// TestEverySharedCaseCountsCancelRequests runs the claiming worker through every case of the shared
// table (.github/merge-group-cancels.cases.json) as TestMergeGroupCancelCases does
// (runSharedCase), on a database of its own, the fake GitHub and the fake clock, with a fresh
// worker each, so each case pays for its tokens cold. It counts every attempt the case's event
// sent by kind, by identity and by rate budget, 304 answers apart from charged ones, from the
// request observer's lines and the fake's own record, which must agree (attempts), and prints one
// cancel_case_calls line a case. It holds the most attempts one event of each mode sent, and the
// most of each kind, to the constants above: the table's maxima, which are no bound on an event
// the table holds no case of (TestCancelCallBudgetBoundaries).
func TestEverySharedCaseCountsCancelRequests(t *testing.T) {
	t.Parallel()
	cases := readSharedCases(t)
	counted := make([]eventCalls, len(cases))
	t.Run("case", func(t *testing.T) {
		for i, tc := range cases {
			t.Run(tc.Name, func(t *testing.T) {
				t.Parallel()
				r := newRig(t)
				runSharedCase(t, r, tc)
				counted[i] = r.callsOf("guid-shared")
				t.Logf("cancel_case_calls %s", jsonText(t, countedLine{Case: tc.Name, Mode: tc.Mode, eventCalls: counted[i]}))
			})
		}
	})
	if t.Failed() {
		return
	}
	most, onInstallation := map[string]int{}, map[string]int{}
	kinds := map[string]map[string]int{"started": {}, "removal": {}}
	for i, tc := range cases {
		most[tc.Mode] = max(most[tc.Mode], counted[i].Total)
		onInstallation[tc.Mode] = max(onInstallation[tc.Mode], counted[i].Budgets[installationCore])
		for kind, n := range counted[i].Kinds {
			kinds[tc.Mode][kind] = max(kinds[tc.Mode][kind], n)
		}
	}
	t.Logf("cancel_case_maxima %s", jsonText(t, map[string]any{"most": most, "most_on_installation_core": onInstallation, "most_by_kind": kinds}))
	if most["started"] != sharedMostStarted || most["removal"] != sharedMostRemoved {
		t.Errorf("the costliest started case sent %d attempts and the costliest removal case %d, want %d and %d",
			most["started"], most["removal"], sharedMostStarted, sharedMostRemoved)
	}
	if onInstallation["started"] != sharedMostStartedOnInstallation || onInstallation["removal"] != sharedMostRemovedOnInstallation {
		t.Errorf("the most attempts charged to %s were %d of a started case and %d of a removal case, want %d and %d", installationCore,
			onInstallation["started"], onInstallation["removal"], sharedMostStartedOnInstallation, sharedMostRemovedOnInstallation)
	}
	for mode, want := range sharedMostKinds {
		if !maps.Equal(kinds[mode], want) {
			t.Errorf("the most attempts of each kind one %s case sent are %v, want %v", mode, kinds[mode], want)
		}
	}
}

// budgetBoundaries are the boundaries of an event's calls past the shared table: the asking run
// found on the last read and absent through three minutes, its listing answered 304, paged
// listings, the 1,000-result split, the size refusal, every read tried as often as the worker
// permits, the removal's wait to 60 s, a cold, a warm and an expired token, a missing grant and an
// unknown attempt's recovery. Each holds the attempts of its one event, by delivery GUID, and
// those answered 304, to the constants it names. A row that names a TestMergeGroupCancelCases row
// runs that row, whose own checks hold the path it counts.
var budgetBoundaries = []struct {
	name, mode, event string
	attempts          int
	notModified       int
	run               func(t *testing.T, r *rig)
}{
	{"asking-found-on-last-read", "started", "guid-b", 27, 0, func(t *testing.T, r *rig) {
		a, b := groupRun(801, 7, 1, 801, ago(10)), groupRun(802, 7, 2, 802, ago(5))
		b.ListedFrom = t0.Add(3 * time.Minute)
		r.gh.add(a, b)
		id := r.record(startedOf("guid-b", b))
		r.drainUntilDecided(r.worker("a", r.db.Pool))
		r.requirePosts(a.ID)
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"asking-absent-three-minutes", "started", "guid-b", 15, 0, func(t *testing.T, r *rig) {
		a, b := groupRun(901, 7, 1, 901, ago(10)), groupRun(902, 7, 2, 902, ago(5))
		r.gh.add(a) // b is never listed
		id := r.record(startedOf("guid-b", b))
		r.drainUntilDecided(r.worker("a", r.db.Pool))
		r.requirePosts()
		r.requireOutcome(id, "guid-b", cancel.OutcomeHandedOff)
	}},
	{"asking-list-answered-304", "started", "guid-b", 3, 1, func(t *testing.T, r *rig) {
		// The worker sends no If-None-Match, so GitHub answers it no 304; one that came would cost
		// nothing, and the worker, whose listing reads no run from it, hands the event off.
		_, b := r.olderAndAsking(1001, 1002)
		r.gh.change(func(f *fakeGitHub) {
			f.fault = func(req request, _ int) int {
				if req.Kind == "list" && req.Query.Has("head_sha") && !req.Query.Has("status") {
					return http.StatusNotModified
				}
				return 0
			}
		})
		id := r.record(startedOf("guid-b", b))
		r.drainUntilDecided(r.worker("a", r.db.Pool))
		r.requirePosts()
		r.requireOutcome(id, "guid-b", cancel.OutcomeHandedOff)
	}},
	{"paged-lists", "started", "guid-b", 17, 0, func(t *testing.T, r *rig) {
		// 24 queued runs, three pages of the queued listing.
		for i := range 23 {
			run := groupRun(int64(2000+i), 100+i, 1, 2000+i, ago(30-i))
			run.Status = "queued"
			r.gh.add(run)
		}
		a, b := groupRun(2100, 7, 1, 2100, ago(40)), groupRun(2101, 7, 2, 2101, ago(5))
		a.Status = "queued"
		r.gh.add(a, b)
		id := r.record(startedOf("guid-b", b))
		r.drainUntilDecided(r.worker("a", r.db.Pool))
		r.requirePosts(a.ID)
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"thousand-result-split", "started", "guid-b", 132, 0, traceRow("thousand-results-split")},
	{"size-refusal", "started", "guid-b", 8, 0, traceRow("oversized-page-fails")},
	{"every-read-retried-started", "started", "guid-b", 40, 0, func(t *testing.T, r *rig) {
		// The group run a replacement names has completed, so the decision reads it by its ID.
		a := groupRun(501, 7, 1, 501, ago(10))
		a.Status = "completed"
		live := replacement(502, a, ago(8))
		live.Status = "in_progress"
		b := groupRun(503, 7, 2, 503, ago(5))
		r.gh.add(a, live, b)
		r.gh.change(func(f *fakeGitHub) { f.fault = everyReadAnsweredThirdTime })
		id := r.record(startedOf("guid-b", b))
		r.drainUntilDecided(r.worker("a", r.db.Pool))
		r.requirePosts(live.ID)
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"every-read-retried-removal", "removal", "guid-a", 26, 0, func(t *testing.T, r *rig) {
		a := r.removal(1101)
		r.gh.add(replacement(1102, a, ago(8)))
		r.gh.change(func(f *fakeGitHub) { f.fault = everyReadAnsweredThirdTime })
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		r.drainUntilDecided(r.worker("a", r.db.Pool))
		r.requirePosts(1101, 1102)
		r.requireOutcome(id, "guid-a", cancel.OutcomeCancelled)
	}},
	{"removal-wait-to-60s", "removal", "guid-a", 23, 0, func(t *testing.T, r *rig) {
		// The branch names the destroyed head at every read through 55 s and is gone at 60 s, the
		// last read the 60 s bound allows: the first snapshot, then the second at 70 s.
		a := r.removal(2101)
		r.gh.change(func(f *fakeGitHub) { f.refs[a.HeadBranch] = until(t0.Add(time.Minute), a.HeadSHA, "") })
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		r.drainUntilDecided(r.worker("a", r.db.Pool))
		r.requirePosts(a.ID)
		r.requireOutcome(id, "guid-a", cancel.OutcomeCancelled)
	}},
	{"removal-kept-at-60s", "removal", "guid-a", 15, 0, traceRow("branch-stays-through-60s")},
	{"token-cold", "started", "guid-b", 15, 0, func(t *testing.T, r *rig) {
		a, b := r.olderAndAsking(3001, 3002)
		id := r.record(startedOf("guid-b", b))
		r.drainUntilDecided(r.worker("a", r.db.Pool))
		r.requirePosts(a.ID)
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"token-warm", "started", "guid-b", 12, 0, tokenRow(0)},
	{"token-expired", "started", "guid-b", 14, 0, tokenRow(time.Minute)},
	{"missing-actions-write", "started", "guid-b", 13, 0, traceRow("missing-actions-write")},
	{"unknown-attempt-recovered", "started", "guid-b", 31, 0, traceRow("unknown-attempt-still-unfinished")},
}

// everyReadAnsweredThirdTime is a fault that answers 502 to the first two attempts of every read
// made with a token, and lets the third through: the most attempts the worker gives a read
// (readAttempts).
func everyReadAnsweredThirdTime(req request, attempt int) int {
	if (req.Kind == "list" || req.Kind == "run" || req.Kind == "ref" || req.Kind == "compare") && attempt%3 != 0 {
		return http.StatusBadGateway
	}
	return 0
}

// tokenRow is a boundary of the tokens the worker holds from an earlier event: one worker works a
// warm-up event of pull request 8's groups, which mints its read token and its write token, then
// the counted event of pull request 7's a minute later. With a life, the warm-up's tokens live
// that long, inside the cancel client's five-minute expiry slack (githubapp's tokenExpirySlack), so
// the counted event finds both expired and mints each again; with none, the counted event uses
// both as they are.
func tokenRow(life time.Duration) func(t *testing.T, r *rig) {
	return func(t *testing.T, r *rig) {
		c, d := groupRun(3101, 8, 1, 3101, ago(10)), groupRun(3102, 8, 2, 3102, ago(6))
		r.gh.add(c, d)
		r.gh.change(func(f *fakeGitHub) { f.tokenLife = life })
		w := r.worker("a", r.db.Pool)
		r.record(startedOf("guid-warm-up", d))
		r.drainUntilDecided(w)
		r.requirePosts(c.ID)
		r.gh.change(func(f *fakeGitHub) { f.tokenLife = 0 })
		r.clock.Advance(time.Minute)
		a, b := r.olderAndAsking(3201, 3202)
		id := r.record(startedOf("guid-b", b))
		r.drainUntilDecided(w)
		r.requirePosts(c.ID, a.ID)
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}
}

// traceRow is the run of TestMergeGroupCancelCases's row name.
func traceRow(name string) func(t *testing.T, r *rig) {
	return func(t *testing.T, r *rig) {
		for _, rows := range traceRows {
			for _, row := range rows {
				if row.name == name {
					row.run(t, r)
					return
				}
			}
		}
		t.Fatalf("TestMergeGroupCancelCases has no row %q", name)
	}
}

// drainUntilDecided runs w's passes as rig.drain does, moving the clock to each due time a pass
// answers, until one answers none, with no cap on their number short of the event's five minutes
// at one pass a second: a change that reads more often than the worker's bounds fails its
// boundary on the attempts it counts, not on rig.drain's cap of 40 passes.
func (r *rig) drainUntilDecided(w *cancel.Worker) {
	r.t.Helper()
	for range 600 {
		next := w.Pass(r.t.Context())
		if next.IsZero() {
			return
		}
		if !next.After(r.clock.Now()) {
			r.t.Fatalf("a pass at %s answered %s, no later than itself", r.clock.Now().Sub(t0), next.Sub(t0))
		}
		r.clock.Set(next)
	}
	r.t.Fatalf("600 passes never decided the events:\n%s", r.sentText())
}

// projection is the hourly cost of the cancel alone at groupsAnHour created groups an hour, each
// costing the costliest started event and the costliest destroyed one: arithmetic on counted
// maxima, compared with the deployment's threshold and the installation's limit, and never an
// observed total.
type projection struct {
	Started        int    `json:"started"`
	Removed        int    `json:"removed"`
	Arithmetic     string `json:"arithmetic"`
	AnHour         int    `json:"an_hour"`
	BelowThreshold bool   `json:"below_threshold"`
	BelowLimit     bool   `json:"below_limit"`
}

func project(started, removed int) projection {
	n := groupsAnHour * (started + removed)
	return projection{
		Started: started, Removed: removed, Arithmetic: fmt.Sprintf("%d * (%d + %d) = %d", groupsAnHour, started, removed, n),
		AnHour: n, BelowThreshold: n < hourThreshold, BelowLimit: n < hourLimit,
	}
}

// projectionLine is the cancel_call_projection line of one basis: every attempt, the token calls
// under the App's JWT and any 304 among them, and the attempts charged to the installation's core
// budget alone.
func projectionLine(t *testing.T, basis string, started, removed, startedOnInstallation, removedOnInstallation int) string {
	t.Helper()
	return jsonText(t, map[string]any{
		"basis": basis, "label": "a projection from counted per-event maxima, not an observed total",
		"groups_an_hour": groupsAnHour, "threshold": hourThreshold, "limit": hourLimit,
		"every_attempt":     project(started, removed),
		"installation_core": project(startedOnInstallation, removedOnInstallation),
	})
}

// TestCancelCallBudgetBoundaries counts, as TestEverySharedCaseCountsCancelRequests does, the
// attempts of one event at each boundary of budgetBoundaries, prints one cancel_boundary_calls line
// a boundary, and holds each boundary's attempts, every attempt whatever its answer, and those
// answered 304, to the boundary's constants: a change that reads more often fails it even where
// GitHub answered every added read 304 and charged nothing. It then prints the hourly projections
// of the shared table's maxima and of the boundaries' maxima (cancel_call_projection).
func TestCancelCallBudgetBoundaries(t *testing.T) {
	t.Parallel()
	counted := make([]eventCalls, len(budgetBoundaries))
	t.Run("boundary", func(t *testing.T) {
		for i, boundary := range budgetBoundaries {
			t.Run(boundary.name, func(t *testing.T) {
				t.Parallel()
				r := newRig(t)
				boundary.run(t, r)
				calls := r.callsOf(boundary.event)
				counted[i] = calls
				t.Logf("cancel_boundary_calls %s", jsonText(t, countedLine{Boundary: boundary.name, Mode: boundary.mode, Event: boundary.event, eventCalls: calls}))
				if calls.Total != boundary.attempts || calls.NotModified != boundary.notModified {
					t.Fatalf("event %s sent %d attempts, %d of them charged and %d answered 304, want %d attempts, %d answered 304: %v",
						boundary.event, calls.Total, calls.Charged, calls.NotModified, boundary.attempts, boundary.notModified, calls.Kinds)
				}
			})
		}
	})
	if t.Failed() {
		return
	}
	most, onInstallation, costliest := map[string]int{}, map[string]int{}, map[string]string{}
	for i, boundary := range budgetBoundaries {
		if counted[i].Total > most[boundary.mode] {
			most[boundary.mode], costliest[boundary.mode] = counted[i].Total, boundary.name
		}
		onInstallation[boundary.mode] = max(onInstallation[boundary.mode], counted[i].Budgets[installationCore])
	}
	t.Logf("cancel_boundary_maxima %s", jsonText(t, map[string]any{"most": most, "costliest": costliest, "most_on_installation_core": onInstallation}))
	t.Logf("cancel_call_projection %s", projectionLine(t, "shared table", sharedMostStarted, sharedMostRemoved,
		sharedMostStartedOnInstallation, sharedMostRemovedOnInstallation))
	t.Logf("cancel_call_projection %s", projectionLine(t, "boundaries", most["started"], most["removal"],
		onInstallation["started"], onInstallation["removal"]))
}

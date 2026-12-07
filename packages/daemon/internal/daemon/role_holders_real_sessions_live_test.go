//go:build e2e

// The live proof of v-holders-published (dispatch://INFRA-3994), with real role sessions: the
// driver of scripts/e2e/role-holders-real-sessions.sh.
//
// The check reads the set of role sessions Dispatch holds for an issue at four moments: the start
// of a role, the end of a claim, an end whose write failed first, and a restart of the daemon.
// After each, the set must name each session that holds a role, and no other. Dispatch's set is
// GET /api/v1/issues/<key>/role-holders on the real Dispatch server this checkout builds
// (startHandoffDispatch); the sessions that hold a role are what the daemon's own operator listing
// says is live for that issue at that moment (rhrLiveStates).
//
// Every role session is a real agent process. Each claim runs a real `omp --mode rpc` under the
// real `legion worker-shim`, started by the package's local runtime (localruntime_live_test.go),
// with this checkout's @sjawhar/pi-envoy and @sjawhar/pi-legion in an Oh My Pi profile of the run's
// own. The plugin registers the session, reports ready, takes the daemon's tasks and reports each
// turn over the daemon's own routes and worker stream. A suspension, a stop or a fresh-session
// retry ends the real process; a resume starts it again over the session it kept; a daemon
// restart leaves the processes running and their shims dial the new daemon.
//
// What stands in, and nothing else: each pane's model endpoint (rhrPane, one per claim), Envoy's
// listener as the pane sees it (newPaneListener), GitHub's REST API, and, in the fault modes, a
// proxy between the daemon and Dispatch that can hold or refuse a role-holder PUT. The model
// endpoint has no part in registering, readying, suspending, stopping or restarting a claim; it
// answers each turn with one WAITING line, and, for the U tester and the failing planner, the one
// answer a step sets.
//
// One thing is the proof's own and no part of a pane: the start of each seeded claim is held at
// the runtime (rhrGatedRuntime) until the step that drives it opens it, as the fake-runtime
// driver this proof replaces held each claim's registration. The process that starts then is
// the real one, and it registers and readies by itself.
//
// RH_MODE picks the run: "" (the start of a role, the end of a claim, and the restart), "owed" (an
// end whose write the daemon owes, made by the claim's next decision with no new request), "r4"
// (the restart's three faults: a PUT held in flight, a refused outbox insert, and a deleted publish
// row), "landed" (a walk of one issue's roles through registration, ready, suspension, resume, a
// relaunch in a fresh session, a refused end and a claim that fails), and "stale" (a stop whose
// outbox insert the store refused, the stop asked again, and a restart).
package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
)

// rhrBulk is the fleet that readies at once in mode "", each its own issue in planning.
const rhrBulk = 50

// rhrLiveStates are the states in which the daemon's listing counts a claim's session as holding
// its role, as the fake-runtime driver counted it.
var rhrLiveStates = []string{"registered", "ready", "working", "idle"}

// rhrRun is one run of the proof.
type rhrRun struct {
	liveAgentProof
	gate     *rhrGatedRuntime
	dispatch *handoffDispatch
	root     string
	mode     string
	github   string
	o        overrides
	logger   *slog.Logger
	// panes is each claim's own model endpoint, by token.
	panes map[claim.Token]*rhrPane
	// tester is the U tester's one armed call: its testing turn calls the legion tool's
	// handoff_complete with verdict pass once the step lets the turn go.
	tester *paneCall
	// t1 and u are in testing on open pull requests; v to z are in planning; bulk is the fleet.
	t1, u, v, w, x, y, z string
	bulk                 []string
	failed               []string
	// The proxy in front of Dispatch in the fault modes: fault is what it answers each role-holder
	// PUT with, nil to pass it through; puts is every role-holder PUT it saw.
	faultMu sync.Mutex
	fault   *rhrFault
	puts    []rhrPut
}

// TestRoleHoldersRealSessionsLive runs the steps RH_MODE names against one daemon over real panes
// and one real Dispatch.
func TestRoleHoldersRealSessionsLive(t *testing.T) {
	// Not parallel: it gives the process back the operator's own environment (fixtureenv.Live).
	fixtureenv.Live(t)
	r := newRHRRun(t)
	switch r.mode {
	case "":
		r.step("7-a-row-of-an-old-kind-queued-before-the-boot-runs", r.oldKindRow)
		r.step("1-the-try-each-running-role-is-listed", r.try)
		r.step("1b-a-suspended-role-leaves-the-list", r.endBySuspend)
		r.step("1c-a-stopped-role-leaves-the-list", r.endByStop)
		r.step("1d-a-role-the-daemon-starts-is-listed", r.daemonStartedRole)
		r.step("5c-the-enqueue-fails-at-the-boot-ready", r.enqueueFailsAtReady)
		r.step("5a-dispatch-is-down-when-a-claim-starts", r.dispatchDownAtStart)
		r.step("4-a-burst-ready-suspend-resume-ready-on-one-issue", r.burst)
		r.step("5e-the-fleet-readies-at-once", r.bulkReady)
		r.step("5d-the-daemon-stops-between-an-end-and-its-publication-and-5e-the-restart", r.stopBetweenEndAndPublication)
	case "owed":
		r.step("r3-1c-an-end-whose-write-the-daemon-owes-suspend", func() { r.refusedEndOwed(r.bulk[4], "suspend") })
		r.step("r3-1d-an-end-whose-write-the-daemon-owes-stop", func() { r.refusedEndOwed(r.bulk[5], "stop") })
	case "r4":
		r.step("r4-4a-the-daemon-stops-after-the-commit-before-the-put", func() { r.stopBeforePut(r.bulk[0]) })
		r.step("r4-4b-the-store-refuses-the-outbox-insert", func() { r.refusedQueue(r.bulk[1]) })
		r.step("r4-c-a-deleted-row-the-boot-publishes", func() { r.deletedRowBoot(r.bulk[2]) })
	case "landed":
		r.step("r3-1-an-end-whose-first-write-the-store-refused-suspend", func() { r.refusedEnd(r.bulk[0], "suspend") })
		r.step("r3-1b-an-end-whose-first-write-the-store-refused-stop", func() { r.refusedEnd(r.bulk[1], "stop") })
		r.step("r3-2-a-registration-and-a-fresh-session-relaunch", func() { r.freshRelaunch(r.bulk[2]) })
		r.step("r3-2b-a-same-session-relaunch", func() { r.sameSessionRelaunch(r.bulk[3]) })
		r.step("f-a-claim-whose-turn-the-provider-refuses-fails", func() { r.claimFails(r.bulk[6]) })
	case "stale":
		r.step("s-a-restart-after-a-refused-stop-and-a-second-stop", func() { r.restartAfterRefusedStop(r.bulk[1]) })
	}
	if len(r.failed) > 0 {
		t.Fatalf("checks that failed:\n  %s", strings.Join(r.failed, "\n  "))
	}
}

// check records a failed check without ending the run, so one run reads every item.
func (r *rhrRun) check(ok bool, format string, args ...any) {
	if ok {
		return
	}
	line := fmt.Sprintf(format, args...)
	r.failed = append(r.failed, line)
	r.note("CHECK FAILED: %s", line)
}

// ---- the run's setup -------------------------------------------------------------------------------

func newRHRRun(t *testing.T) *rhrRun {
	t.Helper()
	omp := os.Getenv(liveOmpPathEnv)
	if omp == "" {
		t.Skipf("%s is unset, so there is no Oh My Pi for a pane to run; scripts/e2e/role-holders-real-sessions.sh requires it", liveOmpPathEnv)
	}
	proof := newLiveProof(t, "scripts/e2e/role-holders-real-sessions.sh")
	// A Dispatch project key is at most ten characters, and the daemon's project is its Dispatch
	// project, so the run's project is a short one of its own.
	proof.cfg.Project = "RR" + randomSuffix(t)[:6]
	proof.cfg.Projects = map[string]config.Project{proof.cfg.Project: {}}
	proof.cfg.AdmissionCap = 100
	var err error
	if proof.project, err = claim.ProjectToken(proof.cfg.Project); err != nil {
		t.Fatal(err)
	}
	r := &rhrRun{liveAgentProof: liveAgentProof{liveProof: proof, omp: omp}, mode: os.Getenv("RH_MODE"), panes: map[claim.Token]*rhrPane{}}
	switch r.mode {
	case "", "owed", "r4", "landed", "stale":
	default:
		t.Fatalf("RH_MODE %q is none of \"\", owed, r4, landed, stale", r.mode)
	}
	version, err := exec.Command(omp, "--version").Output()
	if err != nil {
		t.Fatalf("read the Oh My Pi version of %s: %v", omp, err)
	}
	r.note("Oh My Pi %s at %s; every role session of this run is that process under the real legion worker-shim", strings.TrimSpace(string(version)), omp)

	r.root = proofCheckoutRoot(t)
	r.dispatch = startHandoffDispatch(t, r.root)
	if err := os.WriteFile(r.cfg.DispatchTokenFile, []byte(r.dispatch.token+"\n"), 0o600); err != nil {
		t.Fatalf("write the Dispatch token file: %v", err)
	}
	r.cfg.DispatchURL = r.dispatch.base
	if r.mode != "" {
		r.startProxy()
	}
	r.setUpDispatch()

	work := t.TempDir()
	r.legion = buildProofLegion(t, r.root, work)
	home := filepath.Join(work, "omp-home")
	profile := "legion-rh-real-" + strings.ToLower(r.cfg.Project)
	installProofPlugins(t, r.root, work, home, profile, omp)
	for i, token := range r.paneTokens() {
		r.panes[token] = newRHRPane(t, fmt.Sprintf("rhr%02d", i))
	}
	overlays := r.writeProfile(work, home, profile)

	rt := newLocalRuntime(t, r.cfg.StateDir, r.legion, omp, home, profile)
	rt.daemonURL, rt.envoyURL, rt.natsURLs = r.cfg.DaemonURL, newPaneListener(t), r.cfg.NatsURLs
	// Each pane is told the real Dispatch, as the tmux runtime tells every pane its daemon's.
	rt.dispatchURL, rt.dispatchTokenFile = r.dispatch.base, r.cfg.DispatchTokenFile
	rt.overlays = func(token claim.Token) []string { return overlays[token] }
	r.rt = rt
	r.gate = &rhrGatedRuntime{localRuntime: rt, gates: map[claim.Token]chan struct{}{}}
	r.gate.hold(r.seededTokens()...)
	r.tester = r.panes[r.token(r.u, claim.RoleTester)].stand.arm("Issue: "+r.u+". Phase: testing.",
		map[string]any{"op": "handoff_complete", "summary": "Tested the change: it passes.", "verdict": "pass"}, true)

	r.seed()
	if r.mode == "" {
		// Item 7: a row of a kind main already had, in main's payload format, queued before the boot.
		r.exec(`insert into outbox (kind, issue, payload, attempts, next_at, last_error)
			values ('dispatch_message', $1::text, jsonb_build_object('body', 'a dispatch_message row in the payload format of main, queued before the boot'), 0, now(), '')`, r.bulk[1])
	}

	// The API port is held for the whole run and handed to every boot, so the daemon a restart
	// starts serves where each pane's LEGION_DAEMON_URL already points, as a deployment's does.
	socket := takeHeldSocket(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(r.cfg.Port)))
	r.o = rt.daemonOverrides(r.gate)
	r.o.listen = heldSocketListen(socket, r.cfg.Port)
	r.o.workflowTokens = &workflowTokenRecorder{}
	r.o.githubAPI = r.github
	r.daemon = newRecordingLog(r.log())
	r.logger = slog.New(r.daemon)
	r.boot()
	r.note("mode %q; Dispatch %s from %s; project %s; daemon at dispatch_url %s; %d claims seeded, each start held until its step",
		r.mode, r.dispatch.base, r.root, r.cfg.Project, r.cfg.DispatchURL, len(r.seededTokens()))
	return r
}

func (r *rhrRun) boot() time.Time {
	at := time.Now()
	r.d = startDaemonLogging(r.t, r.cfg, r.o, r.logger)
	return at
}

// startProxy puts a proxy in front of the real Dispatch for the daemon: every request passes
// through, except a role-holder PUT while a fault is set, which the proxy answers itself. Each
// role-holder PUT's body is recorded with its time.
func (r *rhrRun) startProxy() {
	target, err := url.Parse(r.dispatch.base)
	if err != nil {
		r.t.Fatal(err)
	}
	forward := httputil.NewSingleHostReverseProxy(target)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPut && strings.HasSuffix(req.URL.Path, "/role-holders") {
			body, _ := io.ReadAll(req.Body)
			req.Body = io.NopCloser(strings.NewReader(string(body)))
			r.recordPut(req.URL.Path, body)
			r.faultMu.Lock()
			f := r.fault
			r.faultMu.Unlock()
			if f != nil && f.hold != nil {
				select {
				case <-f.hold:
				case <-req.Context().Done():
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if f != nil {
				w.WriteHeader(f.status)
				return
			}
		}
		forward.ServeHTTP(w, req)
	}))
	r.t.Cleanup(proxy.Close)
	r.cfg.DispatchURL = proxy.URL
}

// setUpDispatch creates the run's project, default repository and issues on Dispatch.
func (r *rhrRun) setUpDispatch() {
	t := r.t
	r.dispatch.user(http.MethodPost, "/api/v1/projects", map[string]string{"key": r.cfg.Project, "name": "Role holders with real sessions"}, http.StatusCreated, nil)
	r.dispatch.user(http.MethodPut, "/api/v1/projects/"+r.cfg.Project+"/default-repository", map[string]any{"repo": liveRepo}, http.StatusOK, nil)
	create := func() string {
		var created struct {
			Key string `json:"key"`
		}
		title := fmt.Sprintf("acceptance %s %s %s", randomSuffix(t), randomSuffix(t), randomSuffix(t))
		r.dispatch.user(http.MethodPost, "/api/v1/issues", map[string]string{"project": r.cfg.Project, "title": title}, http.StatusCreated, &created)
		r.dispatch.user(http.MethodPatch, "/api/v1/issues/"+created.Key, map[string]any{"status": "in_progress", "labels": []string{"legion"}}, http.StatusOK, nil)
		return created.Key
	}
	r.t1, r.u, r.v, r.w, r.x, r.y, r.z = create(), create(), create(), create(), create(), create(), create()
	for range rhrBulk {
		r.bulk = append(r.bulk, create())
	}
}

// rhrSeeded is one issue the seed records: its phase, the roles whose claims it holds mid-launch,
// and its open pull request's number, none when 0.
type rhrSeeded struct {
	key   string
	phase phase.Phase
	roles []claim.Role
	pr    int
}

func (r *rhrRun) seededIssues() []rhrSeeded {
	issues := []rhrSeeded{
		{r.t1, phase.Testing, []claim.Role{claim.RoleTester, claim.RoleImplementer}, r.prNumber(r.t1)},
		{r.u, phase.Testing, []claim.Role{claim.RoleTester}, r.prNumber(r.u)},
		{r.v, phase.Planning, []claim.Role{claim.RolePlanner}, 0},
		{r.w, phase.Planning, []claim.Role{claim.RolePlanner}, 0},
		{r.x, phase.Planning, []claim.Role{claim.RolePlanner}, 0},
		{r.y, phase.Planning, []claim.Role{claim.RolePlanner}, 0},
		{r.z, phase.Planning, []claim.Role{claim.RolePlanner}, 0},
	}
	for _, key := range r.bulk {
		issues = append(issues, rhrSeeded{key, phase.Planning, []claim.Role{claim.RolePlanner}, 0})
	}
	return issues
}

// prNumber is the open pull request of t1 and u: a number of the run's own, one apart.
func (r *rhrRun) prNumber(issue string) int {
	n, err := strconv.ParseInt(strings.TrimPrefix(r.cfg.Project, "RR"), 16, 64)
	if err != nil {
		r.t.Fatal(err)
	}
	if issue == r.u {
		return int(n) + 2
	}
	return int(n) + 1
}

// seededTokens is every claim the seed records mid-launch.
func (r *rhrRun) seededTokens() []claim.Token {
	var tokens []claim.Token
	for _, s := range r.seededIssues() {
		for _, role := range s.roles {
			tokens = append(tokens, r.token(s.key, role))
		}
	}
	return tokens
}

// paneTokens is every claim that may run a pane: the seeded ones and the reviewer the daemon
// starts on u.
func (r *rhrRun) paneTokens() []claim.Token {
	return append(r.seededTokens(), r.token(r.u, claim.RoleReviewer))
}

func (r *rhrRun) token(issue string, role claim.Role) claim.Token {
	r.t.Helper()
	token, err := claim.NewToken(r.project, issue, role)
	if err != nil {
		r.t.Fatal(err)
	}
	return token
}

// seed records each issue as the root of its own tree with its slot, each claim a launch a
// previous daemon began, which the boot relaunches once the proof opens its start, and the U
// tester's testing task, which its start left pending.
func (r *rhrRun) seed() {
	t := r.t
	r.github = handoffRecordsDaemonGitHub(t, "legion/"+r.u, r.prNumber(r.u), &handoffRecordsHead{sha: "head-" + r.u})
	ctx := context.Background()
	issues := r.seededIssues()
	if err := store.Transact(ctx, r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		for _, s := range issues {
			listed := r.dispatch.issue(s.key)
			if err := r.records.PutIssue(ctx, tx, record.Issue{
				Key: s.key, Repo: liveRepo, DefaultBranch: "main", GitHubRepo: liveRepo, Tree: s.key, Project: r.cfg.Project,
				Title: listed.Title, Phase: s.phase, Generation: 1, Status: "in_progress", DispatchStatus: "in_progress", Rank: listed.Rank,
				LastDispatchSeq: listed.LastSeq,
			}); err != nil {
				return err
			}
			if s.pr != 0 {
				if err := r.records.PutPullRequest(ctx, tx, record.PullRequest{
					State: record.PullRequestOpen, Issue: s.key, Repo: liveRepo, Number: s.pr, Branch: "legion/" + s.key, HeadSHA: "head-" + s.key, Failing: []string{},
				}); err != nil {
					return err
				}
			}
			if err := r.admit(ctx, tx, s.key); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed the issues: %v", err)
	}
	for _, s := range issues {
		if _, err := r.st.OpenTreeLifecycle(ctx, r.project, s.key, treelifecycle.AuthorityWorkflow); err != nil {
			t.Fatalf("open the lifecycle of %s: %v", s.key, err)
		}
		for _, role := range s.roles {
			token := r.token(s.key, role)
			if _, err := r.st.AdmitClaim(ctx, supervise.Claim{
				Token: token, Project: r.project, Tree: s.key, Issue: s.key, Role: role, Generation: 1, State: supervise.StateLaunching,
				BootTokenHash: supervise.HashBootToken("interrupted-" + randomSuffix(t)), ServingGeneration: 1,
			}); err != nil {
				t.Fatalf("record the %s's unfinished launch on %s: %v", role, s.key, err)
			}
		}
	}
	tester := r.token(r.u, claim.RoleTester)
	if err := r.st.PutDelivery(ctx, tester, supervise.Delivery{
		ID: "seeded-start-" + randomSuffix(t), Task: fmt.Sprintf("Continue the acceptance. Issue: %s. Phase: testing. Pull request: #%d.", r.u, r.prNumber(r.u)),
		Generation: 1, Phase: phase.Testing, QueuedAt: time.Now(),
	}); err != nil {
		t.Fatalf("record the task the U tester's start left pending: %v", err)
	}
	// A short operator prompt for every pane: nothing here reads a role prompt, and a short one
	// keeps 58 Oh My Pi processes light.
	for _, token := range r.paneTokens() {
		writePrompt(t, r.cfg, token)
	}
}

// writeProfile writes the profile every pane shares: one stand-in provider per claim, one model
// each, and the settings a pane needs to run unattended; and each claim's overlays: the
// operator's, which turns Oh My Pi's own retry off so every failed turn reaches the daemon, then
// the claim's own, naming its one model.
func (r *rhrRun) writeProfile(work, home, profile string) map[claim.Token][]string {
	t := r.t
	agent := filepath.Join(home, ".omp", "profiles", profile, "agent")
	if err := os.MkdirAll(agent, 0o700); err != nil {
		t.Fatalf("make the profile's agent directory %s: %v", agent, err)
	}
	dir := filepath.Join(work, "overlays")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	operator := filepath.Join(dir, "operator.yml")
	writeProofFile(t, operator, "# The operator's pane overlay (runtime.tmux.pi_config_files).\nretry:\n  enabled: false\n")
	var models, enabled strings.Builder
	models.WriteString("# Written by packages/daemon/internal/daemon/role_holders_real_sessions_live_test.go.\nproviders:\n")
	overlays := map[claim.Token][]string{}
	for _, token := range r.paneTokens() {
		pane := r.panes[token]
		fmt.Fprintf(&models, "  %s:\n    baseUrl: %s\n    api: anthropic-messages\n    apiKey: a-literal-key-no-endpoint-checks\n"+
			"    models:\n      - id: %s\n        name: %s\n        contextWindow: 200000\n        maxTokens: 8192\n",
			pane.provider, pane.stand.url, pane.provider+standinModelID, pane.provider)
		fmt.Fprintf(&enabled, "  - %s\n", standinModel(pane.provider))
		own := filepath.Join(dir, pane.provider+".yml")
		writeRoleOverlay(t, own, standinModel(pane.provider))
		overlays[token] = []string{operator, own}
	}
	writeProofFile(t, filepath.Join(agent, "models.yml"), models.String())
	writeProofFile(t, filepath.Join(agent, "config.yml"),
		"# Written by packages/daemon/internal/daemon/role_holders_real_sessions_live_test.go.\n"+
			"enabledModels:\n"+enabled.String()+"startup:\n  setupWizard: false\n")
	return overlays
}

// ---- the held starts ---------------------------------------------------------------------------------

// rhrGatedRuntime is the local runtime with the start of each claim the proof names held until the
// step that drives that claim opens it. A held start is a Spawn or Resume that has not returned
// yet, as a Sandbox launch that waits out its pod is; the daemon's launch decision waits in it.
// Once a claim's start is opened, its later starts go at once until a step holds that claim again
// (hold): mode landed's same-session relaunch holds its claim's resume, reads the set the held
// start leaves, and opens it.
type rhrGatedRuntime struct {
	*localRuntime
	mu    sync.Mutex
	gates map[claim.Token]chan struct{}
}

func (g *rhrGatedRuntime) hold(tokens ...claim.Token) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, token := range tokens {
		if _, held := g.gates[token]; !held {
			g.gates[token] = make(chan struct{})
		}
	}
}

func (g *rhrGatedRuntime) open(tokens ...claim.Token) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, token := range tokens {
		if gate, held := g.gates[token]; held {
			close(gate)
			delete(g.gates, token)
		}
	}
}

func (g *rhrGatedRuntime) wait(ctx context.Context, token claim.Token) error {
	g.mu.Lock()
	gate, held := g.gates[token]
	g.mu.Unlock()
	if !held {
		return nil
	}
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("start %s: the proof held it, and its context ended first: %w", token, ctx.Err())
	}
}

func (g *rhrGatedRuntime) Spawn(ctx context.Context, spec runtime.SpawnSpec) (runtime.Locator, error) {
	if err := g.wait(ctx, spec.Claim); err != nil {
		return runtime.Locator{}, err
	}
	return g.localRuntime.Spawn(ctx, spec)
}

func (g *rhrGatedRuntime) Resume(ctx context.Context, prev *runtime.Locator, spec runtime.SpawnSpec) (runtime.Locator, error) {
	if err := g.wait(ctx, spec.Claim); err != nil {
		return runtime.Locator{}, err
	}
	return g.localRuntime.Resume(ctx, prev, spec)
}

// ---- each pane's model endpoint -------------------------------------------------------------------

// rhrPane is one claim's model endpoint: the late-completion proof's stand-in, which answers every
// turn with one WAITING line unless a call is armed, with the arrival of each Messages request
// recorded, and a switch that has it refuse every turn with an invalid_request_error, which fails
// the claim.
type rhrPane struct {
	provider string
	stand    *completionStandin
	mu       sync.Mutex
	asked    []time.Time
	refuse   bool
}

func newRHRPane(t *testing.T, provider string) *rhrPane {
	t.Helper()
	p := &rhrPane{provider: provider, stand: &completionStandin{modelStandin: &modelStandin{name: provider}}}
	p.stand.serve(t, http.HandlerFunc(p.serveHTTP))
	return p
}

func (p *rhrPane) serveHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost || !strings.HasSuffix(req.URL.Path, "/v1/messages") {
		p.stand.ServeHTTP(w, req)
		return
	}
	p.mu.Lock()
	p.asked = append(p.asked, time.Now())
	refuse := p.refuse
	p.mu.Unlock()
	if !refuse {
		p.stand.ServeHTTP(w, req)
		return
	}
	body, ok := p.stand.take(w, req)
	if !ok {
		return
	}
	if isSideQuestion(body) {
		streamAnthropicText(w, p.provider, "PROCEEDING")
		return
	}
	writeInvalidRequest(w, anthropicRefusal("messages: unexpected role"))
}

// firstAskedAfter is the first Messages request at or after at.
func (p *rhrPane) firstAskedAfter(at time.Time) (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, asked := range p.asked {
		if !asked.Before(at) {
			return asked, true
		}
	}
	return time.Time{}, false
}

// ---- reads -------------------------------------------------------------------------------------------

type rhrPair struct{ Role, Session string }

func (p rhrPair) String() string { return p.Role + "=" + p.Session }

func rhrSort(ps []rhrPair) []rhrPair {
	sort.Slice(ps, func(i, j int) bool {
		if ps[i].Role != ps[j].Role {
			return ps[i].Role < ps[j].Role
		}
		return ps[i].Session < ps[j].Session
	})
	return ps
}

func rhrNames(ps []rhrPair, session string) bool {
	return slices.ContainsFunc(ps, func(p rhrPair) bool { return p.Session == session })
}

// live is what the daemon's operator listing says holds a role of issue now.
func (r *rhrRun) live(issue string) []rhrPair {
	out := []rhrPair{}
	for _, c := range r.d.claims() {
		if c.Issue == issue && c.Session != "" && c.Role != claim.RoleController && slices.Contains(rhrLiveStates, c.State) {
			out = append(out, rhrPair{string(c.Role), c.Session})
		}
	}
	return rhrSort(out)
}

// holders is Dispatch's GET of issue's role holders: the status and, on 200, the set.
func (r *rhrRun) holders(issue string) (int, []rhrPair, string) {
	request, err := http.NewRequest(http.MethodGet, r.dispatch.base+"/api/v1/issues/"+issue+"/role-holders", nil)
	if err != nil {
		r.t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+r.dispatch.token)
	response, err := r.dispatch.client.Do(request)
	if err != nil {
		return 0, nil, err.Error()
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusOK {
		return response.StatusCode, nil, string(body)
	}
	var read struct {
		Holders []struct {
			Role    string `json:"role"`
			Session string `json:"session"`
		} `json:"holders"`
	}
	if err := json.Unmarshal(body, &read); err != nil {
		r.t.Fatalf("decode %s: %v", body, err)
	}
	out := []rhrPair{}
	for _, h := range read.Holders {
		out = append(out, rhrPair{h.Role, h.Session})
	}
	return http.StatusOK, rhrSort(out), strings.TrimSpace(string(body))
}

func (r *rhrRun) listed(issue string) []rhrPair {
	_, got, _ := r.holders(issue)
	return got
}

// converge waits up to within for Dispatch's set of issue to equal the daemon's live set, and
// answers how long it took; a set that never equals it is a failed check naming both.
func (r *rhrRun) converge(issue string, within time.Duration) time.Duration {
	start := time.Now()
	var got, want []rhrPair
	var status int
	var body string
	for time.Since(start) < within {
		want = r.live(issue)
		status, got, body = r.holders(issue)
		if status == http.StatusOK && slices.Equal(got, want) {
			r.note("%s: Dispatch lists %v = the daemon's live set, after %s; GET body %s", issue, got, time.Since(start).Round(time.Millisecond), body)
			return time.Since(start)
		}
		time.Sleep(250 * time.Millisecond)
	}
	r.check(false, "%s: after %s Dispatch answers %d %v (%s), the daemon's live set is %v", issue, within, status, got, body, want)
	return time.Since(start)
}

// up opens the held start of role's claim on issue and waits for its real pane to start Oh My Pi,
// register and report ready. It answers the claim as the daemon lists it then.
func (r *rhrRun) up(role claim.Role, issue string) api.OperatorClaim {
	r.t.Helper()
	token := r.token(issue, role)
	opened := time.Now()
	r.gate.open(token)
	r.awaitReady(token)
	held := r.claim(token)
	r.note("%s's %s: its real pane registered and reported ready as session %s, %s after its start was let go (process %s)",
		issue, role, held.Session, time.Since(opened).Round(time.Millisecond), held.Locator.Label())
	return held
}

// idle waits for token's claim to be idle: the task its ready brought has been answered, and a
// suspension is not held for a turn.
func (r *rhrRun) idle(token claim.Token) {
	r.t.Helper()
	r.await(string(token)+" idle", 2*time.Minute, func() bool { return r.claim(token).State == string(supervise.StateIdle) })
}

// settled waits for token's claim to be in no turn: idle, or ready holding no task, as a role
// that is not its issue's phase worker stays (the t1 implementer in testing is sent none).
func (r *rhrRun) settled(token claim.Token) {
	r.t.Helper()
	r.await(string(token)+" idle, or ready with no task", 2*time.Minute, func() bool {
		c := r.claim(token)
		return c.State == string(supervise.StateIdle) || (c.State == string(supervise.StateReady) && c.Pending == nil)
	})
}

// idleUp brings the planner of issue up, waits for its first task's turn to end and for Dispatch
// to list it.
func (r *rhrRun) idleUp(issue string) api.OperatorClaim {
	r.t.Helper()
	held := r.up(claim.RolePlanner, issue)
	r.idle(held.Token)
	r.converge(issue, 60*time.Second)
	return held
}

func (r *rhrRun) waitState(token claim.Token, states ...string) string {
	r.t.Helper()
	var state string
	r.await(fmt.Sprintf("%s in %v", token, states), 2*time.Minute, func() bool {
		state = r.claim(token).State
		return slices.Contains(states, state)
	})
	return state
}

func (r *rhrRun) operator(token claim.Token, action string) {
	r.t.Helper()
	status, body := r.d.request(http.MethodPost, "/legion/v1/operator/claims/"+string(token)+"/"+action, nil, true)
	if status/100 != 2 {
		r.t.Fatalf("operator %s %s = %d %s", action, token, status, body)
	}
	r.note("operator %s of %s: %d", action, token, status)
}

// operatorStatus sends an operator claim request and answers its status and body, failing nothing.
func (r *rhrRun) operatorStatus(token claim.Token, action string, body any) (int, string) {
	status, answer := r.d.request(http.MethodPost, "/legion/v1/operator/claims/"+string(token)+"/"+action, body, true)
	return status, strings.TrimSpace(string(answer))
}

// operatorStatusLong is operatorStatus on a client of its own with a long timeout, for a request
// that waits on a held row.
func (r *rhrRun) operatorStatusLong(token claim.Token, action string) (int, string) {
	request, err := http.NewRequest(http.MethodPost, r.d.base+"/legion/v1/operator/claims/"+string(token)+"/"+action, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+testOperatorToken)
	response, err := (&http.Client{Timeout: 2 * time.Minute}).Do(request)
	if err != nil {
		return 0, err.Error()
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	return response.StatusCode, strings.TrimSpace(string(body))
}

func (r *rhrRun) storedState(token claim.Token) (string, string) {
	var state, session string
	if err := store.Transact(context.Background(), r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(context.Background(), `select state, session from claims where token = $1`, string(token)).Scan(&state, &session)
	}); err != nil {
		r.t.Fatal(err)
	}
	return state, session
}

func (r *rhrRun) exec(statement string, args ...any) {
	r.t.Helper()
	if err := store.Transact(context.Background(), r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(context.Background(), statement, args...)
		return err
	}); err != nil {
		r.t.Fatalf("exec %q: %v", statement, err)
	}
}

func (r *rhrRun) count(statement string, args ...any) int {
	r.t.Helper()
	var n int
	if err := store.Transact(context.Background(), r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(context.Background(), statement, args...).Scan(&n)
	}); err != nil {
		r.t.Fatalf("count %q: %v", statement, err)
	}
	return n
}

// refuseRolePublications makes the daemon's own store refuse every role_holders_publish row.
func (r *rhrRun) refuseRolePublications() {
	r.exec(`create or replace function acc_refuse_role_holders() returns trigger language plpgsql as $$
		begin raise exception 'acceptance: the store refuses this role_holders_publish row'; end $$`)
	r.exec(`create trigger acc_refuse_role_holders before insert on outbox for each row
		when (new.kind = 'role_holders_publish') execute function acc_refuse_role_holders()`)
	r.note("the daemon's store now refuses every role_holders_publish insert (trigger acc_refuse_role_holders)")
}

func (r *rhrRun) allowRolePublications() {
	r.exec(`drop trigger if exists acc_refuse_role_holders on outbox`)
	r.note("the trigger is dropped: the store takes role_holders_publish rows again")
}

// accessLine is one line of Dispatch's access log.
type rhrAccess struct {
	at                                  time.Time
	method, route, path, caller, status string
}

var rhrAccessPattern = regexp.MustCompile(`time=(\S+) level=INFO msg="dispatch: request" method=(\S+) route=(\S+) path=(\S+) caller_kind=\S+ caller=(\S*) .* status=(\d+)`)

// accessLog is every request line Dispatch has logged since at.
func (r *rhrRun) accessLog(since time.Time) []rhrAccess {
	var out []rhrAccess
	for line := range strings.Lines(r.dispatch.output.String()) {
		m := rhrAccessPattern.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, m[1])
		if err != nil || at.Before(since) {
			continue
		}
		out = append(out, rhrAccess{at: at, method: m[2], route: m[3], path: m[4], caller: m[5], status: m[6]})
	}
	return out
}

func rhrRolePuts(lines []rhrAccess) []rhrAccess {
	var out []rhrAccess
	for _, l := range lines {
		if l.method == "PUT" && strings.HasSuffix(l.path, "/role-holders") {
			out = append(out, l)
		}
	}
	return out
}

func (r *rhrRun) daemonLog() string {
	path := os.Getenv(liveDaemonLogEnv)
	if path == "" {
		return ""
	}
	body, _ := os.ReadFile(path)
	return string(body)
}

// paneLogs is every line of token's panes' own output, every launch's.
func (r *rhrRun) paneLogs(token claim.Token) string {
	paths, _ := filepath.Glob(filepath.Join(r.rt.paneLogs, string(token)+".*.log"))
	var all strings.Builder
	for _, path := range paths {
		body, _ := os.ReadFile(path)
		all.Write(body)
	}
	return all.String()
}

// launchedFrom says whether the runtime started token's claim at generation or later within the
// wait, and answers the newest such start's generation.
func (r *rhrRun) launchedFrom(token claim.Token, generation uint64, within time.Duration) (uint64, bool) {
	var newest uint64
	ok := false
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		for _, spec := range r.rt.LaunchesOf(token) {
			if spec.Generation >= generation {
				newest, ok = spec.Generation, true
			}
		}
		if ok {
			return newest, true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return 0, false
}

func (r *rhrRun) newestGeneration(token claim.Token) uint64 {
	var newest uint64
	for _, spec := range r.rt.LaunchesOf(token) {
		newest = max(newest, spec.Generation)
	}
	return newest
}

// registeredAfter is the daemon's own line for the next registration of token after mark, waited
// for up to within.
func (r *rhrRun) registeredAfter(token claim.Token, mark int, within time.Duration) *loggedRecord {
	return r.awaitLogFrom("the registration of "+string(token), mark, within, func(l loggedRecord) bool {
		return l.Message == "api: claim registered" && l.Attrs["claim"] == string(token)
	})
}

// ---- the proxy's record of role-holder PUTs ----------------------------------------------------------

type rhrPut struct {
	at      time.Time
	issue   string
	holders []rhrPair
}

type rhrFault struct {
	name   string
	status int
	hold   chan struct{}
}

func (r *rhrRun) setFault(f *rhrFault) {
	r.faultMu.Lock()
	r.fault = f
	r.faultMu.Unlock()
	if f == nil {
		r.note("the proxy passes every role-holder PUT to Dispatch again")
	} else {
		r.note("the proxy now answers every role-holder PUT itself: %s", f.name)
	}
}

func (r *rhrRun) recordPut(path string, body []byte) {
	var sent struct {
		Holders []struct {
			Role    string `json:"role"`
			Session string `json:"session"`
		} `json:"holders"`
	}
	_ = json.Unmarshal(body, &sent)
	p := rhrPut{at: time.Now(), issue: strings.TrimSuffix(strings.TrimPrefix(path, "/api/v1/issues/"), "/role-holders"), holders: []rhrPair{}}
	for _, h := range sent.Holders {
		p.holders = append(p.holders, rhrPair{h.Role, h.Session})
	}
	rhrSort(p.holders)
	r.faultMu.Lock()
	r.puts = append(r.puts, p)
	r.faultMu.Unlock()
}

func (r *rhrRun) putsOf(issue string, since time.Time) []rhrPut {
	r.faultMu.Lock()
	defer r.faultMu.Unlock()
	var out []rhrPut
	for _, p := range r.puts {
		if p.issue == issue && !p.at.Before(since) {
			out = append(out, p)
		}
	}
	return out
}

func (r *rhrRun) notePuts(issue string, since time.Time, label string) []rhrPut {
	puts := r.putsOf(issue, since)
	var lines []string
	for _, p := range puts {
		lines = append(lines, fmt.Sprintf("+%s %v", p.at.Sub(since).Round(time.Millisecond), p.holders))
	}
	r.note("%s: %d PUT(s) of %s: %s", label, len(puts), issue, strings.Join(lines, "; "))
	return puts
}

// gone waits up to within for Dispatch's set of issue to name session no more, and answers how long.
func (r *rhrRun) gone(issue, session string, within time.Duration) (time.Duration, bool) {
	start := time.Now()
	deadline := start.Add(within)
	for time.Now().Before(deadline) {
		if status, got, _ := r.holders(issue); status == http.StatusOK && !rhrNames(got, session) {
			return time.Since(start), true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return time.Since(start), false
}

// rowLease says how the issue's role_holders_publish row stands now: none, or its lease and due time.
func (r *rhrRun) rowLease(issue string) string {
	var out string
	if err := store.Transact(context.Background(), r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(context.Background(), `select coalesce(extract(epoch from lease_until - clock_timestamp())::text, 'none'),
				lease_token <> '', attempts, extract(epoch from next_at - clock_timestamp())::text
			from outbox where kind = 'role_holders_publish' and issue = $1`, issue)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var lease, due string
			var leased bool
			var attempts int
			if err := rows.Scan(&lease, &leased, &attempts, &due); err != nil {
				return err
			}
			out += fmt.Sprintf("row: lease ends in %ss, leased %v, attempts %d, due in %ss", lease, leased, attempts, due)
		}
		return rows.Err()
	}); err != nil {
		r.t.Fatal(err)
	}
	if out == "" {
		return "no row"
	}
	return out
}

// ---- mode "": the start of a role, the end of a claim, the restart -----------------------------------

// Item 7: the dispatch_message row queued before the boot runs on this head's daemon.
func (r *rhrRun) oldKindRow() {
	var posted []rhrAccess
	ran := false
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		posted = nil
		for _, l := range r.accessLog(time.Time{}) {
			if l.method == "POST" && l.path == "/api/v1/issues/"+r.bulk[1]+"/messages" && strings.HasPrefix(l.caller, "legion-daemon:") {
				posted = append(posted, l)
			}
		}
		if len(posted) > 0 && r.count(`select count(*) from outbox where kind = 'dispatch_message' and issue = $1`, r.bulk[1]) == 0 {
			ran = true
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	left := r.count(`select count(*) from outbox where kind = 'dispatch_message' and issue = $1`, r.bulk[1])
	r.check(ran, "the dispatch_message row of %s did not run: %d Dispatch posts by the daemon, %d rows left", r.bulk[1], len(posted), left)
	for _, l := range posted {
		r.note("Dispatch logged %s %s by %s: %s at %s; dispatch_message rows of %s left: %d", l.method, l.path, l.caller, l.status, l.at.Format(time.RFC3339Nano), r.bulk[1], left)
	}
}

// Item 1: on a running issue the set names the session of each running role.
func (r *rhrRun) try() {
	r.up(claim.RoleTester, r.t1)
	r.up(claim.RoleImplementer, r.t1)
	r.converge(r.t1, 90*time.Second)
	_, got, body := r.holders(r.t1)
	r.check(len(got) == 2, "%s lists %d holders after its two claims readied, want 2: %s", r.t1, len(got), body)
	r.note("curl-equivalent: GET %s/api/v1/issues/%s/role-holders -> %s", r.dispatch.base, r.t1, body)
}

func (r *rhrRun) endBySuspend() {
	token := r.token(r.t1, claim.RoleImplementer)
	r.settled(token)
	session := r.claim(token).Session
	r.operator(token, "suspend")
	r.waitState(token, "suspended")
	r.converge(r.t1, 90*time.Second)
	r.check(!rhrNames(r.listed(r.t1), session), "the suspended session %s is still listed on %s", session, r.t1)
}

func (r *rhrRun) endByStop() {
	token := r.token(r.t1, claim.RoleTester)
	r.settled(token)
	session := r.claim(token).Session
	r.operator(token, "stop")
	state := r.waitState(token, "retired", "failed", "suspended")
	r.note("the tester's claim is now %s", state)
	r.converge(r.t1, 90*time.Second)
	r.check(!rhrNames(r.listed(r.t1), session), "the stopped tester's session %s is still listed on %s", session, r.t1)
}

// A role the daemon starts itself: the real tester's own legion tool completes testing with a
// pass, the issue moves to reviewing, and the daemon launches the reviewer, whose real pane readies.
func (r *rhrRun) daemonStartedRole() {
	tester := r.up(claim.RoleTester, r.u)
	r.converge(r.u, 90*time.Second)
	task := r.tester.awaitReached(r.t, paneReady)
	r.note("the U tester's pane is in the turn its testing task began, held at its model endpoint: %q", task)
	status, answer := r.dispatch.agentPost("/api/v1/issues/"+r.u+"/handoffs/test", map[string]any{
		"actor": map[string]string{"kind": "session", "id": tester.Session},
		"body":  fmt.Sprintf("{\"schemaVersion\": 1, \"phase\": \"test\", \"issue\": %q, \"summary\": \"the acceptance tester's pass\", \"proof\": [{\"criterion\": \"live\", \"observed\": \"pass\"}]}\n", r.u),
	})
	if status != http.StatusCreated {
		r.t.Fatalf("write the test handoff as %s = %d %s", tester.Session, status, answer)
	}
	r.note("the test handoff of %s is written as the tester's own session %s", r.u, tester.Session)
	r.tester.release()
	result := r.tester.awaitResult(r.t, 2*time.Minute)
	r.note("the tester's turn called legion handoff_complete; the tool answered (error %t): %s", result.isError, result.text)
	r.await(r.u+" in reviewing", 2*time.Minute, func() bool { return r.d.state().Issues[r.u].Phase == phase.Reviewing })
	r.note("%s moved to reviewing", r.u)
	reviewer := r.token(r.u, claim.RoleReviewer)
	r.await("the daemon to start the reviewer of "+r.u, 2*time.Minute, func() bool {
		return slices.ContainsFunc(r.d.claims(), func(c api.OperatorClaim) bool { return c.Token == reviewer })
	})
	r.awaitReady(reviewer)
	r.note("the reviewer the daemon started is ready as session %s", r.claim(reviewer).Session)
	r.converge(r.u, 90*time.Second)
}

// Item 5c: the store refuses the queue of the planner's first ready: 503, no task goes; the
// plugin's own retry of the ready is taken and the publication lands. The refusal is one-shot and
// of the ready alone: the first role_holders_publish insert of the issue made in a transaction
// that writes no claims row of it, which is the ready route's own (workflow's
// roleHoldersChanged); the registration's queue rides its claim write and is taken.
func (r *rhrRun) enqueueFailsAtReady() {
	token := r.token(r.v, claim.RolePlanner)
	r.exec(`create sequence if not exists acc_rhr_ready_refusals`)
	r.exec(fmt.Sprintf(`create or replace function acc_rhr_refuse_ready() returns trigger language plpgsql as $$
		begin
			if new.kind = 'role_holders_publish' and new.issue = '%s'
				and not exists (select 1 from claims c where c.issue = new.issue
					and c.xmin = (pg_current_xact_id()::text::bigint %% 4294967296)::text::xid)
				and nextval('acc_rhr_ready_refusals') = 1 then
				raise exception 'acceptance: the store refuses the queue of this ready';
			end if;
			return new;
		end $$`, r.v))
	r.exec(`create trigger acc_rhr_refuse_ready before insert on outbox for each row execute function acc_rhr_refuse_ready()`)
	r.note("the store now refuses the first queue of %s made by no claim write: the queue of its planner's first ready", r.v)
	mark := r.daemon.count()
	opened := time.Now()
	r.gate.open(token)
	refused := r.awaitLogFrom("the refused ready of "+string(token), mark, paneReady, func(l loggedRecord) bool {
		return strings.HasPrefix(l.Message, "api: refused a ready") && l.Attrs["claim"] == string(token)
	})
	r.note("daemon at +%s: %s (claim %v, error %v)", refused.at.Sub(opened).Round(time.Millisecond), refused.Message, refused.Attrs["claim"], refused.Attrs["error"])
	r.awaitReady(token)
	held := r.claim(token)
	r.note("then the claim is %s as session %s, %s after its start was let go", held.State, held.Session, time.Since(opened).Round(time.Millisecond))
	r.check(r.count(`select last_value::int from acc_rhr_ready_refusals`) >= 1, "the store refused no queue of %s's ready", r.v)
	retries := strings.Count(r.paneLogs(token), "claims/ready failed (attempt")
	r.note("the pane's own log says claims/ready failed and was retried %d time(s)", retries)
	r.check(retries >= 1, "the planner's own plugin logged no retried ready after the 503")
	first, asked := r.panes[token].firstAskedAfter(opened)
	r.check(!asked || first.After(refused.at), "a task reached %s's model at %s, before the refused ready at %s", token, first.Format(time.RFC3339Nano), refused.at.Format(time.RFC3339Nano))
	if asked {
		r.note("the first task reached the planner's model %s after the refused ready", first.Sub(refused.at).Round(time.Millisecond))
	}
	r.exec(`drop trigger if exists acc_rhr_refuse_ready on outbox`)
	r.converge(r.v, 90*time.Second)
}

// Item 5a: Dispatch is down while a claim starts; the ready does not wait for it, and the
// publication lands once Dispatch is back.
func (r *rhrRun) dispatchDownAtStart() {
	token := r.token(r.w, claim.RolePlanner)
	r.dispatch.stop()
	down := time.Now()
	r.note("Dispatch stopped at %s", down.UTC().Format(time.RFC3339Nano))
	r.gate.open(token)
	r.awaitReady(token)
	readyAt := time.Now()
	r.note("the planner of %s is %s as session %s while Dispatch is down, %s after the stop", r.w, r.claim(token).State, r.claim(token).Session, readyAt.Sub(down).Round(time.Millisecond))
	asked, ok := r.panes[token].firstAskedAfter(down)
	deadline := time.Now().Add(30 * time.Second)
	for !ok && time.Now().Before(deadline) {
		time.Sleep(250 * time.Millisecond)
		asked, ok = r.panes[token].firstAskedAfter(down)
	}
	r.check(ok, "no task reached the planner's model within 30 s of its ready with Dispatch down (the task is held for Dispatch)")
	if ok {
		r.note("its task reached its model with Dispatch down, %s after the stop", asked.Sub(down).Round(time.Millisecond))
	}
	time.Sleep(5 * time.Second)
	rows := r.count(`select count(*) from outbox where kind = 'role_holders_publish' and issue = $1`, r.w)
	r.note("role_holders_publish rows of %s while Dispatch is down: %d", r.w, rows)
	r.dispatch.start()
	back := time.Now()
	r.note("Dispatch started again at %s, %s after its stop", back.UTC().Format(time.RFC3339Nano), back.Sub(down).Round(time.Millisecond))
	took := r.converge(r.w, 150*time.Second)
	r.note("the publication of %s landed %s after Dispatch was back", r.w, took.Round(time.Millisecond))
	for _, l := range rhrRolePuts(r.accessLog(back.Add(-time.Second))) {
		if strings.Contains(l.path, r.w) {
			r.note("   Dispatch logged PUT %s status %s at %s", l.path, l.status, l.at.Format(time.RFC3339Nano))
		}
	}
}

// Item 4: a ready, a suspension, a resume and the next ready of one issue; after each the set
// Dispatch holds is the live set. The suspension ends the real process, and the resume starts Oh
// My Pi again over the session it kept.
func (r *rhrRun) burst() {
	held := r.up(claim.RolePlanner, r.x)
	r.idle(held.Token)
	r.converge(r.x, 90*time.Second)
	pid := held.Locator.Label()
	r.operator(held.Token, "suspend")
	r.waitState(held.Token, "suspended")
	r.note("suspended; the process %s is gone: %v", pid, r.claim(held.Token).Locator == nil || r.claim(held.Token).Locator.Label() != pid)
	r.converge(r.x, 90*time.Second)
	before := r.newestGeneration(held.Token)
	mark := r.daemon.count()
	r.operator(held.Token, "resume")
	if _, ok := r.launchedFrom(held.Token, before+1, 2*time.Minute); !ok {
		r.t.Fatalf("the resume started no generation %d of %s's planner", before+1, r.x)
	}
	registered := r.registeredAfter(held.Token, mark, paneReady)
	r.note("the resumed pane registered as session %v (the session before the suspension: %s)", registered.Attrs["session"], held.Session)
	r.check(registered.Attrs["session"] == held.Session, "the resumed planner of %s registered as %v, not the session it kept, %s", r.x, registered.Attrs["session"], held.Session)
	r.awaitReady(held.Token)
	r.converge(r.x, 90*time.Second)
}

// Item 5e, first half: the fifty planners' starts are opened at once, and each real pane
// registers and readies by itself, each ready queueing its issue's publication.
func (r *rhrRun) bulkReady() {
	start := time.Now()
	var tokens []claim.Token
	for _, key := range r.bulk {
		tokens = append(tokens, r.token(key, claim.RolePlanner))
	}
	r.gate.open(tokens...)
	r.note("opened the starts of %d planners at once", len(tokens))
	for _, token := range tokens {
		r.awaitReady(token)
	}
	r.note("%d real panes registered and readied in %s", len(tokens), time.Since(start).Round(time.Millisecond))
	for _, key := range r.bulk {
		r.converge(key, 120*time.Second)
	}
	puts := rhrRolePuts(r.accessLog(start))
	if len(puts) > 0 {
		r.note("Dispatch logged %d role-holder PUTs while the fleet readied, last at +%s", len(puts), puts[len(puts)-1].at.Sub(start).Round(time.Millisecond))
	}
}

// Items 5d and 5e: Y's end whose queue fails, the fleet's first issue's end whose queue fails (its
// claim then reads as last changed eight days ago), Z's end whose row is queued while Dispatch is
// down, then the daemon stops before either lands. The real panes keep running across the
// restart, and their shims dial the new daemon. The next boot publishes the ends.
func (r *rhrRun) stopBetweenEndAndPublication() {
	y := r.up(claim.RolePlanner, r.y)
	z := r.up(claim.RolePlanner, r.z)
	r.idle(y.Token)
	r.idle(z.Token)
	r.converge(r.y, 90*time.Second)
	r.converge(r.z, 90*time.Second)

	r.refuseRolePublications()
	status, answer := r.operatorStatus(y.Token, "suspend", nil)
	r.note("operator suspend of %s with the store refusing the queue: %d %.220s", y.Token, status, answer)
	time.Sleep(3 * time.Second)
	ys, _ := r.storedState(y.Token)
	r.note("3 s later the store holds %s for %s; the daemon's machine shows %s", ys, y.Token, r.claim(y.Token).State)
	for line := range strings.Lines(r.daemonLog()) {
		if strings.Contains(line, "queue the role-holder publication of ") && strings.Contains(line, "issue="+r.y+" ") {
			r.note("daemon log: %.260s", strings.TrimSpace(line))
		}
	}
	_, got, _ := r.holders(r.y)
	r.note("Dispatch lists %v on %s; the daemon's live set is %v", got, r.y, r.live(r.y))
	oldToken := r.token(r.bulk[0], claim.RolePlanner)
	r.idle(oldToken)
	status, answer = r.operatorStatus(oldToken, "suspend", nil)
	r.note("operator suspend of %s with the store refusing the queue: %d %.160s", oldToken, status, answer)
	time.Sleep(3 * time.Second)
	r.allowRolePublications()

	r.dispatch.stop()
	r.operator(z.Token, "suspend")
	r.waitState(z.Token, "suspended")
	time.Sleep(3 * time.Second)
	rows := r.count(`select count(*) from outbox where kind = 'role_holders_publish' and issue = $1`, r.z)
	r.note("with Dispatch down, %s's publication row is queued: %d row(s)", r.z, rows)
	r.check(rows == 1, "%d role_holders_publish rows of %s, want 1 queued", rows, r.z)

	r.d.stop()
	r.note("daemon stopped with %s's end unpublished and %s's row unrun; the real panes still run", r.y, r.z)
	r.exec(`update claims set updated_at = now() - interval '8 days' where token = $1`, string(oldToken))
	r.note("%s's claim now reads as last changed eight days ago (claims.updated_at)", r.bulk[0])
	r.dispatch.start()
	queuedBefore := r.count(`select count(*) from outbox where kind = 'role_holders_publish'`)
	booted := r.boot()
	r.note("daemon booted again at %s on the same port; %d role_holders_publish rows were in the outbox before the boot", booted.UTC().Format(time.RFC3339Nano), queuedBefore)
	r.converge(r.y, 150*time.Second)
	r.converge(r.z, 150*time.Second)
	gotY, gotZ := r.listed(r.y), r.listed(r.z)
	r.check(slices.Equal(gotY, r.live(r.y)) && len(gotZ) == 0, "after the restart Dispatch lists %v on %s (the daemon's live set %v) and %v on %s, want the live set and []", gotY, r.y, r.live(r.y), gotZ, r.z)
	ys, _ = r.storedState(y.Token)
	r.note("after the restart the store holds %s for %s and Dispatch lists %v", ys, r.y, gotY)

	var puts []rhrAccess
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		puts = rhrRolePuts(r.accessLog(booted))
		if len(puts) > 0 && time.Since(puts[len(puts)-1].at) > 10*time.Second {
			break
		}
		time.Sleep(time.Second)
	}
	issues, statuses := map[string]int{}, map[string]int{}
	for _, l := range puts {
		issues[l.path]++
		statuses[l.status]++
	}
	if len(puts) > 0 {
		r.note("the restart: %d role-holder PUTs for %d issues (statuses %v); the first at +%s and the last at +%s after the boot began",
			len(puts), len(issues), statuses, puts[0].at.Sub(booted).Round(time.Millisecond), puts[len(puts)-1].at.Sub(booted).Round(time.Millisecond))
	}
	// Every issue agrees with the daemon within the bound converge gives this step after the boot:
	// a claim the boot relaunches is live again only once its new pane registers, which can come
	// after the boot's last PUT. At the bound, each issue that still disagrees is named.
	all := append([]string{r.t1, r.u, r.v, r.w, r.x, r.y, r.z}, r.bulk[1:]...)
	within := 150 * time.Second
	start := time.Now()
	var apart []string
	for time.Since(start) < within {
		apart = apart[:0]
		for _, key := range all {
			want := r.live(key)
			got := r.listed(key)
			if !slices.Equal(got, want) {
				apart = append(apart, fmt.Sprintf("   after the restart %s: Dispatch %v, daemon %v", key, got, want))
			}
		}
		if len(apart) == 0 {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	for _, line := range apart {
		r.note("%s", line)
	}
	r.check(len(apart) == 0, "%d issues disagree with the daemon %s after the restart's PUTs settled", len(apart), within)
	r.note("after the restart %d of %d issues agree with the daemon's live set, after %s (the eight-day probe %s left out)", len(all)-len(apart), len(all), time.Since(start).Round(time.Millisecond), r.bulk[0])
	_, gotOld, body := r.holders(r.bulk[0])
	r.note("after the boot's PUTs settled, %s: Dispatch lists %v (%s); the daemon's live set is %v", r.bulk[0], gotOld, body, r.live(r.bulk[0]))
}

// ---- mode owed ---------------------------------------------------------------------------------------

// refusedEndOwed: another transaction holds the claim's row until the end's request has answered,
// so its write always runs out its deadline and is owed: the request answers that failure while
// memory holds the end and the row does not, which is what tells an owed write from a refused one
// (a refusal puts memory back to the row). The lock is then released and no request is made: the
// claim's next decision makes the owed write, whichever decision that is, and the end is published.
func (r *rhrRun) refusedEndOwed(issue, action string) {
	c := r.idleUp(issue)
	session := c.Session
	ended := map[string]string{"suspend": "suspended", "stop": "retired"}[action]
	locked, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- store.Transact(context.Background(), r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
			if _, err := tx.Exec(context.Background(), `select 1 from claims where token = $1 for update`, string(c.Token)); err != nil {
				return err
			}
			close(locked)
			<-release
			return nil
		})
	}()
	<-locked
	r.note("another transaction now holds the row of %s (select … for update)", c.Token)
	start := time.Now()
	type answer struct {
		status int
		body   string
		took   time.Duration
	}
	answered := make(chan answer, 1)
	go func() {
		status, body := r.operatorStatusLong(c.Token, action)
		answered <- answer{status, body, time.Since(start)}
	}()
	// The row stays held until the request has answered, so its write cannot land late: a release
	// at a fixed time let a write whose deadline had not yet run land after it, and answer 200.
	var first answer
	select {
	case first = <-answered:
	case <-time.After(60 * time.Second):
		r.check(false, "%s: the %s with the row held did not answer within 60 s", issue, action)
	}
	stored, _ := r.storedState(c.Token)
	memory := string(r.claim(c.Token).State)
	r.note("with the row still held, operator %s answered %d in %s: %.300s; the store holds %s; the daemon's machine shows %s; the pane's process %s",
		action, first.status, first.took.Round(time.Millisecond), first.body, stored, memory, r.processOf(c.Token))
	r.check(first.status == http.StatusInternalServerError && strings.Contains(first.body, "deadline exceeded"),
		"%s: the %s with the row held answered %d %.200s, want the 500 of a write that ran out its deadline, which is owed", issue, action, first.status, first.body)
	r.check(stored != ended, "%s: with the row held the store already holds %s, so no write of the %s was owed", issue, stored, action)
	r.check(memory == ended, "%s: after the %s's write was owed the daemon's machine shows %s, want %s: memory that holds the row's state is a refusal, which no decision writes again", issue, action, memory, ended)
	close(release)
	if err := <-done; err != nil {
		r.t.Fatalf("the row lock's transaction: %v", err)
	}
	released := time.Now()
	r.note("the lock is released; no request is made from here on")
	if !r.holdsWithin(30*time.Second, func() bool { s, _ := r.storedState(c.Token); return s == ended }) {
		s, _ := r.storedState(c.Token)
		r.check(false, "%s: 30 s after the row was released, with no new request, the store holds %s, want %s: the owed write was not made", issue, s, ended)
	}
	stored, _ = r.storedState(c.Token)
	r.note("%s after the lock was released, with no new request: the store holds %s; the daemon's machine shows %s",
		time.Since(released).Round(time.Millisecond), stored, r.claim(c.Token).State)
	took, ok := r.gone(issue, session, 30*time.Second)
	_, after, gb := r.holders(issue)
	r.note("after the owed write landed, within %s Dispatch lists %v (%s); the daemon's live set is %v",
		took.Round(time.Millisecond), after, gb, r.live(issue))
	r.check(ok, "%s: 30 s after the owed %s write landed, Dispatch still lists the ended session %s", issue, action, session)
	r.notePuts(issue, start, "PUTs from the owed "+action+" on")
	for line := range strings.Lines(r.daemonLog()) {
		if strings.Contains(line, string(c.Token)) && strings.Contains(line, "level=WARN") {
			r.note("   daemon log: %.300s", strings.TrimSpace(line))
		}
	}
}

// processOf says whether the runtime still runs a process for token.
func (r *rhrRun) processOf(token claim.Token) string {
	r.rt.mu.Lock()
	pane, ok := r.rt.panes[token]
	r.rt.mu.Unlock()
	if !ok {
		return "none recorded"
	}
	select {
	case <-pane.done:
		return fmt.Sprintf("pid %d has ended", pane.pid)
	default:
		return fmt.Sprintf("pid %d still runs", pane.pid)
	}
}

func (r *rhrRun) holdsWithin(within time.Duration, want func() bool) bool {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if want() {
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return want()
}

// ---- mode r4 -----------------------------------------------------------------------------------------

// Item 4a: the claim write and its row commit, the PUT is in flight at the proxy and never reaches
// Dispatch, and the daemon stops; the next boot publishes the end. The daemon is stopped only once
// the stop's PUT has reached the proxy, which holds it: stopped with nothing in flight, the next
// boot's publication would pass the check below and the step would prove nothing of a PUT lost in
// flight.
func (r *rhrRun) stopBeforePut(issue string) {
	c := r.idleUp(issue)
	hold := make(chan struct{})
	r.setFault(&rhrFault{name: "hold", hold: hold})
	start := time.Now()
	status, body := r.operatorStatus(c.Token, "stop", nil)
	r.note("operator stop with every role-holder PUT held at the proxy: %d %.120s", status, body)
	inFlight := r.holdsWithin(10*time.Second, func() bool { return len(r.putsOf(issue, start)) > 0 })
	stored, _ := r.storedState(c.Token)
	r.note("%s after the stop: the store holds %s; %s; PUTs that reached the proxy since the stop: %d (held, never forwarded); Dispatch lists %v; the pane's process %s",
		time.Since(start).Round(time.Millisecond), stored, r.rowLease(issue), len(r.putsOf(issue, start)), r.listed(issue), r.processOf(c.Token))
	r.check(inFlight, "%s: no role-holder PUT of the stop reached the proxy within 10 s, so the daemon would stop with nothing in flight", issue)
	r.check(stored == "retired", "%s: the stop's claim write did not commit: the store holds %s", issue, stored)
	r.d.stop()
	r.note("the daemon stopped with the PUT in flight; then: %s; Dispatch lists %v", r.rowLease(issue), r.listed(issue))
	r.setFault(nil)
	close(hold)
	booted := r.boot()
	took, ok := r.gone(issue, c.Session, 90*time.Second)
	r.note("booted again; %s after the boot Dispatch lists %v", took.Round(time.Millisecond), r.listed(issue))
	r.notePuts(issue, booted, "PUTs after the boot")
	r.check(ok, "%s: 90 s after the restart Dispatch still lists the stopped session %s", issue, c.Session)
}

// Item 4b: the store refuses the outbox insert, so the end's claim write must fail with it.
func (r *rhrRun) refusedQueue(issue string) {
	c := r.idleUp(issue)
	before := r.count(`select count(*) from outbox where kind = 'role_holders_publish' and issue = $1`, issue)
	r.refuseRolePublications()
	status, body := r.operatorStatus(c.Token, "stop", nil)
	r.note("operator stop with the store refusing the outbox insert: %d %.260s", status, body)
	time.Sleep(2 * time.Second)
	stored, storedSession := r.storedState(c.Token)
	rows := r.count(`select count(*) from outbox where kind = 'role_holders_publish' and issue = $1`, issue)
	listed := r.listed(issue)
	r.note("then: the store holds %s with session %q; role_holders_publish rows of the issue %d (before the stop %d); Dispatch lists %v; the daemon's machine shows %s; the pane's process %s",
		stored, storedSession, rows, before, listed, r.claim(c.Token).State, r.processOf(c.Token))
	r.check(stored != "retired", "%s: the store took the stop's claim write though it refused its outbox row", issue)
	r.check(rhrNames(listed, c.Session) == (stored != "retired"), "%s: Dispatch lists %v while the store holds %s", issue, listed, stored)
	r.allowRolePublications()
	status, _ = r.operatorStatus(c.Token, "stop", nil)
	stored, _ = r.storedState(c.Token)
	took, ok := r.gone(issue, c.Session, 60*time.Second)
	r.note("a second stop with the insert allowed: %d; the store holds %s; Dispatch drops the session in %s (%v)", status, stored, took.Round(time.Millisecond), ok)
	r.check(ok, "%s: 60 s after the second stop Dispatch still lists %s", issue, c.Session)
}

// The boot pass: the end's row is queued while Dispatch answers 503, the daemon stops, the row is
// deleted with the statement the rollback section offers, and the daemon starts again. Only the
// boot's own pass can publish the end now.
func (r *rhrRun) deletedRowBoot(issue string) {
	c := r.idleUp(issue)
	r.setFault(&rhrFault{name: "503", status: http.StatusServiceUnavailable})
	status, _ := r.operatorStatus(c.Token, "suspend", nil)
	r.waitState(c.Token, "suspended")
	time.Sleep(2 * time.Second)
	stored, _ := r.storedState(c.Token)
	r.note("operator suspend while Dispatch answers 503: %d; the store holds %s; %s; the pane's process %s", status, stored, r.rowLease(issue), r.processOf(c.Token))
	r.d.stop()
	r.exec(`delete from outbox where kind = 'role_holders_publish'`)
	r.note("the daemon stopped; delete from outbox where kind = 'role_holders_publish' (the rollback section's statement); rows of the issue now %d",
		r.count(`select count(*) from outbox where kind = 'role_holders_publish' and issue = $1`, issue))
	r.setFault(nil)
	booted := r.boot()
	took, ok := r.gone(issue, c.Session, 90*time.Second)
	r.note("booted again; %s after the boot Dispatch lists %v; the daemon's live set %v", took.Round(time.Millisecond), r.listed(issue), r.live(issue))
	r.notePuts(issue, booted, "PUTs after the boot")
	r.check(ok, "%s: 90 s after the restart Dispatch still lists the suspended session %s, whose row was deleted", issue, c.Session)
}

// ---- mode landed -------------------------------------------------------------------------------------

// An end whose first write the store refused: the repair at the claim's next request lands it,
// and the daemon publishes the set without the ended session, with no restart.
func (r *rhrRun) refusedEnd(issue, action string) {
	c := r.idleUp(issue)
	ended := map[string]string{"suspend": "suspended", "stop": "retired"}[action]
	r.exec(`create or replace function acc_refuse_claim_end() returns trigger language plpgsql as $$
		begin raise exception 'acceptance: the store refuses this claim write'; end $$`)
	r.exec(fmt.Sprintf(`create trigger acc_refuse_claim_end before insert or update on claims for each row
		when (new.token = '%s' and new.state = '%s') execute function acc_refuse_claim_end()`, string(c.Token), ended))
	r.note("the daemon's store now refuses every write of %s that sets state %s", c.Token, ended)
	start := time.Now()
	status, body := r.operatorStatus(c.Token, action, nil)
	r.note("operator %s with the store refusing the write: %d %.300s", action, status, body)
	time.Sleep(3 * time.Second)
	stored, _ := r.storedState(c.Token)
	r.note("3 s later: the store holds %s; the daemon's machine shows %s; Dispatch lists %v; the daemon's live set is %v; the pane's process %s",
		stored, r.claim(c.Token).State, r.listed(issue), r.live(issue), r.processOf(c.Token))
	r.exec(`drop trigger if exists acc_refuse_claim_end on claims`)
	r.note("the trigger is dropped: the store takes the write again")
	status, body = r.operatorStatus(c.Token, action, nil)
	r.note("a second operator %s, the claim's next request: %d %.300s", action, status, body)
	// The write the store refused was made after the runtime had already stopped the process, so
	// the claim the daemon rebuilt over the row has no process and the daemon launches it again.
	// A request that meets that launch is held for it (202) and written when it ends, so the row
	// reaching the end is measured by the wait below rather than inside ten seconds. Any other
	// answer must write the end at once: that is what the window after a refused write no longer
	// holds back.
	held := status == http.StatusAccepted && r.claim(c.Token).State == "launching"
	if !held && !r.holdsWithin(10*time.Second, func() bool { s, _ := r.storedState(c.Token); return s == ended }) {
		s, _ := r.storedState(c.Token)
		r.check(false, "%s: after the second %s the store holds %s, want %s", issue, action, s, ended)
	}
	if held {
		r.note("the second %s is held for the launch the rebuild started; the row takes the end when that launch ends", action)
	}
	took, ok := r.gone(issue, c.Session, 30*time.Second)
	stored, _ = r.storedState(c.Token)
	r.note("after the repair the store holds %s; within %s Dispatch lists %v; the daemon's live set is %v", stored, took.Round(time.Millisecond), r.listed(issue), r.live(issue))
	r.check(stored == ended, "%s: after the %s was repaired the store holds %s, want %s", issue, action, stored, ended)
	r.check(ok, "%s: 30 s after the repair of the %s's write, Dispatch still lists the ended session %s", issue, action, c.Session)
	r.notePuts(issue, start, "PUTs from the refused "+action+" on")
}

// A registration and ready, then a relaunch in a fresh session: the daemon ends the real process
// and starts Oh My Pi again with no session to resume, so the pane registers a session Oh My Pi
// mints anew. Every set sent after the relaunch began must not name the old session.
func (r *rhrRun) freshRelaunch(issue string) {
	start := time.Now()
	c := r.idleUp(issue)
	r.notePuts(issue, start, "the registration and ready")
	before := r.newestGeneration(c.Token)
	mark := r.daemon.count()
	relaunchAt := time.Now()
	status, answer := r.operatorStatus(c.Token, "retry", map[string]bool{"freshSession": true})
	r.note("operator retry --fresh-session: %d %.300s", status, answer)
	if _, ok := r.launchedFrom(c.Token, before+1, 2*time.Minute); !ok {
		r.t.Fatalf("the fresh-session retry started no generation %d of %s", before+1, issue)
	}
	registered := r.registeredAfter(c.Token, mark, paneReady)
	r.note("the relaunched pane registered as session %v (the old session %s)", registered.Attrs["session"], c.Session)
	r.check(registered.Attrs["session"] != c.Session, "%s: the fresh-session relaunch registered the old session %s", issue, c.Session)
	r.awaitReady(c.Token)
	r.converge(issue, 60*time.Second)
	time.Sleep(3 * time.Second)
	for _, p := range r.notePuts(issue, relaunchAt, "the fresh-session relaunch") {
		r.check(!rhrNames(p.holders, c.Session), "%s: a PUT at +%s after the relaunch began names the old session: %v", issue, p.at.Sub(relaunchAt).Round(time.Millisecond), p.holders)
	}
}

// A relaunch in the same session: a suspension ends the real process, and a resume starts Oh My Pi
// again over the session it kept, which registers again. After the suspension Dispatch's set names
// the session no more. The resumed process's start is then held at the runtime, so no registration
// can be made: a claim launched again over the session it kept holds its role through the launch
// (supervise.HoldsRole), so while the start is held the set names the session again, with nothing
// registered. Once the start is let go, the pane registers and readies, and the set is the live set.
func (r *rhrRun) sameSessionRelaunch(issue string) {
	c := r.idleUp(issue)
	start := time.Now()
	r.operator(c.Token, "suspend")
	r.waitState(c.Token, "suspended")
	r.converge(issue, 30*time.Second)
	r.check(!rhrNames(r.listed(issue), c.Session), "%s: after the suspension Dispatch still lists the session %s", issue, c.Session)
	before := r.newestGeneration(c.Token)
	r.gate.hold(c.Token)
	answered := make(chan string, 1)
	go func() {
		status, body := r.operatorStatusLong(c.Token, "resume")
		answered <- fmt.Sprintf("%d %.200s", status, body)
	}()
	want := []rhrPair{{string(claim.RolePlanner), c.Session}}
	listed := r.holdsWithin(15*time.Second, func() bool { return slices.Equal(r.listed(issue), want) })
	stored, storedSession := r.storedState(c.Token)
	_, held, body := r.holders(issue)
	r.note("the resume's start held at the runtime: the store holds %s with session %q; Dispatch lists %v (%s)", stored, storedSession, held, body)
	r.check(storedSession == c.Session && listed, "%s: while the resumed process's start is held, the store holds %s with session %q and Dispatch lists %v; want the kept session %s listed, as a launch over a kept session holds its role", issue, stored, storedSession, held, c.Session)
	mark := r.daemon.count()
	r.gate.open(c.Token)
	r.note("the start is let go; operator resume answered %s", <-answered)
	if _, ok := r.launchedFrom(c.Token, before+1, 2*time.Minute); !ok {
		r.t.Fatalf("the resume started no generation %d of %s", before+1, issue)
	}
	registered := r.registeredAfter(c.Token, mark, paneReady)
	r.note("the resumed pane registered as session %v (the session it kept: %s)", registered.Attrs["session"], c.Session)
	r.awaitReady(c.Token)
	r.converge(issue, 60*time.Second)
	r.notePuts(issue, start, "the suspend, resume, registration and ready")
}

// A claim that fails: the operator delivers a task, the real pane's turn is refused by its model
// with an invalid_request_error, which no retry clears, and the daemon fails the claim. The set
// must then name the session no more.
func (r *rhrRun) claimFails(issue string) {
	c := r.idleUp(issue)
	pane := r.panes[c.Token]
	pane.mu.Lock()
	pane.refuse = true
	pane.mu.Unlock()
	r.note("the planner's model endpoint now refuses every turn 400 invalid_request_error")
	task := "FAIL-PROBE: answer this task."
	r.note("legion claims deliver --claim %s --task %q:\n%s", c.Token, task, indentOutput(r.legionClaims("deliver", "--claim", string(c.Token), "--task", task)))
	state := r.waitState(c.Token, "failed")
	r.note("the claim is %s", state)
	r.converge(issue, 60*time.Second)
	r.check(!rhrNames(r.listed(issue), c.Session), "%s: the failed planner's session %s is still listed", issue, c.Session)
}

// ---- mode stale --------------------------------------------------------------------------------------

// restartAfterRefusedStop is r4-4b's end carried across a restart: a stop whose outbox insert the
// store refused (500), the same stop asked again with the insert allowed, and then the daemon stops
// and boots again. The store must hold the claim retired after the second stop, the restarted
// daemon must start it nowhere and list it in no live state, and Dispatch must list its session no
// more.
func (r *rhrRun) restartAfterRefusedStop(issue string) {
	c := r.idleUp(issue)
	r.refuseRolePublications()
	status, body := r.operatorStatus(c.Token, "stop", nil)
	r.note("operator stop with the store refusing the outbox insert: %d %.200s", status, body)
	r.allowRolePublications()
	status, body = r.operatorStatus(c.Token, "stop", nil)
	r.note("a second operator stop with the insert allowed: %d %.120s", status, body)
	time.Sleep(2 * time.Second)
	stored, storedSession := r.storedState(c.Token)
	held := r.claim(c.Token)
	before := r.newestGeneration(c.Token)
	r.note("2 s later: the store holds %s with session %q; the daemon's listing shows %s; the pane's process %s; newest launch generation %d; Dispatch lists %v",
		stored, storedSession, held.State, r.processOf(c.Token), before, r.listed(issue))
	r.check(stored == "retired", "%s: after the second stop answered %d the store holds %s, not retired", issue, status, stored)

	r.d.stop()
	stored, _ = r.storedState(c.Token)
	r.note("the daemon stopped; the store holds %s for %s", stored, c.Token)
	booted := r.boot()
	generation, relaunched := r.launchedFrom(c.Token, before+1, 90*time.Second)
	if relaunched {
		// A started pane registers and readies by itself; give it the time a pane takes here.
		time.Sleep(20 * time.Second)
	}
	after := r.claim(c.Token)
	stored, storedSession = r.storedState(c.Token)
	r.note("90 s after the boot: relaunched %v (generation %d); the daemon's listing shows %s in session %q; the store holds %s with session %q; the pane's process %s; Dispatch lists %v",
		relaunched, generation, after.State, after.Session, stored, storedSession, r.processOf(c.Token), r.listed(issue))
	for _, l := range r.logs(func(l loggedRecord) bool { return l.Attrs["claim"] == string(c.Token) && l.at.After(booted) }) {
		r.note("   daemon after the boot: %s %v", l.Message, l.Attrs)
	}
	r.check(!relaunched, "%s: the restart started the claim the operator stopped twice again (generation %d), from its stored row %s", issue, generation, stored)
	r.check(!slices.Contains(rhrLiveStates, after.State), "%s: after the restart the claim the operator stopped reads %s in session %q", issue, after.State, after.Session)
	r.converge(issue, 60*time.Second)
	r.check(!rhrNames(r.listed(issue), c.Session), "%s: after the restart Dispatch still lists the stopped session %s", issue, c.Session)
}

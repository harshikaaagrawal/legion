//go:build e2e

// The live proof's driver for INFRA-252: a labelled root still queued in admission, which a person
// then makes a child of a live tree, joins that tree and runs there, rather than running as a tree
// of its own. Its first phase waits for a slot of its own, as every issue the daemon starts does
// (INFRA-980), and its own architect starts with that phase, as every child's does (INFRA-3915).
// The live tree's root holds no slot while a Dispatch child of it is open and takes one again once
// none is (dispatch://INFRA-3320 R9, R11, R12), so the child admission's sweep adopts runs on the
// slot its joining frees, and each child a release adopts waits in the line for a slot of its own.
// Admission's sweep adopts it once its recorded parent is in the live tree
// (admit's adoptQueuedRoots); an architect's release_children adopts it from the Dispatch chain it
// reads, from todo, from backlog, and from the state INFRA-214 reached, before it answers
// (api's adoptReleasedChildren); a todo root under an unreleased child of a live tree waits in no
// line (record.Waiting reads its Ancestry, the Dispatch chain above it), past a root of its own
// parked on that chain too, a todo child of that root waits with it, is refused by name when
// released alone, and moves with it into the tree its release adopts it into, and the root queues
// as its own again once a person moves an ancestor out of the tree, recorded or not (such an event
// reads again the chain of every held root it is on); a root that ran as a tree of its own is
// never held, and keeps queueing as its own; and a child recorded in another tree is refused by
// name.
// scripts/e2e/child-adoption.sh builds this driver with `-tags e2e` and owns the nats-server and
// the PostgreSQL it runs against, through the run lib/live-daemon-proof.sh makes around every
// whole-daemon live proof.
//
// The daemon is the whole daemon: run, the function `legion start` calls, through this package's
// whole-daemon harness (startDaemonLogging), so the proof exercises the real configuration load,
// the real store and its migrations, the real HTTP API, the real claim supervision, the real
// openWorkflow, the real JetStream consumers and the real outbox lanes. Facts enter only by the
// transports production has: the Dispatch envelopes of the ENVOY_NOTIFICATIONS stream and the
// daemon's own HTTP routes. A step reads GET /legion/v1/state for the admission line and each
// issue's phase, generation, slot, architect and planner; POST /legion/v1/children/rerun answering
// 409 CHILD_RUNNING, not 403 ISSUE_OUTSIDE_TREE, as the route-visible proof that a running issue is
// the architect's tree's; what the daemon wrote to the Dispatch stand-in; and, for tree membership,
// which no route shows, the daemon's own record of the issue in its PostgreSQL (record.Store), as
// the daemon's own tests read and write it. Step 4 reads the outbox table for the rows
// the old linger queued, which no route shows either.
//
// What the proof stands in for lies outside the change. The broker is a native nats-server the
// script starts and names in LEGION_E2E_NATS_URL. Dispatch is liveDispatch, the board the
// package's whole-daemon live proofs share (live_proof_test.go): it holds each issue's status,
// parent and labels as Dispatch's board does, answers the issue reads the release (its walk up the
// parent chain) and the event preparation (its walk up the Dispatch chain to the top) make, 404s
// an issue it does not hold, and records every status and message the daemon writes. Envoy's
// listener is the package's noticeListener. GitHub is childAdoptionGitHub, which knows each
// repository's default branch and takes each issue branch the workflow creates. No agent runs:
// every claim is launched by the package's fake runtime, which provisions each claim's workspace in
// its own pod (fake.Runtime.InPod), so no host clone is made; the tree's architect is brought to
// ready over the daemon's own worker stream and HTTP routes. The live tree, the slots a second and
// a third tree hold, step 7's parked root, step 9's run of a root of its own, step 10's parked
// member and step 11's other tree are seeded through the store, as every daemon test seeds its
// fixture; every issue the change acts on is recorded by the daemon from its own envelopes.
package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/githubtest"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testwait"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
)

const (
	// childAdoptionCap is the admission cap. It counts every issue the daemon has started, a
	// child's first phase among them (INFRA-980), so a child that joins the live tree takes a slot
	// of its own as a queued root does, and waits in the line while none is free. The live tree
	// holds one slot and two other trees the others, so each queued root waits in the line. The
	// live tree gives its slot back while a child of it is open (dispatch://INFRA-3320 R9, R11), so
	// step 1's child takes that slot as it joins; step 2 frees the third tree's slot for its child;
	// each child after takes the slot of the one before it, which T's architect moves to backlog in
	// its step; step 4 moves step 1's child to backlog last, and T, with no child of it open, comes
	// back on a slot (R12); and step 5 frees the second tree's slot, so steps 6 and 7 have two
	// slots free for the children they start.
	childAdoptionCap = 3
	// childAdoptionLinger is how long a tree that left the workflow lingers: long enough for step
	// 4 to release a root inside its linger, as INFRA-214's release came, and short enough for the
	// step to wait the linger out.
	childAdoptionLinger = 8 * time.Second
	// childAdoptionOutboxPoll is the margin past a row's due time a step allows the outbox lane
	// that wakes for it (outbox_lanes.go arms a timer at the row's next_at) to run it.
	childAdoptionOutboxPoll = 2 * time.Second
	// childAdoptionGate is the live tree's approved design document.
	childAdoptionGate = "5b7c9e1a-3d2f-4a6b-8c0e-1f3a5b7d9e2c"
)

// childAdoptionLive is one run of the proof: the booted daemon, the live tree it runs, and the
// stand-ins the steps read the daemon's writes back from.
type childAdoptionLive struct {
	liveProof
	rt    *fake.Runtime
	built *built
	// tree is the live tree's root, T, whose design gate is approved, so a todo child that joins
	// it starts planning once it has a slot; T holds a slot while no child of it is open and none
	// while one is (dispatch://INFRA-3320 R9, R11). filler, X, is a second tree holding a slot
	// until step 5 parks it, and spare, Y, a third holding the last slot until step 2 parks it.
	tree, filler, spare string
	// architect is T's architect session, registered once over the daemon's own routes.
	architect *childAdoptionArchitect
	// seq is the Dispatch sequence the next envelope the driver publishes carries.
	seq int64
}

// TestAQueuedRootUnderALiveTreeJoinsItLive drives the eleven steps of the proof against one booted
// daemon.
func TestAQueuedRootUnderALiveTreeJoinsItLive(t *testing.T) {
	// Not parallel: it gives the process back the operator's own environment, as t.Setenv does (fixtureenv.Live).
	fixtureenv.Live(t)
	r := newChildAdoptionLive(t)
	r.step("queued-root-leaves-the-line", r.queuedRootLeavesTheLine)
	r.step("release-adopts-from-todo", r.releaseAdoptsFromTodo)
	r.step("release-adopts-from-backlog", r.releaseAdoptsFromBacklog)
	r.step("release-adopts-infra-214-state", r.releaseAdoptsInfra214State)
	r.step("held-under-an-unreleased-child", r.heldUnderAnUnreleasedChild)
	r.step("child-of-an-ancestry-held-root-waits-with-it", r.childOfAnAncestryHeldRootWaitsWithIt)
	r.step("ancestry-held-past-a-parked-root-on-its-chain", r.ancestryHeldPastAParkedRootOnItsChain)
	r.step("ancestry-held-root-queues-once-its-parent-leaves", r.ancestryHeldRootQueuesOnceItsParentLeaves)
	r.step("a-root-that-ran-keeps-queueing", r.aRootThatRanKeepsQueueing)
	r.step("ancestry-held-root-queues-once-a-recorded-ancestor-leaves", r.ancestryHeldRootQueuesOnceARecordedAncestorLeaves)
	r.step("release-refuses", r.releaseRefuses)
}

// newChildAdoptionLive boots the daemon over the script's broker with the live tree and the two
// other slotted trees recorded, and registers the live tree's architect.
func newChildAdoptionLive(t *testing.T) *childAdoptionLive {
	t.Helper()
	proof := newLiveProof(t, "scripts/e2e/child-adoption.sh")
	proof.cfg.AdmissionCap = childAdoptionCap
	proof.cfg.Linger = childAdoptionLinger
	rt := fake.NewRuntime()
	rt.InPod = true
	r := &childAdoptionLive{
		liveProof: proof, rt: rt, built: &built{},
		tree: proof.cfg.Project + "-1", filler: proof.cfg.Project + "-2", spare: proof.cfg.Project + "-24", seq: 1,
	}
	r.seedTrees()
	proof.board.approve(childAdoptionGate, 1, 1)
	o := fakeRuntime(r.rt, r.built)
	o.workflowTokens = &workflowTokenRecorder{}
	o.githubAPI = childAdoptionGitHub(t)
	r.d = startDaemonLogging(t, r.cfg, o, r.log())
	r.architect = r.registerArchitect()
	return r
}

// childAdoptionGitHub is GitHub as this proof's daemon reads it: every repository has default
// branch main at one commit, each issue branch the workflow creates there is taken, and its GraphQL
// root knows no pull request, so each disarm finishes with nothing armed. Nothing reaches
// github.com.
func childAdoptionGitHub(t *testing.T) string {
	t.Helper()
	return githubtest.Server(t, githubtest.Spec{Handle: func(w http.ResponseWriter, r *http.Request) {
		rest, isRepository := strings.CutPrefix(r.URL.Path, "/repos/")
		parts := strings.Split(rest, "/")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/graphql":
			_, _ = io.WriteString(w, `{"data":{"repository":{"pullRequest":null}}}`)
		case r.Method == http.MethodGet && isRepository && len(parts) == 2:
			_, _ = io.WriteString(w, `{"full_name":"`+parts[0]+"/"+parts[1]+`","default_branch":"main"}`)
		case r.Method == http.MethodGet && isRepository && strings.HasSuffix(rest, "/git/ref/heads/main"):
			_, _ = io.WriteString(w, `{"ref":"refs/heads/main","object":{"sha":"base-main"}}`)
		case r.Method == http.MethodPost && isRepository && strings.HasSuffix(rest, "/git/refs"):
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{}`)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"message":"Not Found"}`)
		}
	}})
}

// seedTrees records the three trees admission's cap holds as the daemon would hold them mid-run: T
// in planning with its slot, which it gives back once step 1's child joins it, its approved design
// gate, the version of that design its planner and its architect took (the baselines its planning
// start and its gate's opening write, so T's return in step 4 owes neither of them news and asks
// nothing of Dispatch's review history, which the stand-in does not serve), its lifecycle open
// under the workflow and its architect claim as a launch a previous daemon began and never
// recorded, which the boot relaunches; and X and Y, two more roots in planning holding the other
// slots.
func (r *childAdoptionLive) seedTrees() {
	t := r.t
	t.Helper()
	ctx := context.Background()
	trees := []string{r.tree, r.filler, r.spare}
	for _, key := range trees {
		r.board.show(key, "in_progress")
	}
	approved := 1
	r.write("the live tree and the two other slotted trees", func(tx pgx.Tx) error {
		for i, key := range trees {
			if err := r.records.PutIssue(ctx, tx, record.Issue{
				Key: key, Repo: liveRepo, DefaultBranch: "main", GitHubRepo: liveRepo, Tree: key, Project: r.cfg.Project,
				Title: key, Phase: phase.Planning, Generation: 1, Status: "in_progress", DispatchStatus: "in_progress", Rank: fmt.Sprintf("A%d", i),
				LastDispatchSeq: r.seq, HandedOver: true,
			}); err != nil {
				return err
			}
		}
		if err := r.admit(ctx, tx, trees...); err != nil {
			return err
		}
		if err := r.records.PutGate(ctx, tx, record.DesignGate{Issue: r.tree, ArtifactID: childAdoptionGate, LatestVersion: 1, ApprovedVersion: &approved}); err != nil {
			return err
		}
		if err := r.records.BaselineAgentTold(ctx, tx, r.tree, record.ToldAgent{}, r.tree, time.Now()); err != nil {
			return err
		}
		if err := r.records.BaselineTold(ctx, tx, r.tree, r.tree, time.Now()); err != nil {
			return err
		}
		return nil
	})
	r.board.approve(childAdoptionGate, approved, 1)
	for _, key := range trees {
		if _, err := r.st.OpenTreeLifecycle(ctx, r.project, key, treelifecycle.AuthorityWorkflow); err != nil {
			t.Fatalf("open the lifecycle of %s: %v", key, err)
		}
	}
	architect := r.token(r.tree, claim.RoleArchitect)
	if _, err := r.st.AdmitClaim(ctx, supervise.Claim{
		Token: architect, Project: r.project, Tree: r.tree, Issue: r.tree, Role: claim.RoleArchitect,
		Generation: 1, State: supervise.StateLaunching, BootTokenHash: supervise.HashBootToken("interrupted-" + randomSuffix(t)),
	}); err != nil {
		t.Fatalf("record the architect's unfinished launch: %v", err)
	}
	writePrompt(t, r.cfg, architect)
}

// childAdoptionArchitect is T's architect session as its agent holds it: the session its
// registration named and the capability secret the registration returned, which buys its grants.
type childAdoptionArchitect struct {
	session string
	secret  string
}

// registerArchitect brings T's relaunched architect claim to ready, as its pane's shim and its
// agent do: it waits for the launch, dials the worker stream with the launch's boot token,
// registers the session and reports it ready.
func (r *childAdoptionLive) registerArchitect() *childAdoptionArchitect {
	t := r.t
	t.Helper()
	token := r.token(r.tree, claim.RoleArchitect)
	testwait.Eventually(t, "the launch of "+string(token), func() bool { return r.launched(token) })
	launch := lastLaunch(t, r.rt, token)
	dialShim(t, r.built.address, launch.BootToken)
	const session = "ses_architect"
	status, body := r.d.request(http.MethodPost, "/legion/v1/claims/register", claim.RegisterRequest{
		BootToken: launch.BootToken, SessionID: session, OmpSessionFile: "/sessions/" + session + ".jsonl",
		AgentID: session, PluginContract: api.DaemonAPIVersion(),
	}, false)
	if status != http.StatusOK {
		t.Fatalf("register %s = %d %s, want 200", token, status, body)
	}
	var registered claim.RegisterResponse
	if err := json.Unmarshal(body, &registered); err != nil {
		t.Fatalf("decode the registration of %s: %v", token, err)
	}
	if status, body := r.d.request(http.MethodPost, "/legion/v1/claims/ready", claim.ReadyRequest{
		ClaimToken: token, SessionID: session, Secret: registered.Secret, Generation: launch.Generation,
	}, false); status != http.StatusNoContent {
		t.Fatalf("ready %s = %d %s, want 204", token, status, body)
	}
	return &childAdoptionArchitect{session: session, secret: registered.Secret}
}

// grant is a capability grant minted for T's architect now, as its `legion` tool mints one per
// operation.
func (r *childAdoptionLive) grant() string {
	t := r.t
	t.Helper()
	status, body := r.d.request(http.MethodPost, "/legion/v1/grants",
		api.GrantRequest{SessionID: r.architect.session, Secret: r.architect.secret, Tree: r.tree, Issue: r.tree}, false)
	if status != http.StatusOK {
		t.Fatalf("the architect's grant = %d %s, want 200", status, body)
	}
	var granted api.GrantResponse
	if err := json.Unmarshal(body, &granted); err != nil {
		t.Fatalf("decode the architect's grant: %v", err)
	}
	return granted.GrantID
}

// release is T's architect's release_children of keys, as POST /legion/v1/waves/release: the
// status and, for any answer but 200, the failure it names.
func (r *childAdoptionLive) release(keys ...string) (int, api.Failure) {
	r.t.Helper()
	status, body := r.d.request(http.MethodPost, "/legion/v1/waves/release", api.WaveReleaseRequest{GrantID: r.grant(), Issues: keys}, false)
	var failure api.Failure
	if status != http.StatusOK {
		if err := json.Unmarshal(body, &failure); err != nil {
			r.t.Fatalf("decode the release's answer %d %s: %v", status, body, err)
		}
	}
	return status, failure
}

// runsInTheArchitectsTree requires T's architect's rerun_child of key, a running issue, to answer
// 409 CHILD_RUNNING: the route serves only an issue recorded in the architect's own tree (403
// ISSUE_OUTSIDE_TREE otherwise), and it refuses a running child of that tree, so the 409 is the
// route-visible proof that key is T's. A refusal writes nothing to Dispatch.
func (r *childAdoptionLive) runsInTheArchitectsTree(key string) {
	r.t.Helper()
	writes := len(r.board.writes())
	status, body := r.d.request(http.MethodPost, "/legion/v1/children/rerun", api.ChildRequest{GrantID: r.grant(), Issue: key}, false)
	var failure api.Failure
	if status == http.StatusConflict {
		if err := json.Unmarshal(body, &failure); err != nil {
			r.t.Fatalf("decode the answer of rerun_child of %s: %d %s: %v", key, status, body, err)
		}
	}
	if status != http.StatusConflict || failure.Code != "CHILD_RUNNING" {
		r.t.Fatalf("rerun_child of %s by the architect of %s = %d %s, want 409 CHILD_RUNNING", key, r.tree, status, body)
	}
	if wrote := r.board.writes()[writes:]; len(wrote) != 0 {
		r.t.Fatalf("the refused rerun_child of %s wrote %+v to the Dispatch stand-in, want nothing", key, wrote)
	}
	r.note("drove POST /legion/v1/children/rerun of %s by %s's architect: %d %s — %s", key, r.tree, status, failure.Code, failure.Error)
}

// token is the claim token of role on issue, as the daemon spells it.
func (r *childAdoptionLive) token(issue string, role claim.Role) claim.Token {
	r.t.Helper()
	token, err := claim.NewToken(r.project, issue, role)
	if err != nil {
		r.t.Fatal(err)
	}
	return token
}

// launched says whether the fake runtime was asked to launch token's claim.
func (r *childAdoptionLive) launched(token claim.Token) bool {
	return slices.ContainsFunc(r.rt.Calls(), func(call fake.Call) bool {
		return (call.Method == "Spawn" || call.Method == "Resume") && call.Spec.Claim == token
	})
}

// stopped is every call the fake runtime took that stops or ends one of issue's claims, or
// cleans up a tree under issue's key.
func (r *childAdoptionLive) stopped(issue string) []string {
	tokens := map[claim.Token]bool{}
	for _, role := range claim.Roles {
		tokens[r.token(issue, role)] = true
	}
	var got []string
	for _, call := range r.rt.Calls() {
		switch {
		case call.Method == "Suspend" && tokens[call.Locator.Claim],
			call.Method == "Release" && tokens[call.Released.Claim],
			call.Method == "CleanupTree" && call.Tree == issue:
			got = append(got, fmt.Sprintf("%s %s%s%s", call.Method, call.Locator.Claim, call.Released.Claim, call.Tree))
		}
	}
	return got
}

// write runs body in one transaction against the daemon's own database, failing the test with
// what it was seeding on an error.
func (r *childAdoptionLive) write(what string, body func(tx pgx.Tx) error) {
	r.t.Helper()
	if err := store.Transact(context.Background(), r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return body(tx)
	}); err != nil {
		r.t.Fatalf("seed %s: %v", what, err)
	}
	r.note("seeded: %s", what)
}

// recorded is the daemon's own record of key in its PostgreSQL, nil when it records none.
func (r *childAdoptionLive) recorded(key string) *record.Issue {
	r.t.Helper()
	var issue *record.Issue
	if err := store.Transact(context.Background(), r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		var err error
		issue, err = r.records.Issue(context.Background(), tx, key)
		return err
	}); err != nil {
		r.t.Fatalf("read the record of %s: %v", key, err)
	}
	return issue
}

// inTree requires the daemon's record of key to name tree as its tree, and returns the record.
func (r *childAdoptionLive) inTree(key, tree string) record.Issue {
	r.t.Helper()
	issue := r.recorded(key)
	if issue == nil {
		r.t.Fatalf("the daemon records no %s", key)
	}
	if issue.Tree != tree {
		r.t.Fatalf("the daemon records %s in the tree of %s, want %s", key, issue.Tree, tree)
	}
	return *issue
}

// state is GET /legion/v1/state now.
func (r *childAdoptionLive) state() api.State {
	r.t.Helper()
	return r.d.state()
}

// waiting says whether key is in GET /legion/v1/state's admission.waiting now.
func (r *childAdoptionLive) waiting(key string) bool {
	r.t.Helper()
	return slices.Contains(r.state().Admission.Waiting, key)
}

// waitFor polls the state until want is true of key; when the wait times out, it logs what the
// state and the daemon's record last showed of key.
func (r *childAdoptionLive) waitFor(what, key string, want func(api.Issue) bool) api.Issue {
	r.t.Helper()
	var last api.State
	held := false
	defer func() {
		if !held {
			r.t.Logf("%s as last seen: %s", key, r.describe(last, key))
		}
	}()
	testwait.Eventually(r.t, what, func() bool {
		last = r.state()
		issue, ok := last.Issues[key]
		return ok && want(issue)
	})
	held = true
	return last.Issues[key]
}

// describe is key as state shows it, with the tree the daemon's record names.
func (r *childAdoptionLive) describe(state api.State, key string) string {
	issue, ok := state.Issues[key]
	if !ok {
		return "not in the state"
	}
	slot, architect, tree := "none", "none", "none"
	if issue.Slot != nil {
		slot = fmt.Sprint(issue.Slot.Index)
	}
	if issue.Architect != nil {
		architect = issue.Architect.State
	}
	if recorded := r.recorded(key); recorded != nil {
		tree = recorded.Tree
	}
	return fmt.Sprintf("phase %s, generation %d, status %s, slot %s, architect %s, workers %v, admission.waiting %v, recorded in the tree of %s",
		issue.Phase, issue.Generation, issue.Status, slot, architect, slices.Sorted(maps.Keys(issue.Workers)), state.Admission.Waiting, tree)
}

// waitWaiting waits for key to be in admission.waiting.
func (r *childAdoptionLive) waitWaiting(key string) {
	r.t.Helper()
	testwait.Eventually(r.t, key+" in admission.waiting", func() bool { return r.waiting(key) })
	r.note("read back: %s is in admission.waiting %v", key, r.state().Admission.Waiting)
}

// planning says whether issue is in planning with a planner claim.
func planning(issue api.Issue) bool {
	_, planner := issue.Workers[claim.RolePlanner]
	return issue.Phase == phase.Planning && planner
}

// runsInTree requires key, as GET /legion/v1/state shows it, to be planning with its planner's
// claim and its own architect's claim, which its first phase start starts beside the planner's
// (workflow's Engine.StartFirstPhase), the fake runtime asked to launch that architect, key
// holding a slot of its own, which a child's first phase takes as every started issue does, and
// out of the admission line.
func (r *childAdoptionLive) runsInTree(key string) api.Issue {
	r.t.Helper()
	got := r.waitFor(key+" planning on a slot of its own with its planner's claim and its own architect's", key, func(got api.Issue) bool {
		return planning(got) && got.Architect != nil && got.Slot != nil
	})
	architect := r.token(key, claim.RoleArchitect)
	testwait.Eventually(r.t, "the launch of "+string(architect), func() bool { return r.launched(architect) })
	if r.waiting(key) {
		r.t.Fatalf("%s is still in admission.waiting %v", key, r.state().Admission.Waiting)
	}
	r.note("read back: %s is in %s at generation %d on admission slot %d with its planner's claim %s and its own architect's claim %s, the fake runtime asked to launch %s, not in admission.waiting",
		key, got.Phase, got.Generation, got.Slot.Index, got.Workers[claim.RolePlanner].Claim.State, got.Architect.State, architect)
	return got
}

// waitsForASlot requires key, as GET /legion/v1/state shows it now, to be a child that has joined
// T and waits in admission.waiting for a slot of its own: admitted, holding no slot, with no
// architect's claim and no launch of one, since its architect starts only with its first phase.
func (r *childAdoptionLive) waitsForASlot(key string) {
	r.t.Helper()
	got := r.issue(key)
	if got.Phase != phase.Admitted || got.Slot != nil || got.Architect != nil || r.launched(r.token(key, claim.RoleArchitect)) || !r.waiting(key) {
		r.t.Fatalf("%s is %s, slot %v, architect %v, waiting %v: want it admitted in admission.waiting with no slot and no architect while every slot is held",
			key, got.Phase, got.Slot, got.Architect, r.waiting(key))
	}
	r.note("read back: %s is %s in admission.waiting %v, with no slot and no architect: every slot is held", key, got.Phase, r.state().Admission.Waiting)
}

// backlogAndFree is T's architect's own write of backlog on key, a child a step started that the
// route shows running in T (runsInTheArchitectsTree). The driver delivers the write's event as
// Dispatch would, with the architect's registered session as its actor. The daemon takes the
// write of the architect that owns key as it takes a person's move, so key leaves the workflow and
// the slot its first phase took is freed: the child waiting next in T takes it, or T itself once no
// child of it is open (R12), or it stands free for the next step.
func (r *childAdoptionLive) backlogAndFree(key string) {
	r.t.Helper()
	r.runsInTheArchitectsTree(key)
	r.board.mu.Lock()
	issue := r.board.issues[key]
	r.board.mu.Unlock()
	r.publishIssueBy(map[string]string{"kind": "session", "id": r.architect.session}, key, "backlog", issue.parent, issue.handed)
	r.note("drove %s's architect's own write of %s to backlog: an issue.updated envelope, actor %s", r.tree, key, r.architect.session)
	r.waitFor(key+" out of the workflow with its slot freed", key, func(got api.Issue) bool { return got.Phase == phase.Done && got.Slot == nil })
	r.note("read back: %s is at %s in backlog and holds no slot, admission.active %v", key, phase.Done, r.state().Admission.Active)
}

// statusWrites is every status write the daemon made to the Dispatch stand-in after the first
// since writes.
func (r *childAdoptionLive) statusWrites(since int) []liveDispatchWrite {
	var got []liveDispatchWrite
	for _, write := range r.board.writes()[since:] {
		if write.Status != "" {
			got = append(got, write)
		}
	}
	return got
}

// outboxMark is the newest outbox row id now: a row queued later has a greater id.
func (r *childAdoptionLive) outboxMark() int64 {
	r.t.Helper()
	var mark int64
	if err := r.st.Pool().QueryRow(context.Background(), "select coalesce(max(id), 0) from outbox").Scan(&mark); err != nil {
		r.t.Fatalf("read the outbox's newest row: %v", err)
	}
	return mark
}

// outboxRows counts key's outbox rows matching where, after mark.
func (r *childAdoptionLive) outboxRows(key string, mark int64, where string) int {
	r.t.Helper()
	var n int
	if err := r.st.Pool().QueryRow(context.Background(),
		"select count(*) from outbox where issue = $1 and id > $2 and "+where, key, mark).Scan(&n); err != nil {
		r.t.Fatalf("count the outbox rows of %s: %v", key, err)
	}
	return n
}

// key is this run's issue n.
func (r *childAdoptionLive) key(n int) string { return fmt.Sprintf("%s-%d", r.cfg.Project, n) }

// Step 1 (AC1). C, a labelled todo root with no parent, queues in admission while every slot is
// held. A person makes it a child of T, and Dispatch's event says so: C joins T, and T's architect
// is told. T, in planning, now has an open child, so it moves to awaiting_children and gives its
// slot back (dispatch://INFRA-3320 R9, R11): C takes that slot, while X and Y keep theirs, and
// plans under T's open gate with its own architect, which its first phase start starts in T, and
// keeps running there.
func (r *childAdoptionLive) queuedRootLeavesTheLine() {
	t := r.t
	c := r.key(3)
	r.publishIssue(c, "todo", "", true, false)
	r.note("drove %s labelled todo with no parent: a notifications.dispatch.issue.%s.issue.updated envelope", c, c)
	r.waitWaiting(c)
	r.publishIssue(c, "todo", r.tree, true, false)
	r.note("drove %s's re-parent under %s: an issue.updated envelope, status todo, parent %s", c, r.tree, r.tree)
	testwait.Eventually(t, "the daemon's record of "+c+" in the tree of "+r.tree, func() bool {
		recorded := r.recorded(c)
		return recorded != nil && recorded.Tree == r.tree
	})
	recorded := r.inTree(c, r.tree)
	r.note("read back: the daemon records %s in the tree of %s at generation %d, parent %s", c, recorded.Tree, recorded.Generation, *recorded.Parent)
	held := r.waitFor(r.tree+" in awaiting_children holding no slot", r.tree, func(got api.Issue) bool {
		return got.Phase == phase.AwaitingChildren && got.Slot == nil
	})
	r.note("read back: %s, with %s an open child of it, is in %s and holds no slot (dispatch://INFRA-3320 R9, R11)", r.tree, c, held.Phase)
	got := r.runsInTree(c)
	state := r.state()
	if active, want := slices.Sorted(slices.Values(state.Admission.Active)), slices.Sorted(slices.Values([]string{c, r.filler, r.spare})); !slices.Equal(active, want) {
		t.Fatalf("admission.active is %v, want %v: %s on the slot %s gave back, beside the slots of %s and %s", state.Admission.Active, want, c, r.tree, r.filler, r.spare)
	}
	r.note("read back: admission.active %v of cap %d: %s on the slot %s gave back, %s and %s still on theirs", state.Admission.Active, state.Admission.Cap, c, r.tree, r.filler, r.spare)
	if got.Generation != recorded.Generation {
		t.Fatalf("the state shows %s at generation %d and the record at %d", c, got.Generation, recorded.Generation)
	}
	deadline := time.Now().Add(liveSettle)
	for time.Now().Before(deadline) {
		if got := r.issue(c); got.Slot == nil || got.Architect == nil || r.waiting(c) {
			t.Fatalf("within %s of starting, %s lost its slot or its own architect's claim, or went back to the line: %+v", liveSettle, c, got)
		}
		time.Sleep(100 * time.Millisecond)
	}
	r.inTree(c, r.tree)
	r.note("read back over %s: %s kept its slot and its own architect's claim, stayed out of the line, and is still recorded in the tree of %s", liveSettle, c, r.tree)
	want := fmt.Sprintf("%s joined the tree of %s from the admission queue", c, r.tree)
	testwait.Eventually(t, "the child-status notice to the architect of "+r.tree, func() bool {
		return slices.ContainsFunc(r.architectNotices(r.tree, "child-status"), func(told listenerPublish) bool { return told.Payload == want })
	})
	r.note("read back: a child-status notice on %s's architect topic — %s", r.tree, want)
}

// Step 2 (AC2, todo). D, a labelled todo root, queues while every slot is held. Dispatch shows it
// as a child of T, but no event of the re-parent reaches the daemon. T's architect releases it: the
// release adopts D before it answers, so D is in T, waiting in the line for a slot of its own, with
// no further envelope, and the release wrote nothing to Dispatch. A person then moves Y to backlog,
// which frees Y's slot: D takes it and plans, its architect beside it. C, step 1's child, keeps
// running until step 4 ends, so T stays in awaiting_children through steps 2 to 4: the daemon's
// copy of Dispatch never shows D or E, step 4's child, under T, since no event of their re-parent
// reaches it and the stand-in answers the release's read at sequence 1, older than the event that
// put each in the copy (record.Store.PutDispatchIssue keeps the newer reading). With C gone first,
// T would come back and take the freed slot ahead of the child the step started (R12).
func (r *childAdoptionLive) releaseAdoptsFromTodo() {
	t := r.t
	d := r.key(4)
	r.publishIssue(d, "todo", "", true, false)
	r.note("drove %s labelled todo with no parent: an issue.updated envelope", d)
	r.waitWaiting(d)
	r.board.place(d, "todo", r.tree, true)
	r.note("the Dispatch stand-in shows %s todo under %s; no envelope of the re-parent is published", d, r.tree)
	writes := len(r.board.writes())
	status, failure := r.release(d)
	if status != http.StatusOK {
		t.Fatalf("release_children of %s = %d %s %s, want 200", d, status, failure.Code, failure.Error)
	}
	r.note("drove POST /legion/v1/waves/release {%s} by %s's architect: %d", d, r.tree, status)
	recorded := r.inTree(d, r.tree)
	r.note("read back as the release answered, before any envelope: the daemon records %s in the tree of %s at generation %d",
		d, recorded.Tree, recorded.Generation)
	r.waitsForASlot(d)
	if wrote := r.statusWrites(writes); len(wrote) != 0 {
		t.Fatalf("the release wrote %+v to Dispatch, want nothing: %s was already todo", wrote, d)
	}
	r.note("read back: the Dispatch stand-in took no status write")
	r.publishIssue(r.spare, "backlog", "", true, false)
	r.note("drove %s, the third slotted tree, to backlog: an issue.updated envelope", r.spare)
	r.waitFor(r.spare+"'s slot freed", r.spare, func(got api.Issue) bool { return got.Slot == nil })
	r.runsInTree(d)
}

// Step 3 (AC2, backlog). F, a labelled todo root, queues while every slot is held, then a person
// moves it to backlog, which takes it out of the line and lingers it. Dispatch shows it re-parented
// under T, still in backlog, with no event of that. T's architect releases it: before the release
// answers, F is in T, parked at done, and the release wrote todo to Dispatch. That write's own
// event puts F back in the line in T, waiting for a slot of its own; T's architect then moves D,
// step 2's child, to backlog, and F takes D's slot and runs in T.
func (r *childAdoptionLive) releaseAdoptsFromBacklog() {
	t := r.t
	f := r.key(5)
	r.publishIssue(f, "todo", "", true, false)
	r.note("drove %s labelled todo with no parent: an issue.updated envelope", f)
	r.waitWaiting(f)
	r.publishIssue(f, "backlog", "", true, false)
	r.note("drove %s to backlog: an issue.updated envelope", f)
	left := r.waitFor(f+" out of the line in backlog", f, func(got api.Issue) bool { return got.Status == "backlog" && got.Phase == phase.Done })
	if r.waiting(f) {
		t.Fatalf("%s is in admission.waiting in backlog", f)
	}
	if lingering := r.recorded(f); lingering.LingerUntil == nil {
		t.Fatalf("%s left the workflow without lingering", f)
	}
	r.note("read back: %s is %s, phase %s, out of admission.waiting, its record lingering", f, left.Status, left.Phase)
	r.board.place(f, "backlog", r.tree, true)
	r.note("the Dispatch stand-in shows %s backlog under %s; no envelope of the re-parent is published", f, r.tree)
	writes := len(r.board.writes())
	status, failure := r.release(f)
	if status != http.StatusOK {
		t.Fatalf("release_children of %s = %d %s %s, want 200", f, status, failure.Code, failure.Error)
	}
	r.note("drove POST /legion/v1/waves/release {%s} by %s's architect: %d", f, r.tree, status)
	recorded := r.inTree(f, r.tree)
	if recorded.Phase != phase.Done || recorded.LingerUntil != nil {
		t.Fatalf("the daemon records %s in %s (lingering %v) as the release answers, want parked at done with no linger", f, recorded.Phase, recorded.LingerUntil)
	}
	r.note("read back as the release answered, before any envelope: the daemon records %s in the tree of %s at generation %d, phase %s, no linger",
		f, recorded.Tree, recorded.Generation, recorded.Phase)
	wrote := r.statusWrites(writes)
	if len(wrote) != 1 || wrote[0].Issue != f || wrote[0].Status != "todo" {
		t.Fatalf("the release wrote %+v to Dispatch, want the one todo of %s", wrote, f)
	}
	r.note("read back: the Dispatch stand-in took the release's PATCH of %s to todo", f)
	r.publishIssue(f, "todo", r.tree, true, true)
	r.note("drove that write's own event: an issue.updated envelope of %s, status todo, actor %s", f, dispatch.DaemonSession(f))
	r.waitFor(f+" back in the line in the tree of "+r.tree, f, func(got api.Issue) bool { return got.Phase == phase.Admitted })
	r.waitsForASlot(f)
	r.backlogAndFree(r.key(4))
	r.runsInTree(f)
	r.inTree(f, r.tree)
}

// Step 4 (AC3). E reaches INFRA-214's state: a labelled todo root, moved to backlog (which lingers
// it), its label taken off and moved back to todo, so admission readmits nothing. Dispatch shows it
// under T with no event of that. T's architect releases it inside its linger: E is in T, waiting in
// the line for a slot of its own until T's architect moves F, step 3's child, to backlog, and then
// planning on F's slot; once its old linger's deadline passes, the linger's close stops none of it.
// T's architect then moves E to backlog, and then C, step 1's child, so no child of T holds a slot
// when step 5 begins: with no child of it open, T comes back to planning on a slot
// (dispatch://INFRA-3320 R12), and T and X hold the only slots.
func (r *childAdoptionLive) releaseAdoptsInfra214State() {
	t := r.t
	e := r.key(6)
	r.publishIssue(e, "todo", "", true, false)
	r.note("drove %s labelled todo with no parent: an issue.updated envelope", e)
	r.waitWaiting(e)
	r.publishIssue(e, "backlog", "", true, false)
	r.note("drove %s to backlog: an issue.updated envelope", e)
	r.waitFor(e+" in backlog", e, func(got api.Issue) bool { return got.Status == "backlog" && got.Phase == phase.Done })
	lingering := r.recorded(e)
	if lingering.LingerUntil == nil {
		t.Fatalf("%s left the workflow without lingering", e)
	}
	deadline, generation := *lingering.LingerUntil, lingering.Generation
	r.note("read back: %s lingers at generation %d until %s", e, generation, deadline.Format(time.RFC3339Nano))
	r.publishIssue(e, "backlog", "", false, false)
	r.publishIssue(e, "todo", "", false, false)
	r.note("drove %s's label off, then %s back to todo with no label: two issue.updated envelopes", e, e)
	r.waitFor(e+" todo without the label", e, func(got api.Issue) bool { return got.Status == "todo" })
	if got := r.issue(e); got.Phase != phase.Done || r.waiting(e) {
		t.Fatalf("%s is in %s (waiting %v) after its unlabelled todo, want done and out of the line, as INFRA-214 stood", e, got.Phase, r.waiting(e))
	}
	r.note("read back: %s is todo, phase done, not in admission.waiting — INFRA-214's state", e)
	r.board.place(e, "todo", r.tree, false)
	r.note("the Dispatch stand-in shows %s todo under %s; no envelope of the re-parent is published", e, r.tree)
	mark := r.outboxMark()
	status, failure := r.release(e)
	if status != http.StatusOK {
		t.Fatalf("release_children of %s = %d %s %s, want 200", e, status, failure.Code, failure.Error)
	}
	released := time.Now()
	if !released.Before(deadline) {
		t.Fatalf("the release came at %s, past %s's linger deadline %s: raise childAdoptionLinger", released.Format(time.RFC3339Nano), e, deadline.Format(time.RFC3339Nano))
	}
	r.note("drove POST /legion/v1/waves/release {%s} by %s's architect inside its linger: %d", e, r.tree, status)
	recorded := r.inTree(e, r.tree)
	r.note("read back as the release answered: the daemon records %s in the tree of %s at generation %d", e, recorded.Tree, recorded.Generation)
	r.waitsForASlot(e)
	r.backlogAndFree(r.key(5))
	adopted := r.runsInTree(e)

	time.Sleep(time.Until(deadline.Add(childAdoptionOutboxPoll)))
	testwait.Eventually(t, "the old linger's close of "+e+" run", func() bool { return r.outboxRows(e, 0, "kind = 'linger_close'") == 0 })
	r.note("read back past the old deadline plus %s: no linger_close row of %s is left in the outbox — the old linger's close ran", childAdoptionOutboxPoll, e)
	got := r.issue(e)
	if !planning(got) || got.Generation != adopted.Generation {
		t.Fatalf("after its old linger's deadline %s is in %s at generation %d with workers %v, want planning at %d with its planner", e, got.Phase, got.Generation, got.Workers, adopted.Generation)
	}
	if again := r.inTree(e, r.tree); again.Generation != recorded.Generation || again.LingerUntil != nil {
		t.Fatalf("after its old linger's deadline the daemon records %s at generation %d, lingering %v; want generation %d, no linger", e, again.Generation, again.LingerUntil, recorded.Generation)
	}
	r.note("read back: %s is still in planning at generation %d with its planner's claim %s, in the tree of %s", e, got.Generation, got.Workers[claim.RolePlanner].Claim.State, r.tree)
	if closes := r.outboxRows(e, mark, "kind = 'supervise' and payload->>'op' = 'tree_close'"); closes != 0 {
		t.Fatalf("the outbox holds %d tree_close rows of %s queued after the release, want none", closes, e)
	}
	if removals := r.outboxRows(e, mark, "kind = 'workspace_remove'"); removals != 0 {
		t.Fatalf("the outbox holds %d workspace_remove rows of %s queued after the release, want none", removals, e)
	}
	r.note("read back: the outbox holds no tree_close supervise row and no workspace_remove row of %s queued after the release (rows past id %d)", e, mark)
	if stops := r.stopped(e); len(stops) != 0 {
		t.Fatalf("the fake runtime was asked %v of %s, want nothing stopped", stops, e)
	}
	r.note("read back: the fake runtime was asked to suspend, release or clean up nothing of %s", e)
	r.backlogAndFree(e)
	r.backlogAndFree(r.key(3))
	back := r.waitFor(r.tree+" back in planning on a slot, with no child of it open", r.tree, func(got api.Issue) bool {
		return got.Phase == phase.Planning && got.Slot != nil
	})
	r.note("read back: with no child of it open, %s is back in %s on admission slot %d (dispatch://INFRA-3320 R12)", r.tree, back.Phase, back.Slot.Index)
}

// Step 5 (D2). P is a child of T on Dispatch alone, in backlog, never released and never recorded.
// H, a labelled todo issue under P, is recorded as a root of its own, but waits in no line: T, a
// live root, is on its Dispatch chain. X then leaves, freeing a second slot, and H still takes no
// slot and no architect. T's architect releases H: it joins T and plans on a slot of its own, and
// T's architect then moves it to backlog.
func (r *childAdoptionLive) heldUnderAnUnreleasedChild() {
	t := r.t
	p, h := r.key(7), r.key(8)
	r.board.place(p, "backlog", r.tree, false)
	r.note("the Dispatch stand-in shows %s backlog under %s; the daemon has no event of it", p, r.tree)
	r.publishIssue(h, "todo", p, true, false)
	r.note("drove %s labelled todo under %s: an issue.updated envelope", h, p)
	testwait.Eventually(t, "the daemon's record of "+h, func() bool { return r.recorded(h) != nil })
	if recorded := r.recorded(h); recorded.Tree != h {
		t.Fatalf("the daemon records %s in the tree of %s, want a root of its own until a release", h, recorded.Tree)
	}
	held := func(when string) {
		t.Helper()
		got := r.issue(h)
		if r.waiting(h) || got.Slot != nil || got.Architect != nil || r.launched(r.token(h, claim.RoleArchitect)) {
			t.Fatalf("%s, %s is waiting %v, slot %v, architect %v: want out of the line with no slot and no architect", when, h, r.waiting(h), got.Slot, got.Architect)
		}
	}
	held("recorded")
	r.note("read back: the daemon records %s as a root of its own, and it is not in admission.waiting %v, with no slot and no architect", h, r.state().Admission.Waiting)

	r.publishIssue(r.filler, "backlog", "", true, false)
	r.note("drove %s, the second slotted tree, to backlog: an issue.updated envelope", r.filler)
	r.waitFor(r.filler+"'s slot freed", r.filler, func(got api.Issue) bool { return got.Slot == nil })
	deadline := time.Now().Add(liveSettle)
	for time.Now().Before(deadline) {
		held("with a slot free")
		time.Sleep(100 * time.Millisecond)
	}
	state := r.state()
	if !slices.Equal(state.Admission.Active, []string{r.tree}) {
		t.Fatalf("admission.active is %v, want %s's slot alone", state.Admission.Active, r.tree)
	}
	r.note("read back over %s: admission.active %v of cap %d, admission.waiting %v, and %s holds no slot and no architect",
		liveSettle, state.Admission.Active, state.Admission.Cap, state.Admission.Waiting, h)

	status, failure := r.release(h)
	if status != http.StatusOK {
		t.Fatalf("release_children of %s = %d %s %s, want 200", h, status, failure.Code, failure.Error)
	}
	r.note("drove POST /legion/v1/waves/release {%s} by %s's architect: %d", h, r.tree, status)
	recorded := r.inTree(h, r.tree)
	r.note("read back as the release answered: the daemon records %s in the tree of %s at generation %d, parent %s", h, recorded.Tree, recorded.Generation, *recorded.Parent)
	r.runsInTree(h)
	r.backlogAndFree(h)
}

// Step 6 (a held root's tree is live). P3 is a child of T on Dispatch alone, in backlog, never
// released and never recorded. H3, a labelled todo issue under P3, is recorded as a root of its own
// and held out of the line under T. K3, a labelled todo issue under H3, is recorded in H3's tree,
// which is live while H3 is held, and waits with it: with two slots standing free, neither takes a
// slot or an architect. T's architect's release of K3 alone is refused 409 CHILD_IN_OTHER_TREE,
// naming K3 and H3, and changes nothing. T's architect then releases H3: H3 joins T, and K3 moves
// with it. K3 plans on one of the two free slots, while H3, whose own child is open, waits out of
// the line with no slot and no architect, as every parent waits for its open children (admit's
// children first). Once T's architect moves K3 to backlog, H3 plans on a slot of its own, and T's
// architect moves it to backlog too.
func (r *childAdoptionLive) childOfAnAncestryHeldRootWaitsWithIt() {
	t := r.t
	p, h, k := r.key(13), r.key(14), r.key(15)
	r.board.place(p, "backlog", r.tree, false)
	r.note("the Dispatch stand-in shows %s backlog under %s; the daemon has no event of it", p, r.tree)
	r.publishIssue(h, "todo", p, true, false)
	r.note("drove %s labelled todo under %s: an issue.updated envelope", h, p)
	r.recordedAsAncestryHeld(h)
	r.publishIssue(k, "todo", h, true, false)
	r.note("drove %s labelled todo under %s: an issue.updated envelope", k, h)
	testwait.Eventually(t, "the daemon's record of "+k, func() bool { return r.recorded(k) != nil })
	recorded := r.inTree(k, h)
	r.note("read back: the daemon records %s in the tree of %s, parent %s", k, recorded.Tree, *recorded.Parent)
	r.ancestryHeldWithASlotFree(h, k)
	r.refusedInOtherTree(k, h)

	status, failure := r.release(h)
	if status != http.StatusOK {
		t.Fatalf("release_children of %s = %d %s %s, want 200", h, status, failure.Code, failure.Error)
	}
	r.note("drove POST /legion/v1/waves/release {%s} by %s's architect: %d", h, r.tree, status)
	for _, key := range []string{h, k} {
		recorded := r.inTree(key, r.tree)
		r.note("read back as the release answered: the daemon records %s in the tree of %s at generation %d, parent %s", key, recorded.Tree, recorded.Generation, *recorded.Parent)
	}
	r.runsInTree(k)
	if got := r.issue(h); got.Phase != phase.Admitted || got.Slot != nil || got.Architect != nil || r.waiting(h) || r.launched(r.token(h, claim.RoleArchitect)) {
		t.Fatalf("%s is %s, slot %v, architect %v, waiting %v while its child %s runs: want it admitted out of the line with no slot and no architect, waiting for its open child",
			h, got.Phase, got.Slot, got.Architect, r.waiting(h), k)
	}
	r.note("read back: %s is %s, out of admission.waiting, with no slot and no architect, while its own child %s runs", h, phase.Admitted, k)
	r.backlogAndFree(k)
	r.runsInTree(h)
	r.backlogAndFree(h)
}

// Step 7 (held past a parked root). Q6 is recorded as a root of its own, parked in backlog, and
// Dispatch shows it in backlog under T. P6, on Dispatch alone, is in backlog under Q6, never
// released and never recorded. R6, a labelled todo issue under P6, is held out of the line under T,
// the live root its chain reaches past Q6, whose own tree is not live, while two slots stand free.
// T's architect releases R6: it joins T and plans on a slot of its own, and T's architect then
// moves it to backlog.
func (r *childAdoptionLive) ancestryHeldPastAParkedRootOnItsChain() {
	q, p, h := r.key(21), r.key(22), r.key(23)
	ctx := context.Background()
	r.board.place(q, "backlog", r.tree, true)
	r.write(fmt.Sprintf("%s, a root of its own parked in backlog", q), func(tx pgx.Tx) error {
		return r.records.PutIssue(ctx, tx, record.Issue{
			Key: q, Repo: liveRepo, DefaultBranch: "main", GitHubRepo: liveRepo, Tree: q, Project: r.cfg.Project,
			Title: q, Phase: phase.Done, Generation: 1, Status: "backlog", DispatchStatus: "backlog", Rank: "E",
			LastDispatchSeq: r.seq, HandedOver: true,
		})
	})
	r.inTree(q, q)
	r.note("the Dispatch stand-in shows %s backlog under %s; the daemon records it with no parent and has no event of the re-parent", q, r.tree)
	r.board.place(p, "backlog", q, false)
	r.note("the Dispatch stand-in shows %s backlog under %s, under %s; the daemon has no event of %s", p, q, r.tree, p)
	r.publishIssue(h, "todo", p, true, false)
	r.note("drove %s labelled todo under %s: an issue.updated envelope", h, p)
	testwait.Eventually(r.t, "the daemon's record of "+h, func() bool { return r.recorded(h) != nil })
	r.ancestryHeldWithASlotFree(h)
	r.recordedAsAncestryHeld(h)

	status, failure := r.release(h)
	if status != http.StatusOK {
		r.t.Fatalf("release_children of %s = %d %s %s, want 200", h, status, failure.Code, failure.Error)
	}
	r.note("drove POST /legion/v1/waves/release {%s} by %s's architect: %d", h, r.tree, status)
	recorded := r.inTree(h, r.tree)
	r.note("read back as the release answered: the daemon records %s in the tree of %s at generation %d, parent %s", h, recorded.Tree, recorded.Generation, *recorded.Parent)
	r.runsInTree(h)
	r.backlogAndFree(h)
}

// Step 8 (D2, the parent moved). P2 is a child of T on Dispatch alone, in backlog, never released
// and never recorded. H2, a labelled todo issue under P2, is recorded as a root of its own and held
// out of the line under T while two slots stand free. A person then moves P2 to no parent, and
// Dispatch's event of P2 says so: P2 stays unrecorded, and H2, a labelled todo root under no live
// tree, queues as its own root again and takes a free slot and an architect of its own, as any
// promoted root does.
func (r *childAdoptionLive) ancestryHeldRootQueuesOnceItsParentLeaves() {
	t := r.t
	p, h := r.key(9), r.key(10)
	r.board.place(p, "backlog", r.tree, false)
	r.note("the Dispatch stand-in shows %s backlog under %s; the daemon has no event of it", p, r.tree)
	r.publishIssue(h, "todo", p, true, false)
	r.note("drove %s labelled todo under %s: an issue.updated envelope", h, p)
	r.recordedAsAncestryHeld(h)
	r.ancestryHeldWithASlotFree(h)

	r.publishIssue(p, "backlog", "", false, false)
	r.note("drove %s's move to no parent: the Dispatch stand-in shows it backlog with no parent, and its own issue.updated envelope, status backlog, no parent", p)
	r.takesTheFreeSlot(h)
	if r.recorded(p) != nil {
		t.Fatalf("the daemon records %s, want it unrecorded: it was never released", p)
	}
	r.note("read back: the daemon records no %s", p)
}

// Step 9 (a root that ran). H2 moves to backlog, freeing its slot. R ran as a tree of its own: the
// store holds a tree lifecycle under its key, as R's promotion would have opened. P4 is a child of
// T on Dispatch alone, in backlog, never released and never recorded. R, labelled todo under P4, is
// not held under T, which could never release it into its tree: it queues as its own root and
// takes a free slot and an architect of its own.
func (r *childAdoptionLive) aRootThatRanKeepsQueueing() {
	p, root := r.key(16), r.key(17)
	r.frees(r.key(10), r.key(9), "the root step 8 slotted")
	if _, err := r.st.OpenTreeLifecycle(context.Background(), r.project, root, treelifecycle.AuthorityWorkflow); err != nil {
		r.t.Fatalf("open the lifecycle of %s: %v", root, err)
	}
	r.note("seeded: a tree lifecycle under %s, opened by the workflow as a promotion opens one; the daemon records no %s", root, root)
	r.board.place(p, "backlog", r.tree, false)
	r.note("the Dispatch stand-in shows %s backlog under %s; the daemon has no event of it", p, r.tree)
	r.publishIssue(root, "todo", p, true, false)
	r.note("drove %s labelled todo under %s: an issue.updated envelope", root, p)
	r.takesTheFreeSlot(root)
}

// Step 10 (a recorded ancestor moved). R moves to backlog, freeing its slot. Q is a member of T,
// parked in backlog. P5, on Dispatch alone, is in backlog under Q, never released and never
// recorded. H5, a labelled todo issue under P5, is held out of the line under T, the root its
// chain reaches through Q, while two slots stand free. A person then moves Q to no parent, and
// Dispatch's event of Q says so: though the daemon records Q, the event reads H5's chain again, and
// H5 queues as its own root and takes a free slot and an architect of its own.
func (r *childAdoptionLive) ancestryHeldRootQueuesOnceARecordedAncestorLeaves() {
	q, p, h := r.key(18), r.key(19), r.key(20)
	r.frees(r.key(17), r.key(16), "the root step 9 slotted")
	ctx := context.Background()
	tree := r.tree
	r.board.place(q, "backlog", tree, false)
	r.write(fmt.Sprintf("%s, a member of the tree of %s parked in backlog", q, tree), func(tx pgx.Tx) error {
		return r.records.PutIssue(ctx, tx, record.Issue{
			Key: q, Repo: liveRepo, DefaultBranch: "main", GitHubRepo: liveRepo, Tree: tree, Project: r.cfg.Project,
			Title: q, Parent: &tree, Phase: phase.Done, Generation: 1, Status: "backlog", DispatchStatus: "backlog", Rank: "D",
			LastDispatchSeq: r.seq,
		})
	})
	r.inTree(q, tree)
	r.board.place(p, "backlog", q, false)
	r.note("the Dispatch stand-in shows %s backlog under %s, under %s; the daemon has no event of %s", p, q, tree, p)
	r.publishIssue(h, "todo", p, true, false)
	r.note("drove %s labelled todo under %s: an issue.updated envelope", h, p)
	r.recordedAsAncestryHeld(h)
	r.ancestryHeldWithASlotFree(h)

	r.publishIssue(q, "backlog", "", false, false)
	r.note("drove %s's move to no parent: the Dispatch stand-in shows it backlog with no parent, and its own issue.updated envelope, status backlog, no parent", q)
	r.takesTheFreeSlot(h)
	if r.recorded(p) != nil {
		r.t.Fatalf("the daemon records %s, want it unrecorded: it was never released", p)
	}
	r.note("read back: the daemon records no %s", p)
}

// recordedAsAncestryHeld waits for the daemon's record of key and requires it a root of its own held under
// T: its tree its own, T on the Dispatch chain it records (Ancestry).
func (r *childAdoptionLive) recordedAsAncestryHeld(key string) {
	r.t.Helper()
	testwait.Eventually(r.t, "the daemon's record of "+key, func() bool { return r.recorded(key) != nil })
	recorded := r.recorded(key)
	if recorded.Tree != key || !slices.Contains(recorded.Ancestry, r.tree) {
		r.t.Fatalf("the daemon records %s in the tree of %s with Dispatch chain %q, want a root of its own held under %s", key, recorded.Tree, recorded.Ancestry, r.tree)
	}
	r.note("read back: the daemon records %s as a root of its own, its Dispatch chain %v", key, recorded.Ancestry)
}

// ancestryHeldWithASlotFree requires each of keys, over liveSettle, out of admission.waiting with
// no slot, no architect and no launch of an architect of its own, while the cap's other slots
// stand free: admission.active is T's slot alone.
func (r *childAdoptionLive) ancestryHeldWithASlotFree(keys ...string) {
	t := r.t
	t.Helper()
	deadline := time.Now().Add(liveSettle)
	for time.Now().Before(deadline) {
		for _, key := range keys {
			got := r.issue(key)
			if r.waiting(key) || got.Slot != nil || got.Architect != nil || r.launched(r.token(key, claim.RoleArchitect)) {
				t.Fatalf("held under %s, %s is waiting %v, slot %v, architect %v: want out of the line with no slot and no architect", r.tree, key, r.waiting(key), got.Slot, got.Architect)
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	state := r.state()
	if !slices.Equal(state.Admission.Active, []string{r.tree}) || state.Admission.Cap != childAdoptionCap {
		t.Fatalf("admission.active is %v of cap %d, want %s's slot alone of %d, so a slot stands free", state.Admission.Active, state.Admission.Cap, r.tree, childAdoptionCap)
	}
	r.note("read back over %s: admission.active %v of cap %d, admission.waiting %v, and %s: no slot, no architect, no launch of one",
		liveSettle, state.Admission.Active, state.Admission.Cap, state.Admission.Waiting, strings.Join(keys, ", "))
}

// takesTheFreeSlot requires key, within the bounded wait, to hold a free slot with its
// architect's claim, the fake runtime asked to launch that architect, key in admission.active and
// out of admission.waiting, and the daemon's record of it a root of its own, T on no chain it records.
func (r *childAdoptionLive) takesTheFreeSlot(key string) {
	t := r.t
	t.Helper()
	architect := r.token(key, claim.RoleArchitect)
	got := r.waitFor(key+" in the free slot with an architect of its own", key, func(got api.Issue) bool {
		return got.Slot != nil && got.Architect != nil
	})
	testwait.Eventually(t, "the launch of "+string(architect), func() bool { return r.launched(architect) })
	state := r.state()
	if slices.Contains(state.Admission.Waiting, key) || !slices.Contains(state.Admission.Active, key) {
		t.Fatalf("%s holds slot %d, but admission.active is %v and admission.waiting %v: want it active and not waiting", key, got.Slot.Index, state.Admission.Active, state.Admission.Waiting)
	}
	r.note("read back: %s holds admission slot %d with its architect's claim %s, the fake runtime was asked to launch %s, admission.active %v, admission.waiting %v",
		key, got.Slot.Index, got.Architect.State, architect, state.Admission.Active, state.Admission.Waiting)
	recorded := r.recorded(key)
	if recorded.Tree != key || slices.Contains(recorded.Ancestry, r.tree) {
		t.Fatalf("the daemon records %s in the tree of %s with Dispatch chain %q, want its own tree with %s on no chain", key, recorded.Tree, recorded.Ancestry, r.tree)
	}
	r.note("read back: the daemon records %s in its own tree, its Dispatch chain %v, which holds no %s", key, recorded.Ancestry, r.tree)
}

// frees moves key, the root which says a previous step slotted, to backlog under parent by
// envelope, as a person's move from the Dispatch dashboard, and waits for its slot to be freed.
func (r *childAdoptionLive) frees(key, parent, which string) {
	r.t.Helper()
	r.publishIssue(key, "backlog", parent, true, false)
	r.note("drove %s, %s, to backlog: an issue.updated envelope", key, which)
	r.waitFor(key+"'s slot freed", key, func(got api.Issue) bool { return got.Slot == nil })
	r.note("read back: %s holds no slot, admission.active %v", key, r.state().Admission.Active)
}

// Step 11 (AC4). H5 moves to backlog, freeing its slot. U is a second live tree, holding a free slot,
// with G, a child parked in backlog. Dispatch shows G in backlog under T. T's architect's release
// of G is refused 409 CHILD_IN_OTHER_TREE, naming G and U, and changes nothing: G's record is as it
// was and nothing is written to Dispatch.
func (r *childAdoptionLive) releaseRefuses() {
	t := r.t
	u, g := r.key(11), r.key(12)
	r.frees(r.key(20), r.key(19), "the root step 10 slotted")
	ctx := context.Background()
	r.board.show(u, "in_progress")
	r.write(fmt.Sprintf("%s, a second tree holding a free slot, and %s, its child parked in backlog", u, g), func(tx pgx.Tx) error {
		if err := r.records.PutIssue(ctx, tx, record.Issue{
			Key: u, Repo: liveRepo, DefaultBranch: "main", GitHubRepo: liveRepo, Tree: u, Project: r.cfg.Project,
			Title: u, Phase: phase.Planning, Generation: 1, Status: "in_progress", DispatchStatus: "in_progress", Rank: "B",
			LastDispatchSeq: r.seq, HandedOver: true,
		}); err != nil {
			return err
		}
		if err := r.admit(ctx, tx, u); err != nil {
			return err
		}
		return r.records.PutIssue(ctx, tx, record.Issue{
			Key: g, Repo: liveRepo, DefaultBranch: "main", GitHubRepo: liveRepo, Tree: u, Project: r.cfg.Project,
			Title: g, Parent: &u, Phase: phase.Done, Generation: 1, Status: "backlog", DispatchStatus: "backlog", Rank: "C",
			LastDispatchSeq: r.seq,
		})
	})
	if _, err := r.st.OpenTreeLifecycle(ctx, r.project, u, treelifecycle.AuthorityWorkflow); err != nil {
		t.Fatalf("open the lifecycle of %s: %v", u, err)
	}
	r.inTree(g, u)
	if got := r.issue(u); got.Slot == nil {
		t.Fatalf("%s holds no slot", u)
	}
	r.board.place(g, "backlog", r.tree, false)
	r.note("the Dispatch stand-in shows %s backlog under %s", g, r.tree)
	r.refusedInOtherTree(g, u)
}

// refusedInOtherTree requires T's architect's release of key alone, which the daemon records in the
// tree of other, to answer 409 CHILD_IN_OTHER_TREE naming key and other, and to change nothing:
// key's record as it was (its tree, parent, phase, status, generation and sequence) and no status
// write, a PATCH, taken by the Dispatch stand-in.
func (r *childAdoptionLive) refusedInOtherTree(key, other string) {
	t := r.t
	t.Helper()
	before := r.inTree(key, other)
	writes := len(r.board.writes())
	status, failure := r.release(key)
	if status != http.StatusConflict || failure.Code != "CHILD_IN_OTHER_TREE" {
		t.Fatalf("release_children of %s = %d %s %s, want 409 CHILD_IN_OTHER_TREE", key, status, failure.Code, failure.Error)
	}
	for _, want := range []string{key, other} {
		if !strings.Contains(failure.Error, want) {
			t.Fatalf("the refusal %q does not name %s", failure.Error, want)
		}
	}
	r.note("drove POST /legion/v1/waves/release {%s} by %s's architect: %d %s — %s", key, r.tree, status, failure.Code, failure.Error)
	after := r.inTree(key, other)
	if after.Generation != before.Generation || after.Phase != before.Phase || after.Status != before.Status ||
		before.Parent == nil || after.Parent == nil || *after.Parent != *before.Parent || after.LastDispatchSeq != before.LastDispatchSeq {
		t.Fatalf("the refused release changed %s's record from %+v to %+v", key, before, after)
	}
	r.note("read back: the daemon records %s as before — the tree of %s, parent %s, phase %s, status %s, generation %d",
		key, after.Tree, *after.Parent, after.Phase, after.Status, after.Generation)
	if wrote := r.statusWrites(writes); len(wrote) != 0 {
		t.Fatalf("the refused release wrote %+v to Dispatch, want nothing", wrote)
	}
	r.note("read back: the Dispatch stand-in took no status write")
}

// publishIssue publishes Dispatch's issue.updated event of key at status under parent ("" for
// none), labelled for Legion when handed, as a person's move from the Dispatch dashboard makes one
// — or, when daemon, as the echo of the daemon's own write — on the next sequence (publishIssueBy).
func (r *childAdoptionLive) publishIssue(key, status, parent string, handed, daemon bool) {
	r.t.Helper()
	actor := map[string]string{"kind": "user", "id": "operator"}
	if daemon {
		actor = map[string]string{"kind": "session", "id": dispatch.DaemonSession(key)}
	}
	r.publishIssueBy(actor, key, status, parent, handed)
}

// publishIssueBy is publishIssue with the event's actor given: a session's own write carries
// {"kind": "session", "id": <its session>}. The event stands for a write already on Dispatch's
// board, so the board shows it first.
func (r *childAdoptionLive) publishIssueBy(actor map[string]string, key, status, parent string, handed bool) {
	r.t.Helper()
	r.board.place(key, status, parent, handed)
	r.seq++
	var parentKey any
	if parent != "" {
		parentKey = parent
	}
	payload, err := json.Marshal(map[string]any{
		"id": r.seq, "issue_key": key, "project": r.cfg.Project, "seq": r.seq, "type": "issue.updated",
		"actor": actor, "notify": true, "created_at": time.Now().UTC().Format(time.RFC3339Nano),
		"payload": map[string]any{
			"key": key, "status": status, "title": key, "parent": parentKey, "rank": "M",
			"labels": liveDispatchLabels(handed), "last_seq": r.seq, "project": r.cfg.Project, "resolved_repo": liveRepo,
		},
	})
	if err != nil {
		r.t.Fatalf("encode the Dispatch event: %v", err)
	}
	r.publish("notifications.dispatch.issue."+key+".issue.updated", "dispatch", fmt.Sprintf("%s-%s-%d", key, status, r.seq), string(payload))
}

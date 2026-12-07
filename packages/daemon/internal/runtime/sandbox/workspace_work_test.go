package sandbox

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// The workspace read is asked of the shim of the named role, over that claim's connection, and
// only where the claim's recorded process runs in the issue's own running pod: a claim with no
// process, one whose recorded pod is not the running one, and one with no connection are each a
// refusal naming why, never an answer of no work, and no shim is asked. The answer the shim gives
// is the runtime's, asked within the runtime's slow-command budget (Options.SlowCommandTimeout).
func TestWorkspaceWorkAsksTheRoleOfTheRunningPod(t *testing.T) {
	t.Parallel()
	g := newRig(t, nil)
	loc := g.spawn(workerSpec(t))
	stale := sandboxLocator(workerToken, "uid-pod-stale")
	stored := func(locator *runtime.Locator) {
		g.store.mu.Lock()
		defer g.store.mu.Unlock()
		g.store.claims = []supervise.Claim{{
			Token: workerToken, Project: testProject, Tree: testTree, Issue: testTree, Role: claim.RoleTester, Locator: locator,
		}}
	}
	conn := fake.NewConn()
	want := runtime.WorkspaceWork{Head: strings.Repeat("a", 40), Changed: true, Commits: []string{strings.Repeat("b", 40)}, Count: 1}
	conn.SetWorkspaceWork(want)

	for _, refusal := range []struct {
		name     string
		locator  *runtime.Locator
		register bool
		says     string
	}{
		{name: "a claim with no process", locator: nil, register: true, says: "holds no role process to read it"},
		{name: "a claim whose recorded pod is not the running one", locator: &stale, register: true, says: "is not in its running issue pod"},
		{name: "a claim with no connection", locator: &loc, register: false, says: "has no connection to ask over"},
	} {
		t.Run(refusal.name, func(t *testing.T) {
			stored(refusal.locator)
			g.conns.Remove(workerToken)
			if refusal.register {
				g.conns.Register(workerToken, conn)
			}
			got, err := g.r.WorkspaceWork(g.ctx, testTree, claim.RoleTester, nil)
			if err == nil || !strings.Contains(err.Error(), refusal.says) {
				t.Fatalf("WorkspaceWork = %+v, %v; want a refusal saying %q", got, err, refusal.says)
			}
			if reads := conn.WorkspaceWorkReads(); len(reads) != 0 {
				t.Fatalf("the shim was asked %+v for a claim the runtime refuses", reads)
			}
		})
	}

	stored(&loc)
	g.conns.Register(workerToken, conn)
	got, err := g.r.WorkspaceWork(g.ctx, testTree, claim.RoleTester, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Head != want.Head || got.Changed != want.Changed || !slices.Equal(got.Commits, want.Commits) || got.Count != want.Count {
		t.Fatalf("WorkspaceWork = %+v, want the shim's reading %+v", got, want)
	}
	reads := conn.WorkspaceWorkReads()
	if len(reads) != 1 || reads[0].Issue != testTree || reads[0].Timeout != testSlowCommandTimeout {
		t.Fatalf("the shim was asked %+v, want one read of %s within %v, the runtime's SlowCommandTimeout", reads, testTree, testSlowCommandTimeout)
	}
}

// The reviewer works in a clone of its own (workspace.ReviewLocation), and a role's shim reads the
// workspace its LEGION_WORKSPACE names, so the reviewer's shim cannot see the working copy or the
// local commits of the issue workspace that every other role shares. A read of that workspace
// through the reviewer — the idle release's and a left pod's close in reviewing, whose phase
// worker is the reviewer, and a pod round's through a reviewer's process — is made by the launcher
// of the pod the reviewer's process runs in, which reads the issue workspace
// (launcherWorkspaceWork). Here the tester left a change in the issue's working copy and the
// reviewer's own clone is clean: the read through the reviewer finds the change and names the
// reviewer's pod, so a release that reads it declines, and the reviewer's shim is asked nothing.
// The control is the read through the tester, which the tester's own shim makes.
func TestAReadThroughTheReviewerIsItsPodLauncherReadOfTheIssueWorkspace(t *testing.T) {
	t.Parallel()
	issueHead, cloneHead := strings.Repeat("a", 40), strings.Repeat("c", 40)
	g := newRig(t, nil, withWorkspaceRead(shimwire.WorkspaceWorkResult{OK: true, Head: issueHead, Changed: true}))
	tester := g.spawn(workerSpec(t))
	reviewer := g.spawn(testSpec(t, otherToken, claim.RoleReviewer, testTree))
	if reviewer.Sandbox.PodUID != tester.Sandbox.PodUID {
		t.Fatalf("the reviewer runs in pod %s and the tester in %s, want the issue's one pod", reviewer.Sandbox.PodUID, tester.Sandbox.PodUID)
	}
	g.store.mu.Lock()
	g.store.claims = []supervise.Claim{
		{Token: workerToken, Project: testProject, Tree: testTree, Issue: testTree, Role: claim.RoleTester, Locator: &tester},
		{Token: otherToken, Project: testProject, Tree: testTree, Issue: testTree, Role: claim.RoleReviewer, Locator: &reviewer},
	}
	g.store.mu.Unlock()
	clone, shared := fake.NewConn(), fake.NewConn()
	clone.SetWorkspaceWork(runtime.WorkspaceWork{Head: cloneHead})
	shared.SetWorkspaceWork(runtime.WorkspaceWork{Head: issueHead, Changed: true})
	g.conns.Register(otherToken, clone)
	g.conns.Register(workerToken, shared)

	work, err := g.r.WorkspaceWork(g.ctx, testTree, claim.RoleReviewer, nil)
	if err != nil {
		t.Fatalf("the read through the reviewer: %v", err)
	}
	if !work.HoldsWork() || !work.Changed || work.Head != issueHead || work.PodUID != reviewer.Sandbox.PodUID {
		t.Fatalf("the read through the reviewer = %+v, want the tester's change in the issue workspace at %s, read in pod %s",
			work, issueHead, reviewer.Sandbox.PodUID)
	}
	if reads := clone.WorkspaceWorkReads(); len(reads) != 0 {
		t.Fatalf("the reviewer's shim, which reads only its own clone, was asked %+v", reads)
	}

	work, err = g.r.WorkspaceWork(g.ctx, testTree, claim.RoleTester, nil)
	if err != nil || !work.Changed || work.Head != issueHead {
		t.Fatalf("control: the read through the tester = %+v, %v; want its shim's reading of the change at %s", work, err, issueHead)
	}
	if reads := shared.WorkspaceWorkReads(); len(reads) != 1 {
		t.Fatalf("control: the tester's shim was asked %+v, want one read", reads)
	}
}

// A read through a role sends the merged heads it is given, which the reader leaves out with
// their ancestors: through the tester, in the frame its own shim is sent (fake.WorkspaceWorkRead,
// the stream's frame), and through the reviewer, in the frame the launcher of the reviewer's pod is
// sent (launcherWorkspaceWork). More heads than shimwire.MaxWorkspaceWorkMergedHeads is the read's
// error, the frame's own refusal, through either role, and neither the shim nor the launcher is
// sent a frame. Dropping the heads on either path fails this test.
func TestAReadThroughARoleSendsTheMergedHeadsItIsGiven(t *testing.T) {
	t.Parallel()
	issueHead := strings.Repeat("a", 40)
	g := newRig(t, nil, withWorkspaceRead(shimwire.WorkspaceWorkResult{OK: true, Head: issueHead, Changed: true}))
	tester := g.spawn(workerSpec(t))
	reviewer := g.spawn(testSpec(t, otherToken, claim.RoleReviewer, testTree))
	g.store.mu.Lock()
	g.store.claims = []supervise.Claim{
		{Token: workerToken, Project: testProject, Tree: testTree, Issue: testTree, Role: claim.RoleTester, Locator: &tester},
		{Token: otherToken, Project: testProject, Tree: testTree, Issue: testTree, Role: claim.RoleReviewer, Locator: &reviewer},
	}
	g.store.mu.Unlock()
	shim := fake.NewConn()
	shim.SetWorkspaceWork(runtime.WorkspaceWork{Head: issueHead, Changed: true})
	g.conns.Register(workerToken, shim)
	g.conns.Register(otherToken, fake.NewConn())
	heads := []string{strings.Repeat("b", 40), strings.Repeat("c", 40)}

	work, err := g.r.WorkspaceWork(g.ctx, testTree, claim.RoleTester, heads)
	if err != nil || !work.Changed {
		t.Fatalf("the read through the tester = %+v, %v; want its shim's change", work, err)
	}
	if reads := shim.WorkspaceWorkReads(); len(reads) != 1 || !slices.Equal(reads[0].MergedHeads, heads) {
		t.Fatalf("the tester's shim was asked %+v, want one read that carries the merged heads %q", reads, heads)
	}

	work, err = g.r.WorkspaceWork(g.ctx, testTree, claim.RoleReviewer, heads)
	if err != nil || !work.Changed || work.PodUID != reviewer.Sandbox.PodUID {
		t.Fatalf("the read through the reviewer = %+v, %v; want its pod's launcher's reading", work, err)
	}
	if sent := g.workspaceReadsSent(); len(sent) != 1 || !slices.Equal(sent[0].MergedHeads, heads) {
		t.Fatalf("the reviewer's pod's launcher was sent %+v, want one read that carries the merged heads %q", sent, heads)
	}

	over := headsOverTheBound()
	for _, role := range []claim.Role{claim.RoleTester, claim.RoleReviewer} {
		if work, err := g.r.WorkspaceWork(g.ctx, testTree, role, over); !errors.Is(err, shimwire.ErrMalformedFrame) || work.HoldsWork() {
			t.Fatalf("a read through the %s with %d merged heads = %+v, %v; want the frame's own refusal and no work", role, len(over), work, err)
		}
	}
	if reads, sent := shim.WorkspaceWorkReads(), g.workspaceReadsSent(); len(reads) != 1 || len(sent) != 1 {
		t.Fatalf("after the reads over the bound the shim was asked %d reads and the launcher sent %d, want the one each before", len(reads), len(sent))
	}
}

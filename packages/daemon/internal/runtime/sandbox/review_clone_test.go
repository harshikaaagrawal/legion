package sandbox

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

// A reviewer starts only in an issue pod at or above the contract floor: a pod a daemon below the
// floor made runs a role-init that makes no reviewer's own clone. A reviewer's launch that would
// keep such a pod is refused before anything of the pod is touched, with runtime.AwaitingPodRound
// naming the pod by the locator the reviewer's process in it would have had, so the supervisor
// waits for the pod's update round, which replaces it; the refusal names the contract the pod
// records and the floor. A tester's launch into the same pod keeps it, and a reviewer's launch
// into a pod recorded at the floor starts there.
func TestAReviewersLaunchIntoAPodBelowTheFloorWaitsForItsRound(t *testing.T) {
	t.Parallel()
	contracts := Contracts{Daemon: 240, Floor: 230, FirstFloor: 219}
	for _, tc := range []struct {
		recorded string
		refused  bool
	}{{"225", true}, {"230", false}} {
		t.Run("recorded at "+tc.recorded, func(t *testing.T) {
			t.Parallel()
			g, r2, loc := recordedAt(t, tc.recorded, contracts)
			g.clearActions()
			g.launcher(otherToken)
			reviewer := testSpec(t, otherToken, claim.RoleReviewer, testTree)
			started, err := r2.Spawn(g.ctx, reviewer)
			if !tc.refused {
				if err != nil || started.Sandbox.PodUID != loc.Sandbox.PodUID {
					t.Fatalf("the reviewer's launch into a pod at the floor = %+v, %v; want it started in pod %s", started, err, loc.Sandbox.PodUID)
				}
				return
			}
			var refusal *runtime.AwaitingPodRound
			if !errors.As(err, &refusal) || refusal.Pod.Sandbox.PodUID != loc.Sandbox.PodUID || refusal.Pod.Claim != otherToken {
				t.Fatalf("the reviewer's launch into a pod recorded at %s = %v, want a runtime.AwaitingPodRound naming the reviewer in pod %s", tc.recorded, err, loc.Sandbox.PodUID)
			}
			for _, want := range []string{"contract floor", "contract 225, below the floor 230", "its update round replaces it"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal %q does not say %q", err, want)
				}
			}
			if writes := g.writes(); len(writes) > 0 {
				t.Errorf("the refused launch wrote %+v, want nothing of the pod touched", writes)
			}
			tester := workerSpec(t)
			tester.Generation, tester.BootToken, tester.ResumeSessionFile = 2, "boot-tester-g2", resumeSession
			kept, err := r2.Resume(g.ctx, &loc, tester)
			if err != nil || kept.Sandbox.PodUID != loc.Sandbox.PodUID {
				t.Fatalf("the tester's launch into the pod below the floor = %+v, %v; want it kept, pod %s", kept, err, loc.Sandbox.PodUID)
			}
		})
	}
}

// A pod's reviewer is told its own clone and its own git (workspace/reviewgit.go): its
// LEGION_WORKSPACE is the reviewer's clone of the issue on the issue's volume
// (workspace.ReviewLocation), which its role-init makes from the pod's shared clone at the head
// the daemon gives it (workspace.ReviewHeadEnv, from the spec's ReviewHead), or, where the daemon
// gives none, at the issue's branch or else the default branch it is told
// (LEGION_DEFAULT_BRANCH); its git reads no global or system configuration, and, after the pairs
// every role's git reads, the fsmonitor off, the hooks at /dev/null, gc.auto=0 and
// maintenance.auto=false (workspace.ReviewGitConfig), which git takes since it reads them last.
// Every other role works in the issue's workspace and is told none of it, and a spec that names
// any of these is refused, as it is for every name the runtime sets.
func TestAPodReviewerIsToldItsOwnCloneAndGit(t *testing.T) {
	t.Parallel()
	r, err := configure(goldenOptions())
	if err != nil {
		t.Fatal(err)
	}
	const head = "0123456789abcdef0123456789abcdef01234567"
	reviewer := testSpec(t, otherToken, claim.RoleReviewer, testTree)
	reviewer.DefaultBranch = "release/v7"
	reviewer.ReviewHead = head
	env := map[string]string{}
	for _, entry := range r.mainEnvironment(launchOf(t, r, reviewer)) {
		env[entry.Name] = entry.Value
	}
	review, err := workspace.ReviewLocation(TreeRoot, reviewer.Repository, reviewer.Issue)
	if err != nil {
		t.Fatal(err)
	}
	pairs := slices.Concat(gitConfigPairs, workspace.ReviewGitConfig())
	want := map[string]string{
		"LEGION_WORKSPACE": review, "LEGION_DEFAULT_BRANCH": "release/v7", workspace.ReviewHeadEnv: head,
		"GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_COUNT": strconv.Itoa(len(pairs)),
	}
	for i, pair := range pairs {
		want["GIT_CONFIG_KEY_"+strconv.Itoa(i)], want["GIT_CONFIG_VALUE_"+strconv.Itoa(i)] = pair[0], pair[1]
	}
	for name, value := range want {
		if env[name] != value {
			t.Errorf("the reviewer's %s = %q, want %q", name, env[name], value)
		}
	}
	reviewer.ReviewHead = ""
	for _, entry := range r.mainEnvironment(launchOf(t, r, reviewer)) {
		if entry.Name == workspace.ReviewHeadEnv {
			t.Errorf("a reviewer given no head is told %s=%q", entry.Name, entry.Value)
		}
	}

	tester := workerSpec(t)
	tester.ReviewHead = head
	env = map[string]string{}
	for _, entry := range r.mainEnvironment(launchOf(t, r, tester)) {
		env[entry.Name] = entry.Value
	}
	located, err := workspace.Location(TreeRoot, tester.Repository, tester.Issue)
	if err != nil {
		t.Fatal(err)
	}
	if env["LEGION_WORKSPACE"] != located.Dir {
		t.Errorf("the tester's LEGION_WORKSPACE = %q, want the issue's workspace %s", env["LEGION_WORKSPACE"], located.Dir)
	}
	if env["GIT_CONFIG_COUNT"] != strconv.Itoa(len(gitConfigPairs)) {
		t.Errorf("the tester's GIT_CONFIG_COUNT = %q, want the %d pairs every role's git reads", env["GIT_CONFIG_COUNT"], len(gitConfigPairs))
	}
	for _, name := range []string{"LEGION_DEFAULT_BRANCH", workspace.ReviewHeadEnv, "GIT_CONFIG_GLOBAL", "GIT_CONFIG_NOSYSTEM"} {
		if value, told := env[name]; told {
			t.Errorf("the tester is told %s=%q, which is the reviewer's alone", name, value)
		}
	}

	for _, name := range []string{"LEGION_DEFAULT_BRANCH", workspace.ReviewHeadEnv, "GIT_CONFIG_GLOBAL", "GIT_CONFIG_NOSYSTEM", "GIT_CONFIG_KEY_" + strconv.Itoa(len(pairs)-1)} {
		spec := testSpec(t, otherToken, claim.RoleReviewer, testTree)
		spec.Env[name] = "x"
		if _, err := r.prepare(spec); err == nil || !strings.Contains(err.Error(), "Env sets "+name) {
			t.Errorf("prepare of a reviewer's spec that sets %s = %v, want a refusal naming it", name, err)
		}
	}
}

// A reviewer's relaunch in its pod (Resume over the process it records, as the machine's relaunch
// at the record's head makes one: supervise's ReviewHeadMoved) keeps the pod and starts the next
// generation with the head that relaunch's spec gives it, so that generation's role-init brings
// the reviewer's own clone there before its shim starts (internal/launcher's roleWorkspace). The
// head the first generation was told is not carried on.
func TestAReviewersRelaunchInItsPodIsToldTheNewHead(t *testing.T) {
	t.Parallel()
	g := newRig(t, nil)
	reviewer := testSpec(t, otherToken, claim.RoleReviewer, testTree)
	reviewer.ReviewHead = "1111111111111111111111111111111111111111"
	loc := g.spawn(reviewer)
	if got := startEnv(lastStart(t, g, otherToken))[workspace.ReviewHeadEnv]; got != reviewer.ReviewHead {
		t.Fatalf("the reviewer's first generation was told %s=%q, want %s", workspace.ReviewHeadEnv, got, reviewer.ReviewHead)
	}

	const moved = "2222222222222222222222222222222222222222"
	reviewer.Generation, reviewer.BootToken, reviewer.ResumeSessionFile, reviewer.ReviewHead = 2, "boot-reviewer-g2", resumeSession, moved
	relaunched, err := g.r.Resume(g.ctx, &loc, reviewer)
	if err != nil {
		t.Fatalf("Resume the reviewer at the moved head: %v", err)
	}
	if relaunched.Sandbox.PodUID != loc.Sandbox.PodUID {
		t.Fatalf("the reviewer's relaunch moved it from pod %s to %s, want its pod kept", loc.Sandbox.PodUID, relaunched.Sandbox.PodUID)
	}
	start := lastStart(t, g, otherToken)
	if got := startEnv(start)[workspace.ReviewHeadEnv]; start.Generation != 2 || got != moved {
		t.Fatalf("the reviewer's generation %d was told %s=%q, want generation 2 told %s", start.Generation, workspace.ReviewHeadEnv, got, moved)
	}
}

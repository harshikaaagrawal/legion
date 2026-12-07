package sandbox

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// R6 of #5285: the daemon asks an issue pod's launcher to read the workspace where
// no role process runs, and asks only a launcher whose hello said it reads one, since a launcher
// before it closes its connection on the frame (launchers.workspaceReader). Of a pod's two
// connected launchers, the one that said nothing is passed over, a launcher of another pod is never
// asked, and the one that said readsWorkspace is sent the read and its answer comes back to the
// request (ServeLauncher's workspace-work-result case).
func TestOnlyALauncherThatSaysItReadsAWorkspaceIsAskedToReadIt(t *testing.T) {
	t.Parallel()
	launchers := testLaunchers()
	serve := func(token claim.Token, hello shimwire.LauncherHello) (*launcherSession, net.Conn) {
		t.Helper()
		session := launchers.accept(token, testTree, time.Time{}, hello)
		server, peer := net.Pipe()
		t.Cleanup(func() { _ = server.Close(); _ = peer.Close() })
		go session.ServeLauncher(server, bufio.NewReader(server), shimwire.NewWriter(server))
		if err := shimwire.NewWriter(peer).WriteFrame(shimwire.LauncherState{}); err != nil {
			t.Fatalf("write the launcher's state: %v", err)
		}
		return session, peer
	}
	reader := claim.Token("legion-legion-legion-208-planner")
	serve(workerToken, shimwire.LauncherHello{PodUID: "pod-a", LauncherID: "older"})
	serve(claim.Token("legion-legion-legion-208-architect"), shimwire.LauncherHello{PodUID: "pod-b", LauncherID: "other-pod", ReadsWorkspace: true})
	session, peer := serve(reader, shimwire.LauncherHello{PodUID: "pod-a", LauncherID: "reader", ReadsWorkspace: true})

	// The launchers' state frames are read on ServeLauncher's goroutines; the wait ends at the test
	// binary's deadline, not at a span of its own the load of the tests beside it could use up.
	chosen := testwait.Until(t, "a launcher of pod-a that says it reads a workspace", func() (*launcherSession, bool) {
		s := launchers.workspaceReader(testTree, "pod-a")
		return s, s != nil
	})
	if chosen != session {
		t.Fatalf("the launcher asked to read pod-a's workspace = %v, want the one of pod-a that said it reads one (%s)", chosen, reader)
	}
	if none := launchers.workspaceReader(testTree, "pod-c"); none != nil {
		t.Fatalf("a pod with no launcher was given launcher %s to read through", none.token)
	}

	answered := make(chan error, 1)
	go func() {
		frames := shimwire.NewReader(bufio.NewReader(peer))
		line, err := frames.ReadLine()
		if err != nil {
			answered <- err
			return
		}
		frame, err := shimwire.Decode(line)
		if err != nil {
			answered <- err
			return
		}
		request, ok := frame.(shimwire.WorkspaceWork)
		if !ok {
			answered <- &unexpectedFrame{frame}
			return
		}
		answered <- shimwire.NewWriter(peer).WriteFrame(shimwire.WorkspaceWorkResult{ID: request.ID, OK: true,
			Head: "f2f134541b30dfa5160a5d1ce5e17b76c967c661", Count: 0})
	}()
	ctx := testwait.Context(t)
	answer, _, err := launchers.requestSession(ctx, chosen, shimwire.WorkspaceWork{ID: "read-1", Issue: testTree, TimeoutMs: 1000}, "read-1")
	if err != nil {
		t.Fatalf("the read through the launcher: %v", err)
	}
	if err := <-answered; err != nil {
		t.Fatalf("the launcher's side of the read: %v", err)
	}
	if result, ok := answer.(shimwire.WorkspaceWorkResult); !ok || !result.OK || result.ID != "read-1" {
		t.Fatalf("the answer = %#v, want the launcher's result of read-1", answer)
	}
}

// readThroughALauncher has the runtime read testTree's workspace through pod-a's one launcher that
// says it reads a workspace (Runtime.launcherWorkspaceWork), the launcher answering answer under
// the request's id. It returns the runtime's answer, the budget the request asked the launcher to
// read within, and the runtime's error.
func readThroughALauncher(t *testing.T, answer shimwire.WorkspaceWorkResult, allHeads bool) (runtime.WorkspaceWork, time.Duration, error) {
	t.Helper()
	launchers := testLaunchers()
	session := launchers.accept(claim.Token("legion-legion-legion-208-planner"), testTree, time.Time{},
		shimwire.LauncherHello{PodUID: "pod-a", LauncherID: "reader", ReadsWorkspace: true})
	server, peer := net.Pipe()
	t.Cleanup(func() { _ = server.Close(); _ = peer.Close() })
	go session.ServeLauncher(server, bufio.NewReader(server), shimwire.NewWriter(server))
	if err := shimwire.NewWriter(peer).WriteFrame(shimwire.LauncherState{}); err != nil {
		t.Fatalf("write the launcher's state: %v", err)
	}
	testwait.Eventually(t, "pod-a's launcher that reads a workspace", func() bool {
		return launchers.workspaceReader(testTree, "pod-a") != nil
	})
	answered := make(chan error, 1)
	asked := make(chan int, 1)
	go func() {
		line, err := shimwire.NewReader(bufio.NewReader(peer)).ReadLine()
		if err != nil {
			answered <- err
			return
		}
		frame, err := shimwire.Decode(line)
		if err != nil {
			answered <- err
			return
		}
		request, ok := frame.(shimwire.WorkspaceWork)
		if !ok {
			answered <- &unexpectedFrame{frame}
			return
		}
		if request.AllHeads != allHeads {
			t.Errorf("launcher was asked for allHeads=%t, want %t", request.AllHeads, allHeads)
		}
		asked <- request.TimeoutMs
		result := answer
		result.ID = request.ID
		answered <- shimwire.NewWriter(peer).WriteFrame(result)
	}()
	work, err := (&Runtime{launchers: launchers, slowCommandTimeout: testSlowCommandTimeout}).launcherWorkspaceWork(testwait.Context(t), testTree, "pod-a", allHeads, nil)
	if err != nil {
		_ = peer.Close()
	}
	if sent := <-answered; sent != nil {
		t.Fatalf("the launcher's side of the read: %v", sent)
	}
	return work, time.Duration(<-asked) * time.Millisecond, err
}

// A launcher that refuses the read is a read that could not be made (the Legion reviewer's point
// 4 on R6). The daemon keeps the pod for any error of the read, and takes a read with no error as
// the disk's word, so a refusal answered as an empty read would have the disk deleted. The read
// through the pod's launcher (Runtime.launcherWorkspaceWork, PodWorkspaceWork's read of the pod it
// chose) answers the launcher's refusal as an error that says the launcher refused and gives its
// reason, and names the pod on its empty answer too. An all-head read whose reply does not affirm
// that scope, as an older launcher's does not, is an error too, which says so. The controls are a
// launcher that read one commit, for each scope, whose answer is that work in that pod.
func TestALauncherThatRefusesTheReadIsAReadThatCouldNotBeMade(t *testing.T) {
	t.Parallel()
	const commit = "f2f134541b30dfa5160a5d1ce5e17b76c967c661"
	for _, tc := range []struct {
		name     string
		answer   shimwire.WorkspaceWorkResult
		allHeads bool
		// says is what the runtime's error must say, each part of it; nil for a read with no error.
		says []string
	}{
		{"a_refusal", shimwire.WorkspaceWorkResult{OK: false, Error: "jj answered: the working copy is stale"}, false, []string{"the launcher refused", "the working copy is stale"}},
		{"control:_a_read_that_found_work", shimwire.WorkspaceWorkResult{OK: true, Head: commit, Count: 1, Commits: []string{commit}}, false, nil},
		{"an_older_launcher_did_not_read_every_head", shimwire.WorkspaceWorkResult{OK: true, Head: commit}, true, []string{"did not affirm"}},
		{"control:_an_all_head_read_that_found_work", shimwire.WorkspaceWorkResult{OK: true, Head: commit, Count: 1, Commits: []string{commit}, AllHeads: true}, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			work, _, err := readThroughALauncher(t, tc.answer, tc.allHeads)
			if work.PodUID != "pod-a" {
				t.Fatalf("the read names pod %q, want pod-a, the pod it read", work.PodUID)
			}
			if tc.says != nil {
				for _, part := range tc.says {
					if err == nil || !strings.Contains(err.Error(), part) {
						t.Fatalf("the read of a launcher that refused or did not affirm its scope = %+v, %v; want an error that says %q", work, err, part)
					}
				}
				if work.HoldsWork() || work.Count != 0 {
					t.Fatalf("the refused read answered work %+v, want none", work)
				}
				return
			}
			if err != nil || !work.HoldsWork() || work.Count != 1 || work.Head != commit {
				t.Fatalf("the read of a launcher that found one commit = %+v, %v; want that commit", work, err)
			}
		})
	}
}

// The read through a pod's launcher asks the launcher to read within the runtime's
// slow-command budget (Options.SlowCommandTimeout), the budget of the adoption, which snapshots
// the same working copy.
func TestALauncherIsAskedToReadWithinTheSlowCommandBudget(t *testing.T) {
	t.Parallel()
	const commit = "f2f134541b30dfa5160a5d1ce5e17b76c967c661"
	for _, allHeads := range []bool{false, true} {
		if _, budget, err := readThroughALauncher(t, shimwire.WorkspaceWorkResult{OK: true, Head: commit, AllHeads: allHeads}, allHeads); err != nil || budget != testSlowCommandTimeout {
			t.Fatalf("allHeads=%t: launcher read budget %v, error %v, want %v", allHeads, budget, err, testSlowCommandTimeout)
		}
	}
}

// PodWorkspaceWork's answers before it sends a read (the Legion reviewer's point 13 on R6's
// review fixes, the half of its point 4 left untested): an issue whose pod the runtime cannot
// name, here a key that names no Sandbox, and an issue whose Sandbox the runtime does not hold, are
// each an error that names no pod, never an answer of no work, so the daemon keeps the pod. The
// control is the pod a launch made, whose launcher says it reads no workspace: an error that names
// that pod.
func TestAReadOfAPodTheRuntimeCannotNameOrHoldsNoneOfIsAReadThatCouldNotBeMade(t *testing.T) {
	t.Parallel()
	g := newRig(t, nil)
	ctx := context.Background()
	for _, tc := range []struct{ name, issue, says string }{
		{"a_pod_the_runtime_cannot_name", "no key", "the runtime cannot say which pod holds it"},
		{"no_pod", "LEGION-999", "the runtime holds no pod of the issue"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			work, err := g.r.PodWorkspaceWork(ctx, tc.issue, false, nil)
			if err == nil || !strings.Contains(err.Error(), tc.says) || work.PodUID != "" || work.HoldsWork() || work.Head != "" {
				t.Fatalf("the read of %q = %+v, %v; want an error that says %q and names no pod", tc.issue, work, err, tc.says)
			}
		})
	}
	t.Run("control:_a_pod_whose_launcher_reads_no_workspace", func(t *testing.T) {
		loc := g.spawn(workerSpec(t))
		pod := loc.Sandbox.PodUID
		work, err := g.r.PodWorkspaceWork(ctx, testTree, false, nil)
		if err == nil || !strings.Contains(err.Error(), "no launcher of pod "+pod) || work.PodUID != pod || work.HoldsWork() {
			t.Fatalf("the read of %s = %+v, %v; want an error that names its pod %s", testTree, work, err, pod)
		}
	})
}

// The read through a pod's launcher sends the merged heads it is given in its frame
// (shimwire.WorkspaceWork.MergedHeads), in their order and in either scope, the ordinary read and
// the all-head read of a disk a pause holds, so the launcher leaves each and its ancestors out of
// the work it counts; its answer names the pod it read. More heads than
// shimwire.MaxWorkspaceWorkMergedHeads is the read's error, the frame's own refusal, that names the
// pod and holds no work, and no frame reaches the launcher.
func TestAReadThroughAPodsLauncherSendsTheMergedHeadsItIsGiven(t *testing.T) {
	t.Parallel()
	commit := strings.Repeat("f", 40)
	g := newRig(t, nil, withWorkspaceRead(shimwire.WorkspaceWorkResult{OK: true, Head: commit, Count: 1, Commits: []string{commit}, AllHeads: true}))
	loc := g.spawn(workerSpec(t))
	pod := loc.Sandbox.PodUID
	heads := []string{strings.Repeat("a", 40), strings.Repeat("b", 40)}
	for i, allHeads := range []bool{false, true} {
		work, err := g.r.PodWorkspaceWork(g.ctx, testTree, allHeads, heads)
		if err != nil || work.PodUID != pod || work.Count != 1 {
			t.Fatalf("allHeads=%t: the read = %+v, %v; want the launcher's one commit in pod %s", allHeads, work, err, pod)
		}
		sent := g.workspaceReadsSent()
		if len(sent) != i+1 || sent[i].AllHeads != allHeads || !slices.Equal(sent[i].MergedHeads, heads) {
			t.Fatalf("allHeads=%t: the launcher was sent %+v, want read %d to carry the merged heads %q", allHeads, sent, i+1, heads)
		}
	}

	over := headsOverTheBound()
	work, err := g.r.PodWorkspaceWork(g.ctx, testTree, false, over)
	if !errors.Is(err, shimwire.ErrMalformedFrame) || work.PodUID != pod || work.HoldsWork() {
		t.Fatalf("a read with %d merged heads = %+v, %v; want the frame's own refusal naming pod %s and no work", len(over), work, err, pod)
	}
	if sent := g.workspaceReadsSent(); len(sent) != 2 {
		t.Fatalf("the launcher was sent %d reads, want the two before: a frame over the bound reached it", len(sent))
	}
}

func headsOverTheBound() []string {
	over := make([]string, shimwire.MaxWorkspaceWorkMergedHeads+1)
	for i := range over {
		over[i] = fmt.Sprintf("%040x", i+1)
	}
	return over
}

// unexpectedFrame is a frame the launcher's side of a test did not expect.
type unexpectedFrame struct{ frame shimwire.Frame }

func (e *unexpectedFrame) Error() string { return "unexpected " + e.frame.FrameType() + " frame" }

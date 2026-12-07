package daemon

// A squash merge leaves a pull request's final head on no branch of origin once GitHub deletes the
// branch, while the pod's clone keeps it visible, so the daemon sends every read of an issue's
// workspace the merged heads the issue's record names (store.Store.MergedHeads), which the read
// leaves out with their ancestors. These are the daemon's callers of that read — the idle
// release's check through a role, the read of a pod no claim owns, the read of every head of a
// disk a pause held, a pod update round's read and a launch's spec — each sending what the record
// names, and the decline's and the keep's lines naming the commits the read found and the heads it
// was sent. The fake runtime records what each read was sent (fake.Call.MergedHeads).

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/pods"
	"github.com/sjawhar/legion/daemon/internal/prompts"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// The heads the tests' records name: the merge snapshot's (snapshotHead), the one only a start
// was written with (startHead), a task's merged pull request's (taskHead) and the head of a pull
// request of the issue open now (openHead), which is no merged head.
var (
	snapshotHead = strings.Repeat("9", 40)
	startHead    = strings.Repeat("1", 40)
	taskHead     = strings.Repeat("3", 40)
	openHead     = strings.Repeat("4", 40)
)

func recordMergeSnapshot(t *testing.T, pool *store.Pool, records record.Store, issue string, number int, head string) {
	t.Helper()
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		_, err := records.PutMergeSnapshot(ctx, tx, issue, record.Merge{Number: number, Head: head, SHA: strings.Repeat("e", 40),
			Base: "main", Repo: "acme/widgets"})
		return err
	}); err != nil {
		t.Fatalf("record the merge of %s: %v", issue, err)
	}
}

func recordPullRequest(t *testing.T, pool *store.Pool, records record.Store, issue, branch string, number int, head string, state record.PullRequestState) {
	t.Helper()
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		return records.PutPullRequest(ctx, tx, record.PullRequest{State: state, Issue: issue, Repo: "acme/widgets", Number: number,
			Branch: branch, HeadSHA: head, Failing: []string{}})
	}); err != nil {
		t.Fatalf("record pull request #%d of %s: %v", number, issue, err)
	}
}

// queueSlotWaitingStart queues a start of issue's implementer on a next change that waits for the
// issue's admission slot (record.SuperviseRequest.NeedsSlot), written with head as the merged head
// it starts the working copy past: a start that stays queued, and that holds neither the pod nor its
// release while it waits (store's idleWaitingRow), so the release reads the workspace beside it.
func queueSlotWaitingStart(t *testing.T, pool *store.Pool, records record.Store, issue, tree, head string) {
	t.Helper()
	row, err := record.NewOutboxRow(issue, record.SuperviseRequest{Op: "start", Tree: tree, Role: claim.RoleImplementer, Generation: 1,
		Phase: phase.Implementing, Task: "Implement the next change.", NeedsSlot: true,
		StartAt: &record.StartAt{Bookmark: "legion/" + issue, Base: "main", MergedHead: head}}, time.Now().UTC())
	if err != nil {
		t.Fatalf("encode the start of %s: %v", issue, err)
	}
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		return records.Enqueue(ctx, tx, row)
	}); err != nil {
		t.Fatalf("queue the start of %s: %v", issue, err)
	}
}

// startsAt rewrites the pending task of the rig's implementer as the task of a next change that
// starts the working copy at the issue's branch past head (supervise.Delivery.StartAt), which the
// delivery keeps until the task ends.
func (r *idleRig) startsAt(t *testing.T, head string) {
	t.Helper()
	pending := supervise.Delivery{ID: "outbox:7", Task: "implement it", Phase: phase.Implementing, Generation: r.issue.Generation,
		QueuedAt: time.Now().UTC().Add(-time.Hour),
		StartAt:  supervise.StartAt{StartAt: runtime.StartAt{Bookmark: "legion/" + r.issue.Key, Base: "main", MergedHead: head}}}
	if err := r.st.PutDelivery(context.Background(), r.token, pending); err != nil {
		t.Fatalf("give the implementer the task of a next change: %v", err)
	}
}

func mergedHeadsSent(rt *releaseRuntime, method string) [][]string {
	var sent [][]string
	for _, call := range rt.CallsOf(method) {
		sent = append(sent, call.MergedHeads)
	}
	return sent
}

// The idle release's check reads the workspace through the open phase's worker, and sends that
// read every merged head the issue's record names, sorted: the merge snapshot's head; the same
// while a new pull request of the issue stands open on its branch, whose head is none; a head only
// a queued start was written with, beside the snapshot's; a head only the implementer's pending task
// delivery keeps, beside the snapshot's; and a task's merged pull request's head. A record that
// names none sends none. Each case fails where the daemon sends no head, or drops the source the
// case names.
func TestTheIdleReleaseCheckSendsTheMergedHeadsTheRecordNames(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		seed func(t *testing.T, rig *idleRig)
		want []string
	}{
		{name: "the merge snapshot's head", want: []string{snapshotHead},
			seed: func(t *testing.T, rig *idleRig) {
				recordMergeSnapshot(t, rig.pool, rig.issues, rig.issue.Key, 7, snapshotHead)
			}},
		{name: "the snapshot's head while a new pull request is open", want: []string{snapshotHead},
			seed: func(t *testing.T, rig *idleRig) {
				branch := "legion/" + rig.issue.Key
				recordPullRequest(t, rig.pool, rig.issues, rig.issue.Key, branch, 7, snapshotHead, record.PullRequestMerged)
				recordPullRequest(t, rig.pool, rig.issues, rig.issue.Key, branch, 8, openHead, record.PullRequestOpen)
			}},
		{name: "a head only a queued start names, beside the snapshot's", want: []string{startHead, snapshotHead},
			seed: func(t *testing.T, rig *idleRig) {
				recordMergeSnapshot(t, rig.pool, rig.issues, rig.issue.Key, 7, snapshotHead)
				queueSlotWaitingStart(t, rig.pool, rig.issues, rig.issue.Key, rig.issue.Tree, startHead)
			}},
		{name: "a head only a pending delivery keeps, beside the snapshot's", want: []string{startHead, snapshotHead},
			seed: func(t *testing.T, rig *idleRig) {
				recordMergeSnapshot(t, rig.pool, rig.issues, rig.issue.Key, 7, snapshotHead)
				rig.startsAt(t, startHead)
			}},
		{name: "a task's merged pull request's head", want: []string{taskHead},
			seed: func(t *testing.T, rig *idleRig) {
				recordPullRequest(t, rig.pool, rig.issues, rig.issue.Key, "legion/"+rig.issue.Key+"-t2", 9, taskHead, record.PullRequestMerged)
			}},
		{name: "none for a record that names no merged head", seed: func(*testing.T, *idleRig) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newIdleRig(t)
			tc.seed(t, rig)

			rig.w.releaseIdlePods(context.Background())
			rig.drain(t)

			sent := mergedHeadsSent(rig.rt, "WorkspaceWork")
			if len(sent) != 1 || !slices.Equal(sent[0], tc.want) {
				t.Fatalf("the check's reads were sent the merged heads %q, want one read sent %q", sent, tc.want)
			}
		})
	}
}

// The release of a pod no claim owns reads the disk through the pod's launcher, and the read of
// every head of a disk a pause held unused (record.IssueWorkspaceCheck.AllHeads) too: each sends the
// merged heads the record names, the merge snapshot's head here, and none where the record names
// none.
func TestALaunchersReadOfAPodSendsTheMergedHeadsTheRecordNames(t *testing.T) {
	t.Parallel()
	for _, read := range []struct {
		name     string
		allHeads bool
		leave    func(t *testing.T, rig *idleRig)
	}{
		{name: "a pod no claim owns", leave: func(t *testing.T, rig *idleRig) { rig.stoppedImplementer(t, false) }},
		{name: "a disk a pause held unused", allHeads: true, leave: pausedUnusedPod},
	} {
		for _, named := range []struct {
			name string
			want []string
		}{
			{name: "a merge snapshot", want: []string{snapshotHead}},
			{name: "no merged head"},
		} {
			t.Run(read.name+"/"+named.name, func(t *testing.T) {
				t.Parallel()
				rig := newIdleRig(t)
				if named.want != nil {
					recordMergeSnapshot(t, rig.pool, rig.issues, rig.issue.Key, 7, snapshotHead)
				}
				read.leave(t, rig)

				rig.w.releaseUnownedPods(context.Background())
				rig.drain(t)

				calls := rig.rt.CallsOf("PodWorkspaceWork")
				if len(calls) != 1 || calls[0].AllHeads != read.allHeads || !slices.Equal(calls[0].MergedHeads, named.want) {
					t.Fatalf("the launcher's reads = %+v, want one read (all heads %t) sent the merged heads %q", calls, read.allHeads, named.want)
				}
			})
		}
	}
}

// mergedHeadsRefused is the store as the outbox runs it, whose read of the merged heads fails.
type mergedHeadsRefused struct {
	outboxTrees
}

func (mergedHeadsRefused) MergedHeads(context.Context, string, string) ([]string, error) {
	return nil, errors.New("the store refused the read")
}

// A check whose read of the merged heads fails makes no read of the workspace — one without them
// could count a merged pull request's final head as work — and declines the release as a read
// that could not be made: the pod stays, held under workspace_unread, and the hold record says the
// merged heads could not be read.
func TestAFailedReadOfTheMergedHeadsKeepsThePodAsAnUnreadDecline(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rig := newIdleRig(t)
	rig.runner.trees = mergedHeadsRefused{outboxTrees: rig.st}

	rig.w.releaseIdlePods(ctx)
	rig.drain(t)

	if read, suspended := rig.rt.reads(); len(read) != 0 || suspended != 0 {
		t.Fatalf("the workspace was read %d times and %d pods were taken, want no read and the pod kept", len(read), suspended)
	}
	var reason string
	if err := rig.pool.QueryRow(ctx, `select reason from idle_release_declines where issue = $1`, rig.issue.Key).Scan(&reason); err != nil ||
		reason != pods.DeclineWorkspaceUnread {
		t.Fatalf("the recorded decline = %q, %v; want %s", reason, err, pods.DeclineWorkspaceUnread)
	}
	holds := rig.records(t).Holds
	if len(holds) != 1 || holds[0].Reason != workflow.IdleHoldWorkspaceUnread.String() ||
		!strings.Contains(holds[0].Detail, "merged heads") || !strings.Contains(holds[0].Detail, "the store refused the read") {
		t.Fatalf("holds = %+v, want one %s whose detail says the merged heads could not be read, and why", holds, workflow.IdleHoldWorkspaceUnread)
	}
}

// The log line of a declined release and its hold record (pod_holds.detail) name the work
// commits the read answered, the listed ones and the whole count, which is more than the read
// lists, and the merged heads its frame carried, so a reader can tell which commits held the pod
// and against which heads. The control is a record that names no merged head, whose line says so.
func TestADeclinedReleaseNamesItsCommitsAndTheMergedHeadsItsReadWasSent(t *testing.T) {
	t.Parallel()
	first, second, head := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	for _, tc := range []struct {
		name   string
		merged bool
		heads  string
	}{
		{name: "a record that names a merged head", merged: true, heads: "[" + snapshotHead + "]"},
		{name: "a record that names none", heads: "none"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newIdleRig(t)
			var logs syncBuffer
			rig.runner.log = slog.New(slog.NewJSONHandler(&logs, nil))
			if tc.merged {
				recordMergeSnapshot(t, rig.pool, rig.issues, rig.issue.Key, 7, snapshotHead)
			}
			rig.rt.ScriptWorkspaceWork(rig.issue.Key, runtime.WorkspaceWork{Head: head, Commits: []string{first, second}, Count: 25})

			rig.w.releaseIdlePods(context.Background())
			rig.drain(t)

			want := fmt.Sprintf("25 commit(s) not on origin, working-copy change false, head %s, commits [%s %s], merged heads sent %s",
				head, first, second, tc.heads)
			lines := loggedMessages(t, logs.String(), "outbox: the release of an issue's pod is declined")
			if len(lines) != 1 || lines[0]["reason"] != want {
				t.Fatalf("the decline's lines = %v, want one whose reason is %q", lines, want)
			}
			if holds := rig.records(t).Holds; len(holds) != 1 || holds[0].Reason != workflow.IdleHoldUnpushedWork.String() || holds[0].Detail != want {
				t.Fatalf("holds = %+v, want one %s whose detail is %q", holds, workflow.IdleHoldUnpushedWork, want)
			}
		})
	}
}

// A pod update round reads the workspace before its replacement and sends that read the merged
// heads the record names: the merge snapshot's head, and none where the record names none. A round
// that does not break the pod, the one the project's controller asks for, keeps a pod whose read
// found work, and the keep's line names the work commits, their whole count and the heads the read
// was sent (workspaceRead.attrs), so a reader can tell which commits kept the pod and against which
// heads.
func TestAPodUpdateRoundSendsTheMergedHeadsAndItsKeepNamesThem(t *testing.T) {
	t.Parallel()
	first, second := strings.Repeat("a", 40), strings.Repeat("b", 40)
	for _, tc := range []struct {
		name string
		want []string
	}{
		{name: "a record whose merge snapshot names a head", want: []string{snapshotHead}},
		{name: "a record that names no merged head"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			roles := []claim.Role{claim.RoleImplementer, claim.RoleTester}
			rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
			if tc.want != nil {
				recordMergeSnapshot(t, rig.pool, rig.records, podUpdateIssue, 7, snapshotHead)
			}
			rig.rt.ScriptWorkspaceWork(podUpdateIssue, runtime.WorkspaceWork{Head: passedOverHead, Commits: []string{first, second}, Count: 25})

			rig.answerControllersRound(roles...)
			rig.roundEndsKept("over a workspace that holds unpushed commits", roles...)

			calls := rig.rt.CallsOf("WorkspaceWork")
			if len(calls) != 1 || !slices.Equal(calls[0].MergedHeads, tc.want) {
				t.Fatalf("the round's reads = %+v, want one read sent the merged heads %q", calls, tc.want)
			}
			lines := loggedMessages(t, rig.logs.String(), "supervise: the read of this update round's pod found work")
			if len(lines) != 1 {
				t.Fatalf("the keep's lines = %v, want one", lines)
			}
			line := lines[0]
			commits, _ := line["workspaceCommits"].([]any)
			heads, _ := line["workspaceMergedHeads"].([]any)
			if !slices.Equal(commits, []any{first, second}) || line["workspaceCommitCount"] != float64(25) || len(heads) != len(tc.want) ||
				(len(tc.want) == 1 && heads[0] != tc.want[0]) {
				t.Fatalf("the keep's line = %v, want the commits %s and %s of 25, and the merged heads %q", line, first, second, tc.want)
			}
		})
	}
}

// A pod update round whose read goes through the pod's launcher sends that read the merged heads
// the record names too: here the round over a pod a project's pause held, whose one role the pause
// stopped, which once the pause has ended reads every head of the disk through the launcher
// (runtime.PodWorkspaceReader, AllHeads) before it replaces the pod by issue. Each such read is sent
// the merge snapshot's head, and none where the record names none. The round is the one of
// TestAPostPauseUpdateRoundReadsAnArchitectOnlyPodBeforeItReplacesIt over a clean disk.
func TestAPodUpdateRoundsLauncherReadSendsTheMergedHeads(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		want []string
	}{
		{name: "a record whose merge snapshot names a head", want: []string{snapshotHead}},
		{name: "a record that names no merged head"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newPodUpdateRig(t, readyWorker(claim.RoleArchitect))
			if tc.want != nil {
				recordMergeSnapshot(t, rig.pool, rig.records, podUpdateIssue, 7, snapshotHead)
			}
			rig.drifts(podUpdateDrift)
			rig.tick()
			rig.awaitRound(claim.RoleArchitect, podUpdateRound)
			pause := openLegionPause(t, rig.pool, rig.clock.Now())
			holdLegionPod(t, rig.st, pause, podUpdateIssue, rig.clock.Now())
			rig.suspendBy(claim.RoleArchitect, supervise.SuspendedByReleased)
			rig.rt.ScriptIssuePod(podUpdateIssue, podUpdatePod)
			rig.clock.advance(2 * podUpdateGrace)
			rig.tick()
			endLegionPause(t, rig.pool, pause, rig.clock.Now())
			rig.awaitSwept(claim.RoleArchitect, "the post-pause round to read its disk and end", func(c supervise.Claim) bool { return c.UpdateRound == "" })

			calls := rig.rt.CallsOf("PodWorkspaceWork")
			if len(calls) == 0 {
				t.Fatal("the round ended without a read through the pod's launcher")
			}
			for _, call := range calls {
				if !call.AllHeads || !slices.Equal(call.MergedHeads, tc.want) {
					t.Fatalf("the round's launcher reads = %+v, want each an all-head read sent the merged heads %q", calls, tc.want)
				}
			}
			if got := len(rig.rt.CallsOf("ReplaceIssuePod")); got != 1 {
				t.Fatalf("replaced the issue pod %d times, want once over the clean read", got)
			}
		})
	}
}

// podlessRuntime is a runtime whose processes run in no pod, as tmux's do: it has runtime.Runtime's
// methods alone, so it is no runtime.PodWorkspaceReader, whatever runtime it wraps.
type podlessRuntime struct{ runtime.Runtime }

// A worker's launch carries the merged heads its issue's record names
// (runtime.SpawnSpec.MergedHeads), read from the daemon's store by the reader boot wires
// (launchMergedHeads) under a runtime that sends them with the read before the launch's own
// replacement of the issue's pod (runtime.PodWorkspaceReader, the Sandbox runtime's launchTaken;
// here the fake runtime): the merge snapshot's head, and none where the record names none. Under a
// runtime that is no runtime.PodWorkspaceReader, tmux's among them, boot wires no reader, so the
// launch of an issue whose record names a merged head reads no store and carries none. A read of
// them that fails fails the launch, naming the claim, as a failed read of the repository does.
func TestAWorkerLaunchCarriesTheMergedHeadsItsRecordNames(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	composer, err := prompts.New(t.TempDir())
	if err != nil {
		t.Fatalf("compose the shipped prompts: %v", err)
	}
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	st := outboxTreeStore(t, pool)
	for _, key := range []string{"S1-2", "S1-3"} {
		putOutboxIssue(t, pool, records, record.Issue{Key: key, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
			Project: "S1", Tree: "S1-1", Title: key, Phase: phase.Implementing, Generation: 1, Status: "in_progress", Rank: "U", LastDispatchSeq: 1})
	}
	recordMergeSnapshot(t, pool, records, "S1-2", 7, snapshotHead)
	launch := func(s specs, issue string) (runtime.SpawnSpec, claim.Token, error) {
		token, err := claim.NewToken("s1", issue, claim.RoleImplementer)
		if err != nil {
			t.Fatal(err)
		}
		spec, err := s.SpawnSpec(ctx, supervise.Claim{Token: token, Issue: issue, Tree: "S1-1", Role: claim.RoleImplementer})
		return spec, token, err
	}

	s := specs{stateDir: t.TempDir(), project: "s1", prompts: composer, appOwners: noAppOwners, mergedHeads: launchMergedHeads(fake.NewRuntime(), st, "s1")}
	for issue, want := range map[string][]string{"S1-2": {snapshotHead}, "S1-3": nil} {
		if spec, _, err := launch(s, issue); err != nil || !slices.Equal(spec.MergedHeads, want) || (want == nil) != (spec.MergedHeads == nil) {
			t.Fatalf("the launch of %s carries the merged heads %q, %v; want %q", issue, spec.MergedHeads, err, want)
		}
	}

	s.mergedHeads = launchMergedHeads(podlessRuntime{fake.NewRuntime()}, st, "s1")
	if s.mergedHeads != nil {
		t.Fatal("launchMergedHeads answers a read of the store under a runtime that is no runtime.PodWorkspaceReader")
	}
	if spec, _, err := launch(s, "S1-2"); err != nil || spec.MergedHeads != nil {
		t.Fatalf("the launch of S1-2 under a runtime that is no runtime.PodWorkspaceReader carries the merged heads %q, %v; want none", spec.MergedHeads, err)
	}

	s.mergedHeads = func(context.Context, string) ([]string, error) { return nil, errors.New("the database refused") }
	if _, token, err := launch(s, "S1-2"); err == nil || !strings.Contains(err.Error(), "the merged heads of "+string(token)) ||
		!strings.Contains(err.Error(), "the database refused") {
		t.Fatalf("a launch whose merged heads cannot be read = %v, want its refusal naming the claim and the read", err)
	}
}

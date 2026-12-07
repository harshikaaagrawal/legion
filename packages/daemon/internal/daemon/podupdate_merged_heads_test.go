package daemon

// A pod made below the workspace-merged-heads entry runs a shim and a launcher that ignore the
// merged heads a workspace read is sent, so its read counts a squash-merged pull request's final
// head as work and keeps the pod for ever. Where the issue's record names a merged head, the drift
// read gives such a pod a kind of its own that breaks (runtime.DriftMergedHeads,
// mergedHeadsDrift), and one update round replaces it whatever its read finds. The rig's runtime
// answers the pod's record of its maker through this daemon's contracts (podFacts.made,
// sandboxContracts), and the rig's workspace read answers the merged head as work, as such a pod's
// read does (mergedHeadWork).

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/sandbox"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// mergedHeadWork is the read of a pod whose working copy stands on the merge snapshot's head,
// made by a shim or a launcher that ignores the merged heads: it counts that head as work.
var mergedHeadWork = runtime.WorkspaceWork{Head: snapshotHead, Commits: []string{snapshotHead}, Count: 1}

func madeAt(contract int) sandbox.PodContract {
	return sandbox.PodContract{Pod: podUpdatePod, Recorded: strconv.Itoa(contract), Present: true}
}

var madeWithNoRecord = sandbox.PodContract{Pod: podUpdatePod}

// mergedHeadsRound is the reasons a round over the rig's pod records for its one merged-heads
// reason, where the issue's record names the merge snapshot's head alone: the reason opens on the
// mark of a drift that breaks the pod, and names the pod, the entry with its number and the count.
func mergedHeadsRound() string {
	return runtime.BreakingDrift + fmt.Sprintf("pod %s was made before workspace-merged-heads (contract %d), and the issue's record names 1 merged head(s)",
		podUpdatePod, api.DaemonAPIWorkspaceMergedHeads())
}

// A pod a claim records, recorded below the workspace-merged-heads entry or recording no maker,
// whose issue's record names a merged head, gets the merged-heads kind: the round opens over it
// at once, its reasons carry the mark of a drift that breaks the pod, and the line that opens it
// names the kind. The round's read answers the merged head as work, and the round replaces the
// pod all the same and tells the architect what it took, keeping nothing. Each case fails where
// the sweep drops the reason, or where the kind drains.
func TestAPodBelowTheMergedHeadsEntryIsReplacedWhereItsRecordNamesAMergedHead(t *testing.T) {
	t.Parallel()
	entry := api.DaemonAPIWorkspaceMergedHeads()
	roles := []claim.Role{claim.RoleImplementer, claim.RoleTester}
	for _, tc := range []struct {
		name string
		made sandbox.PodContract
	}{
		{name: "recorded below the entry", made: madeAt(entry - 1)},
		{name: "recording no maker", made: madeWithNoRecord},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newPodUpdateRigWith(t, podUpdateRigOptions{pod: podFacts{made: tc.made}},
				readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
			recordMergeSnapshot(t, rig.pool, rig.records, podUpdateIssue, 7, snapshotHead)
			rig.rt.ScriptWorkspaceWork(podUpdateIssue, mergedHeadWork)

			rig.tick()
			for _, role := range roles {
				if c := rig.awaitRound(role, podUpdateRound); c.UpdateReasons != mergedHeadsRound() || !runtime.Breaks(c.UpdateReasons) {
					t.Errorf("the %s's round records reasons %q, want %q, which breaks the pod", role, c.UpdateReasons, mergedHeadsRound())
				}
			}
			opened := loggedMessages(t, rig.logs.String(), roundOpensLine)
			if len(opened) != 1 || !strings.Contains(fmt.Sprint(opened[0]["kinds"]), string(runtime.DriftMergedHeads)) {
				t.Errorf("the sweep wrote the lines %v that open a round, want one naming the kind %s", opened, runtime.DriftMergedHeads)
			}

			rig.answerAskedRound(roles...)
			rig.awaitReplacement(1, "of a pod below the merged-heads entry whose read answers the merged head as work")
			rig.wantToldOnceNaming("of the replacement over the merged head its read counted", snapshotHead)
			if calls := rig.rt.CallsOf("WorkspaceWork"); len(calls) != 1 || !slices.Equal(calls[0].MergedHeads, []string{snapshotHead}) {
				t.Errorf("the round's reads = %+v, want one sent the merged head %s", calls, snapshotHead)
			}
			if reason, _ := rig.keptReason(); reason != "" {
				t.Errorf("the round recorded a keep %q, want none: it replaced the pod", reason)
			}
		})
	}
}

// No merged-heads kind for a pod recorded at the workspace-merged-heads entry, whose issue's record
// names a merged head, nor for a pod below it whose issue's record names none: three sweeps over
// either open no round, ask nobody, read nothing and replace nothing, though the workspace read
// would answer the merged head as work. The first fails where the sweep gives the kind to a pod at
// the entry, the second where it gives it without a merged head.
func TestNoMergedHeadsKindForAPodAtTheEntryOrARecordThatNamesNoMergedHead(t *testing.T) {
	t.Parallel()
	entry := api.DaemonAPIWorkspaceMergedHeads()
	for _, tc := range []struct {
		name   string
		made   sandbox.PodContract
		merged bool
	}{
		{name: "a pod recorded at the entry whose record names a merged head", made: madeAt(entry), merged: true},
		{name: "a pod recorded below the entry whose record names no merged head", made: madeAt(entry - 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newPodUpdateRigWith(t, podUpdateRigOptions{pod: podFacts{made: tc.made}},
				readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
			if tc.merged {
				recordMergeSnapshot(t, rig.pool, rig.records, podUpdateIssue, 7, snapshotHead)
			}
			rig.rt.ScriptWorkspaceWork(podUpdateIssue, mergedHeadWork)

			rig.sweepsSettled(3)
			rig.wantNoRound("three sweeps over " + tc.name)
			if reads := rig.workspaceReads(); reads != 0 {
				t.Errorf("the workspace was read %d times, want none: no round opened", reads)
			}
		})
	}
}

// mergedHeadsUnreadable makes the store's read of the merged heads fail, by renaming a table its
// one statement reads (store's mergedHeadsSQL reads pull_requests), and answers what puts it back.
// No other read of the sweep's reads that table.
func (r *podUpdateRig) mergedHeadsUnreadable() func() {
	r.t.Helper()
	if _, err := r.pool.Exec(r.ctx, "alter table pull_requests rename to pull_requests_unreadable"); err != nil {
		r.t.Fatalf("make the merged heads unreadable: %v", err)
	}
	return func() {
		r.t.Helper()
		if _, err := r.pool.Exec(r.ctx, "alter table pull_requests_unreadable rename to pull_requests"); err != nil {
			r.t.Fatalf("make the merged heads readable again: %v", err)
		}
	}
}

// A read of the merged heads that fails, for a pod below the workspace-merged-heads entry, reads
// the pod as unread, as every failed drift read does: the account's drift, which breaks the pod,
// opens no round while the read fails, and the sweep logs the failure. Once the heads can be read,
// the next sweep opens the round over both reasons. The control is a pod at the entry, whose heads
// are never read: the same failure holds nothing back, and the round opens over the account's
// drift alone.
func TestAFailedReadOfTheMergedHeadsReadsThePodAsUnread(t *testing.T) {
	t.Parallel()
	entry := api.DaemonAPIWorkspaceMergedHeads()
	const readFailed = "supervise: read the merged heads of this issue's record"

	t.Run("a pod below the entry", func(t *testing.T) {
		t.Parallel()
		rig := newPodUpdateRigWith(t, podUpdateRigOptions{pod: podFacts{made: madeAt(entry - 1)}}, readyWorker(claim.RoleImplementer))
		recordMergeSnapshot(t, rig.pool, rig.records, podUpdateIssue, 7, snapshotHead)
		rig.drifts(podUpdateDrift)
		readable := rig.mergedHeadsUnreadable()

		rig.sweepsSettled(3)
		rig.wantNoRound("three sweeps while the merged heads cannot be read")
		if failed := loggedMessages(t, rig.logs.String(), readFailed); len(failed) == 0 {
			t.Errorf("the sweep logged no line %q", readFailed)
		}

		readable()
		rig.tick()
		c := rig.awaitRound(claim.RoleImplementer, podUpdateRound)
		if !strings.Contains(c.UpdateReasons, podUpdateDrift) || !strings.Contains(c.UpdateReasons, strings.TrimPrefix(mergedHeadsRound(), runtime.BreakingDrift)) {
			t.Errorf("the round once the heads can be read records reasons %q, want the account's and the merged heads'", c.UpdateReasons)
		}
	})

	t.Run("control: a pod at the entry", func(t *testing.T) {
		t.Parallel()
		rig := newPodUpdateRigWith(t, podUpdateRigOptions{pod: podFacts{made: madeAt(entry)}}, readyWorker(claim.RoleImplementer))
		recordMergeSnapshot(t, rig.pool, rig.records, podUpdateIssue, 7, snapshotHead)
		rig.drifts(podUpdateDrift)
		rig.mergedHeadsUnreadable()

		rig.tick()
		if c := rig.awaitRound(claim.RoleImplementer, podUpdateRound); c.UpdateReasons != recordedReasons(podUpdateDrift) {
			t.Errorf("the round over a pod at the entry records reasons %q, want the account's alone, %q", c.UpdateReasons, recordedReasons(podUpdateDrift))
		}
		if failed := loggedMessages(t, rig.logs.String(), readFailed); len(failed) != 0 {
			t.Errorf("the sweep logged %v, want no read of the merged heads for a pod at the entry", failed)
		}
	})
}

// An unused disk that a project's pause holds keeps its pod under the merged-heads kind as under
// any kind that breaks the pod (roundKeeps, the read of every head): the round opens over a pod
// below the workspace-merged-heads entry whose issue's record names a merged head, the pause stops
// its one role and holds the pod, and once the pause has ended the round reads every head of the
// disk through the pod's launcher, sent the merged head. A read that answers that head as work keeps
// the pod, with no replacement and the post-pause keep's cause on the log, and a clean read lets
// the round replace it by issue. The round is the one of
// TestAPostPauseUpdateRoundReadsAnArchitectOnlyPodBeforeItReplacesIt, opened over the merged heads.
func TestAPostPauseRoundKeepsAnUnusedDiskBelowTheMergedHeadsEntryWhoseReadFindsWork(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		work     runtime.WorkspaceWork
		replaced int
	}{
		{name: "the read of every head answers the merged head as work", work: mergedHeadWork},
		{name: "control: the disk is clean", work: roundClean, replaced: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newPodUpdateRigWith(t, podUpdateRigOptions{pod: podFacts{made: madeAt(api.DaemonAPIWorkspaceMergedHeads() - 1)}},
				readyWorker(claim.RoleArchitect))
			recordMergeSnapshot(t, rig.pool, rig.records, podUpdateIssue, 7, snapshotHead)
			rig.tick()
			if c := rig.awaitRound(claim.RoleArchitect, podUpdateRound); c.UpdateReasons != mergedHeadsRound() {
				t.Fatalf("the round records reasons %q, want %q", c.UpdateReasons, mergedHeadsRound())
			}
			pause := openLegionPause(t, rig.pool, rig.clock.Now())
			holdLegionPod(t, rig.st, pause, podUpdateIssue, rig.clock.Now())
			rig.suspendBy(claim.RoleArchitect, supervise.SuspendedByReleased)
			rig.rt.ScriptIssuePod(podUpdateIssue, podUpdatePod)
			rig.clock.advance(2 * podUpdateGrace)
			rig.tick()
			endLegionPause(t, rig.pool, pause, rig.clock.Now())
			rig.rt.ScriptWorkspaceWork(podUpdateIssue, tc.work)
			rig.awaitSwept(claim.RoleArchitect, "the post-pause round to read its disk and end", func(c supervise.Claim) bool { return c.UpdateRound == "" })

			calls := rig.rt.CallsOf("PodWorkspaceWork")
			if len(calls) == 0 {
				t.Fatal("the round ended without a read through the pod's launcher")
			}
			for _, call := range calls {
				if !call.AllHeads || !slices.Equal(call.MergedHeads, []string{snapshotHead}) {
					t.Fatalf("the round's launcher reads = %+v, want each an all-head read sent the merged head %s", calls, snapshotHead)
				}
			}
			if got := len(rig.rt.CallsOf("ReplaceIssuePod")); got != tc.replaced {
				t.Fatalf("replaced the issue pod %d times, want %d", got, tc.replaced)
			}
			if kept := strings.Contains(rig.logs.String(), "post_pause_round_keep"); kept != (tc.replaced == 0) {
				t.Fatalf("the post-pause keep's cause is on the log %t, want %t: %s", kept, tc.replaced == 0, rig.logs.String())
			}
		})
	}
}

// bootIssuePodDrift, the boot reading by the issue where no claim records a pod, gives a pod below
// the workspace-merged-heads entry whose issue's record names a merged head the merged-heads kind:
// a round an older daemon opened over drift that drains, and whose pod has drifted from nothing
// else since, goes on, its reasons written again from the reading with the mark of a drift that
// breaks the pod. An operator's suspension holds the pod, so the sweep does not replace it in the
// same tick. The control is bootIssuePodDrift dropping the merged-heads reason: the reading then
// holds no reason, and the round ends as one over drift that drains.
func TestABootReadingByIssueGivesAPodBelowTheMergedHeadsEntryItsKind(t *testing.T) {
	t.Parallel()
	member := suspendedRole(claim.RoleImplementer, supervise.SuspendedByOperator)
	member.round, member.reasons = podUpdateRound, imageDrift
	rig := newPodUpdateRigWith(t, podUpdateRigOptions{pod: podFacts{made: madeAt(api.DaemonAPIWorkspaceMergedHeads() - 1)}}, member)
	recordMergeSnapshot(t, rig.pool, rig.records, podUpdateIssue, 7, snapshotHead)
	rig.rt.ScriptIssuePod(podUpdateIssue, podUpdatePod)
	rig.rt.ScriptIssuePodDrift(podUpdateIssue)

	rig.tick()
	rig.awaitPosted(claim.RoleImplementer)
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateRound != podUpdateRound || c.UpdateReasons != mergedHeadsRound() {
		t.Errorf("the round after the boot reading = %q reasons %q, want it kept open %q over %q", c.UpdateRound, c.UpdateReasons, podUpdateRound, mergedHeadsRound())
	}
}

// The boot reading by the issue gives a pod below the workspace-merged-heads entry no merged-heads
// kind where the issue's record names no merged head (mergedHeadsDrift reads no head): the round an
// older daemon opened over drift that drains, found open at the boot over a pod no claim records,
// is read with no reason that breaks the pod, and no reason names the entry. The rig is the one of
// TestABootReadingByIssueGivesAPodBelowTheMergedHeadsEntryItsKind with no merge snapshot. The
// control is a boot reading that gives the kind to every pod below the entry, whatever the record
// names: the round then goes on over the merged-heads reason, with the mark of a drift that breaks.
func TestABootReadingByIssueGivesNoMergedHeadsKindWhereTheRecordNamesNone(t *testing.T) {
	t.Parallel()
	member := suspendedRole(claim.RoleImplementer, supervise.SuspendedByOperator)
	member.round, member.reasons = podUpdateRound, imageDrift
	rig := newPodUpdateRigWith(t, podUpdateRigOptions{pod: podFacts{made: madeAt(api.DaemonAPIWorkspaceMergedHeads() - 1)}}, member)
	rig.rt.ScriptIssuePod(podUpdateIssue, podUpdatePod)
	rig.rt.ScriptIssuePodDrift(podUpdateIssue)

	rig.tick()
	rig.awaitPosted(claim.RoleImplementer)
	if c := rig.claimOf(claim.RoleImplementer); strings.Contains(c.UpdateReasons, "workspace-merged-heads") || runtime.Breaks(c.UpdateReasons) {
		t.Errorf("the round after the boot reading = %q reasons %q, want no merged-heads reason and none that breaks the pod: the issue's record names no merged head", c.UpdateRound, c.UpdateReasons)
	}
}

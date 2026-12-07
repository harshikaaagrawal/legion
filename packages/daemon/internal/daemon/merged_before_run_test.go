// The whole-daemon test of an issue whose pull request merged before its run started, on the rig of
// done_by_checks_rig_test.go: a real Dispatch of this checkout that reads the rig's GitHub
// stand-in, the fake runtime, and the daemon's own store. A release before recorded a merge that
// came while the issue was not in merging on the pull request's row alone, with no merge snapshot,
// and the issue's move into merging takes that merge into verifying.
// TestAnIssueWhosePullRequestMergedBeforeItsRunWaitsInVerifyingOnACompleteMergeSnapshot reads the
// snapshot that entry leaves, the first read of the checks after it, close-wait.md and the first
// look of the production check, once with a merged row that names every field of the merge and
// once with one that names no base, which GitHub's answer fills. Every wait is on a row the daemon
// or Dispatch wrote, which the log names.
package daemon

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
)

// An issue whose pull request merged before its run started enters verifying with a complete merge
// snapshot, and its production check opens: check c-path of the change's Verification document.
//
// GitHub merged the issue's pull request as M before the boot, and the daemon's store holds the
// pull request's row merged, with no merge snapshot of the issue. The project runs a production
// check, and the issue's Verification document holds a check before the merge and one after it.
// GitHub's closed of the merge reaches the daemon after the boot and changes nothing: the row is
// merged already, and the snapshot stays empty. The issue walks its steps, with a pass of its check
// before the merge at its head once it is in reviewing. Its architect's sign-off moves it into
// merging, which takes the merge already made: no merger starts, and the issue stands in verifying
// with the status testing from that sign-off on, while its retro beside the merge runs. Its
// snapshot names the pull request at its head, M, main and acme/widgets, the first read of its
// checks after the entry names M as main's merge commit, close-wait.md names M, and the tester is
// told look 1 of the production check, open at generation 1 at M.
//
// In the first subtest the merged row names every field of the merge, and the entry completes the
// snapshot from it. In the second the row names no base: the entry completes every other field
// from it, and the close read reads the pull request from GitHub and takes the base from GitHub's
// answer before it reads the checks.
func TestAnIssueWhosePullRequestMergedBeforeItsRunWaitsInVerifyingOnACompleteMergeSnapshot(t *testing.T) {
	t.Parallel()
	t.Run("the merged row names its base", func(t *testing.T) {
		t.Parallel()
		r, entered := mergedBeforeItsRunToVerifying(t, "main")
		if err := mergedBeforeItsRunSnapshot(r, r.issueRow(r.key).Merge); err != nil {
			t.Errorf("%s's merge snapshot after its entry into verifying: %v", r.key, err)
		}
		readsItsMergeAndOpensItsProductionCheck(r, entered)
	})
	t.Run("the merged row names no base, which GitHub answers", func(t *testing.T) {
		t.Parallel()
		r, entered := mergedBeforeItsRunToVerifying(t, "")
		var merge record.Merge
		waitRead(r.stepRecordsRig, "the complete merge snapshot of "+r.key, "the daemon's store", 100*time.Millisecond,
			func() (record.Merge, error) { return r.issueRow(r.key).Merge, nil },
			func(got record.Merge) error {
				merge = got
				return mergedBeforeItsRunSnapshot(r, got)
			})
		t.Logf("%s's merge snapshot names base %s once the close read has run: %+v", r.key, merge.Base, merge)
		readsItsMergeAndOpensItsProductionCheck(r, entered)
	})
}

// mergedBeforeItsRunToVerifying makes the rig of one issue, ACME-1, in a project that runs a
// production check, with doneByChecksBothChecks as its Verification document, on pull request #41
// at its head, which GitHub merged as M before the boot and whose merged row in the store names
// base as its base (mergedBeforeTheBoot). It publishes GitHub's closed of the merge and waits for
// the daemon to apply it, then walks the issue from its first step through its retro, and checks it
// stands in verifying, status testing, with no slot, and that no merger was launched. It answers the
// rig and a moment before the sign-off, the move that took the merge: no read of the issue's checks
// began before it.
func mergedBeforeItsRunToVerifying(t *testing.T, base string) (*doneByChecksRig, time.Time) {
	t.Helper()
	r := newDoneByChecksRigWith(t, doneByChecksOptions{production: claim.RoleTester, issues: []doneByChecksIssueSpec{
		{title: doneByChecksTitle, verification: doneByChecksBothChecks, number: doneByChecksPull, head: stepRecordsHead,
			mergedAs: doneByChecksMergeCommit, mergedBase: base},
	}})
	key := r.key
	if merge := r.issueRow(key).Merge; merge.Merged() {
		t.Fatalf("%s's merge snapshot after the boot is %+v, want none: the release before recorded the merge on the pull request's row alone", key, merge)
	}
	r.mergeFact(doneByChecksPull)
	if merge := r.issueRow(key).Merge; merge.Merged() {
		t.Fatalf("%s's merge snapshot after GitHub's closed of #%d applied is %+v, want none: the merged handler finds the row merged and changes nothing",
			key, doneByChecksPull, merge)
	}
	t.Logf("%s holds no merge snapshot after the boot and after GitHub's closed of #%d applied", key, doneByChecksPull)
	r.awaitAttribution()

	r.walkToReviewing(stepRecordsHead)
	r.recordCheck(doneByChecksBeforeCheck, "pass", stepRecordsHead)
	r.walkReview(doneByChecksPull, stepRecordsHead)
	entered := time.Now()
	r.walk("the architect's sign-off", func() {
		if into := r.signOff(key); into != phase.Verifying {
			t.Fatalf("the architect's sign-off of %s moved it into %s, want verifying: the move into merging takes the merge GitHub made before the run", key, into)
		}
	})
	r.walk("the retro beside the merge at "+stepRecordsHead, func() {
		r.stepOn(claim.RoleImplementer, "", r.retroAt(stepRecordsHead), phase.Verifying)
	})
	r.awaitIssue(key, "the end of its retro", func(issue api.Issue) error {
		switch {
		case issue.Phase != phase.Verifying || issue.Status != "testing":
			return fmt.Errorf("it stands in %s with status %s, want verifying with status testing", issue.Phase, issue.Status)
		case issue.Slot != nil:
			return fmt.Errorf("it holds a slot %+v, want none in verifying", *issue.Slot)
		}
		return nil
	})
	merger := r.token(claim.RoleMerger)
	if slices.ContainsFunc(r.rt.Calls(), func(call fake.Call) bool {
		return (call.Method == "Spawn" || call.Method == "Resume") && call.Spec.Claim == merger
	}) {
		t.Errorf("the daemon launched %s: the move into merging took the merge GitHub made before the run, which leaves no merger to start", merger)
	}
	return r, entered
}

// mergedBeforeItsRunSnapshot is nil where merge, the walk's issue's merge snapshot, names pull
// request #41 at its head, merged as M into main on acme/widgets at GitHub's merged_at of it, and
// says what differs otherwise.
func mergedBeforeItsRunSnapshot(r *doneByChecksRig, merge record.Merge) error {
	want := record.Merge{Number: doneByChecksPull, Head: stepRecordsHead, SHA: doneByChecksMergeCommit, Base: "main", Repo: liveRepo}
	pull, _ := r.standIn.pullRequest(doneByChecksPull)
	got := merge
	got.MergedAt = time.Time{}
	if got != want || merge.MergedAt.Sub(pull.mergedAt).Abs() >= time.Microsecond {
		return fmt.Errorf("it is %+v, want %+v merged at %s", merge, want, pull.mergedAt.UTC().Format(time.RFC3339Nano))
	}
	return nil
}

// readsItsMergeAndOpensItsProductionCheck is the walk's issue waiting in verifying on its merge, M:
// the first read of its checks that began after entered names M as main's merge commit,
// close-wait.md names M, and the tester is told look 1 of the production check, which stands open
// at generation 1 at M once that look's turn ends with no report.
func readsItsMergeAndOpensItsProductionCheck(r *doneByChecksRig, entered time.Time) {
	t := r.t
	t.Helper()
	key := r.key
	r.awaitCloseRead(key, "the entry into verifying", entered, namesMerge(doneByChecksCheck, doneByChecksMergeCommit))
	r.awaitCloseWaitDocument(key, "the first read after the entry", doneByChecksMergeCommit)
	tester := r.worker(claim.RoleTester)
	r.lookOf(tester, 1, stepRecordsWait)
	tester.endTurn()
	r.awaitIssue(key, "look 1 open with no report", func(issue api.Issue) error {
		production := productionOf(issue)
		if production == nil || production.State != record.ProductionOpen || production.Generation != 1 || production.Merge != doneByChecksMergeCommit {
			return fmt.Errorf("its production term is %+v, want open at generation 1 and merge %s", production, doneByChecksMergeCommit)
		}
		return nil
	})
	if check := readProductionCheck(t, r.st.Pool(), r.records, key); check.Generation != 1 || check.MergeSHA != doneByChecksMergeCommit || check.Looks != 1 || !check.LookOpen {
		t.Fatalf("%s's production check after its look's turn is %+v, want look 1 open at generation 1 at %s", key, check, doneByChecksMergeCommit)
	}
	r.standIn.logRequests()
}

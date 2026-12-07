package workflow

import (
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/testlog"
)

// The tests of an incomplete merge snapshot (record.Merge.Complete): a merge a release before
// recorded on the pull request's row alone, which the entry into verifying and the boot complete
// from that row (completeSnapshotFromRow), and GitHub's answer for the pull request the snapshot
// names, which the close read carries (intake.MergeSnapshotRead, mergeSnapshotRead). Each drives
// the waitRig of close_wait_test.go.

// rootsMerge is the merge of the root's pull request #42 as GitHub reports it: its final head
// headOne, its merge commit waitRootMerge into main of waitRepo, at waitMergedAt.
var rootsMerge = record.Merge{Number: waitRootNumber, Head: headOne, SHA: waitRootMerge, Base: "main", Repo: waitRepo, MergedAt: waitMergedAt}

// mergedRowOf is key's pull request from legion/<key> on waitRepo as a release before left it
// merged: the row alone, naming merge's number, final head, merge commit, base and merged_at, each
// left empty where merge names none.
func mergedRowOf(key string, merge record.Merge) record.PullRequest {
	return record.PullRequest{State: record.PullRequestMerged, Issue: key, Repo: waitRepo, Number: merge.Number, Branch: claim.IssueBranch(key),
		Base: merge.Base, HeadSHA: merge.Head, MergeSHA: merge.SHA, MergedAt: merge.MergedAt, Failing: []string{}}
}

// seedOnRow records key, the root of a tree of its own that runs, standing at at with status, its
// pull request's row row, and snapshot as its merge snapshot where snapshot names a pull request.
func (r *waitRig) seedOnRow(key string, at phase.Phase, status string, row record.PullRequest, snapshot record.Merge) {
	r.t.Helper()
	seedIssue(r.t, r.pool, record.Issue{Key: key, Repo: waitRepo, DefaultBranch: "main", GitHubRepo: waitRepo, Tree: key, Project: "LEGION",
		Title: key, Phase: at, Generation: waitGeneration, Status: status, DispatchStatus: status, Rank: "U", LastDispatchSeq: 1})
	seedTreeLifecycle(r.t, r.pool, key)
	seedPR(r.t, r.pool, row)
	if snapshot.Merged() {
		seedRecord(r.t, r.pool, func(tx pgx.Tx) error {
			written, err := record.NewStore().PutMergeSnapshot(r.t.Context(), tx, key, snapshot)
			if err == nil && !written {
				err = fmt.Errorf("the snapshot %+v of %s was not written", snapshot, key)
			}
			return err
		})
	}
}

// seedRetroOnRow records the root standing in retro, as TestAMergeInRetroWaitsWhenTheIssueReachesMerging
// leaves it once its merge came, with its merger's row, its approved gate and its implementer's
// claim; but its merge stands as a release before recorded a merge made outside merging: on its
// pull request's row row alone, beside snapshot where that names a pull request.
func (r *waitRig) seedRetroOnRow(row record.PullRequest, snapshot record.Merge) {
	r.t.Helper()
	r.seedOnRow(waitRoot, phase.Retro, "retro", row, snapshot)
	seedPhase(r.t, r.pool, record.PhaseRow{Issue: waitRoot, Role: claim.RoleMerger, Claim: "root-merger", HandoffCommit: headOne})
	seedGate(r.t, r.pool, record.DesignGate{Issue: waitRoot, ArtifactID: "artifact-208", LatestVersion: 4, ApprovedVersion: new(4)})
	seedPhase(r.t, r.pool, record.PhaseRow{Issue: waitRoot, Role: claim.RoleImplementer, Claim: "implementer-claim"})
}

// retroCompletes is the root's retro completing, which moves it into merging on its merged pull
// request, and so into verifying.
func (r *waitRig) retroCompletes() {
	r.t.Helper()
	if result := r.fact(intake.HandoffComplete{Issue: waitRoot, Role: claim.RoleImplementer, Claim: "implementer-claim", Generation: waitGeneration,
		Summary: "retro done", Commit: headOne}); result.Refusal != nil {
		r.t.Fatalf("the retro's completion = %+v, want it taken", result.Refusal)
	}
}

// githubAnswers applies GitHub's answer for the pull request issue's incomplete snapshot names, as
// the close read carries it at the issue's generation: merged or not, from head branch, with merge
// in the snapshot's fields.
func (r *waitRig) githubAnswers(issue string, merged bool, branch string, merge record.Merge) {
	r.t.Helper()
	if result := r.fact(intake.MergeSnapshotRead{Issue: issue, Generation: waitGeneration, Merged: merged, Branch: branch, Merge: merge}); result.Refusal != nil {
		r.t.Fatalf("GitHub's answer for %s's pull request = %+v, want it taken", issue, result.Refusal)
	}
}

// snapshotIs fails the test unless key's merge snapshot is want, its time included.
func (r *waitRig) snapshotIs(key string, want record.Merge, why string) {
	r.t.Helper()
	got := r.issue(key)
	if recordMergeOf(got) != recordMergeOf(record.Issue{Merge: want}) || !got.Merge.MergedAt.Equal(want.MergedAt) {
		r.t.Fatalf("%s's merge snapshot %s = %+v, want %+v", key, why, got.Merge, want)
	}
}

// logTo gives the rig's engine a log of its own, and answers it.
func (r *waitRig) logTo() *testlog.Buffer {
	logged := &testlog.Buffer{}
	r.engine.log = slog.New(slog.NewTextHandler(logged, nil))
	return logged
}

// logsAbout says whether logged holds a line at level that names issue and whose field key reads
// value, as the text handler writes them (loggedLine).
func logsAbout(logged *testlog.Buffer, level, issue, key, value string) bool {
	return loggedLine(logged.String(), "level="+level, "issue="+issue+" ", key+"="+strconv.Quote(value)) != ""
}

// beforeMergeNoResult is a before_merge check of the root's Verification document as the results
// read answers it: compared with the root's merged pull request at head, where it has no result.
func beforeMergeNoResult(id, head string) dispatch.CheckBlock {
	number := waitRootNumber
	basis := dispatch.CheckBasis{Kind: dispatch.CheckBasisPullRequest, Commit: head, PullRequest: &number, Merged: true}
	return dispatch.CheckBlock{BlockID: id, ArtifactID: waitDocument, When: dispatch.CheckBeforeMerge, ComparedWith: []dispatch.CheckBasis{basis},
		PassStands: dispatch.PassStands{Answer: dispatch.PassStandsNo, Reason: dispatch.PassStandsReasonNoResult,
			Subjects: []dispatch.PassStandsSubject{{Basis: basis, Answer: dispatch.PassStandsNo, Reason: dispatch.PassStandsReasonNoResult}}}}
}

// An entry into verifying on a merge a release before recorded on the pull request's row alone,
// with no merge snapshot, completes the snapshot from that row: the root's merge came while it
// stood in retro, and its retro's completion enters verifying on the merged row. The snapshot then
// names the row's pull request, final head, merge commit, base and repository, the close waits
// since the row's merged_at, and its checks are read, as at any entry from a merge.
func TestAnEntryIntoVerifyingCompletesTheSnapshotFromTheMergedRow(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, claim.RoleTester)
	rig.seedRetroOnRow(mergedRowOf(waitRoot, rootsMerge), record.Merge{})
	rig.retroCompletes()
	rig.enteredVerifying(waitRoot, waitRootNumber, waitRootMerge, headOne)
}

// The entry never replaces a field the snapshot names: a snapshot of the root's pull request that
// names its merge commit alone keeps that commit, though the merged row names another, and takes
// the final head, base, repository and merged_at it lacked from the row.
func TestAnEntryKeepsEachFieldTheSnapshotNames(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, claim.RoleTester)
	row := rootsMerge
	row.SHA = waitLaterMerge
	rig.seedRetroOnRow(mergedRowOf(waitRoot, row), record.Merge{Number: waitRootNumber, SHA: waitRootMerge})
	rig.retroCompletes()
	rig.enteredVerifying(waitRoot, waitRootNumber, waitRootMerge, headOne)
}

// The entry takes nothing from the merged row of another pull request than the snapshot names: a
// snapshot of #41 that names its merge commit alone still names #41, and nothing of #42's, the
// root's merged row, once the root enters verifying.
func TestAnEntryTakesNothingFromTheRowOfAnotherPullRequest(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, claim.RoleTester)
	earlier := record.Merge{Number: 41, SHA: waitLaterMerge}
	rig.seedRetroOnRow(mergedRowOf(waitRoot, rootsMerge), earlier)
	rig.retroCompletes()
	rig.stands(waitRoot, phase.Verifying, "testing")
	rig.snapshotIs(waitRoot, earlier, "after the entry on #42's row")
}

// GitHub's answer fills what the merged row could not. A row that names the merge commit and no
// base or merged_at leaves the snapshot without them at the entry, and an after_merge check's basis
// on main then counts for nothing: the read stays unread for its merge commit, and no production
// check opens. GitHub's answer for that pull request (intake.MergeSnapshotRead), which the close
// read applies before it reads the checks, fills the base and the merged_at, and keeps the final
// head and merge commit the snapshot names though GitHub's differ. The read after it counts, and the
// production check opens at the snapshot's merge commit.
func TestGitHubsAnswerFillsTheBaseTheMergedRowLacks(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, claim.RoleTester)
	row := rootsMerge
	row.Base, row.MergedAt = "", time.Time{}
	rig.seedRetroOnRow(mergedRowOf(waitRoot, row), record.Merge{})
	rig.retroCompletes()
	rig.stands(waitRoot, phase.Verifying, "testing")
	rig.snapshotIs(waitRoot, row, "after the entry on a row with no base")

	rig.read(waitRoot, answerOf(waitRoot, nil, passing("c-after", waitRootMerge)))
	if stored := rig.stored(waitRoot); stored.Unread == nil || !strings.HasPrefix(stored.Unread.Cause, "no basis of the read names the merge commit "+waitRootMerge) {
		t.Fatalf("the stored wait before GitHub's answer = %+v, want it unread: no basis of the read names the merge commit %s", stored, waitRootMerge)
	}
	if check := productionCheck(t, rig.pool, waitRoot); check != nil {
		t.Fatalf("the production check before GitHub's answer = %+v, want none: the read did not count", check)
	}

	rig.githubAnswers(waitRoot, true, claim.IssueBranch(waitRoot), record.Merge{Number: waitRootNumber, Head: headTwo, SHA: waitLaterMerge, Base: "main",
		Repo: waitRepo, MergedAt: waitMergedAt})
	rig.snapshotIs(waitRoot, rootsMerge, "after GitHub's answer")

	rig.read(waitRoot, answerOf(waitRoot, nil, passing("c-after", waitRootMerge)))
	if stored := rig.stored(waitRoot); stored.Unread != nil {
		t.Fatalf("the stored wait after GitHub's answer = %+v, want the read counted", stored)
	}
	if check := rig.check(waitRoot); !check.Open() || check.Generation != waitGeneration || check.MergeSHA != waitRootMerge {
		t.Fatalf("the production check after the read = %+v, want generation %d's open at %s", check, waitGeneration, waitRootMerge)
	}
}

// A snapshot that names its pull request, merge commit, base and repository and no final head
// leaves a before_merge check unread: the close reads such a check at the merge's final head
// (record.CloseFacts.checkAtMergeHead), which the snapshot does not name. The head is filled from
// the merged row at the entry into verifying, or, where the row names none either, from GitHub's
// answer, and the close then reads the check at that head: it waits for the check's result there,
// and no longer for a read.
func TestTheCloseReadsABeforeMergeCheckAtTheFilledHead(t *testing.T) {
	t.Parallel()
	noHead := rootsMerge
	noHead.Head = ""
	atHead := answerOf(waitRoot, nil, beforeMergeNoResult("c-before", headOne))
	readsAtHead := func(t *testing.T, rig *waitRig) {
		t.Helper()
		stored := rig.stored(waitRoot)
		if stored.Unread != nil || len(stored.Checks) != 1 || stored.Checks[0].ID != "c-before" || stored.Checks[0].When != dispatch.CheckBeforeMerge ||
			stored.Checks[0].Reason != dispatch.PassStandsReasonNoResult {
			t.Fatalf("the stored wait = %+v, want the read counted and c-before waiting for its result at %s", stored, headOne)
		}
	}

	t.Run("from the merged row at the entry", func(t *testing.T) {
		t.Parallel()
		rig := newWaitRig(t, "")
		rig.seedRetroOnRow(mergedRowOf(waitRoot, rootsMerge), noHead)
		rig.retroCompletes()
		rig.stands(waitRoot, phase.Verifying, "testing")
		rig.snapshotIs(waitRoot, rootsMerge, "after the entry")
		rig.read(waitRoot, atHead)
		readsAtHead(t, rig)
	})

	t.Run("from GitHub's answer where the row names no head", func(t *testing.T) {
		t.Parallel()
		rig := newWaitRig(t, "")
		rig.seedRetroOnRow(mergedRowOf(waitRoot, noHead), noHead)
		rig.retroCompletes()
		rig.stands(waitRoot, phase.Verifying, "testing")
		rig.snapshotIs(waitRoot, noHead, "after the entry on a row with no head")
		rig.read(waitRoot, atHead)
		if stored := rig.stored(waitRoot); stored.Unread == nil || len(stored.Checks) != 0 {
			t.Fatalf("the stored wait before GitHub's answer = %+v, want it unread: no head to read c-before at", stored)
		}
		rig.githubAnswers(waitRoot, true, claim.IssueBranch(waitRoot), rootsMerge)
		rig.snapshotIs(waitRoot, rootsMerge, "after GitHub's answer")
		rig.read(waitRoot, atHead)
		readsAtHead(t, rig)
	})
}

// GitHub's answer for the pull request an incomplete snapshot names (intake.MergeSnapshotRead)
// fills the fields the snapshot lacks only where it answers a merge of the issue: of the pull
// request the snapshot names, at the generation the read began at, merged, from a branch of the
// issue, and into no other issue's pull request branch (LEGION-210's here). Every other answer
// writes nothing and is logged with why, a warning where GitHub answers no merge of the issue. An
// answer that writes fills only what the snapshot lacks and keeps every field it names. The
// control is an answer that fills the base the snapshot lacked.
func TestGitHubsAnswerFillsOnlyTheMissingFieldsOfTheIssuesOwnMerge(t *testing.T) {
	t.Parallel()
	const other, otherNumber = "LEGION-210", 44
	noBase := rootsMerge
	noBase.Base = ""
	for _, tc := range []struct {
		name     string
		snapshot record.Merge
		answer   func(read *intake.MergeSnapshotRead)
		want     record.Merge
		// level, field and said are the line the engine logs: at level, naming the issue, its field
		// reading said.
		level, field, said string
	}{
		{name: "control: GitHub answers the pull request merged from the issue's branch into main", snapshot: noBase,
			answer: func(*intake.MergeSnapshotRead) {}, want: rootsMerge,
			level: "INFO", field: "msg", said: "workflow: an incomplete merge snapshot is completed from GitHub's answer for its pull request"},
		{name: "GitHub does not answer the pull request merged", snapshot: noBase,
			answer: func(read *intake.MergeSnapshotRead) { read.Merged = false }, want: noBase,
			level: "WARN", field: "reason", said: "GitHub answers pull request #42 as not merged"},
		{name: "GitHub answers another pull request than the snapshot names", snapshot: noBase,
			answer: func(read *intake.MergeSnapshotRead) { read.Merge.Number = 43 }, want: noBase,
			level: "INFO", field: "msg", said: "workflow: GitHub's answer is of another pull request than the incomplete merge snapshot names now; the snapshot stays as it stands"},
		{name: "the snapshot names no pull request", snapshot: record.Merge{},
			answer: func(*intake.MergeSnapshotRead) {}, want: record.Merge{},
			level: "INFO", field: "msg", said: "workflow: GitHub's answer is of another pull request than the incomplete merge snapshot names now; the snapshot stays as it stands"},
		{name: "GitHub's base is the branch of another issue's pull request", snapshot: noBase,
			answer: func(read *intake.MergeSnapshotRead) { read.Merge.Base = claim.IssueBranch(other) }, want: noBase,
			level: "WARN", field: "reason", said: fmt.Sprintf("GitHub answers pull request #42 merged into legion/%s, the branch of %s's pull request #%d", other, other, otherNumber)},
		{name: "GitHub answers the pull request from another issue's branch", snapshot: noBase,
			answer: func(read *intake.MergeSnapshotRead) { read.Branch = claim.IssueBranch(other) }, want: noBase,
			level: "WARN", field: "reason", said: fmt.Sprintf("GitHub answers pull request #42 from branch \"legion/%s\", which is no branch of %s", other, waitRoot)},
		{name: "GitHub's answer differs in fields the snapshot names", snapshot: noBase,
			answer: func(read *intake.MergeSnapshotRead) {
				read.Merge = record.Merge{Number: waitRootNumber, Head: headTwo, SHA: waitLaterMerge, Base: "main", Repo: "sjawhar/renamed", MergedAt: waitMergedAt.Add(time.Hour)}
			}, want: rootsMerge},
		{name: "the read began at another generation", snapshot: noBase,
			answer: func(read *intake.MergeSnapshotRead) { read.Generation = waitGeneration - 1 }, want: noBase},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newWaitRig(t, "")
			logged := rig.logTo()
			rig.seedOnRow(waitRoot, phase.Verifying, "testing", mergedRowOf(waitRoot, noBase), tc.snapshot)
			rig.seedOnRow(other, phase.Implementing, "in_progress", record.PullRequest{State: record.PullRequestOpen, Issue: other, Repo: waitRepo,
				Number: otherNumber, Branch: claim.IssueBranch(other), Base: "main", HeadSHA: headThree, Failing: []string{}}, record.Merge{})
			read := intake.MergeSnapshotRead{Issue: waitRoot, Generation: waitGeneration, Merged: true, Branch: claim.IssueBranch(waitRoot), Merge: rootsMerge}
			tc.answer(&read)
			if result := rig.fact(read); result.Refusal != nil {
				t.Fatalf("GitHub's answer = %+v, want it taken", result.Refusal)
			}
			rig.snapshotIs(waitRoot, tc.want, "after GitHub's answer")
			if tc.level != "" && !logsAbout(logged, tc.level, waitRoot, tc.field, tc.said) {
				t.Fatalf("the engine's log = %s, want a %s line naming %s with %s %q", logged.String(), tc.level, waitRoot, tc.field, tc.said)
			}
		})
	}
}

// The boot completes, from the merged row of its task that merges, the snapshot of each issue a
// release before left standing in verifying with an incomplete one, and reads its checks. It takes
// nothing for an issue whose snapshot is complete, though its row names other fields, nothing for
// an issue that does not stand in verifying, and nothing from a row merged into another issue's
// branch (record.PullRequest.MergedIntoIssueBase).
func TestTheBootCompletesTheSnapshotOfAnIssueInVerifying(t *testing.T) {
	t.Parallel()
	const complete, implementing, stacked = "LEGION-211", "LEGION-212", "LEGION-213"
	rig := newWaitRig(t, "")
	rig.seedOnRow(waitRoot, phase.Verifying, "testing", mergedRowOf(waitRoot, rootsMerge), record.Merge{})
	kept := record.Merge{Number: 47, Head: headTwo, SHA: waitChildMerge, Base: "main", Repo: waitRepo, MergedAt: waitMergedAt}
	rig.seedOnRow(complete, phase.Verifying, "testing", mergedRowOf(complete, record.Merge{Number: 47, Head: headThree, SHA: waitLaterMerge,
		Base: "main", MergedAt: waitMergedAt.Add(time.Hour)}), kept)
	rig.seedOnRow(implementing, phase.Implementing, "in_progress", mergedRowOf(implementing, record.Merge{Number: 48, Head: headOne, SHA: waitRootMerge,
		Base: "main", MergedAt: waitMergedAt}), record.Merge{})
	onBranch := mergedRowOf(stacked, record.Merge{Number: 49, Head: headTwo, SHA: waitChildMerge, Base: claim.IssueBranch(complete), MergedAt: waitMergedAt})
	onBranch.MergedIntoIssueBase = true
	rig.seedOnRow(stacked, phase.Verifying, "testing", onBranch, record.Merge{})

	rig.fact(intake.DaemonBooted{Boot: 1})
	rig.stands(waitRoot, phase.Verifying, "testing")
	rig.snapshotIs(waitRoot, rootsMerge, "after the boot")
	if got := rig.rows(waitRoot, "close_read"); got != 1 {
		t.Fatalf("%s's close_read rows after the boot = %d, want one", waitRoot, got)
	}
	rig.snapshotIs(complete, kept, "after the boot, its snapshot complete before it")
	rig.snapshotIs(implementing, record.Merge{}, "after the boot, in implementing")
	rig.snapshotIs(stacked, record.Merge{}, "after the boot, its row merged into another issue's branch")
}

// Where neither the merged row nor GitHub can give an incomplete snapshot the base it lacks, it
// stays unnamed: the boot fills from the row what the row names, and the base, which it names no
// more than the snapshot, stays empty; GitHub's answer that the pull request is not merged writes
// nothing, and the engine warns, naming the issue and the reason, so a close whose merge cannot be
// read is seen to wait.
func TestTheBootAndANotMergedAnswerLeaveTheBaseUnnamed(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, "")
	logged := rig.logTo()
	row := rootsMerge
	row.Base = ""
	rig.seedOnRow(waitRoot, phase.Verifying, "testing", mergedRowOf(waitRoot, row), record.Merge{Number: waitRootNumber, SHA: waitRootMerge})

	rig.fact(intake.DaemonBooted{Boot: 1})
	rig.snapshotIs(waitRoot, row, "after the boot")
	if got := rig.rows(waitRoot, "close_read"); got != 1 {
		t.Fatalf("close_read rows after the boot = %d, want one", got)
	}

	rig.githubAnswers(waitRoot, false, claim.IssueBranch(waitRoot), rootsMerge)
	rig.snapshotIs(waitRoot, row, "after GitHub answered the pull request not merged")
	if reason := "GitHub answers pull request #42 as not merged"; !logsAbout(logged, "WARN", waitRoot, "reason", reason) {
		t.Fatalf("the engine's log = %s, want a WARN line naming %s with the reason %q", logged.String(), waitRoot, reason)
	}
}

// The boot fills a missing base without replacing the incomplete snapshot's named fields.
// A snapshot of another pull request keeps every field, including its missing base.
func TestTheBootKeepsTheFieldsAnIncompleteSnapshotNames(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		number int
		base   string
	}{
		{name: "the same pull request", number: waitRootNumber, base: "main"},
		{name: "another pull request", number: waitRootNumber - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newWaitRig(t, "")
			snapshot := record.Merge{Number: tc.number, Head: headTwo, SHA: waitLaterMerge, Repo: "acme/kept",
				MergedAt: waitMergedAt.Add(-time.Hour)}
			rig.seedOnRow(waitRoot, phase.Verifying, "testing", mergedRowOf(waitRoot, rootsMerge), snapshot)

			rig.fact(intake.DaemonBooted{Boot: 1})

			want := snapshot
			want.Base = tc.base
			rig.snapshotIs(waitRoot, want, "after the boot beside a conflicting merged row")
		})
	}
}

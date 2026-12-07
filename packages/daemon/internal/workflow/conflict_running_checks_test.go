package workflow

import (
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/classify"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// A head that conflicts with its base can still have checks running, and a merge pushed onto it
// while they run cancels them. So where the base's rules decide a
// confirmed conflict - implementing, an acceptance a step of the task follows (the plan
// `implementer acceptance:owner reviewer`, whose line is implementing, accepting, reviewing,
// retro, merging), and held from implementing - a required check with no pass asks for nothing
// while the read shows a check of the head running (record.HeadChecksRunning): the conflict is on
// record, no merge-forward row is queued and the record holds no ask. The settlement of the
// head's checks owes a read of its merge state (Config.ReadMergeState), and that read of the
// same head, with nothing pushed to the head or the base in between, decides again on the checks
// as they ended: one ask of required-check-not-green that names the required check that failed,
// and not the one that passed, on the record's ask and on its row, whose message names it;
// and nothing where every required check passed.
func TestAConflictPutOffForRunningChecksIsAskedOnceTheyEnd(t *testing.T) {
	t.Parallel()
	// The base requires ci and lint. While the head's checks run, no settlement stands for it, so
	// neither has a pass on it.
	rules := &record.BaseRules{Required: []string{"ci", "lint"}}
	running := conflictingRead(rules)
	running.HeadChecks = record.HeadChecksRunning
	for _, place := range []struct {
		name string
		seed func(t *testing.T) *pgxpool.Pool
		// at is the phase the ask names, and stands the phase the issue stands in.
		at, stands phase.Phase
	}{
		{"implementing", func(t *testing.T) *pgxpool.Pool {
			return seedConflictIssue(t, phase.Implementing, "in_progress", record.PullRequest{})
		}, phase.Implementing, phase.Implementing},
		{"accepting with a step of the task after it", func(t *testing.T) *pgxpool.Pool {
			return plannedConflictIssue(t, phase.Accepting, record.PullRequest{}, "implementer", "acceptance:owner", "reviewer")
		}, phase.Accepting, phase.Accepting},
		{"held from implementing", func(t *testing.T) *pgxpool.Pool {
			pool := seedConflictIssue(t, phase.Implementing, "in_progress", record.PullRequest{})
			holdFrom(t, pool, "LEGION-208", phase.Implementing)
			return pool
		}, phase.Implementing, phase.Held},
	} {
		for _, ended := range []struct {
			name    string
			settled intake.Fact
			// checks is what the ask names, nil where nothing is asked.
			checks []string
		}{
			{"the required check ci failed", settledRunsAt(conflictHead, 1, []record.AttemptRun{{Name: "ci", ID: 1}, {Name: "lint", ID: 2}}, "ci"),
				[]string{"ci"}},
			{"every required check passed", settledRunsAt(conflictHead, 1, []record.AttemptRun{{Name: "ci", ID: 1}, {Name: "lint", ID: 2}}), nil},
		} {
			t.Run(place.name+", "+ended.name, func(t *testing.T) {
				pool := place.seed(t)
				applyRefusingNothing(t, pool, readsAfter(0), running)
				applyRefusingNothing(t, pool, readsAfter(conflictConfirmWait), running)
				if pr := recordedPR(t, pool, "LEGION-208"); pr.ConflictingHead != conflictHead || pr.HeadChecks != record.HeadChecksRunning || pr.MergeForward != nil {
					t.Fatalf("while the head's checks run the record holds %q conflicting, the head's checks %q and the ask %+v; want the conflict at %s on record, its checks running and no ask",
						pr.ConflictingHead, pr.HeadChecks, pr.MergeForward, conflictHead)
				}
				if messages := mergeForwardMessages(t, pool); len(messages) != 0 {
					t.Fatalf("while the head's checks run the merge-forward messages are %+v, want none: a merge pushed now would cancel them", messages)
				}

				var asked []string
				settling := readsAfter(2 * time.Minute)
				settling.cfg.ReadMergeState = func(key string) { asked = append(asked, key) }
				applyRefusingNothing(t, pool, settling, ended.settled)
				if !slices.Equal(asked, []string{"LEGION-208"}) {
					t.Fatalf("the settlement of the head's checks asked for reads of %v, want one read of LEGION-208: the conflict put off while they ran is decided again once they end", asked)
				}

				// The read the settlement owed: the same head, still conflicting, its checks ended.
				applyRefusingNothing(t, pool, readsAfter(3*time.Minute), conflictingRead(rules))
				pr := recordedPR(t, pool, "LEGION-208")
				if pr.HeadSHA != conflictHead || pr.ConflictingHead != conflictHead {
					t.Fatalf("the record stands at %s with %q conflicting, want %s and its conflict: nothing was pushed", pr.HeadSHA, pr.ConflictingHead, conflictHead)
				}
				if got := issuePhase(t, pool); got != place.stands {
					t.Fatalf("the issue is in %s, want it still in %s", got, place.stands)
				}
				messages := mergeForwardMessages(t, pool)
				if ended.checks == nil {
					if len(messages) != 0 || pr.MergeForward != nil {
						t.Fatalf("with every required check passed the merge-forward messages are %+v and the record's ask %+v, want none", messages, pr.MergeForward)
					}
					return
				}
				want := withChecks(implementerAsked(place.at, record.ConflictCheckNotGreen), ended.checks...)
				if !reflect.DeepEqual(messages, []record.MergeForwardMessage{want}) {
					t.Fatalf("the merge-forward messages are %+v, want the one ask %+v", messages, want)
				}
				if said := messages[0].Message("LEGION-208", "sjawhar/legion"); !strings.Contains(said, strconv.Quote("ci")) || strings.Contains(said, strconv.Quote("lint")) {
					t.Fatalf("the ask reads %q, want it to name the required check ci, which failed, and not lint, which passed", said)
				}
				if asked := pr.MergeForward; asked == nil || asked.Head != conflictHead || asked.Asked() != claim.RoleImplementer || asked.Phase != place.at ||
					asked.Why != record.ConflictCheckNotGreen || !slices.Equal(asked.Checks, ended.checks) {
					t.Fatalf("the record's ask = %+v, want the implementer asked in %s for %s naming %q", asked, place.at, record.ConflictCheckNotGreen, ended.checks)
				}
			})
		}
	}
}

// A read of the merge state can be in flight across the last CI settlement of the head: it read
// GitHub's rollup while ci still ran, and it applies its fact only once the settlement has
// committed. So the settlement owes a read of the merge state (Config.ReadMergeState) wherever the
// decision on the head's conflict reads the head's checks, whatever the record holds of them: a
// first conflicting read waiting for its second, whose confirming read is the one in flight, in
// implementing and in reviewing after the reviewer's technical handoff at the head; and a
// confirmed conflict whose record holds the checks concluded, every required check passed, before
// ci is run again and fails. The stale read in flight asks nothing either way: applied first, it
// confirms the conflict and puts it off for the check it saw running (classify.ConflictNeedsMerge);
// applied after the owed read, it was read before the read the record holds
// (record.PullRequest.StateReadAt) and is dropped. The owed read, made after the settlement,
// decides the conflict on the checks as they ended. In implementing that is one ask of
// required-check-not-green naming ci, on the record and on its row. In reviewing after the
// technical handoff it is the review's own decision, which asks a merge only for a required check
// with no result at the head: ci failed there, so nothing is asked, and the issue stays in
// reviewing with the handoff at the conflicting head.
func TestASettlementDuringTheConfirmingReadIsDecidedAgain(t *testing.T) {
	t.Parallel()
	rules := &record.BaseRules{Required: []string{"ci"}}
	// stale is the read that confirms the first one conflictConfirmWait after it, made while ci ran.
	stale := conflictingRead(rules)
	stale.ReadAt = firstConflictRead.Add(conflictConfirmWait)
	stale.HeadChecks = record.HeadChecksRunning
	// owed is the read the settlement owes, made after the settlement, with the head's checks ended.
	owed := conflictingRead(rules)
	owed.ReadAt = firstConflictRead.Add(conflictConfirmWait + 2*time.Second)
	firstRead := func(t *testing.T, pool *pgxpool.Pool) {
		unread := conflictingRead(rules)
		unread.HeadChecks = record.HeadChecksUnread
		applyRefusingNothing(t, pool, readsAfter(0), unread)
		if pr := recordedPR(t, pool, "LEGION-208"); pr.ConflictRead == nil || pr.ConflictRead.Head != conflictHead || !pr.ConflictRead.At.Equal(firstConflictRead) ||
			pr.ConflictingHead != "" || pr.HeadChecks != record.HeadChecksUnread {
			t.Fatalf("after the first conflicting read the record holds the first read %+v, %q conflicting and the head's checks %q; want the first read at %s waiting, no conflict confirmed and the checks unread",
				pr.ConflictRead, pr.ConflictingHead, pr.HeadChecks, conflictHead)
		}
	}
	inImplementing := func(t *testing.T) *pgxpool.Pool {
		return seedConflictIssue(t, phase.Implementing, "in_progress", record.PullRequest{})
	}
	// reviewed is the issue in reviewing after the reviewer's technical handoff at the head, which
	// decides nothing, applied by an engine whose reads of the merge state are not the settlement's.
	reviewed := func(t *testing.T) *pgxpool.Pool {
		pool := seedConflictIssue(t, phase.Reviewing, "needs_review", record.PullRequest{})
		handing := readsAfter(0)
		handing.cfg.ReadMergeState = func(string) {}
		applyRefusingNothing(t, pool, handing, intake.HandoffComplete{Generation: 1, Issue: "LEGION-208", Role: claim.RoleReviewer,
			Claim: "reviewer-claim", Summary: "technical review finished", Commit: conflictHead, HandoffRecord: "review-1", HandoffVersion: 1})
		return pool
	}
	failed := settledRunsAt(conflictHead, 1, []record.AttemptRun{{Name: "ci", ID: 1}}, "ci")
	for _, tc := range []struct {
		name string
		// seed leaves the issue standing in at before its conflict.
		seed func(t *testing.T) *pgxpool.Pool
		at   phase.Phase
		// conflict leaves the head's conflict on record before the settlement: a first read
		// waiting for its second, or a confirmed conflict.
		conflict func(t *testing.T, pool *pgxpool.Pool)
		settled  intake.Fact
		// reads are the reads applied after the settlement, in order, and asksAt the one that asks,
		// len(reads) where none does.
		reads  []intake.PullRequestMergeability
		asksAt int
	}{
		{"a first conflicting read, its confirming read applied after the settlement and before the owed read",
			inImplementing, phase.Implementing, firstRead, failed, []intake.PullRequestMergeability{stale, owed}, 1},
		{"a first conflicting read, the owed read applied before the confirming read",
			inImplementing, phase.Implementing, firstRead, failed, []intake.PullRequestMergeability{owed, stale}, 0},
		{"a confirmed conflict with every required check passed, ci run again and failed",
			inImplementing, phase.Implementing,
			func(t *testing.T, pool *pgxpool.Pool) {
				applyRefusingNothing(t, pool, readsAfter(0), settledRunsAt(conflictHead, 1, []record.AttemptRun{{Name: "ci", ID: 1}}))
				confirmsConflict(t, pool, rules)
				if pr := recordedPR(t, pool, "LEGION-208"); pr.ConflictingHead != conflictHead || pr.HeadChecks != record.HeadChecksConcluded || pr.MergeForward != nil {
					t.Fatalf("with ci passed the record holds %q conflicting, the head's checks %q and the ask %+v; want the conflict at %s on record, its checks concluded and no ask",
						pr.ConflictingHead, pr.HeadChecks, pr.MergeForward, conflictHead)
				}
				if messages := mergeForwardMessages(t, pool); len(messages) != 0 {
					t.Fatalf("with ci passed the merge-forward messages are %+v, want none", messages)
				}
			},
			settledRunsAt(conflictHead, 2, []record.AttemptRun{{Name: "ci", ID: 2}}, "ci"), []intake.PullRequestMergeability{owed}, 0},
		{"in reviewing after the technical handoff, a first conflicting read, its confirming read applied after the settlement and before the owed read",
			reviewed, phase.Reviewing, firstRead, failed, []intake.PullRequestMergeability{stale, owed}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := tc.seed(t)
			tc.conflict(t, pool)

			var asked []string
			settling := readsAfter(conflictConfirmWait + time.Second)
			settling.cfg.ReadMergeState = func(key string) { asked = append(asked, key) }
			applyRefusingNothing(t, pool, settling, tc.settled)
			if !slices.Equal(asked, []string{"LEGION-208"}) {
				t.Fatalf("the settlement of the conflicting head asked for reads of %v, want one read of LEGION-208: a read in flight across it can still record the checks running", asked)
			}

			want := withChecks(implementerAsked(phase.Implementing, record.ConflictCheckNotGreen), "ci")
			for i, read := range tc.reads {
				applyRefusingNothing(t, pool, readsAfter(conflictConfirmWait+time.Duration(3+i)*time.Second), read)
				pr, messages := recordedPR(t, pool, "LEGION-208"), mergeForwardMessages(t, pool)
				if pr.ConflictingHead != conflictHead {
					t.Fatalf("after read %d (read at %s, checks %q) the record holds %q conflicting, want the conflict at %s confirmed", i+1, read.ReadAt, read.HeadChecks, pr.ConflictingHead, conflictHead)
				}
				if i < tc.asksAt {
					because := "a merge pushed while ci runs would cancel it"
					if read.HeadChecks == record.HeadChecksConcluded {
						because = "after the technical handoff a required check with a result at the head, ci's failure, asks no merge"
					}
					if len(messages) != 0 || pr.MergeForward != nil {
						t.Fatalf("after read %d (read at %s, checks %q) the merge-forward messages are %+v and the record's ask %+v, want none: %s",
							i+1, read.ReadAt, read.HeadChecks, messages, pr.MergeForward, because)
					}
					continue
				}
				if !reflect.DeepEqual(messages, []record.MergeForwardMessage{want}) {
					t.Fatalf("after read %d (read at %s, checks %q) the merge-forward messages are %+v, want the one ask %+v", i+1, read.ReadAt, read.HeadChecks, messages, want)
				}
				if asked := pr.MergeForward; asked == nil || asked.Head != conflictHead || asked.Asked() != claim.RoleImplementer || asked.Phase != phase.Implementing ||
					asked.Why != record.ConflictCheckNotGreen || !slices.Equal(asked.Checks, []string{"ci"}) {
					t.Fatalf("after read %d (read at %s, checks %q) the record's ask = %+v, want the implementer asked in implementing for %s naming ci",
						i+1, read.ReadAt, read.HeadChecks, asked, record.ConflictCheckNotGreen)
				}
			}

			pr := recordedPR(t, pool, "LEGION-208")
			if pr.HeadSHA != conflictHead || pr.HeadChecks != record.HeadChecksConcluded || !pr.StateReadAt.Equal(owed.ReadAt) {
				t.Fatalf("the record stands at %s with the head's checks %q read at %s, want %s, nothing pushed, and the owed read's concluded checks read at %s",
					pr.HeadSHA, pr.HeadChecks, pr.StateReadAt, conflictHead, owed.ReadAt)
			}
			if got := issuePhase(t, pool); got != tc.at {
				t.Fatalf("the issue is in %s, want it still in %s", got, tc.at)
			}
			if tc.at == phase.Reviewing {
				if reviewer := phaseRowOf(t, pool, claim.RoleReviewer); !classify.ReviewedConflictingHead(&reviewer, &pr) {
					t.Fatalf("the reviewer's row holds the handoff %q at %s with the decision %+v, and the record holds %q conflicting; want the technical handoff at the conflicting head %s, undecided",
						reviewer.HandoffRecord, reviewer.HandoffCommit, reviewer.Decision, pr.ConflictingHead, conflictHead)
				}
			}
		})
	}
}

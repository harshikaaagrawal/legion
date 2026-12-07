package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// firstConflictRead is when the first CONFLICTING read of these tests is made. Each later read is
// applied through an engine whose clock stands that long after it (mergingEngineAt): a fact a test
// mints carries no read time, so the engine's clock times both reads (mergeability).
var firstConflictRead = time.Date(2026, 11, 19, 1, 0, 0, 0, time.UTC)

// conflictHead is the head of #42 GitHub answers CONFLICTING with main (seedConflictIssue), and
// forwardHead the head the implementer's merge of main forward onto it leaves. Each is spelled as
// GitHub spells a commit (headOne, headTwo), so a text that names a head names it by a word that
// says nothing else.
const (
	conflictHead = headOne
	forwardHead  = headTwo
)

// readsAfter is an engine whose clock stands d after the first read.
func readsAfter(d time.Duration) *Engine { return mergingEngineAt(firstConflictRead.Add(d)) }

// seedConflictIssue seeds LEGION-208 standing in at with Dispatch status status (standsIn), its
// open pull request #42 at conflictHead onto main as pr records it otherwise, the implementer's
// phases row, and the phases row of the phase's own worker where that is another role, as the
// issue stands when GitHub first answers its head CONFLICTING. Each row names its role's own claim
// (seededClaim), as a completion of that role wrote it: the claim a later entry of a plan's step
// on that row is read as working it (record.WorkerClaim).
func seedConflictIssue(t *testing.T, at phase.Phase, status string, pr record.PullRequest) *pgxpool.Pool {
	t.Helper()
	pool := migratedPool(t)
	standsIn(t, pool, at, status)
	pr.State, pr.Issue, pr.Repo, pr.Number, pr.Branch, pr.Base, pr.HeadSHA =
		record.PullRequestOpen, "LEGION-208", "sjawhar/legion", 42, "legion/LEGION-208", "main", conflictHead
	if pr.Failing == nil {
		pr.Failing = []string{}
	}
	seedPR(t, pool, pr)
	seedPhase(t, pool, record.PhaseRow{Issue: "LEGION-208", Role: claim.RoleImplementer, Claim: seededClaim(t, claim.RoleImplementer), Entry: 1})
	if worker := RoleFor(at); worker != "" && worker != claim.RoleImplementer && worker != claim.RoleArchitect {
		seedPhase(t, pool, record.PhaseRow{Issue: "LEGION-208", Role: worker, Claim: seededClaim(t, worker), Entry: 1})
	}
	return pool
}

// settledGreen is a pull request whose CI settled at conflictHead with a run of each name given,
// every one of them succeeded, as the record keeps a settlement (classify.ApplySettlement).
func settledGreen(names ...string) record.PullRequest {
	runs := make([]record.AttemptRun, len(names))
	for i, name := range names {
		runs[i] = record.AttemptRun{Name: name, ID: int64(i + 1), Head: conflictHead, Conclusion: record.RunSucceeded}
	}
	return record.PullRequest{CheckedHead: conflictHead, CheckRuns: runs, Failing: []string{}, Cancelled: []string{}}
}

// conflictingRead is the daemon's read of #42 finding its head CONFLICTING with main, carrying the
// base's rules as the daemon read them.
func conflictingRead(rules *record.BaseRules) intake.PullRequestMergeability {
	return intake.PullRequestMergeability{Repo: "sjawhar/legion", Number: 42, Base: "main", HeadSHA: conflictHead,
		Mergeable: record.MergeabilityConflicting, MergeState: record.MergeStateDirty, HeadChecks: record.HeadChecksConcluded, Rules: rules}
}

// confirmsConflict is a first CONFLICTING read and the second read that confirms it, one
// conflictConfirmWait later.
func confirmsConflict(t *testing.T, pool *pgxpool.Pool, rules *record.BaseRules) {
	t.Helper()
	applyRefusingNothing(t, pool, readsAfter(0), conflictingRead(rules))
	applyRefusingNothing(t, pool, readsAfter(conflictConfirmWait), conflictingRead(rules))
}

// approvesAsTheReviewer is the reviewer's own approval of head with review id id, submitted at
// submitted and applied by engine: a review of the review App whose Legion footer names head and
// the session the reviewer's claim records, which it seeds (seedClaimSession). The reviewer of
// these tests approves and does not complete, and only its own approval ends a round with no
// completion: a person's waits for the completion (reviewRound).
func approvesAsTheReviewer(t *testing.T, pool *pgxpool.Pool, engine *Engine, id int64, head string, submitted time.Time) {
	t.Helper()
	seedClaimSession(t, pool, reviewClaim, "ses-reviewer")
	applyRefusingNothing(t, pool, engine, intake.PullRequestReview{Repo: "sjawhar/legion", Number: 42, ID: id, State: "approved",
		CommitID: head, HeadSHA: head, Author: testReviewApp, Body: reviewBody("ship it", head), SubmittedAt: submitted})
}

// mergeForwardMessages is every merge-forward message the outbox holds, in the order written, each
// decoded as the outbox decodes it (queuedRows).
func mergeForwardMessages(t *testing.T, pool *pgxpool.Pool) []record.MergeForwardMessage {
	t.Helper()
	messages := []record.MergeForwardMessage{}
	for _, row := range queuedRows(t, pool) {
		if message, ok := row.payload.(record.MergeForwardMessage); ok {
			messages = append(messages, message)
		}
	}
	return messages
}

// seededClaim is the claim of role's step that seedConflictIssue leaves, the claim a merge-forward
// message to role reaches: the issue runs no step of a plan, so the claim the record gives each
// role's step is the role's own (record.WorkerClaim).
func seededClaim(t *testing.T, role claim.Role) claim.Token {
	t.Helper()
	return wakeTokenOf(t, "LEGION-208", role)
}

// A merge-forward message is addressed to the claim of the agent that works its role's step, read
// when the workflow writes the row, and each claim is told once. Where the tester's row names
// another claim on its step, `…-reviewer`, the hold is still the tester's: its role is the
// recipient's, never the one the claim's token spells. Where one claim works the implementer's
// and the tester's steps it is told once, by the ask, which covers the hold. The control is the
// tester's row on no step, whose hold goes to the tester's own claim beside the implementer's ask.
// No conflict asks a merge in the tester's round (classify.ConflictDefersForRound), so the ask in
// testing is the one a daemon before this one made (legacyRoundAsk).
func TestAMergeForwardTellsTheWorkerOfEachRolesStepOnce(t *testing.T) {
	t.Parallel()
	why := record.ConflictCheckNotGreen
	both := []record.MergeForwardMessage{implementerAsked(phase.Testing, why), heldIn(claim.RoleTester, phase.Testing, why)}
	for _, tc := range []struct {
		name string
		row  record.PhaseRow
		want []record.MergeForwardMessage
	}{
		{name: "another claim on the tester's step", row: record.PhaseRow{Claim: seededClaim(t, claim.RoleReviewer), StepTask: "b", StepPlace: 2}, want: both},
		{name: "the implementer's claim on the tester's step", row: record.PhaseRow{Claim: seededClaim(t, claim.RoleImplementer), StepTask: "b", StepPlace: 2},
			want: both[:1]},
		{name: "the tester's own claim, on no step", row: record.PhaseRow{Claim: seededClaim(t, claim.RoleImplementer)}, want: both},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := seedConflictIssue(t, phase.Testing, "testing", settledGreen("lint"))
			row := tc.row
			row.Issue, row.Role, row.Entry = "LEGION-208", claim.RoleTester, 1
			seedPhase(t, pool, row)
			confirmsConflict(t, pool, &record.BaseRules{Required: []string{"ci"}})
			legacyRoundAsk(t, pool, conflictConfirmWait, why)
			if got := mergeForwardMessages(t, pool); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("merge-forward messages %+v, want %+v", got, tc.want)
			}
		})
	}
}

// The ready of a launch asks the merge forward again where its claim is the claim of the asked
// role's worker (askAgain), and holds that claim for the merge only where it is no such claim
// (holdStartedWorker), so one agent is never asked to merge and told to stop writing at once. The
// ask here is the implementer's, told launch 1, and the ready is of the tester's role at launch 2:
// where one claim works the implementer's and the tester's steps, a launch of it is a launch of
// the asked role's, and the ready queues the ask again to the implementer at launch 2 and no hold.
// The control is the tester's own claim, whose ready queues no ask and the tester's hold again.
func TestAReadyOfTheClaimThatAlsoWorksTheAskedRolesStepAsksTheMergeAgain(t *testing.T) {
	t.Parallel()
	why := record.ConflictRequiresCurrent
	for _, tc := range []struct {
		name string
		one  bool
		want []record.MergeForwardMessage
	}{
		{name: "one claim on the implementer's and the tester's steps", one: true,
			want: []record.MergeForwardMessage{sentAgain(implementerAsked(phase.Testing, why), 2)}},
		{name: "the tester's own claim", want: []record.MergeForwardMessage{heldIn(claim.RoleTester, phase.Testing, why)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := testerHeldWhileTheImplementerMerges(t)
			asksDelivered(t, pool, 1)
			if tc.one {
				if _, err := pool.Exec(t.Context(), `update phases set claim = $1, step_task = 'a' where issue = 'LEGION-208' and role in ('implementer', 'tester')`,
					string(seededClaim(t, claim.RoleImplementer))); err != nil {
					t.Fatalf("name one claim on both steps: %v", err)
				}
			}
			before := len(mergeForwardMessages(t, pool))
			applyRefusingNothing(t, pool, readsAfter(2*time.Minute), intake.ClaimReady{Issue: "LEGION-208", Role: claim.RoleTester, Launch: 2})
			if got := mergeForwardMessages(t, pool)[before:]; !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("the tester's ready of launch 2 queued the merge-forward messages %+v, want %+v", got, tc.want)
			}
		})
	}
}

// phasesReads is a store that counts its reads of issues' phases rows, one issue's
// (record.Store.Phases) and a batch's (record.Store.PhaseEntries).
type phasesReads struct {
	record.Store
	reads int
}

func (s *phasesReads) Phases(ctx context.Context, tx pgx.Tx, issue string) ([]record.PhaseRow, error) {
	s.reads++
	return s.Store.Phases(ctx, tx, issue)
}

func (s *phasesReads) PhaseEntries(ctx context.Context, tx pgx.Tx, issues []string) (map[record.PhaseRole]record.PhaseEntry, error) {
	s.reads++
	return s.Store.PhaseEntries(ctx, tx, issues)
}

// A worker's ready reads the issue's phases rows once under the fact lock: the claim it is of, the
// conflict notice owed to that claim, the ask of the merge, the hold and the claim the hold is
// addressed to, and the phase's task with the reviewer's round it names each take that one read
// (claimReady). The tester's own claim is held for the implementer's merge, so its ready reaches
// the hold's address (tellRole); a claim that also works the implementer's step is asked the merge
// again, which reads the asked role's worker; a reviewer with nothing pending is given its
// phase's resume task, which names its round; and a reviewer behind the entry its row names, which
// stores no task of it, is sent the phase's resume task at that entry (sendOwedEntry), which names
// its round from that row. On a stored plan the resume task writes the reports of the steps before
// from that read too (standingPart): a reviewer on step 2 of `implementer reviewer`, whose step 1
// reported, is told that report, level with its entry and behind it alike.
func TestAWorkersReadyReadsTheIssuesPhasesRowsOnce(t *testing.T) {
	t.Parallel()
	ready := func(t *testing.T, pool *pgxpool.Pool, role claim.Role) int {
		t.Helper()
		engine := readsAfter(2 * time.Minute)
		// The boot's pass the daemon runs before any fact runs first, outside the count
		// (bootBefore), and the ready is applied alone.
		bootBefore(t, pool, engine)
		counted := &phasesReads{Store: engine.store}
		engine.store = counted
		result, err := intake.ApplyFact(t.Context(), pool, "supervise", "ready", intake.ClaimReady{Issue: "LEGION-208", Role: role, Launch: 2}, engine, admissionStub{})
		if err != nil || result.Refusal != nil {
			t.Fatalf("apply the %s's ready: %+v, %v", role, result.Refusal, err)
		}
		return counted.reads
	}
	t.Run("the tester's own claim, held for the implementer's merge", func(t *testing.T) {
		pool := testerHeldWhileTheImplementerMerges(t)
		asksDelivered(t, pool, 1)
		before := len(mergeForwardMessages(t, pool))
		if reads := ready(t, pool, claim.RoleTester); reads != 1 {
			t.Fatalf("the tester's ready read the phases rows %d times, want once", reads)
		}
		if got := mergeForwardMessages(t, pool)[before:]; len(got) != 1 || got[0].Step != record.MergeForwardHold {
			t.Fatalf("the tester's ready queued %+v, want its hold", got)
		}
	})
	t.Run("a claim that also works the implementer's step", func(t *testing.T) {
		pool := testerHeldWhileTheImplementerMerges(t)
		asksDelivered(t, pool, 1)
		if _, err := pool.Exec(t.Context(), `update phases set claim = $1, step_task = 'a' where issue = 'LEGION-208' and role in ('implementer', 'tester')`,
			string(seededClaim(t, claim.RoleImplementer))); err != nil {
			t.Fatalf("name one claim on both steps: %v", err)
		}
		if reads := ready(t, pool, claim.RoleTester); reads != 1 {
			t.Fatalf("the tester's ready read the phases rows %d times, want once", reads)
		}
	})
	t.Run("a reviewer given its phase's resume task", func(t *testing.T) {
		pool := migratedPool(t)
		stepRoot(t, pool, phase.Reviewing)
		seedPhaseWorker(t, pool, "LEGION-208", claim.RoleReviewer, "")
		if reads := ready(t, pool, claim.RoleReviewer); reads != 1 {
			t.Fatalf("the reviewer's ready read the phases rows %d times, want once", reads)
		}
		if starts := superviseRowsOf(t, pool, "LEGION-208", "start"); len(starts) != 1 || starts[0].Role != claim.RoleReviewer || !starts[0].ResumeTask {
			t.Fatalf("the reviewer's ready queued the starts %+v, want its phase's resume task", starts)
		}
	})
	t.Run("a reviewer behind its entry with no stored task", func(t *testing.T) {
		pool := migratedPool(t)
		stepRoot(t, pool, phase.Reviewing)
		seedPhaseWorker(t, pool, "LEGION-208", claim.RoleReviewer, "")
		// The row names entry 2, which the claim, given none, is behind, and stores no task of it:
		// the shape a start finished without acting leaves.
		seedPhase(t, pool, record.PhaseRow{Issue: "LEGION-208", Role: claim.RoleReviewer, Entry: 2, ReviewedHead: "reviewed"})
		if reads := ready(t, pool, claim.RoleReviewer); reads != 1 {
			t.Fatalf("the reviewer's ready read the phases rows %d times, want once", reads)
		}
		starts := superviseRowsOf(t, pool, "LEGION-208", "start")
		if len(starts) != 1 || starts[0].Role != claim.RoleReviewer || starts[0].Entry != 2 || !starts[0].RoundNamed ||
			!strings.HasSuffix(starts[0].Task, " Resume the existing phase work."+reviewedPartOf("reviewed")+noEntryPart) {
			t.Fatalf("the reviewer's ready queued the starts %+v, want its phase's resume task at entry 2, naming the round from its row", starts)
		}
	})
	for _, tc := range []struct {
		name  string
		entry int64
	}{
		{name: "level with its entry", entry: 0},
		{name: "behind its entry with no stored task", entry: 2},
	} {
		t.Run("a reviewer on a stored plan's step after a report, "+tc.name, func(t *testing.T) {
			pool := migratedPool(t)
			root := stepRoot(t, pool, phase.Reviewing)
			seedStepsPlan(t, pool, root.Key, root.Generation, "implementer", "reviewer")
			seedRecord(t, pool, func(tx pgx.Tx) error {
				return record.NewStore().MoveTask(t.Context(), tx, root.Key, root.Generation, "a",
					record.TaskPlace{Kind: record.PlaceStep, Position: 2}, record.TaskRunning)
			})
			seedPhase(t, pool, record.PhaseRow{Issue: root.Key, Role: claim.RoleImplementer, HandoffRecord: "implement-1", HandoffVersion: 1})
			seedPhase(t, pool, record.PhaseRow{Issue: root.Key, Role: claim.RoleReviewer, Entry: tc.entry, ReviewedHead: "reviewed"})
			seedPhaseWorker(t, pool, root.Key, claim.RoleReviewer, "")
			reads := ready(t, pool, claim.RoleReviewer)
			want := "Working copy: branch legion/LEGION-208.\nContinue root. Issue: LEGION-208. Phase: reviewing. Task: a. Step 2 of 2: reviewer." +
				" Steps: 1 implementer, 2 reviewer then Legion's retro and merge. Step 1 (implementer) reported: implement version 1." +
				" Resume the existing phase work." + ownersText("Build the widget.") + reviewedPartOf("reviewed") + noEntryPart
			starts := superviseRowsOf(t, pool, root.Key, "start")
			if len(starts) != 1 || starts[0].Role != claim.RoleReviewer || starts[0].Entry != tc.entry || !starts[0].RoundNamed || starts[0].Task != want {
				t.Fatalf("the reviewer's ready queued the starts %+v, want its phase's resume task at entry %d:\n%q", starts, tc.entry, want)
			}
			if reads != 1 {
				t.Fatalf("the reviewer's ready read the phases rows %d times, want once", reads)
			}
		})
	}
}

// While a merge forward asked of the implementer has not landed, the worker on the planner's step
// waits for it: a start holds it (holdStartedWorker), its completion at a head a merge replaced is
// told to wait for the landing (mergedForwardRefusalOf), and the implementer's failure is told with
// the planner held (owedAskClause). Where one claim works the implementer's and the planner's
// steps, the merge is that claim's own to make, so none of the three holds it: no hold is queued,
// the fence names the merge as its own (mergedForwardFence.Own), and the notice holds nobody. The
// control is the planner's own claim.
func TestAClaimThatAlsoWorksTheAskedRolesStepIsNeverHeldForItsOwnMerge(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		one  bool
	}{
		{name: "one claim on the implementer's and the planner's steps", one: true},
		{name: "the planner's own claim"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := plannerStartedWhileTheSecondMergeIsAsked(t)
			if tc.one {
				if _, err := pool.Exec(t.Context(), `update phases set claim = $1, step_task = 'a' where issue = 'LEGION-208' and role in ('implementer', 'planner')`,
					string(seededClaim(t, claim.RoleImplementer))); err != nil {
					t.Fatalf("name one claim on both steps: %v", err)
				}
			}
			engine := readsAfter(7 * time.Minute)
			issue, pr := storedIssue(t, pool, "LEGION-208"), recordedPR(t, pool, "LEGION-208")
			before := len(mergeForwardMessages(t, pool))
			applyInTx(t, pool, engine, func(ctx context.Context, tx pgx.Tx) error {
				if err := engine.holdStartedWorker(ctx, tx, issue, &pr, nil); err != nil {
					return err
				}
				fence, fenced, err := engine.mergedForwardRefusalOf(ctx, tx, issue, claim.RolePlanner, phase.Planning, conflictHead, &pr)
				if err != nil {
					return err
				}
				if !fenced || fence.Wait == tc.one || (fence.Own == claim.RoleImplementer) != tc.one {
					t.Errorf("the planner's completion at %s is fenced %t with %+v, want it told to wait %t and the merge its own %t",
						conflictHead, fenced, fence, !tc.one, tc.one)
				}
				// The failure notice names the hold decision every start makes (holdOf), which it is
				// built from: the planner's step reached, and held only where its claim is another.
				hold, _, err := engine.holdOf(ctx, tx, issue, pr, nil)
				if err != nil {
					return err
				}
				if want := (mergeHold{worker: claim.RolePlanner, own: tc.one}); hold != want {
					t.Errorf("the hold decision is %+v, want %+v", hold, want)
				}
				s, err := engine.standingScope(ctx, tx, issue)
				if err != nil {
					return err
				}
				if clause, err := engine.owedAskClause(ctx, tx, s, claim.RoleImplementer); err != nil || clause == "" {
					t.Errorf("the implementer's failure is told with %q (%v), want the merge it owes named", clause, err)
				}
				return nil
			})
			holds := 0
			for _, message := range mergeForwardMessages(t, pool)[before:] {
				if message.Step == record.MergeForwardHold {
					holds++
				}
			}
			if (holds == 0) != tc.one {
				t.Fatalf("the start queued %d holds, want one only where the planner's step is another claim's", holds)
			}
		})
	}
}

// conflictConfirms is the due time of every second read of a conflict the outbox holds, in the
// order written, each of them a read of #42 at conflictHead due a minute after the first read it
// carries (record.ConflictConfirm.FirstReadAt).
func conflictConfirms(t *testing.T, pool *pgxpool.Pool) []time.Time {
	t.Helper()
	due := []time.Time{}
	for _, row := range issueOutboxOf(t, pool, "LEGION-208", string(record.OutboxKindConflictConfirm)) {
		payload, err := record.DecodeOutboxPayload(record.OutboxRow{ID: row.id, Kind: record.OutboxKindConflictConfirm, Payload: row.payload})
		if err != nil {
			t.Fatalf("decode the second read %d: %v", row.id, err)
		}
		if read := payload.(record.ConflictConfirm); read.Number != 42 || read.Head != conflictHead || !row.nextAt.Equal(read.FirstReadAt.Add(conflictConfirmWait)) {
			t.Fatalf("a second read due at %s reads %+v, want #42 at %s, due a minute after the first read it carries", row.nextAt, read, conflictHead)
		}
		due = append(due, row.nextAt)
	}
	return due
}

// assertNothingActed is a conflict the daemon acted on in no way: no merge-forward message, no
// notice to the architect, no worker started, no status written, and the issue in the phase it
// stood in.
func assertNothingActed(t *testing.T, pool *pgxpool.Pool, at phase.Phase) {
	t.Helper()
	if messages := mergeForwardMessages(t, pool); len(messages) != 0 {
		t.Fatalf("merge-forward messages %+v, want none", messages)
	}
	if notices := noticeKinds(t, pool, "LEGION-208"); len(notices) != 0 {
		t.Fatalf("notices %v, want none", notices)
	}
	assertOutboxCount(t, pool, "supervise", 0)
	assertOutboxCount(t, pool, "dispatch_status", 0)
	if got := issuePhase(t, pool); got != at {
		t.Fatalf("the issue is in %s, want it still in %s", got, at)
	}
}

// askedOnce is the one merge forward the record and the outbox hold, asked of conflictHead onto
// main in at for why: the record's ask, the ask to the role asked - the merger in merging, the
// implementer in every phase before it (cybermonklabs/legion#4979) - and, where hold names a role,
// that role's hold, and the architect's one checks-red notice outside implementing, which names the
// role asked. The record's ask, the ask and the hold name checks, the required checks with no pass
// on the head that a read's ask of required-check-not-green names (record.MergeForward.Checks),
// none for any other ask. Nothing moved: the issue is in at with the status it had, and no worker
// was started.
func askedOnce(t *testing.T, pool *pgxpool.Pool, at phase.Phase, status string, why record.ConflictWhy, hold claim.Role, checks ...string) {
	t.Helper()
	// Written out rather than read from record.MergeForwardAsker, so an asker that routes wrong
	// fails here instead of setting the expectation it is checked against.
	asker := claim.RoleImplementer
	if at == phase.Merging {
		asker = claim.RoleMerger
	}
	if len(checks) == 0 {
		checks = nil
	}
	asked := recordedPR(t, pool, "LEGION-208").MergeForward
	if asked == nil || asked.Head != conflictHead || asked.Base != "main" || asked.Role != asker || asked.Phase != at || asked.Why != why ||
		!slices.Equal(asked.Checks, checks) || asked.Landed != "" || asked.AskedAt.IsZero() {
		t.Fatalf("the record's merge forward = %+v, want %s onto main asked of the %s in %s for %s naming %q, not landed", asked, conflictHead, asker, at, why, checks)
	}
	want := []record.MergeForwardMessage{{Role: asker, Step: record.MergeForwardAsk, Head: conflictHead, Base: "main", Phase: at, PullRequest: 42, Why: why, Checks: checks}}
	if hold != "" {
		want = append(want, record.MergeForwardMessage{Role: hold, Step: record.MergeForwardHold, Head: conflictHead, Base: "main", Phase: at, PullRequest: 42, Why: why, Checks: checks})
	}
	if got := mergeForwardMessages(t, pool); !reflect.DeepEqual(got, want) {
		t.Fatalf("merge-forward messages %+v, want %+v", got, want)
	}
	notices := noticeKinds(t, pool, "LEGION-208")
	if at == phase.Implementing {
		if len(notices) != 0 {
			t.Fatalf("notices %v, want none: a merge forward in implementing tells the implementer alone", notices)
		}
	} else {
		if len(notices) != 1 || notices[0] != "checks-red" {
			t.Fatalf("notices %v, want the one checks-red", notices)
		}
		if reason, stays := checksRedNotice(t, pool); stays != at || !strings.Contains(reason, "the "+string(asker)+" is asked to merge main forward") {
			t.Fatalf("the checks-red notice names phase %q with reason %q, want %s, the phase the issue stays in, and a reason naming the %s", stays, reason, at, asker)
		}
	}
	assertOutboxCount(t, pool, "supervise", 0)
	assertOutboxCount(t, pool, "dispatch_status", 0)
	assertOutboxCount(t, pool, "dispatch_message", 0)
	if got, gotStatus := issuePhase(t, pool), recordedStatus(t, pool, "LEGION-208"); got != at || gotStatus != status {
		t.Fatalf("the issue is in %s with status %q, want it still in %s with %q", got, gotStatus, at, status)
	}
}

// GitHub computes mergeability in a background job and can answer CONFLICTING about a base it has
// not caught up with, so one read acts on nothing (dispatch://INFRA-4374 R2). The first read
// records itself and queues the second read a minute after it; a MERGEABLE read releases it and
// logs both reads; a CONFLICTING read sooner than the minute changes nothing, and the one a minute
// after the first confirms the conflict and acts; the second read's row ending on GitHub's UNKNOWN
// releases the first read, and the next CONFLICTING read is a first read again; a read against
// another base branch is a first read of its own; and a read a minute later of another head than
// the record stands at confirms nothing.
func TestAConflictIsActedOnOnlyAfterASecondRead(t *testing.T) {
	t.Parallel()
	// The issue stands in implementing and the rules are unread, so a confirmed conflict asks the
	// implementer at once (classify.ConflictNeedsMerge): what holds the act back below is the
	// second read alone.
	unread := &record.BaseRules{Unread: "HTTP 502"}
	firstRead := func(t *testing.T, pool *pgxpool.Pool) {
		t.Helper()
		applyRefusingNothing(t, pool, readsAfter(0), conflictingRead(unread))
		if due := conflictConfirms(t, pool); len(due) != 1 || !due[0].Equal(firstConflictRead.Add(time.Minute)) {
			t.Fatalf("second reads due at %v, want exactly one, a minute after the first read at %s", due, firstConflictRead)
		}
		if first := recordedPR(t, pool, "LEGION-208").ConflictRead; first == nil ||
			first.Head != conflictHead || first.Base != "main" || !first.At.Equal(firstConflictRead) {
			t.Fatalf("the first read = %+v, want head on main read at %s", first, firstConflictRead)
		}
		if held := recordedPR(t, pool, "LEGION-208").ConflictingHead; held != "" {
			t.Fatalf("the record holds %q conflicting after one read, want none", held)
		}
		assertNothingActed(t, pool, phase.Implementing)
	}

	t.Run("a mergeable read a minute later releases the first read", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Implementing, "in_progress", record.PullRequest{})
		firstRead(t, pool)
		var logged bytes.Buffer
		engine := readsAfter(time.Minute)
		engine.log = slog.New(slog.NewJSONHandler(&logged, nil))
		applyRefusingNothing(t, pool, engine, intake.PullRequestMergeability{Repo: "sjawhar/legion", Number: 42,
			Base: "main", HeadSHA: conflictHead, Mergeable: record.MergeabilityMergeable, MergeState: record.MergeStateClean})
		if pr := recordedPR(t, pool, "LEGION-208"); pr.ConflictRead != nil || pr.ConflictingHead != "" {
			t.Fatalf("after the mergeable read the record holds first read %+v and %q conflicting, want neither", pr.ConflictRead, pr.ConflictingHead)
		}
		assertNothingActed(t, pool, phase.Implementing)
		var released []map[string]any
		for _, line := range strings.Split(strings.TrimSpace(logged.String()), "\n") {
			var entry map[string]any
			if json.Unmarshal([]byte(line), &entry) == nil && entry["msg"] == "workflow: a second read did not confirm the conflict" {
				released = append(released, entry)
			}
		}
		loggedAt := func(field string, want time.Time) bool {
			text, _ := released[0][field].(string)
			at, err := time.Parse(time.RFC3339Nano, text)
			return err == nil && at.Equal(want)
		}
		if len(released) != 1 || released[0]["head"] != conflictHead || released[0]["base"] != "main" ||
			released[0]["mergeable"] != string(record.MergeabilityMergeable) || released[0]["mergeState"] != string(record.MergeStateClean) ||
			!loggedAt("firstReadAt", firstConflictRead) || !loggedAt("readAt", firstConflictRead.Add(time.Minute)) {
			t.Fatalf("the engine logged the release as %v, want one line naming %s on main, read first at %s and again at %s, GitHub's MERGEABLE and clean",
				released, conflictHead, firstConflictRead, firstConflictRead.Add(time.Minute))
		}
	})

	t.Run("a conflicting read sooner than a minute waits, and the one a minute after the first acts", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Implementing, "in_progress", record.PullRequest{})
		firstRead(t, pool)
		applyRefusingNothing(t, pool, readsAfter(30*time.Second), conflictingRead(unread))
		if first := recordedPR(t, pool, "LEGION-208").ConflictRead; first == nil || !first.At.Equal(firstConflictRead) {
			t.Fatalf("after a read 30 seconds on the first read = %+v, want the one read at %s", first, firstConflictRead)
		}
		if due := conflictConfirms(t, pool); len(due) != 1 {
			t.Fatalf("second reads due at %v, want still the one", due)
		}
		assertNothingActed(t, pool, phase.Implementing)

		applyRefusingNothing(t, pool, readsAfter(time.Minute), conflictingRead(unread))
		if pr := recordedPR(t, pool, "LEGION-208"); pr.ConflictRead != nil || pr.ConflictingHead != conflictHead {
			t.Fatalf("after the confirming read the record holds first read %+v and %q conflicting, want the conflict held for head alone", pr.ConflictRead, pr.ConflictingHead)
		}
		askedOnce(t, pool, phase.Implementing, "in_progress", record.ConflictRulesUnread, "")
	})

	t.Run("the second read's row ending on unknown releases the first read", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Implementing, "in_progress", record.PullRequest{})
		firstRead(t, pool)
		applyRefusingNothing(t, pool, readsAfter(3*time.Minute), intake.ConflictConfirmDone{Issue: "LEGION-208", Number: 42, Head: conflictHead, FirstReadAt: firstConflictRead})
		if pr := recordedPR(t, pool, "LEGION-208"); pr.ConflictRead != nil || pr.ConflictingHead != "" {
			t.Fatalf("after the second read ended the record holds first read %+v and %q conflicting, want neither", pr.ConflictRead, pr.ConflictingHead)
		}
		assertNothingActed(t, pool, phase.Implementing)

		// The next CONFLICTING read is a first read again, with a second read of its own.
		applyRefusingNothing(t, pool, readsAfter(4*time.Minute), conflictingRead(unread))
		if due := conflictConfirms(t, pool); len(due) != 2 || !due[1].Equal(firstConflictRead.Add(5*time.Minute)) {
			t.Fatalf("second reads due at %v, want a second one a minute after the read that followed the release", due)
		}
		assertNothingActed(t, pool, phase.Implementing)
	})

	t.Run("a read against another base branch is a first read of its own", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Implementing, "in_progress", record.PullRequest{})
		firstRead(t, pool)
		retargeted := conflictingRead(unread)
		retargeted.Base = "release"
		applyRefusingNothing(t, pool, readsAfter(time.Minute), retargeted)
		if first := recordedPR(t, pool, "LEGION-208").ConflictRead; first == nil ||
			first.Head != conflictHead || first.Base != "release" || !first.At.Equal(firstConflictRead.Add(time.Minute)) {
			t.Fatalf("after a read against release the first read = %+v, want that read's own", first)
		}
		assertNothingActed(t, pool, phase.Implementing)
	})

	t.Run("a read a minute later of another head confirms nothing", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Implementing, "in_progress", record.PullRequest{})
		firstRead(t, pool)
		other := conflictingRead(unread)
		other.HeadSHA = headThree
		applyRefusingNothing(t, pool, readsAfter(time.Minute), other)
		pr := recordedPR(t, pool, "LEGION-208")
		if first := pr.ConflictRead; first == nil || first.Head != conflictHead || first.Base != "main" || !first.At.Equal(firstConflictRead) {
			t.Fatalf("after a read of another head the first read = %+v, want the first read of %s on main at %s as it was", first, conflictHead, firstConflictRead)
		}
		if pr.ConflictingHead != "" {
			t.Fatalf("after a read of another head the record holds %q conflicting, want nothing confirmed", pr.ConflictingHead)
		}
		assertNothingActed(t, pool, phase.Implementing)
	})
}

// A confirmed conflict that needs a merge keeps the issue in its phase. Before merging, outside
// the tester's and the reviewer's rounds, the work is still the implementer's: on a base that
// requires a current head, the implementer is asked to merge the base forward on its own role
// topic. The planner of a planning step after the implementer is told to hold while the merge
// runs, and the architect of an acceptance a step follows, which writes no workspace, is held by
// nothing. The architect gets one checks-red notice naming the phase the issue stays in. No worker
// starts, no status is written and no phase ends. The same read again asks nothing a second time.
// In testing and reviewing the same read asks nothing at all (classify.ConflictDefersForRound).
func TestAConflictKeepsPhaseAndAsksTheImplementerToMergeForward(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		at    phase.Phase
		steps []string
		hold  claim.Role
	}{
		{phase.Planning, []string{"implementer", "planner", "tester"}, claim.RolePlanner},
		{phase.Accepting, []string{"implementer", "acceptance:owner", "tester"}, ""},
	} {
		t.Run(string(tc.at), func(t *testing.T) {
			pool := plannedConflictIssue(t, tc.at, settledGreen("lint"), tc.steps...)
			confirmsConflict(t, pool, requiresCurrent)
			askedOnce(t, pool, tc.at, PhaseStatus(tc.at), record.ConflictRequiresCurrent, tc.hold)

			applyRefusingNothing(t, pool, readsAfter(2*time.Minute), conflictingRead(requiresCurrent))
			askedOnce(t, pool, tc.at, PhaseStatus(tc.at), record.ConflictRequiresCurrent, tc.hold)
		})
	}
}

// A conflict confirmed while the issue is held is decided where it stands, the phase its hold came
// from (record.StandsAt). Held from merging, the merger is asked to merge the base forward, and the
// architect's checks-red notice names merging and says the issue stays held from it, since it
// stands in held, not in merging (mergeForward). The issue stays held. The control is the same
// issue in merging, not held, whose notice says it stays in merging. Held from testing, the
// conflict asks nothing, as in testing: a hold keeps the tester's round
// (classify.ConflictDefersForRound).
func TestAConflictConfirmedWhileHeldTellsTheArchitectTheIssueStaysHeldFromItsPhase(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		from   phase.Phase
		status string
		held   bool
		// stays is how the checks-red notice ends, "" where nothing is asked.
		stays string
	}{
		{name: "held from merging", from: phase.Merging, status: "retro", held: true, stays: "and the issue stays held from merging"},
		{name: "control: in merging", from: phase.Merging, status: "retro", stays: "and the issue stays in merging"},
		{name: "held from testing", from: phase.Testing, status: "testing", held: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := seedConflictIssue(t, tc.from, tc.status, settledGreen("lint"))
			at := tc.from
			if tc.held {
				holdFrom(t, pool, "LEGION-208", tc.from)
				at = phase.Held
			}
			confirmsConflict(t, pool, requiresCurrent)
			if tc.stays == "" {
				if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked != nil {
					t.Fatalf("the record's merge forward = %+v, want none: a hold from testing keeps the tester's round", asked)
				}
				assertNothingActed(t, pool, at)
				return
			}
			if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked == nil || asked.Role != claim.RoleMerger ||
				asked.Phase != phase.Merging || asked.Why != record.ConflictMergeNext {
				t.Fatalf("the record's merge forward = %+v, want the merger's ask in merging, where the merge comes next", asked)
			}
			if told := capNotices(t, pool, "checks-red"); told != 1 {
				t.Fatalf("%d checks-red notices, want one", told)
			}
			if reason, named := checksRedNotice(t, pool); named != phase.Merging || !strings.HasSuffix(reason, tc.stays) {
				t.Fatalf("the checks-red notice names phase %q with reason %q, want merging and a reason ending %q", named, reason, tc.stays)
			}
			if got := issuePhase(t, pool); got != at {
				t.Fatalf("the issue is in %s, want it still in %s", got, at)
			}
		})
	}
}

// Past the review a conflict is the merger's (cybermonklabs/legion#4979). In merging the merger is
// asked, on its own role topic, to merge the base forward and resolve the conflict itself: no ask
// and no hold reach the implementer or anyone else, the architect's one checks-red notice names the
// merger, and the issue stays in merging. In accepting and retro nothing is asked of anyone, whatever
// the base's rules: the conflict is recorded for the move into merging, where the merger makes
// that merge, and it never goes back to the implementer. The same read again asks nothing more.
func TestAConflictPastTheReviewIsTheMergersToMergeForward(t *testing.T) {
	t.Parallel()
	t.Run("merging", func(t *testing.T) {
		requiresCI := &record.BaseRules{Required: []string{"ci"}}
		pool := seedConflictIssue(t, phase.Merging, "retro", settledGreen("lint"))
		confirmsConflict(t, pool, requiresCI)
		askedOnce(t, pool, phase.Merging, "retro", record.ConflictMergeNext, "")

		applyRefusingNothing(t, pool, readsAfter(2*time.Minute), conflictingRead(requiresCI))
		askedOnce(t, pool, phase.Merging, "retro", record.ConflictMergeNext, "")
	})
	for _, at := range []struct {
		phase  phase.Phase
		status string
	}{{phase.Accepting, "needs_review"}, {phase.Retro, "retro"}} {
		for _, rules := range []struct {
			name  string
			rules *record.BaseRules
		}{
			{"a required check not green", &record.BaseRules{Required: []string{"ci"}}},
			{"rules unread", &record.BaseRules{Unread: "HTTP 502"}},
			{"a strict ruleset", &record.BaseRules{Required: []string{"lint"}, Strict: true}},
			// A read that carried no rules at all, which the log of the decision must survive.
			{"no rules read", nil},
		} {
			t.Run(string(at.phase)+", "+rules.name, func(t *testing.T) {
				pool := seedConflictIssue(t, at.phase, at.status, settledGreen("lint"))
				confirmsConflict(t, pool, rules.rules)
				pr := recordedPR(t, pool, "LEGION-208")
				if pr.ConflictingHead != conflictHead || pr.MergeForward != nil {
					t.Fatalf("the record holds %q conflicting and the merge forward %+v, want the conflict at %s recorded and nothing asked",
						pr.ConflictingHead, pr.MergeForward, conflictHead)
				}
				assertNothingActed(t, pool, at.phase)
			})
		}
	}
}

// The role first asked to merge a head forward keeps that merge until it lands, since it may
// already be at work on it in the workspace the roles share, so two roles are never sent to merge
// one base forward (mergeForward). An ask of the implementer that has not landed when the issue
// stands in merging - one a daemon before cybermonklabs/legion#4979 made there, which names no role and
// so reads as the implementer's (record.MergeForward.Asked) - stays the implementer's: a later
// confirmed read asks nobody, and its rows, the implementer's ask and the merger's hold, are still
// delivered. An ask of the implementer made before the review that has not landed when the issue
// moves into merging stays the implementer's too: the move holds the merger (holdStartedWorker) rather
// than asking it, and once the implementer's merge lands the merger is told the new head, and the
// reviewer is asked for no new review.
func TestAnAskOfTheImplementerThatHasNotLandedKeepsItsMergeIntoMerging(t *testing.T) {
	t.Parallel()
	requiresCI := &record.BaseRules{Required: []string{"ci"}}
	left := func(t *testing.T, pool *pgxpool.Pool, role claim.Role, step record.MergeForwardStep) string {
		t.Helper()
		pr := recordedPR(t, pool, "LEGION-208")
		return leftMergeForwardAt(storedIssue(t, pool, "LEGION-208"), false, &pr, readsAfter(0).cfg.Deployment, role, step, conflictHead)
	}

	t.Run("an ask the release before made in merging", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Merging, "retro", askedBeforeTheMerger(phase.Merging))
		confirmsConflict(t, pool, requiresCI)
		if messages := mergeForwardMessages(t, pool); len(messages) != 0 {
			t.Fatalf("merge-forward messages %+v, want none: the implementer's ask of the head stands", messages)
		}
		if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked == nil || asked.Asked() != claim.RoleImplementer || asked.Head != conflictHead {
			t.Fatalf("the record's merge forward = %+v, want the implementer's ask of %s kept", asked, conflictHead)
		}
		if why := left(t, pool, claim.RoleImplementer, record.MergeForwardAsk); why != "" {
			t.Fatalf("the implementer's ask is undelivered (%s), want it delivered: the ask the record holds is its own", why)
		}
		if why := left(t, pool, claim.RoleMerger, record.MergeForwardHold); why != "" {
			t.Fatalf("the merger's hold is undelivered (%s), want it delivered: the implementer is the one merging", why)
		}
	})

	t.Run("an ask made in reviewing, carried into merging", func(t *testing.T) {
		pr := settledGreen("lint")
		pr.MergeForward = &record.MergeForward{Head: conflictHead, Base: "main", Role: claim.RoleImplementer, Phase: phase.Reviewing,
			Why: record.ConflictCheckNotGreen, AskedAt: firstConflictRead}
		pool := seedConflictIssue(t, phase.Retro, "retro", pr)
		confirmsConflict(t, pool, requiresCI)
		applyRefusingNothing(t, pool, readsAfter(2*time.Minute), intake.HandoffComplete{Generation: 1, Issue: "LEGION-208",
			Role: claim.RoleImplementer, Claim: "implement-claim", Summary: "retro done", Commit: conflictHead})
		if got := issuePhase(t, pool); got != phase.Merging {
			t.Fatalf("after retro's completion the issue is in %s, want merging", got)
		}
		hold := record.MergeForwardMessage{Role: claim.RoleMerger, Step: record.MergeForwardHold, Head: conflictHead, Base: "main",
			Phase: phase.Merging, PullRequest: 42, Why: record.ConflictCheckNotGreen}
		if got := mergeForwardMessages(t, pool); !reflect.DeepEqual(got, []record.MergeForwardMessage{hold}) {
			t.Fatalf("the move into merging queued %+v, want the merger's one hold %+v and no ask", got, hold)
		}
		if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked == nil || asked.Asked() != claim.RoleImplementer || asked.Phase != phase.Reviewing {
			t.Fatalf("the record's merge forward = %+v, want the implementer's ask made in reviewing kept", asked)
		}

		landsMergeForward(t, pool)
		landed := func(role claim.Role, step record.MergeForwardStep) record.MergeForwardMessage {
			return record.MergeForwardMessage{Role: role, Step: step, Head: conflictHead, Landed: forwardHead, Base: "main",
				Phase: phase.Merging, PullRequest: 42, Why: record.ConflictCheckNotGreen}
		}
		want := []record.MergeForwardMessage{hold, landed(claim.RoleMerger, record.MergeForwardLanded)}
		if got := mergeForwardMessages(t, pool); !reflect.DeepEqual(got, want) {
			t.Fatalf("after the implementer's merge landed the messages are %+v, want %+v", got, want)
		}
	})
}

// The acceptance of cybermonklabs/legion#4979: an issue whose pull request conflicts with its base
// after the reviewer approved it reaches the merge through the merger, and the work never goes back
// to the implementer. Every check the base requires passed on the head, so in reviewing the
// conflict is recorded and the reviewer's approval ends the round; accepting and retro ask nothing
// of anyone, and the architect signs off and retro completes at that head as at any other. The
// move into merging starts the merger and asks it, once, to merge the base forward. Its merge
// landing tells it so and asks the reviewer for no new review, and
// GitHub's merge of that head closes the issue. Across the whole run the implementer is sent no
// merge-forward message, is started for no phase but retro, and counts no move back.
func TestAConflictAfterTheReviewLandsThroughTheMerger(t *testing.T) {
	t.Parallel()
	every := &record.BaseRules{Required: []string{"ci", "pr-title"}}
	pool := seedConflictIssue(t, phase.Reviewing, "needs_review", settledGreen("ci", "pr-title"))
	confirmsConflict(t, pool, every)
	apply := func(after time.Duration, fact intake.Fact) {
		t.Helper()
		applyRefusingNothing(t, pool, readsAfter(after), fact)
	}
	nothingAskedIn := func(at phase.Phase) {
		t.Helper()
		if got := issuePhase(t, pool); got != at {
			t.Fatalf("the issue is in %s, want %s", got, at)
		}
		if messages := mergeForwardMessages(t, pool); len(messages) != 0 {
			t.Fatalf("merge-forward messages %+v in %s, want none: the conflict waits for the merger", messages, at)
		}
		if told := capNotices(t, pool, "checks-red"); told != 0 {
			t.Fatalf("%d checks-red notices in %s, want none: nothing was asked", told, at)
		}
	}

	approvesAsTheReviewer(t, pool, readsAfter(2*time.Minute), 1, conflictHead, firstConflictRead.Add(2*time.Minute))
	nothingAskedIn(phase.Accepting)
	// The architect's sign-off names the claim, the generation and the run of accepting its route
	// read, which the workflow judges again (rootsSignOff).
	apply(3*time.Minute, rootsSignOff(t, pool, readsAfter(3*time.Minute), "LEGION-208"))
	nothingAskedIn(phase.Retro)
	// A base push in retro reads the head again, and a read that finds it still conflicting asks
	// nothing either.
	apply(4*time.Minute, conflictingRead(every))
	nothingAskedIn(phase.Retro)
	apply(5*time.Minute, intake.HandoffComplete{Generation: 1, Issue: "LEGION-208", Role: claim.RoleImplementer, Claim: "implement-claim",
		Summary: "retro done", Commit: conflictHead})
	if got := issuePhase(t, pool); got != phase.Merging {
		t.Fatalf("after retro's completion the issue is in %s, want merging", got)
	}
	if task := startTask(t, pool, claim.RoleMerger); task == "" {
		t.Fatal("the move into merging started no merger")
	}
	ask := record.MergeForwardMessage{Role: claim.RoleMerger, Step: record.MergeForwardAsk, Head: conflictHead, Base: "main",
		Phase: phase.Merging, PullRequest: 42, Why: record.ConflictMergeNext}
	if got := mergeForwardMessages(t, pool); !reflect.DeepEqual(got, []record.MergeForwardMessage{ask}) {
		t.Fatalf("merge-forward messages %+v after the move into merging, want the one ask to the merger %+v", got, ask)
	}
	if reason, stays := checksRedNotice(t, pool); stays != phase.Merging || !strings.Contains(reason, "the merger is asked to merge main forward") {
		t.Fatalf("the checks-red notice names %s with reason %q, want merging and the merger asked", stays, reason)
	}

	// The merger merges main forward and pushes, as the implement App.
	landsMergeForward(t, pool)
	landed := func(role claim.Role, step record.MergeForwardStep) record.MergeForwardMessage {
		return record.MergeForwardMessage{Role: role, Step: step, Head: conflictHead, Landed: forwardHead, Base: "main",
			Phase: phase.Merging, PullRequest: 42, Why: record.ConflictMergeNext}
	}
	want := []record.MergeForwardMessage{ask, landed(claim.RoleMerger, record.MergeForwardLanded)}
	if got := mergeForwardMessages(t, pool); !reflect.DeepEqual(got, want) {
		t.Fatalf("merge-forward messages %+v after the merger's merge landed, want %+v", got, want)
	}
	if mf := recordedPR(t, pool, "LEGION-208").MergeForward; mf == nil || mf.Role != claim.RoleMerger || mf.Landed != forwardHead {
		t.Fatalf("the record's merge forward = %+v, want the merger's, landed at %s", mf, forwardHead)
	}
	if got := issuePhase(t, pool); got != phase.Merging {
		t.Fatalf("after the merge landed the issue is in %s, want merging", got)
	}

	apply(6*time.Minute, intake.PullRequestMerged{Repo: "sjawhar/legion", Number: 42, MergeSHA: "merge"})
	if got := issuePhase(t, pool); got != phase.Verifying {
		t.Fatalf("after GitHub merged the pull request the issue is in %s, want verifying: its close waits for its checks", got)
	}
	for _, message := range mergeForwardMessages(t, pool) {
		if message.Role == claim.RoleImplementer {
			t.Fatalf("merge-forward message %+v went to the implementer, want none: the conflict was the merger's", message)
		}
	}
	// A move into implementing writes in_progress (PhaseStatus), so a status write of it is the
	// trace of any phase handed back to the implementer.
	if statuses := queuedStatuses(t, pool); slices.Contains(statuses, "in_progress") || !slices.Contains(statuses, "retro") || !slices.Contains(statuses, "testing") {
		t.Fatalf("the run wrote the statuses %q, want retro and testing and never in_progress: no phase went back to the implementer", statuses)
	}
	if pass := implementerPass(t, pool); pass != 0 {
		t.Fatalf("the implementer counts %d moves back, want none", pass)
	}
}

// queuedStatuses is the status of every Dispatch status write the outbox holds for LEGION-208,
// oldest first.
func queuedStatuses(t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()
	rows, err := pool.Query(t.Context(), `select payload->>'status' from outbox where kind = 'dispatch_status' and issue = 'LEGION-208' order by id`)
	if err != nil {
		t.Fatalf("read the status writes: %v", err)
	}
	defer rows.Close()
	statuses := []string{}
	for rows.Next() {
		var status string
		if err := rows.Scan(&status); err != nil {
			t.Fatalf("read a status write: %v", err)
		}
		statuses = append(statuses, status)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the status writes: %v", err)
	}
	return statuses
}

// A confirmed conflict is acted on only where the issue's next step needs a head that merges, and
// never in the tester's or the reviewer's round, whatever the base's rules
// (classify.ConflictDefersForRound). The table stands in the planning step that the plan
// `implementer planner tester` runs after the implementer. Where every check the base requires is
// green on the head and no rule of the base requires the head to be current, the conflict is
// recorded and nothing is sent. A required check not green, a strict ruleset, and rules the daemon
// could not read each ask the implementer at once and hold the planner.
// GitHub's refusal of rulesets to a plan that has none is no failed read: it reads as no rules, and
// so records only. A classic protection rule is read as not strict, so its contexts decide; and a
// required context is green by a success status the record keeps for the head as well as by a
// check run. In testing and reviewing the conflict is recorded and nothing is sent: the tester's
// next completion moves the issue as before, and the reviewer's, with no approval, is recorded
// while its round waits on a decision, and a later read asks nothing while every check the base
// requires ran on the head. The reviewer's approval of that head ends its round whatever GitHub's
// merge state, and the issue's move into accepting asks nothing: the conflict waits for merging,
// where the merger merges the base forward (cybermonklabs/legion#4979,
// TestAConflictAfterTheReviewLandsThroughTheMerger).
func TestAConflictIsActedOnOnlyWhenNeeded(t *testing.T) {
	t.Parallel()
	greenStatus := settledGreen("lint")
	greenStatus.Statuses = []record.CommitStatus{{Context: "ci", State: record.CommitStatusSuccess,
		CreatedAt: firstConflictRead.Add(-time.Hour), Head: conflictHead}}
	for _, tc := range []struct {
		name  string
		pr    record.PullRequest
		rules *record.BaseRules
		why   record.ConflictWhy
		// checks is what an ask of required-check-not-green names: each required check with no
		// pass on the head.
		checks []string
	}{
		{"every required check green", settledGreen("ci", "pr-title"),
			&record.BaseRules{Required: []string{"ci", "pr-title"}}, "", nil},
		{"no required check green", settledGreen("lint"),
			&record.BaseRules{Required: []string{"ci", "pr-title"}}, record.ConflictCheckNotGreen, []string{"ci", "pr-title"}},
		{"one of two required checks green", settledGreen("ci"),
			&record.BaseRules{Required: []string{"ci", "pr-title"}}, record.ConflictCheckNotGreen, []string{"pr-title"}},
		{"a strict ruleset with every check green", settledGreen("ci"),
			&record.BaseRules{Required: []string{"ci"}, Strict: true}, record.ConflictRequiresCurrent, nil},
		{"rules unread", settledGreen("ci"),
			&record.BaseRules{Unread: "HTTP 502"}, record.ConflictRulesUnread, nil},
		{"GitHub's plan refusal of rulesets", settledGreen(),
			&record.BaseRules{}, "", nil},
		{"a classic rule's contexts all green", settledGreen("ci", "lint"),
			&record.BaseRules{Required: []string{"ci", "lint"}}, "", nil},
		{"a required context green by a success status of the head", greenStatus,
			&record.BaseRules{Required: []string{"ci"}}, "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := plannedConflictIssue(t, phase.Planning, tc.pr, "implementer", "planner", "tester")
			confirmsConflict(t, pool, tc.rules)
			if held := recordedPR(t, pool, "LEGION-208").ConflictingHead; held != conflictHead {
				t.Fatalf("the record holds %q conflicting, want the confirmed conflict at head recorded", held)
			}
			if tc.why == "" {
				if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked != nil {
					t.Fatalf("the record's merge forward = %+v, want none asked", asked)
				}
				assertNothingActed(t, pool, phase.Planning)
				return
			}
			askedOnce(t, pool, phase.Planning, PhaseStatus(phase.Planning), tc.why, claim.RolePlanner, tc.checks...)
		})
	}

	every := &record.BaseRules{Required: []string{"ci", "pr-title"}}
	t.Run("every required check green in testing, then the tester's pass at that head", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Testing, "testing", settledGreen("ci", "pr-title"))
		confirmsConflict(t, pool, every)
		applyRefusingNothing(t, pool, readsAfter(2*time.Minute), intake.HandoffComplete{Generation: 1, Issue: "LEGION-208",
			Role: claim.RoleTester, Claim: "tester-claim", Summary: "tested", Verdict: "pass", Commit: conflictHead, HandoffRecord: "test-1", HandoffVersion: 1})
		if got := issuePhase(t, pool); got != phase.Reviewing {
			t.Fatalf("after the tester's pass the issue is in %s, want reviewing", got)
		}
		if messages := mergeForwardMessages(t, pool); len(messages) != 0 {
			t.Fatalf("merge-forward messages %+v, want none: reviewing needs no merge while every required check is green", messages)
		}
	})

	t.Run("every required check green in reviewing with no approval, then the reviewer's completion at that head", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Reviewing, "needs_review", settledGreen("ci", "pr-title"))
		confirmsConflict(t, pool, every)
		applyRefusingNothing(t, pool, readsAfter(2*time.Minute), intake.HandoffComplete{Generation: 1, Issue: "LEGION-208",
			Role: claim.RoleReviewer, Claim: "reviewer-claim", Summary: "reviewed", Commit: conflictHead, HandoffRecord: "review-1", HandoffVersion: 1})
		// No review decided the round, so the completion is recorded and the round waits on a
		// decision of the head, as it does at a head that merges.
		if got := issuePhase(t, pool); got != phase.Reviewing {
			t.Fatalf("after the reviewer's completion with no decision the issue is in %s, want reviewing", got)
		}
		if row := entryRow(t, pool, claim.RoleReviewer); !row.Completed() || row.HandoffCommit != conflictHead {
			t.Fatalf("the reviewer's row = %+v, want its completion at %s recorded", row, conflictHead)
		}
		if messages := mergeForwardMessages(t, pool); len(messages) != 0 {
			t.Fatalf("merge-forward messages %+v, want none: reviewing needs no merge while every required check is green", messages)
		}
		// A later read of the head asks nothing either: every check the base requires ran on it, so
		// the reviewer can approve the head as it stands.
		applyRefusingNothing(t, pool, readsAfter(3*time.Minute), conflictingRead(every))
		if messages := mergeForwardMessages(t, pool); len(messages) != 0 {
			t.Fatalf("merge-forward messages %+v after a later read, want none: every check the base requires ran on the head", messages)
		}
	})

	t.Run("every required check green in reviewing, then the reviewer's approval of that head", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Reviewing, "needs_review", settledGreen("ci", "pr-title"))
		confirmsConflict(t, pool, every)
		assertNothingActed(t, pool, phase.Reviewing)
		approvesAsTheReviewer(t, pool, readsAfter(2*time.Minute), 1, conflictHead, firstConflictRead.Add(2*time.Minute))
		if got := issuePhase(t, pool); got != phase.Accepting {
			t.Fatalf("after the approval the issue is in %s, want accepting: an approval of a conflicting head ends its round", got)
		}
		recordedNotAsked := func() {
			t.Helper()
			pr := recordedPR(t, pool, "LEGION-208")
			if pr.ConflictingHead != conflictHead || pr.MergeForward != nil {
				t.Fatalf("the record holds %q conflicting and the merge forward %+v, want the conflict recorded and nothing asked in accepting",
					pr.ConflictingHead, pr.MergeForward)
			}
			if messages := mergeForwardMessages(t, pool); len(messages) != 0 {
				t.Fatalf("merge-forward messages %+v, want none in accepting: the merger merges the base forward in merging", messages)
			}
			if told := capNotices(t, pool, "checks-red"); told != 0 {
				t.Fatalf("%d checks-red notices, want none: nothing was asked", told)
			}
		}
		recordedNotAsked()

		applyRefusingNothing(t, pool, readsAfter(3*time.Minute), conflictingRead(every))
		recordedNotAsked()
	})
}

// In implementing the work a conflict needs is where the issue already stands, so a confirmed
// conflict that needs a merge sends the implementer the one ask and nothing else: no hold, no
// notice to the architect, no worker started, and the implementer's own phase entry as it was, so
// its assignment and its completion stand (dispatch://INFRA-4374 R0). A second confirmed read of
// the same head asks nothing more. A strict ruleset needs the merge though every check is green;
// with every required check green and no strict rule nothing is sent. The ask of a required check
// not green names that check.
func TestAConflictInImplementingIsToldOnlyWhenNeeded(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		pr     record.PullRequest
		rules  *record.BaseRules
		why    record.ConflictWhy
		checks []string
	}{
		{"a required check not green", settledGreen("lint"), &record.BaseRules{Required: []string{"ci"}}, record.ConflictCheckNotGreen, []string{"ci"}},
		{"a strict ruleset with every check green", settledGreen("ci"), &record.BaseRules{Required: []string{"ci"}, Strict: true}, record.ConflictRequiresCurrent, nil},
		{"every required check green and no strict rule", settledGreen("ci"), &record.BaseRules{Required: []string{"ci"}}, "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := seedConflictIssue(t, phase.Implementing, "in_progress", tc.pr)
			entry := entryRow(t, pool, claim.RoleImplementer)
			confirmsConflict(t, pool, tc.rules)
			if tc.why == "" {
				assertNothingActed(t, pool, phase.Implementing)
			} else {
				askedOnce(t, pool, phase.Implementing, "in_progress", tc.why, "", tc.checks...)
			}
			if after := entryRow(t, pool, claim.RoleImplementer); !reflect.DeepEqual(after, entry) {
				t.Fatalf("the implementer's phases row went from %+v to %+v, want it as it was: its assignment stands", entry, after)
			}

			applyRefusingNothing(t, pool, readsAfter(2*time.Minute), conflictingRead(tc.rules))
			if tc.why == "" {
				assertNothingActed(t, pool, phase.Implementing)
				return
			}
			askedOnce(t, pool, phase.Implementing, "in_progress", tc.why, "", tc.checks...)
		})
	}
}

// landsMergeForward is GitHub's synchronize of #42 from conflictHead to forwardHead: the merge
// forward landing, three minutes after the first conflicting read.
func landsMergeForward(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	applyRefusingNothing(t, pool, readsAfter(3*time.Minute), intake.PullRequestSynchronized{Repo: "sjawhar/legion", Number: 42,
		Branch: "legion/LEGION-208", Base: "main", HeadSHA: forwardHead, Before: conflictHead, Sender: "legion-implementer[bot]"})
}

// askedBeforeTheMerger is a pull request settled green on lint at conflictHead whose record holds
// the ask a daemon before cybermonklabs/legion#4979 made in at: of the implementer, naming no role, not
// landed. That daemon asked the implementer in accepting and retro too, and an ask it made stands
// across the upgrade until it lands, so the completion fence and the landing's review still hold
// for it, while this daemon makes no ask in either phase (TestAConflictPastTheReviewIsTheMergersToMergeForward).
func askedBeforeTheMerger(at phase.Phase) record.PullRequest {
	pr := settledGreen("lint")
	pr.MergeForward = &record.MergeForward{Head: conflictHead, Base: "main", Phase: at, Why: record.ConflictMergeNext, AskedAt: firstConflictRead}
	return pr
}

// legacyRoundAsk is the ask a daemon before this one made in the tester's or the reviewer's round,
// which this one interrupts for no conflict, whatever the base's rules
// (classify.ConflictDefersForRound): the implementer asked to merge main forward onto the head #42
// stands at, for why, the worker of the phase held, and the architect's one checks-red notice, as
// mergeForward writes them in a fact's transaction whose clock stands after past the first read.
// Such an ask stands across the upgrade until it lands or a move into a round withdraws it, so its
// hold, its landing and its completion fence still apply to it. The caller confirms the conflict
// first where the record must hold it (confirmsConflict).
func legacyRoundAsk(t *testing.T, pool *pgxpool.Pool, after time.Duration, why record.ConflictWhy) {
	t.Helper()
	engine := readsAfter(after)
	onStored(t, pool, engine, "LEGION-208", func(ctx context.Context, tx pgx.Tx, issue record.Issue) error {
		pr, err := engine.store.PullRequest(ctx, tx, issue.Key)
		if err != nil || pr == nil {
			return err
		}
		s, err := engine.standingScope(ctx, tx, issue)
		if err != nil {
			return err
		}
		return engine.mergeForward(ctx, tx, issue, s.walk, pr, why, nil)
	})
	pr := recordedPR(t, pool, "LEGION-208")
	if mf := pr.MergeForward; mf == nil || mf.Head != pr.HeadSHA || mf.Asked() != claim.RoleImplementer || mf.Landed != "" || mf.Why != why ||
		(mf.Phase != phase.Testing && mf.Phase != phase.Reviewing) {
		t.Fatalf("the round's ask = %+v, want the implementer's open ask of %s, made in testing or reviewing for %s", mf, pr.HeadSHA, why)
	}
}

// readingEngine is the engine of these tests (mergingEngineAt, at the first conflicting read) with
// a reader of GitHub's merge state, which appends the issue of each read the engine asks for to
// asked once the fact's transaction commits: a read of one pull request (Config.ReadMergeState),
// and each issue of a base push's batch (Config.ReadBaseMergeStates), followed by " once" when
// the batch owes it one read rather than a ladder (classify.MergeStateReadOnce).
func readingEngine(asked *[]string) *Engine {
	engine := mergingEngineAt(firstConflictRead)
	engine.cfg.ReadMergeState = func(issue string) { *asked = append(*asked, issue) }
	engine.cfg.ReadBaseMergeStates = func(_, _ string, reads []BaseRead) {
		for _, read := range reads {
			issue := read.Issue
			if read.Once {
				issue += " once"
			}
			*asked = append(*asked, issue)
		}
	}
	return engine
}

// basePushOntoMain is a push onto main, the base #42 sits on.
var basePushOntoMain = intake.BasePush{Repo: "sjawhar/legion", Branch: "main", After: "base-2"}

// A merge forward keeps the issue in its phase, so the work a role did at the head the merge
// replaced is work on code the pull request no longer stands on (dispatch://INFRA-4374 R1). Once
// the merge lands, a completion of testing, reviewing or retro at the replaced head is refused
// HANDOFF_HEAD_MERGED_FORWARD, naming the new head, and records and moves nothing; so is one that
// names no head, which says nothing about which head its work judged. The completion at the new
// head moves the issue as it would have: the tester's pass to reviewing, the reviewer's as its
// round decides, retro to merging. The merger's completion moves nothing in merging, as ever, and
// in accepting nothing moves at all. Retro and accepting ask nothing now, so their rows land an
// ask a daemon before cybermonklabs/legion#4979 made there (askedBeforeTheMerger).
// Testing and reviewing ask nothing either, so their rows land the round's ask a daemon before this
// one made (legacyRoundAsk).
func TestAConflictKeepsPhaseAndRefusesACompletionAtTheReplacedHead(t *testing.T) {
	t.Parallel()
	rules := requiresCurrent
	for _, tc := range []struct {
		at       phase.Phase
		status   string
		role     claim.Role
		complete func(commit, handoff string) intake.HandoffComplete
		// moved checks what the completion at the new head did.
		moved func(t *testing.T, pool *pgxpool.Pool)
	}{
		{phase.Testing, "testing", claim.RoleTester, func(commit, handoff string) intake.HandoffComplete {
			return intake.HandoffComplete{Generation: 1, Issue: "LEGION-208", Role: claim.RoleTester, Claim: "tester-claim",
				Summary: "tested", Verdict: "pass", Commit: commit, HandoffRecord: handoff, HandoffVersion: 1}
		}, func(t *testing.T, pool *pgxpool.Pool) {
			if got := issuePhase(t, pool); got != phase.Reviewing {
				t.Fatalf("after the tester's pass at the new head the issue is in %s, want reviewing", got)
			}
		}},
		{phase.Reviewing, "needs_review", claim.RoleReviewer, func(commit, handoff string) intake.HandoffComplete {
			return intake.HandoffComplete{Generation: 1, Issue: "LEGION-208", Role: claim.RoleReviewer, Claim: "reviewer-claim",
				Summary: "reviewed", Commit: commit, HandoffRecord: handoff, HandoffVersion: 1}
		}, func(t *testing.T, pool *pgxpool.Pool) {
			// No review decided the round, so the completion is recorded and the round waits on a
			// decision of the new head.
			if got := issuePhase(t, pool); got != phase.Reviewing {
				t.Fatalf("after the reviewer's completion with no decision the issue is in %s, want reviewing", got)
			}
			if row := entryRow(t, pool, claim.RoleReviewer); !row.Completed() || row.HandoffCommit != forwardHead {
				t.Fatalf("the reviewer's row = %+v, want its completion at %s recorded", row, forwardHead)
			}
		}},
		{phase.Retro, "retro", claim.RoleImplementer, func(commit, _ string) intake.HandoffComplete {
			return intake.HandoffComplete{Generation: 1, Issue: "LEGION-208", Role: claim.RoleImplementer, Claim: "implement-claim",
				Summary: "retro done", Commit: commit}
		}, func(t *testing.T, pool *pgxpool.Pool) {
			if got := issuePhase(t, pool); got != phase.Merging {
				t.Fatalf("after retro's completion at the new head the issue is in %s, want merging", got)
			}
		}},
	} {
		t.Run(string(tc.at), func(t *testing.T) {
			pr := settledGreen("lint")
			if tc.at == phase.Retro {
				pr = askedBeforeTheMerger(phase.Retro)
			}
			pool := seedConflictIssue(t, tc.at, tc.status, pr)
			confirmsConflict(t, pool, rules)
			if tc.at != phase.Retro {
				legacyRoundAsk(t, pool, conflictConfirmWait, record.ConflictRequiresCurrent)
			}
			landsMergeForward(t, pool)
			if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked == nil || asked.Head != conflictHead || asked.Landed != forwardHead {
				t.Fatalf("the record's merge forward = %+v, want head landed as %s", asked, forwardHead)
			}
			row, rows := entryRow(t, pool, tc.role), len(queuedRows(t, pool))
			refusedAt := func(id, commit string, names ...string) {
				t.Helper()
				result := applyFacts(t, pool, readsAfter(4*time.Minute))(id, tc.complete(commit, "handoff-1"))
				if code := refusalCode(result); code != "HANDOFF_HEAD_MERGED_FORWARD" {
					t.Fatalf("the completion %s was answered %q (%+v), want HANDOFF_HEAD_MERGED_FORWARD", id, code, result.Refusal)
				}
				for _, head := range names {
					if msg := result.Refusal.Message; !strings.Contains(msg, head) {
						t.Fatalf("the refusal of the completion %s reads %q, want it to name %s", id, msg, head)
					}
				}
				if after := entryRow(t, pool, tc.role); !reflect.DeepEqual(after, row) {
					t.Fatalf("the completion %s took the %s's row from %+v to %+v, want nothing recorded", id, tc.role, row, after)
				}
				if after := len(queuedRows(t, pool)); after != rows {
					t.Fatalf("the completion %s took the outbox from %d rows to %d, want nothing queued", id, rows, after)
				}
				if got := issuePhase(t, pool); got != tc.at {
					t.Fatalf("after the refused completion %s the issue is in %s, want %s", id, got, tc.at)
				}
			}
			refusedAt("at the replaced head", conflictHead, conflictHead, forwardHead)
			// The refusal keeps the fact's key (intake.ApplyFact forgets only a refused check report's
			// or an unspent fact's), so the same completion sent again is the one already received.
			if again := applyFacts(t, pool, readsAfter(4*time.Minute))("at the replaced head", tc.complete(conflictHead, "handoff-1")); !again.Duplicate {
				t.Fatalf("the completion at the replaced head sent again = %+v, want the fact already received", again)
			}
			refusedAt("naming no head", "", forwardHead)

			applyRefusingNothing(t, pool, readsAfter(5*time.Minute), tc.complete(forwardHead, "handoff-2"))
			tc.moved(t, pool)
		})
	}

	t.Run("merging", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Merging, "retro", settledGreen("lint"))
		confirmsConflict(t, pool, rules)
		landsMergeForward(t, pool)
		result := applyFacts(t, pool, readsAfter(4*time.Minute))("the merger's completion", intake.HandoffComplete{Generation: 1,
			Issue: "LEGION-208", Role: claim.RoleMerger, Claim: "merger-claim", Summary: "merged", Commit: conflictHead})
		if result.Refusal != nil {
			t.Fatalf("the merger's completion was refused %+v, want it recorded: the fence is of testing, reviewing and retro", result.Refusal)
		}
		if got := issuePhase(t, pool); got != phase.Merging {
			t.Fatalf("after the merger's completion the issue is in %s, want merging", got)
		}
	})

	t.Run("accepting", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Accepting, "needs_review", askedBeforeTheMerger(phase.Accepting))
		confirmsConflict(t, pool, rules)
		landsMergeForward(t, pool)
		if got := issuePhase(t, pool); got != phase.Accepting {
			t.Fatalf("after the merge landed the issue is in %s, want accepting", got)
		}
		assertOutboxCount(t, pool, "supervise", 0)
	})
}

// The merge forward's completion fence is of the phase the issue stands in (dispatch://INFRA-4374
// R1). The reviewer's approval moves the issue on past reviewing before the reviewer completes,
// and in merging a conflict asks the merger for the merge forward (cybermonklabs/legion#4979), which
// lands and asks the reviewer for no new review. The reviewer's
// completion of reviewing that arrives after it, at the head the merge replaced, is the report of
// the review it made of that head, which the next phase reads: it is recorded on the reviewer's own
// row and moves nothing (engine's leftItsPhase), and
// the issue stays where it stood. An ask a daemon before cybermonklabs/legion#4979 made in accepting
// (askedBeforeTheMerger) lands the same way and is held to the same fence.
func TestAConflictKeepsPhaseAndRecordsALateCompletionOfALeftPhase(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		at     phase.Phase
		status string
		pr     record.PullRequest
	}{
		{phase.Merging, "retro", settledGreen("lint")},
		{phase.Accepting, "needs_review", askedBeforeTheMerger(phase.Accepting)},
	} {
		t.Run(string(tc.at), func(t *testing.T) {
			pool := seedConflictIssue(t, tc.at, tc.status, tc.pr)
			// The approval left a started review with no completion of its own.
			seedPhase(t, pool, record.PhaseRow{Issue: "LEGION-208", Role: claim.RoleReviewer, Entry: 1, EntryTask: "review this change"})
			seedClaimSession(t, pool, "reviewer-claim", "ses-reviewer")
			confirmsConflict(t, pool, &record.BaseRules{Required: []string{"ci"}})
			landsMergeForward(t, pool)
			if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked == nil || asked.Head != conflictHead || asked.Landed != forwardHead {
				t.Fatalf("the record's merge forward = %+v, want head landed as %s", asked, forwardHead)
			}

			result := applyFacts(t, pool, readsAfter(4*time.Minute))("the reviewer's late completion", intake.HandoffComplete{Generation: 1,
				Issue: "LEGION-208", Role: claim.RoleReviewer, Claim: "reviewer-claim", Summary: "reviewed", Commit: conflictHead,
				HandoffRecord: "review-1", HandoffVersion: 1})
			if result.Refusal != nil {
				t.Fatalf("the reviewer's late completion of reviewing at %s was refused %+v, want it recorded: the fence is of the phase the issue stands in", conflictHead, result.Refusal)
			}
			if row := entryRow(t, pool, claim.RoleReviewer); !row.Completed() || row.HandoffCommit != conflictHead || row.HandoffRecord != "review-1" {
				t.Fatalf("the reviewer's row = %+v, want its completion at %s naming review-1 recorded", row, conflictHead)
			}
			if got := issuePhase(t, pool); got != tc.at {
				t.Fatalf("after the reviewer's late completion the issue is in %s, want %s", got, tc.at)
			}
		})
	}
}

// After the reviewer's approval a forward merge asks no new review. A merge forward that lands
// while the issue stands in accepting, retro or merging of the default steps, where the reviewer
// step already ran, queues no review for the reviewer. The architect in accepting and the
// implementer in retro are told nothing, since the one asked for the merge and the other made it.
// In merging the merger made the merge (cybermonklabs/legion#4979): as the worker of merging it is
// told the merge landed and to merge the new head once the checks the repository requires pass,
// with no wait for an approval. A merger that enters merging at the head a forward merge left is
// told the same in its task, with no wait for a review or for the retro.
func TestNoGateAfterTheSignOff(t *testing.T) {
	t.Parallel()
	requiresCI := &record.BaseRules{Required: []string{"ci"}}
	for _, tc := range []struct {
		at     phase.Phase
		status string
		worker claim.Role
	}{
		{phase.Accepting, "needs_review", ""},
		{phase.Retro, "retro", ""},
		{phase.Merging, "retro", claim.RoleMerger},
	} {
		t.Run(string(tc.at), func(t *testing.T) {
			pr := settledGreen("lint")
			if tc.at != phase.Merging {
				pr = askedBeforeTheMerger(tc.at)
			}
			pool := seedConflictIssue(t, tc.at, tc.status, pr)
			confirmsConflict(t, pool, requiresCI)
			asked := len(mergeForwardMessages(t, pool))
			landsMergeForward(t, pool)

			want := []record.MergeForwardMessage{}
			if tc.worker != "" {
				want = append(want, record.MergeForwardMessage{Role: tc.worker, Step: record.MergeForwardLanded, Head: conflictHead,
					Landed: forwardHead, Base: "main", Phase: tc.at, PullRequest: 42, Why: record.ConflictMergeNext})
			}
			got := mergeForwardMessages(t, pool)[asked:]
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("the landing in %s queued %+v, want %+v and no review for the reviewer", tc.at, got, want)
			}
			recorded := recordedPR(t, pool, "LEGION-208")
			if mf := recorded.MergeForward; mf == nil || mf.Landed != forwardHead {
				t.Fatalf("the record's merge forward = %+v, want it landed at %s", mf, forwardHead)
			}
			if got := issuePhase(t, pool); got != tc.at {
				t.Fatalf("after the merge landed the issue is in %s, want %s", got, tc.at)
			}
			for _, message := range got {
				said := message.Message("LEGION-208", recorded.Repo)
				if strings.Contains(said, "approval") || !strings.Contains(said, "head "+forwardHead+" "+mergeOnChecks) {
					t.Fatalf("the merger was told %q, want it to merge head %s %s, with no wait for an approval", said, forwardHead, mergeOnChecks)
				}
			}
		})
	}

	t.Run("a merger entering merging at the head a forward merge left", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Retro, "retro", askedBeforeTheMerger(phase.Retro))
		confirmsConflict(t, pool, requiresCI)
		landsMergeForward(t, pool)
		applyRefusingNothing(t, pool, readsAfter(4*time.Minute), intake.HandoffComplete{Generation: 1, Issue: "LEGION-208",
			Role: claim.RoleImplementer, Claim: "implement-claim", Summary: "retro done", Commit: forwardHead})
		if got := issuePhase(t, pool); got != phase.Merging {
			t.Fatalf("after retro's completion the issue is in %s, want merging", got)
		}
		task := startTask(t, pool, claim.RoleMerger)
		if want := "merge head " + forwardHead + " " + mergeOnChecks; !strings.Contains(task, want) {
			t.Errorf("the merger's task reads %q, want it to say %q", task, want)
		}
		for _, wait := range []string{"approval", "retro"} {
			if strings.Contains(task, wait) {
				t.Errorf("the merger's task reads %q, want no wait for a review or for the retro: it names %q", task, wait)
			}
		}
	})
}

// A push onto the base can make a head conflict with it, and GitHub sends no event of the pull
// request while it computes that (dispatch://INFRA-4374 R0, R4). So a base push reads the merge
// state of each open pull request on that base whose issue is still in the workflow.
// In merging the read is one read rather than a ladder (classify.MergeStateReadOnce).
// The control is an issue out of the workflow, parked at backlog in done: the push records the base
// it moved to and reads nothing for it, so the gate, not the walk of the base, decides.
func TestAConflictKeepsPhaseWhenABasePushReadsAnActiveIssue(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		at     phase.Phase
		status string
		want   []string
	}{
		{phase.Testing, "testing", []string{"LEGION-208"}},
		{phase.Reviewing, "needs_review", []string{"LEGION-208"}},
		{phase.Accepting, "needs_review", []string{"LEGION-208"}},
		{phase.Merging, "retro", []string{"LEGION-208 once"}},
		{phase.Implementing, "in_progress", []string{"LEGION-208"}},
		{phase.Done, "backlog", []string{}},
	} {
		t.Run(string(tc.at), func(t *testing.T) {
			pool := seedConflictIssue(t, tc.at, tc.status, settledGreen("ci"))
			asked := []string{}
			applyRefusingNothing(t, pool, readingEngine(&asked), basePushOntoMain)
			if !reflect.DeepEqual(asked, tc.want) {
				t.Fatalf("the base push asked reads of %v in %s, want %v", asked, tc.at, tc.want)
			}
			if moved := recordedPR(t, pool, "LEGION-208").BaseMoved; moved != "base-2" {
				t.Fatalf("the record holds the base moved to %q, want base-2", moved)
			}
		})
	}
}

// GitHub runs no checks on a head that conflicts with its base, so a head pushed in implementing
// is read for a conflict at once (dispatch://INFRA-4374 R0): without the read, a conflicting push
// stands with no CI and nobody is told. The synchronize that carries the pushed head is the fact
// that asks: the push of the same commits, delivered before it, moves no head of the record and
// asks nothing, so one push to the branch asks for one ladder.
// The control is an issue out of the workflow, parked at backlog in done: neither fact reads it.
func TestAConflictKeepsPhaseWhenAHeadPushInImplementingAsksARead(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		at     phase.Phase
		status string
		want   []string
	}{
		{phase.Implementing, "in_progress", []string{"LEGION-208"}},
		{phase.Planning, "in_progress", []string{"LEGION-208"}},
		{phase.Done, "backlog", []string{}},
	} {
		t.Run(string(tc.at), func(t *testing.T) {
			pool := seedConflictIssue(t, tc.at, tc.status, settledGreen("ci"))
			asked := []string{}
			engine := readingEngine(&asked)
			applyRefusingNothing(t, pool, engine, intake.Push{Repo: "sjawhar/legion", Branch: "legion/LEGION-208",
				Before: conflictHead, After: headTwo, Pusher: "legion-implementer[bot]"})
			if len(asked) != 0 {
				t.Fatalf("the push to the branch asked reads of %v in %s, want none: its synchronize is what moves the head", asked, tc.at)
			}
			applyRefusingNothing(t, pool, engine, intake.PullRequestSynchronized{Repo: "sjawhar/legion", Number: 42,
				Branch: "legion/LEGION-208", Base: "main", HeadSHA: headTwo, Before: conflictHead, Sender: "legion-implementer[bot]"})
			if !reflect.DeepEqual(asked, tc.want) {
				t.Fatalf("the head push asked reads of %v in %s, want %v", asked, tc.at, tc.want)
			}
		})
	}
}

// A base push can leave the record reading a merge state GitHub no longer answers: GitHub
// recomputes whether the head still merges into the moved base and sends no event of the pull
// request while it does, so a record read `blocked` stood while GitHub answered DIRTY
// (INFRA-4315). So a base push reads the merge state of an issue in reviewing though no round
// waits on it - no review has approved the head (dispatch://INFRA-4374 R4) - and the record then
// holds what GitHub answered for the head.
func TestTheMergeStateFollowsGitHubWhenABasePushReadsAnIssueInReview(t *testing.T) {
	t.Parallel()
	blocked := settledGreen("ci")
	blocked.Mergeability, blocked.MergeState = record.MergeabilityMergeable, record.MergeStateBlocked

	t.Run("reviewing with no approval", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Reviewing, "needs_review", blocked)
		asked := []string{}
		applyRefusingNothing(t, pool, readingEngine(&asked), basePushOntoMain)
		if !reflect.DeepEqual(asked, []string{"LEGION-208"}) {
			t.Fatalf("the base push asked reads of %v, want one of LEGION-208", asked)
		}

		applyRefusingNothing(t, pool, readsAfter(0), conflictingRead(&record.BaseRules{Required: []string{"ci"}}))
		pr := recordedPR(t, pool, "LEGION-208")
		if pr.Mergeability != record.MergeabilityConflicting || pr.MergeState != record.MergeStateDirty || pr.BaseMoved != "" {
			t.Fatalf("after the read the record holds %s and %s with the base moved to %q, want GitHub's CONFLICTING and dirty, the push answered",
				pr.Mergeability, pr.MergeState, pr.BaseMoved)
		}
		if pr.ConflictRead == nil || pr.ConflictRead.Head != conflictHead {
			t.Fatalf("the first conflicting read = %+v, want one of head", pr.ConflictRead)
		}
		assertNothingActed(t, pool, phase.Reviewing)
	})
}

// A read GitHub answered before the first CONFLICTING read of a head is no second read of it
// (dispatch://INFRA-4374 R2: the second read is made at least a minute after the first), however
// late it is applied. The per-issue read dates its answer before it follows the head, which waits
// on the fact lock (daemon's readIssuePullRequest), so a MERGEABLE answer it had before a push to
// the base can be applied after the ladder's CONFLICTING answer made since. That older answer
// must leave the first read standing: released, the second read's row finds no first read and
// finishes without a read (daemon's conflictReadLeft), and the conflict GitHub still answers is
// read again only at the issue's next fact. The second read a minute after the first acts.
func TestAConflictSecondReadIsNeverOneMadeBeforeTheFirst(t *testing.T) {
	t.Parallel()
	unread := &record.BaseRules{Unread: "HTTP 502"}
	pool := seedConflictIssue(t, phase.Implementing, "in_progress", record.PullRequest{})
	first := conflictingRead(unread)
	first.ReadAt = firstConflictRead
	applyRefusingNothing(t, pool, readsAfter(0), first)
	older := intake.PullRequestMergeability{Repo: "sjawhar/legion", Number: 42, Base: "main", HeadSHA: conflictHead,
		Mergeable: record.MergeabilityMergeable, MergeState: record.MergeStateClean, ReadAt: firstConflictRead.Add(-5 * time.Second)}
	applyRefusingNothing(t, pool, readsAfter(2*time.Second), older)
	if got := recordedPR(t, pool, "LEGION-208").ConflictRead; got == nil || got.Head != conflictHead || !got.At.Equal(firstConflictRead) {
		t.Fatalf("after a MERGEABLE read made 5s before the first CONFLICTING read and applied after it, the first read = %+v, want the first read of %s at %s still held: a read older than the first is no second read",
			got, conflictHead, firstConflictRead)
	}
	second := conflictingRead(unread)
	second.ReadAt = firstConflictRead.Add(time.Minute)
	applyRefusingNothing(t, pool, readsAfter(time.Minute), second)
	askedOnce(t, pool, phase.Implementing, "in_progress", record.ConflictRulesUnread, "")
}

// A completion made for a head a merge forward replaced does not advance the issue
// (dispatch://INFRA-4374 R1), whichever merge forward replaced it. The base can move again while
// the issue stands in testing, so the head the first merge forward left can conflict in its turn
// and be merged forward again: the tester's completion at the head the first merge replaced is
// refused HANDOFF_HEAD_MERGED_FORWARD while the second merge forward is asked and after it lands,
// and records and moves nothing.
// Both asks are the tester's round's, which a daemon before this one made (legacyRoundAsk).
func TestAConflictKeepsPhaseAndRefusesACompletionAtAHeadAnEarlierMergeReplaced(t *testing.T) {
	t.Parallel()
	secondMergeForward := func(t *testing.T) *pgxpool.Pool {
		t.Helper()
		pool := seedConflictIssue(t, phase.Testing, "testing", settledGreen("lint"))
		confirmsConflict(t, pool, requiresCurrent)
		legacyRoundAsk(t, pool, conflictConfirmWait, record.ConflictRequiresCurrent)
		landsMergeForward(t, pool)
		again := conflictingRead(requiresCurrent)
		again.HeadSHA = forwardHead
		applyRefusingNothing(t, pool, readsAfter(4*time.Minute), again)
		applyRefusingNothing(t, pool, readsAfter(5*time.Minute), again)
		legacyRoundAsk(t, pool, 5*time.Minute, record.ConflictRequiresCurrent)
		if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked == nil || asked.Head != forwardHead {
			t.Fatalf("the record's merge forward = %+v, want the second ask, of %s", asked, forwardHead)
		}
		return pool
	}
	refusedAtTheFirstReplacedHead := func(t *testing.T, pool *pgxpool.Pool) {
		t.Helper()
		row := entryRow(t, pool, claim.RoleTester)
		result := applyFacts(t, pool, readsAfter(7*time.Minute))("at the head the first merge replaced", intake.HandoffComplete{Generation: 1,
			Issue: "LEGION-208", Role: claim.RoleTester, Claim: "tester-claim", Summary: "tested", Verdict: "pass",
			Commit: conflictHead, HandoffRecord: "handoff-1", HandoffVersion: 1})
		if got := issuePhase(t, pool); got != phase.Testing {
			t.Fatalf("the tester's pass at %s, the head the first merge forward replaced, moved the issue to %s (answered %q), want it refused and the issue still in testing",
				conflictHead, got, refusalCode(result))
		}
		if code := refusalCode(result); code != "HANDOFF_HEAD_MERGED_FORWARD" {
			t.Fatalf("the completion at %s was answered %q, want HANDOFF_HEAD_MERGED_FORWARD", conflictHead, code)
		}
		if after := entryRow(t, pool, claim.RoleTester); !reflect.DeepEqual(after, row) {
			t.Fatalf("the tester's row went from %+v to %+v, want nothing recorded", row, after)
		}
	}

	t.Run("while the second merge forward is asked", func(t *testing.T) {
		refusedAtTheFirstReplacedHead(t, secondMergeForward(t))
	})

	t.Run("after the second merge forward lands", func(t *testing.T) {
		pool := secondMergeForward(t)
		applyRefusingNothing(t, pool, readsAfter(6*time.Minute), intake.PullRequestSynchronized{Repo: "sjawhar/legion", Number: 42,
			Branch: "legion/LEGION-208", Base: "main", HeadSHA: headThree, Before: forwardHead, Sender: "legion-implementer[bot]"})
		if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked == nil || asked.Landed != headThree {
			t.Fatalf("the record's merge forward = %+v, want the second ask landed as %s", asked, headThree)
		}
		refusedAtTheFirstReplacedHead(t, pool)
	})
}

// A completion that names no head says nothing about which head its work judged, so once a merge
// forward landed it is refused (dispatch://INFRA-4374 R1). When the head that merge left conflicts
// in its turn and a second merge forward is asked of it, the hold of that ask tells the tester not
// to complete at the head the pull request stands at. So the tester's completion naming no head
// then is refused HANDOFF_HEAD_MERGED_FORWARD with an answer that names that head, says its merge
// forward is asked and has not landed, and tells the tester to wait for the daemon's message that
// it landed, never to do its work at that head; and it records and moves nothing. The answer
// reaches the merge forward that landed through the record's earlier ones
// (record.MergeForward.Earlier), since the ask the record holds has not landed.
// Both asks are the tester's round's, which a daemon before this one made (legacyRoundAsk).
func TestAConflictKeepsPhaseAndRefusesACompletionNamingNoHeadWhileASecondMergeForwardIsAsked(t *testing.T) {
	t.Parallel()
	pool := seedConflictIssue(t, phase.Testing, "testing", settledGreen("lint"))
	confirmsConflict(t, pool, requiresCurrent)
	legacyRoundAsk(t, pool, conflictConfirmWait, record.ConflictRequiresCurrent)
	landsMergeForward(t, pool)
	again := conflictingRead(requiresCurrent)
	again.HeadSHA = forwardHead
	applyRefusingNothing(t, pool, readsAfter(4*time.Minute), again)
	applyRefusingNothing(t, pool, readsAfter(5*time.Minute), again)
	legacyRoundAsk(t, pool, 5*time.Minute, record.ConflictRequiresCurrent)
	if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked == nil || asked.Head != forwardHead || asked.Landed != "" ||
		!reflect.DeepEqual(asked.Earlier, []record.LandedMergeForward{{Head: conflictHead, Landed: forwardHead}}) {
		t.Fatalf("the record's merge forward = %+v, want the second ask, of %s and not landed, after the first, of %s, landed as %s",
			asked, forwardHead, conflictHead, forwardHead)
	}

	row, rows := entryRow(t, pool, claim.RoleTester), len(queuedRows(t, pool))
	result := applyFacts(t, pool, readsAfter(6*time.Minute))("naming no head", intake.HandoffComplete{Generation: 1,
		Issue: "LEGION-208", Role: claim.RoleTester, Claim: "tester-claim", Summary: "tested", Verdict: "pass",
		HandoffRecord: "handoff-1", HandoffVersion: 1})
	if code := refusalCode(result); code != "HANDOFF_HEAD_MERGED_FORWARD" {
		t.Fatalf("the tester's completion naming no head was answered %q (%+v), want HANDOFF_HEAD_MERGED_FORWARD", code, result.Refusal)
	}
	msg := result.Refusal.Message
	for _, says := range []string{"onto head " + forwardHead + " is asked and has not landed", "Wait for the daemon's message that this merge landed"} {
		if !strings.Contains(msg, says) {
			t.Fatalf("the refusal reads %q, want it to say %q", msg, says)
		}
	}
	if says := "do the phase's work at head " + forwardHead; strings.Contains(msg, says) {
		t.Fatalf("the refusal reads %q, want it not to say %q: the hold of the merge forward asked of %s tells the tester not to complete at it", msg, says, forwardHead)
	}
	if after := entryRow(t, pool, claim.RoleTester); !reflect.DeepEqual(after, row) {
		t.Fatalf("the completion took the tester's row from %+v to %+v, want nothing recorded", row, after)
	}
	if after := len(queuedRows(t, pool)); after != rows {
		t.Fatalf("the completion took the outbox from %d rows to %d, want nothing queued", rows, after)
	}
	if got := issuePhase(t, pool); got != phase.Testing {
		t.Fatalf("after the refused completion the issue is in %s, want testing", got)
	}
}

// The merge forward's fence refuses a completion that names no head only once a merge forward of
// the record's stretch of work landed (dispatch://INFRA-4374 R1): before that, no merge forward
// replaced any head, so the head such a completion judged is no head a merge replaced. A tester's
// pass naming no head while the merge forward is asked and nothing landed passes the fence: it is
// recorded on the tester's row with no commit, and it moves the issue to reviewing, as a pass does.
// The ask is the tester's round's, which a daemon before this one made (legacyRoundAsk), and the
// move into reviewing withdraws it and holds no reviewer.
func TestAConflictKeepsPhaseAndTakesACompletionNamingNoHeadWhileNoMergeForwardLanded(t *testing.T) {
	t.Parallel()
	pool := seedConflictIssue(t, phase.Testing, "testing", settledGreen("lint"))
	confirmsConflict(t, pool, requiresCurrent)
	legacyRoundAsk(t, pool, conflictConfirmWait, record.ConflictRequiresCurrent)
	if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked == nil || asked.Head != conflictHead || asked.Landed != "" || len(asked.Earlier) != 0 {
		t.Fatalf("the record's merge forward = %+v, want one ask, of %s, with nothing landed", asked, conflictHead)
	}

	result := applyFacts(t, pool, readsAfter(4*time.Minute))("naming no head", intake.HandoffComplete{Generation: 1,
		Issue: "LEGION-208", Role: claim.RoleTester, Claim: "tester-claim", Summary: "tested", Verdict: "pass",
		HandoffRecord: "handoff-1", HandoffVersion: 1})
	if result.Refusal != nil {
		t.Fatalf("the tester's completion naming no head was refused %+v, want it recorded", result.Refusal)
	}
	if row := entryRow(t, pool, claim.RoleTester); !row.Completed() || row.HandoffCommit != "" || row.Verdict != "pass" || row.HandoffRecord != "handoff-1" {
		t.Fatalf("the tester's row = %+v, want its pass naming no commit and handoff-1 recorded", row)
	}
	if got := issuePhase(t, pool); got != phase.Reviewing {
		t.Fatalf("after the tester's pass naming no head the issue is in %s, want reviewing", got)
	}
	if mf := recordedPR(t, pool, "LEGION-208").MergeForward; mf == nil || !mf.Withdrawn {
		t.Errorf("the record's merge forward = %+v, want the tester's round's ask kept, marked withdrawn", mf)
	}
	for _, message := range mergeForwardMessages(t, pool) {
		if message.Role == claim.RoleReviewer {
			t.Errorf("merge-forward message %+v went to the reviewer, want none: the move into reviewing holds nobody", message)
		}
	}
}

// A completion at a head an earlier merge forward replaced is refused (dispatch://INFRA-4374 R1),
// and the refusal tells the role where to do its work. When the head that merge left conflicts in
// its turn and a second merge forward is asked of it, the hold of that ask tells the tester not to
// complete at the head the pull request stands at. So the refusal of the tester's completion at
// the head the first merge replaced must not send it to that head either: as the refusal of a
// completion naming no head does then, it says the second merge forward is asked and has not
// landed and tells the tester to wait for the daemon's message that it landed. It records and
// moves nothing.
// Both asks are the tester's round's, which a daemon before this one made (legacyRoundAsk).
func TestAConflictKeepsPhaseAndRefusesACompletionAtAReplacedHeadWhileASecondMergeForwardIsAsked(t *testing.T) {
	t.Parallel()
	pool := seedConflictIssue(t, phase.Testing, "testing", settledGreen("lint"))
	confirmsConflict(t, pool, requiresCurrent)
	legacyRoundAsk(t, pool, conflictConfirmWait, record.ConflictRequiresCurrent)
	landsMergeForward(t, pool)
	again := conflictingRead(requiresCurrent)
	again.HeadSHA = forwardHead
	applyRefusingNothing(t, pool, readsAfter(4*time.Minute), again)
	applyRefusingNothing(t, pool, readsAfter(5*time.Minute), again)
	legacyRoundAsk(t, pool, 5*time.Minute, record.ConflictRequiresCurrent)
	if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked == nil || asked.Head != forwardHead || asked.Landed != "" {
		t.Fatalf("the record's merge forward = %+v, want the second ask, of %s and not landed", asked, forwardHead)
	}

	row, rows := entryRow(t, pool, claim.RoleTester), len(queuedRows(t, pool))
	result := applyFacts(t, pool, readsAfter(6*time.Minute))("at the head the first merge replaced", intake.HandoffComplete{Generation: 1,
		Issue: "LEGION-208", Role: claim.RoleTester, Claim: "tester-claim", Summary: "tested", Verdict: "pass",
		Commit: conflictHead, HandoffRecord: "handoff-1", HandoffVersion: 1})
	if code := refusalCode(result); code != "HANDOFF_HEAD_MERGED_FORWARD" {
		t.Fatalf("the tester's completion at %s was answered %q (%+v), want HANDOFF_HEAD_MERGED_FORWARD", conflictHead, code, result.Refusal)
	}
	msg := result.Refusal.Message
	if says := "do the phase's work at head " + forwardHead; strings.Contains(msg, says) {
		t.Fatalf("the refusal reads %q, want it not to say %q: the hold of the merge forward asked of %s tells the tester not to complete at it", msg, says, forwardHead)
	}
	for _, says := range []string{"onto head " + forwardHead + " is asked and has not landed", "Wait for the daemon's message that this merge landed"} {
		if !strings.Contains(msg, says) {
			t.Fatalf("the refusal reads %q, want it to say %q", msg, says)
		}
	}
	if after := entryRow(t, pool, claim.RoleTester); !reflect.DeepEqual(after, row) {
		t.Fatalf("the completion took the tester's row from %+v to %+v, want nothing recorded", row, after)
	}
	if after := len(queuedRows(t, pool)); after != rows {
		t.Fatalf("the completion took the outbox from %d rows to %d, want nothing queued", rows, after)
	}
	if got := issuePhase(t, pool); got != phase.Testing {
		t.Fatalf("after the refused completion the issue is in %s, want testing", got)
	}
}

// A completion at a head an earlier merge forward replaced is refused (dispatch://INFRA-4374 R1),
// and the refusal tells the role where to do its work. In retro the role that completes is the
// implementer, which no hold and no landed message reaches (record.MergeForwardReaches), so the
// refusal sends it to do the phase's work at the head the pull request stands at, never to wait for
// a message it is not sent, and it records and moves nothing. When the head an ask made before
// cybermonklabs/legion#4979 left in retro (askedBeforeTheMerger) conflicts in its turn, retro asks
// nothing of anyone: retro's completion at that head moves the issue to merging, where the merger
// is asked to merge the base forward onto it, and the implementer is asked nothing.
func TestAConflictKeepsPhaseSendsARetroCompletionAtAReplacedHeadToTheCurrentHead(t *testing.T) {
	t.Parallel()
	requiresCI := &record.BaseRules{Required: []string{"ci"}}
	pool := seedConflictIssue(t, phase.Retro, "retro", askedBeforeTheMerger(phase.Retro))
	confirmsConflict(t, pool, requiresCI)
	landsMergeForward(t, pool)
	again := conflictingRead(requiresCI)
	again.HeadSHA = forwardHead
	applyRefusingNothing(t, pool, readsAfter(4*time.Minute), again)
	applyRefusingNothing(t, pool, readsAfter(5*time.Minute), again)
	pr := recordedPR(t, pool, "LEGION-208")
	if pr.ConflictingHead != forwardHead || pr.MergeForward == nil || pr.MergeForward.Head != conflictHead || pr.MergeForward.Landed != forwardHead {
		t.Fatalf("the record holds %q conflicting and the merge forward %+v, want %s's conflict recorded and no second ask in retro, the first landed as %s",
			pr.ConflictingHead, pr.MergeForward, forwardHead, forwardHead)
	}
	asked := len(mergeForwardMessages(t, pool))

	row, rows := entryRow(t, pool, claim.RoleImplementer), len(queuedRows(t, pool))
	result := applyFacts(t, pool, readsAfter(6*time.Minute))("at the head the first merge replaced", intake.HandoffComplete{Generation: 1,
		Issue: "LEGION-208", Role: claim.RoleImplementer, Claim: "implement-claim", Summary: "retro done", Commit: conflictHead})
	if code := refusalCode(result); code != "HANDOFF_HEAD_MERGED_FORWARD" {
		t.Fatalf("the implementer's retro completion at %s was answered %q (%+v), want HANDOFF_HEAD_MERGED_FORWARD", conflictHead, code, result.Refusal)
	}
	msg := result.Refusal.Message
	if says := "do the phase's work at head " + forwardHead; !strings.Contains(msg, says) {
		t.Fatalf("the refusal reads %q, want it to say %q: no hold of the merge forward asked of %s reaches the implementer", msg, says, forwardHead)
	}
	if says := "Wait for the daemon's message"; strings.Contains(msg, says) {
		t.Fatalf("the refusal reads %q, want it not to say %q: no landed message of a merge forward goes to the implementer", msg, says)
	}
	if after := entryRow(t, pool, claim.RoleImplementer); !reflect.DeepEqual(after, row) {
		t.Fatalf("the completion took the implementer's row from %+v to %+v, want nothing recorded", row, after)
	}
	if after := len(queuedRows(t, pool)); after != rows {
		t.Fatalf("the completion took the outbox from %d rows to %d, want nothing queued", rows, after)
	}
	if got := issuePhase(t, pool); got != phase.Retro {
		t.Fatalf("after the refused completion the issue is in %s, want retro", got)
	}

	applyRefusingNothing(t, pool, readsAfter(7*time.Minute), intake.HandoffComplete{Generation: 1, Issue: "LEGION-208",
		Role: claim.RoleImplementer, Claim: "implement-claim", Summary: "retro done", Commit: forwardHead})
	if got := issuePhase(t, pool); got != phase.Merging {
		t.Fatalf("after retro's completion at %s the issue is in %s, want merging", forwardHead, got)
	}
	want := []record.MergeForwardMessage{{Role: claim.RoleMerger, Step: record.MergeForwardAsk, Head: forwardHead, Base: "main",
		Phase: phase.Merging, PullRequest: 42, Why: record.ConflictMergeNext}}
	if got := mergeForwardMessages(t, pool)[asked:]; !reflect.DeepEqual(got, want) {
		t.Fatalf("the move into merging queued %+v, want the merger's one ask %+v", got, want)
	}
	if mf := recordedPR(t, pool, "LEGION-208").MergeForward; mf == nil || mf.Head != forwardHead || mf.Role != claim.RoleMerger ||
		!reflect.DeepEqual(mf.Earlier, []record.LandedMergeForward{{Head: conflictHead, Landed: forwardHead}}) {
		t.Fatalf("the record's merge forward = %+v, want the merger's ask of %s after the first, of %s, landed as %s", mf, forwardHead, conflictHead, forwardHead)
	}
}

// An ask made in implementing covers implementing alone and sends no hold, and testing, the
// tester's round, asks nothing again (mergeForwardOnEntry).
// When the head a first merge forward left conflicts in its turn and is asked of again in
// implementing, a MERGEABLE read of that head releases the conflict, and the implementer completes
// at it without the merge, the move into testing asks nothing: the ask of implementing no longer
// stands, so the implementer is told once that it is withdrawn (withdrawUnowed), and no hold
// reached the tester. So the tester's completion naming no head is refused
// HANDOFF_HEAD_MERGED_FORWARD (dispatch://INFRA-4374 R1) and sent to do the phase's work at the
// head the pull request stands at, never to wait for the landed message of an ask whose hold it
// was not sent. It records and moves nothing.
func TestAConflictKeepsPhaseSendsACompletionToTheCurrentHeadWhenTheAskOfImplementingWasNotAskedAgain(t *testing.T) {
	t.Parallel()
	requiresCI := &record.BaseRules{Required: []string{"ci"}}
	pool := seedConflictIssue(t, phase.Implementing, "in_progress", settledGreen("lint"))
	confirmsConflict(t, pool, requiresCI)
	landsMergeForward(t, pool)
	again := conflictingRead(requiresCI)
	again.HeadSHA = forwardHead
	applyRefusingNothing(t, pool, readsAfter(4*time.Minute), again)
	applyRefusingNothing(t, pool, readsAfter(5*time.Minute), again)
	applyRefusingNothing(t, pool, readsAfter(6*time.Minute), intake.PullRequestMergeability{Repo: "sjawhar/legion", Number: 42,
		Base: "main", HeadSHA: forwardHead, Mergeable: record.MergeabilityMergeable, MergeState: record.MergeStateClean})
	if pr := recordedPR(t, pool, "LEGION-208"); pr.ConflictingHead != "" {
		t.Fatalf("after the MERGEABLE read of %s the record holds %q conflicting, want none", forwardHead, pr.ConflictingHead)
	}
	applyRefusingNothing(t, pool, readsAfter(7*time.Minute), intake.HandoffComplete{Generation: 1, Issue: "LEGION-208",
		Role: claim.RoleImplementer, Claim: "implement-claim", Summary: "implemented", Commit: forwardHead, HandoffRecord: "implement-1", HandoffVersion: 1})
	if got := issuePhase(t, pool); got != phase.Testing {
		t.Fatalf("after the implementer's completion the issue is in %s, want testing", got)
	}
	if asked := recordedPR(t, pool, "LEGION-208").MergeForward; asked == nil || asked.Head != forwardHead || asked.Phase != phase.Implementing || asked.Landed != "" ||
		!reflect.DeepEqual(asked.Earlier, []record.LandedMergeForward{{Head: conflictHead, Landed: forwardHead}}) {
		t.Fatalf("the record's merge forward = %+v, want the ask of implementing, of %s and not landed, after the first, of %s, landed as %s: the move into testing asks nothing",
			asked, forwardHead, conflictHead, forwardHead)
	}
	for _, message := range mergeForwardMessages(t, pool) {
		if message.Role == claim.RoleTester {
			t.Fatalf("merge-forward message %+v went to the tester, want none: an ask of implementing sends no hold", message)
		}
	}

	row, rows := entryRow(t, pool, claim.RoleTester), len(queuedRows(t, pool))
	result := applyFacts(t, pool, readsAfter(8*time.Minute))("naming no head", intake.HandoffComplete{Generation: 1,
		Issue: "LEGION-208", Role: claim.RoleTester, Claim: "tester-claim", Summary: "tested", Verdict: "pass",
		HandoffRecord: "handoff-1", HandoffVersion: 1})
	if code := refusalCode(result); code != "HANDOFF_HEAD_MERGED_FORWARD" {
		t.Fatalf("the tester's completion naming no head was answered %q (%+v), want HANDOFF_HEAD_MERGED_FORWARD", code, result.Refusal)
	}
	msg := result.Refusal.Message
	if says := "do the phase's work at head " + forwardHead; !strings.Contains(msg, says) {
		t.Fatalf("the refusal reads %q, want it to say %q: no hold of the merge forward asked of %s in implementing reached the tester", msg, says, forwardHead)
	}
	if says := "Wait for the daemon's message"; strings.Contains(msg, says) {
		t.Fatalf("the refusal reads %q, want it not to say %q: the ask of implementing sent the tester no hold", msg, says)
	}
	if after := entryRow(t, pool, claim.RoleTester); !reflect.DeepEqual(after, row) {
		t.Fatalf("the completion took the tester's row from %+v to %+v, want nothing recorded", row, after)
	}
	if after := len(queuedRows(t, pool)); after != rows {
		t.Fatalf("the completion took the outbox from %d rows to %d, want nothing queued", rows, after)
	}
	if got := issuePhase(t, pool); got != phase.Testing {
		t.Fatalf("after the refused completion the issue is in %s, want testing", got)
	}
}

// A backward move gives the workspace to the earlier phase's worker. A queued message must not
// wake the merger to write or merge there, but the same ask still reaches a hold from merging,
// except a parent's hold for its children, which stands at its retro (record.StandsAt).
func TestAMergersMergeForwardMessageEndsWhenTheIssueMovesBack(t *testing.T) {
	t.Parallel()
	for _, target := range []phase.Phase{phase.Implementing, phase.Testing, phase.Reviewing, phase.Accepting, phase.Retro} {
		t.Run(string(target), func(t *testing.T) {
			pool := seedConflictIssue(t, phase.Merging, "retro", settledGreen("lint"))
			confirmsConflict(t, pool, &record.BaseRules{Required: []string{"ci"}})
			pr := recordedPR(t, pool, "LEGION-208")
			issue := storedIssue(t, pool, "LEGION-208")
			if why := leftMergeForwardAt(issue, false, &pr, readsAfter(0).cfg.Deployment, claim.RoleMerger, record.MergeForwardAsk, conflictHead); why != "" {
				t.Fatalf("the merger's ask in merging is undelivered: %s", why)
			}
			issue.Phase, issue.Hold = phase.Held, &record.Hold{From: phase.Merging}
			if why := leftMergeForwardAt(issue, false, &pr, readsAfter(0).cfg.Deployment, claim.RoleMerger, record.MergeForwardAsk, conflictHead); why != "" {
				t.Fatalf("the merger's ask in a hold from merging is undelivered: %s", why)
			}
			issue.Hold = &record.Hold{From: phase.Merging, Reason: record.HoldForChildren}
			if why := leftMergeForwardAt(issue, false, &pr, readsAfter(0).cfg.Deployment, claim.RoleMerger, record.MergeForwardAsk, conflictHead); why == "" {
				t.Fatal("the merger's ask while the issue is held from merging for its children is still delivered, want it undelivered")
			}

			applyRefusingNothing(t, pool, readsAfter(2*time.Minute), intake.BackwardMove{Issue: "LEGION-208", Requester: claim.RoleMerger,
				To: target, Reason: "the phase's work needs another read before this head can merge"})
			pr = recordedPR(t, pool, "LEGION-208")
			issue = storedIssue(t, pool, "LEGION-208")
			if issue.Phase != target {
				t.Fatalf("the backward move left the issue in %s, want %s", issue.Phase, target)
			}
			if why := leftMergeForwardAt(issue, false, &pr, readsAfter(0).cfg.Deployment, claim.RoleMerger, record.MergeForwardAsk, conflictHead); why == "" {
				t.Errorf("a queued merger ask still reaches %s after the backward move", target)
			}
		})
	}
}

// Sending a merged-forward head back to retro does not erase the old-head completion fence. Only
// the merger's stale message ends, and when the head returns to merging the merger's task names it
// as the head to merge once the checks the repository requires pass, with no new review.
func TestALandedMergeForwardKeepsItsFenceAfterABackwardMove(t *testing.T) {
	t.Parallel()
	pool := seedConflictIssue(t, phase.Merging, "retro", settledGreen("lint"))
	confirmsConflict(t, pool, &record.BaseRules{Required: []string{"ci"}})
	landsMergeForward(t, pool)
	applyRefusingNothing(t, pool, readsAfter(4*time.Minute), intake.BackwardMove{Issue: "LEGION-208", Requester: claim.RoleMerger,
		To: phase.Retro, Reason: "retro needs to read the merged code"})
	pr := recordedPR(t, pool, "LEGION-208")
	issue := storedIssue(t, pool, "LEGION-208")
	if why := leftMergeForwardAt(issue, false, &pr, readsAfter(0).cfg.Deployment, claim.RoleMerger, record.MergeForwardLanded, conflictHead); why == "" {
		t.Fatal("the queued merger landing still reaches retro after the backward move")
	}
	if !mergedForwardHead(pr) {
		t.Fatalf("the backward move lost the landing of the merge forward: %+v", pr.MergeForward)
	}
	complete := intake.HandoffComplete{Generation: 1, Issue: "LEGION-208", Role: claim.RoleImplementer, Claim: "implement-claim",
		Summary: "retro read the merge", Commit: conflictHead}
	result := applyFacts(t, pool, readsAfter(5*time.Minute))("retro at the replaced head", complete)
	if code := refusalCode(result); code != "HANDOFF_HEAD_MERGED_FORWARD" {
		t.Fatalf("retro at the replaced head was answered %q, want HANDOFF_HEAD_MERGED_FORWARD", code)
	}
	complete.Commit = forwardHead
	applyRefusingNothing(t, pool, readsAfter(6*time.Minute), complete)
	if got := issuePhase(t, pool); got != phase.Merging {
		t.Fatalf("retro at the current head left the issue in %s, want merging", got)
	}
	if task := startTask(t, pool, claim.RoleMerger); !strings.Contains(task, "merge head "+forwardHead+" once the checks that the repository requires pass") ||
		strings.Contains(task, "approval") {
		t.Fatalf("the merger's new task reads %q, want it to merge the merged head %s once the required checks pass, with no wait for an approval", task, forwardHead)
	}
}

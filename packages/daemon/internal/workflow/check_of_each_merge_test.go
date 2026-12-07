package workflow

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

func readNamedCheck(t *testing.T, rig *waitRig, check record.ProductionCheck) record.ProductionCheck {
	t.Helper()
	var got *record.ProductionCheck
	seedRecord(t, rig.pool, func(tx pgx.Tx) error {
		var err error
		got, err = record.NewStore().ProductionCheckAt(t.Context(), tx, check.Issue, check.OpenedAt)
		return err
	})
	if got == nil {
		t.Fatalf("no check of %s opened at %s", check.Issue, check.OpenedAt)
	}
	return *got
}

func twoMergeChecks(t *testing.T, phaseAt phase.Phase, status string) (*waitRig, record.ProductionCheck, record.ProductionCheck) {
	t.Helper()
	rig := newWaitRig(t, claim.RoleTester)
	rig.seedRoot(phaseAt, status)
	issue := rig.issue(waitRoot)
	open := func(merge record.Merge) {
		factTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
			return rig.engine.openCheck(ctx, tx, issue, merge, false)
		})
	}
	open(record.Merge{Repo: waitRepo, Number: 41, SHA: waitRootMerge})
	open(record.Merge{Repo: waitRepo, Number: 42, SHA: waitLaterMerge})
	open(record.Merge{Repo: waitRepo, Number: 41, SHA: waitRootMerge})
	var checks []record.ProductionCheck
	seedRecord(t, rig.pool, func(tx pgx.Tx) error {
		var err error
		checks, err = record.NewStore().OpenProductionChecksOfTree(t.Context(), tx, issue.Tree)
		return err
	})
	if len(checks) != 2 || checks[0].MergeSHA != waitRootMerge || checks[1].MergeSHA != waitLaterMerge ||
		rig.rows(waitRoot, "check_bound") != 2 {
		t.Fatalf("tree's open checks = %+v, want one check per merge in opening order", checks)
	}
	return rig, checks[0], checks[1]
}

func TestEachRowOfACheckActsOnTheCheckItNames(t *testing.T) {
	t.Parallel()
	type run func(*testing.T, *waitRig, record.ProductionCheck, record.ProductionCheck)
	end := func(rig *waitRig, first record.ProductionCheck) {
		rig.fact(intake.CheckLookEnded{Issue: waitRoot, Look: 1, OpenedAt: first.OpenedAt, Cause: "look bound"})
	}
	unchanged := func(t *testing.T, rig *waitRig, second record.ProductionCheck) {
		t.Helper()
		if got := readNamedCheck(t, rig, second); !reflect.DeepEqual(got, second) {
			t.Fatalf("the second check changed: %+v -> %+v", second, got)
		}
	}
	started := func(last bool) run {
		return func(t *testing.T, rig *waitRig, first, second record.ProductionCheck) {
			got := readNamedCheck(t, rig, first)
			if !got.Open() || !got.LookOpen || got.Looks != 2 || got.Last != last {
				t.Fatalf("first check = %+v, want look 2 open with Last=%t", got, last)
			}
			starts := superviseRowsOf(t, rig.pool, waitRoot, "start")
			if start := starts[len(starts)-1]; start.CheckLook != 2 || !start.CheckOpenedAt.Equal(first.OpenedAt) {
				t.Fatalf("start = %+v, want the first check's second look", start)
			}
			unchanged(t, rig, second)
		}
	}
	closed := func(t *testing.T, rig *waitRig, first, second record.ProductionCheck) {
		for _, check := range []record.ProductionCheck{first, second} {
			if got := readNamedCheck(t, rig, check); got.Open() || got.Outcome != record.CheckNotRun {
				t.Fatalf("old check = %+v, want it retained as not_run", got)
			}
		}
	}
	// The report route and outbox start have separate adapter tests.
	for _, tc := range []struct {
		name      string
		act, want run
	}{
		{"check_look",
			func(_ *testing.T, rig *waitRig, first, _ record.ProductionCheck) { end(rig, first) },
			func(t *testing.T, rig *waitRig, first, second record.ProductionCheck) {
				if got := readNamedCheck(t, rig, first); got.LookOpen || !got.Open() || got.WakeAt == nil {
					t.Fatalf("first check after its look bound = %+v", got)
				}
				unchanged(t, rig, second)
			}},
		{"check_wake and start",
			func(t *testing.T, rig *waitRig, first, _ record.ProductionCheck) {
				end(rig, first)
				check := readNamedCheck(t, rig, first)
				if check.WakeAt == nil {
					t.Fatal("the first check did not name a wake")
				}
				rig.now = *check.WakeAt
				rig.fact(intake.CheckWakeDue{Issue: waitRoot, Look: 1, OpenedAt: first.OpenedAt, WakeAt: *check.WakeAt})
			}, started(false)},
		{"check_bound",
			func(_ *testing.T, rig *waitRig, first, second record.ProductionCheck) {
				end(rig, first)
				rig.now = second.BoundAt.Add(time.Hour) // Both are due; the fact names the first.
				rig.fact(intake.CheckBound{Issue: waitRoot, OpenedAt: first.OpenedAt})
			}, started(true)},
		{"report",
			func(t *testing.T, rig *waitRig, first, _ record.ProductionCheck) {
				if answer := rig.fact(intake.CheckReport{Issue: waitRoot, Look: 1, OpenedAt: first.OpenedAt, Verdict: "pass"}); answer.Refusal != nil {
					t.Fatal(answer.Refusal)
				}
			},
			func(t *testing.T, rig *waitRig, first, second record.ProductionCheck) {
				if got := readNamedCheck(t, rig, first); got.Open() || got.Outcome != record.CheckRecorded {
					t.Fatalf("first check after its pass = %+v", got)
				}
				if rig.rows(waitRoot, "issue_suspend") != 0 {
					t.Fatal("the first pass suspended the issue while the second look was open")
				}
				unchanged(t, rig, second)
			}},
		{"leave",
			func(t *testing.T, rig *waitRig, first, second record.ProductionCheck) {
				rig.seedChild(waitChild, phase.Done, "done")
				child := rig.issue(waitChild)
				seedPR(t, rig.pool, record.PullRequest{Issue: child.Key, Repo: waitRepo, Number: second.Number,
					Branch: "legion/" + child.Key, Base: "main", State: record.PullRequestMerged, MergeSHA: second.MergeSHA})
				first.Issue, second.Issue = child.Key, child.Key
				second.ClosedAt, second.Outcome, second.LookOpen = &rig.now, record.CheckRecorded, false
				seedRecord(t, rig.pool, func(tx pgx.Tx) error {
					records := record.NewStore()
					if err := records.PutProductionCheck(t.Context(), tx, first); err != nil {
						return err
					}
					return records.PutProductionCheck(t.Context(), tx, second)
				})
				leave := func() {
					factTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
						return rig.engine.leave(ctx, tx, child, "done")
					})
				}
				leave()
				if got := rig.rows(child.Key, "issue_suspend"); got != 0 {
					t.Fatalf("leave with the earlier check open queued %d pod suspensions, want none", got)
				}
				// Close the remaining check without effects, so the only suspension can come from leave.
				first.ClosedAt, first.Outcome, first.LookOpen = &rig.now, record.CheckRecorded, false
				seedRecord(t, rig.pool, func(tx pgx.Tx) error {
					return record.NewStore().PutProductionCheck(t.Context(), tx, first)
				})
				leave()
			},
			func(t *testing.T, rig *waitRig, _, _ record.ProductionCheck) {
				if got := rig.rows(waitChild, "issue_suspend"); got != 1 {
					t.Fatalf("leave with both checks closed queued %d pod suspensions, want one", got)
				}
			}},
		{"re-entry",
			func(t *testing.T, rig *waitRig, _, _ record.ProductionCheck) {
				// The re-entry API reads a child in a running tree.
				root := rig.issue(waitRoot)
				root.Key, root.Tree, root.Phase, root.Status = waitChild, waitChild, phase.Implementing, "in_progress"
				seedIssue(t, rig.pool, root)
				seedTreeLifecycle(t, rig.pool, root.Key)
				child := rig.issue(waitRoot)
				child.Tree, child.Parent = root.Key, &root.Key
				seedIssue(t, rig.pool, child)
				factTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
					return rig.engine.ReenterChild(ctx, tx, child, intake.DispatchIssue{Key: child.Key, Parent: root.Key, Status: "todo", Title: child.Title, Seq: 2})
				})
			}, func(t *testing.T, rig *waitRig, first, second record.ProductionCheck) {
				retired := superviseRowsOf(t, rig.pool, waitRoot, "retire_look")
				for _, check := range []record.ProductionCheck{first, second} {
					unchanged(t, rig, check)
					if !slices.ContainsFunc(retired, func(row record.SuperviseRequest) bool {
						return row.CheckOpenedAt.Equal(check.OpenedAt) && row.CheckLook == check.Looks
					}) {
						t.Errorf("re-entry did not retire the task of check %s", check.OpenedAt)
					}
				}
			}},
		{"next change",
			func(t *testing.T, rig *waitRig, _, _ record.ProductionCheck) {
				issue := rig.issue(waitRoot)
				factTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
					return rig.engine.StartNextChange(ctx, tx, issue, nil, ChangePlace{})
				})
			}, closed},
		{"new generation",
			func(t *testing.T, rig *waitRig, _, _ record.ProductionCheck) {
				issue := rig.issue(waitRoot)
				issue.Generation++
				factTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
					return rig.engine.openCheck(ctx, tx, issue, record.Merge{Number: 43, SHA: "next", Repo: waitRepo}, false)
				})
			}, closed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig, first, second := twoMergeChecks(t, phase.Done, "done")
			tc.act(t, rig, first, second)
			tc.want(t, rig, first, second)
		})
	}
}

func TestTheCloseWaitsForEachCheckOfTheGeneration(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, claim.RoleTester)
	rig.seedRoot(phase.Merging, "retro")
	rig.mergeRoot()
	rig.read(waitRoot, answerOf(waitRoot, nil, passing("c-after", waitRootMerge)))
	first := productionCheck(t, rig.pool, waitRoot)
	rig.laterMerge()
	answer := answerOf(waitRoot, nil, passing("c-after", waitLaterMerge))
	rig.read(waitRoot, answer)
	second := productionCheck(t, rig.pool, waitRoot)
	stored := rig.stored(waitRoot)
	if len(stored.ProductionChecks) != 2 || stored.ProductionChecks[0].MergeSHA != waitRootMerge || stored.ProductionChecks[1].MergeSHA != waitLaterMerge {
		t.Fatalf("stored wait = %+v, want both checks oldest first", stored.ProductionChecks)
	}
	doc, err := record.CloseWaitDocument(rig.issue(waitRoot))
	if err != nil {
		t.Fatal(err)
	}
	for _, merge := range []string{waitRootMerge, waitLaterMerge} {
		if !strings.Contains(doc, merge) {
			t.Fatalf("close-wait.md does not name merge %s", merge)
		}
	}
	rig.fact(intake.CheckReport{Issue: waitRoot, Look: 1, OpenedAt: second.OpenedAt, Verdict: "pass"})
	rig.read(waitRoot, answer)
	rig.stands(waitRoot, phase.Verifying, "testing")
	if holds := rig.stored(waitRoot).ProductionChecks; len(holds) != 1 || holds[0].MergeSHA != first.MergeSHA {
		t.Fatalf("stored wait after the newer merge passes = %+v, want the earlier check alone", holds)
	}
	rig.fact(intake.CheckReport{Issue: waitRoot, Look: 1, OpenedAt: first.OpenedAt, Verdict: "pass"})
	rig.read(waitRoot, answer)
	rig.stands(waitRoot, phase.Done, "done")
}

func TestAResultOpensNoLookOnACheckOfAnEarlierGeneration(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, claim.RoleTester)
	rig.seedRoot(phase.Merging, "retro")
	rig.mergeRoot()
	rig.seedCheck(waitRoot, waitGeneration-1, waitRootMerge, record.CheckNotRun)
	old := *productionCheck(t, rig.pool, waitRoot)
	answer := answerOf(waitRoot, nil, noResult("c-after", waitRootMerge))
	// Record the preceding read without letting its handler open the current check.
	seedRecord(t, rig.pool, func(tx pgx.Tx) error {
		encoded, err := json.Marshal(answer)
		if err != nil {
			return err
		}
		_, err = record.NewStore().PutCheckRead(t.Context(), tx, record.CheckRead{
			Issue: waitRoot, Generation: waitGeneration, ReadAt: rig.now, RecordedAt: rig.now, Answer: encoded,
		})
		return err
	})
	rig.fact(intake.DispatchResultChanged{Key: waitRoot, Seq: 10, Check: "c-after", ResultID: "r-new", Verdict: "pass", Commit: waitRootMerge})
	if got := readNamedCheck(t, rig, old); !reflect.DeepEqual(got, old) {
		t.Fatalf("result changed the earlier generation's check: closed=%v looks=%d relookSeq=%d, want closed not_run at look 1", !got.Open(), got.Looks, got.RelookSeq)
	}
	rig.read(waitRoot, answerOf(waitRoot, nil, passing("c-after", waitRootMerge)))
	if got := readNamedCheck(t, rig, old); !reflect.DeepEqual(got, old) {
		t.Fatalf("result or fresh read changed an earlier generation's check: %+v -> %+v", old, got)
	}
	if current := productionCheck(t, rig.pool, waitRoot); current.Generation != waitGeneration || current.Looks != 1 {
		t.Fatalf("current check = %+v, want generation %d's first look alone", current, waitGeneration)
	}
}

func TestAResultAtALaterCommitReopensTheNewestMergesCheck(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, claim.RoleTester)
	rig.seedRoot(phase.Merging, "retro")
	rig.mergeRoot()
	rig.seedCheck(waitRoot, waitGeneration, waitRootMerge, record.CheckNotRun)
	closed := *productionCheck(t, rig.pool, waitRoot)
	rig.read(waitRoot, answerOf(waitRoot, nil, noResult("c-after", waitRootMerge)))
	rig.fact(intake.DispatchResultChanged{Key: waitRoot, Seq: 10, Check: "c-after", ResultID: "r-new", Verdict: "pass", Commit: headThree})
	if got := readNamedCheck(t, rig, closed); !got.Open() || !got.LookOpen || got.Looks != 2 || got.LastWakeKind != wakeResult {
		t.Fatalf("check after result at a later commit: open=%t lookOpen=%t looks=%d wake=%q, want look 2 woken by result", got.Open(), got.LookOpen, got.Looks, got.LastWakeKind)
	}
}

func TestAPassingReadReopensBothNotRunChecks(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, claim.RoleTester)
	rig.seedRoot(phase.Merging, "retro")
	rig.mergeRoot()
	rig.seedCheck(waitRoot, waitGeneration, waitRootMerge, record.CheckNotRun)
	first := *productionCheck(t, rig.pool, waitRoot)
	rig.laterMerge()
	rig.now = rig.now.Add(time.Minute)
	rig.seedCheck(waitRoot, waitGeneration, waitLaterMerge, record.CheckNotRun)
	second := *productionCheck(t, rig.pool, waitRoot)
	rig.read(waitRoot, answerOf(waitRoot, nil, passing("c-after", waitLaterMerge)))
	for _, closed := range []record.ProductionCheck{first, second} {
		if got := readNamedCheck(t, rig, closed); !got.Open() || !got.LookOpen || got.Looks != 2 || got.LastWakeKind != wakeRead {
			t.Errorf("check %s after a passing read: open=%t lookOpen=%t looks=%d wake=%q, want look 2 woken by read",
				got.MergeSHA, got.Open(), got.LookOpen, got.Looks, got.LastWakeKind)
		}
	}
}

func TestAResultWithoutAMatchingMergeReopensBothNotRunChecks(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, claim.RoleTester)
	rig.seedRoot(phase.Merging, "retro")
	rig.mergeRoot()
	rig.seedCheck(waitRoot, waitGeneration, waitRootMerge, record.CheckNotRun)
	first := *productionCheck(t, rig.pool, waitRoot)
	rig.laterMerge()
	rig.now = rig.now.Add(time.Minute)
	rig.seedCheck(waitRoot, waitGeneration, waitLaterMerge, record.CheckNotRun)
	second := *productionCheck(t, rig.pool, waitRoot)
	rig.read(waitRoot, answerOf(waitRoot, nil, noResult("c-after", waitLaterMerge)))
	rig.fact(intake.DispatchResultChanged{Key: waitRoot, Seq: 10, Check: "c-after", ResultID: "r-new", Verdict: "pass", Commit: headThree})
	for _, closed := range []record.ProductionCheck{first, second} {
		if got := readNamedCheck(t, rig, closed); !got.Open() || !got.LookOpen || got.Looks != 2 || got.LastWakeKind != wakeResult {
			t.Errorf("check %s after an unmatched result: open=%t lookOpen=%t looks=%d wake=%q, want look 2 woken by result",
				got.MergeSHA, got.Open(), got.LookOpen, got.Looks, got.LastWakeKind)
		}
	}
}

func TestAResultAtTheFirstMergesCommitReopensOnlyThatCheck(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, claim.RoleTester)
	rig.seedRoot(phase.Merging, "retro")
	rig.mergeRoot()
	rig.seedCheck(waitRoot, waitGeneration, waitRootMerge, record.CheckNotRun)
	first := *productionCheck(t, rig.pool, waitRoot)
	rig.laterMerge()
	rig.now = rig.now.Add(time.Minute)
	rig.seedCheck(waitRoot, waitGeneration, waitLaterMerge, record.CheckNotRun)
	second := *productionCheck(t, rig.pool, waitRoot)
	rig.read(waitRoot, answerOf(waitRoot, nil, noResult("c-after", waitLaterMerge)))
	rig.fact(intake.DispatchResultChanged{Key: waitRoot, Seq: 10, Check: "c-after", ResultID: "r-first", Verdict: "pass", Commit: waitRootMerge})
	if got := readNamedCheck(t, rig, first); !got.Open() || !got.LookOpen || got.Looks != 2 || got.LastWakeKind != wakeResult {
		t.Errorf("matched check after the result: open=%t lookOpen=%t looks=%d wake=%q, want look 2 woken by result",
			got.Open(), got.LookOpen, got.Looks, got.LastWakeKind)
	}
	if got := readNamedCheck(t, rig, second); !reflect.DeepEqual(got, second) {
		t.Errorf("unmatched check changed: %+v -> %+v", second, got)
	}
}

func TestTheLastActiveLookSuspendsItsRoleIfAnotherCheckStillNeedsIt(t *testing.T) {
	t.Parallel()
	for _, at := range []phase.Phase{phase.Done, phase.Verifying} {
		t.Run(string(at), func(t *testing.T) {
			status := "done"
			if at == phase.Verifying {
				status = "testing"
			}
			rig, first, second := twoMergeChecks(t, at, status)
			rig.fact(intake.CheckReport{Issue: waitRoot, OpenedAt: first.OpenedAt, Look: 1, Verdict: "pending", Summary: "waiting for deployment"})
			if got := superviseRowsOf(t, rig.pool, waitRoot, "suspend"); len(got) != 0 {
				t.Fatalf("suspensions after first check pends = %+v, want none while the second look is open", got)
			}
			rig.fact(intake.CheckReport{Issue: waitRoot, OpenedAt: second.OpenedAt, Look: 1, Verdict: "pass"})
			if got := superviseRowsOf(t, rig.pool, waitRoot, "suspend"); len(got) != 1 || got[0].Role != second.Role {
				t.Errorf("suspensions after last active look passes = %+v, want the tester suspended", got)
			}
			want := 0
			if at == phase.Done {
				want = 1
			}
			if got := rig.rows(waitRoot, "issue_suspend"); got != want {
				t.Errorf("issue suspend rows = %d, want %d", got, want)
			}
		})
	}
}

func TestADroppedWakeOfOneCheckLeavesTheOtherChecksWakes(t *testing.T) {
	t.Parallel()
	rig, first, second := twoMergeChecks(t, phase.Done, "done")
	for _, check := range []record.ProductionCheck{first, second} {
		wake := check.OpenedAt.Add(time.Hour)
		seedRecord(t, rig.pool, func(tx pgx.Tx) error {
			for _, at := range []time.Time{{}, wake} {
				payload := record.CheckWakeDue{OpenedAt: check.OpenedAt, Look: 1, WakeAt: at, Reason: "queued retry"}
				if err := rig.engine.enqueueAt(t.Context(), tx, waitRoot, payload, wake); err != nil {
					return err
				}
			}
			return nil
		})
	}
	seedRecord(t, rig.pool, func(tx pgx.Tx) error { return record.NewStore().DropUnfencedCheckWakes(t.Context(), tx, first) })
	rows := issueOutboxOf(t, rig.pool, waitRoot, "check_wake")
	if len(rows) != 3 {
		t.Fatalf("wakes after drop = %d, want three", len(rows))
	}
	for _, row := range rows {
		var wake record.CheckWakeDue
		if err := json.Unmarshal(row.payload, &wake); err != nil {
			t.Fatal(err)
		}
		if wake.OpenedAt.Equal(first.OpenedAt) && wake.WakeAt.IsZero() {
			t.Fatalf("the named check's unfenced wake survived: %+v", wake)
		}
	}
}

func TestAFailedClaimCountsAgainstTheCheckItWorked(t *testing.T) {
	t.Parallel()
	rig, first, second := twoMergeChecks(t, phase.Done, "done")
	fact := failedClaim(waitRoot, claim.RoleTester)
	fact.OpenedAt = first.OpenedAt
	rig.fact(fact)
	got, other := readNamedCheck(t, rig, first), readNamedCheck(t, rig, second)
	if got.LookOpen || got.FailedLooks != 1 || !got.Open() || !reflect.DeepEqual(other, second) {
		t.Fatalf("after named failure: first = %+v, second = %+v, want only the first to back off", got, other)
	}
	// A stored fact without an opening still uses the release-before reading of the newest row.
	fact.OpenedAt = time.Time{}
	rig.fact(fact)
	if after := readNamedCheck(t, rig, first); !reflect.DeepEqual(after, got) {
		t.Fatalf("legacy failure changed the first check: %+v -> %+v", got, after)
	}
	if after := readNamedCheck(t, rig, second); after.LookOpen || after.FailedLooks != 1 {
		t.Fatalf("legacy failure left the newest check %+v, want its look ended and counted", after)
	}
}

func TestAFailedClaimCountsAgainstItsPendingLookBeforeTheTurnStarts(t *testing.T) {
	t.Parallel()
	rig, first, second := twoMergeChecks(t, phase.Verifying, "testing")
	first.Generation--
	closedAt := rig.now
	first.ClosedAt, first.LookOpen, first.Outcome = &closedAt, false, record.CheckNotRun
	seedRecord(t, rig.pool, func(tx pgx.Tx) error {
		return record.NewStore().PutProductionCheck(t.Context(), tx, first)
	})
	first = readNamedCheck(t, rig, first)
	// The failed claim still serves A for reporting, but failed trying to deliver B's look.
	previous := supervise.CheckLook{Look: first.Looks, OpenedAt: first.OpenedAt}
	pending := supervise.CheckLook{Look: second.Looks, OpenedAt: second.OpenedAt}
	failure := failedClaim(waitRoot, claim.RoleTester)
	c := supervise.Claim{Issue: waitRoot, Role: claim.RoleTester, State: supervise.StateFailed,
		ServingCheckLook: previous, Pending: &supervise.Delivery{CheckLook: pending, Generation: second.Generation},
		Failure: "could not start the check", FailureCause: failure.Cause, Budgets: failure.Budgets}
	if got := c.ServingCheck(); got != previous {
		t.Fatalf("claim serves %+v, want the stored look until the pending task starts", got)
	}
	rig.fact(intake.ClaimFailedOf(c, failure.Limits))
	if got := readNamedCheck(t, rig, second); got.FailedLooks != 1 || got.LookOpen || !got.Open() {
		t.Fatalf("pending check after claim failure: failedLooks=%d lookOpen=%t open=%t, want one failure and its look ended", got.FailedLooks, got.LookOpen, got.Open())
	}
	if got := readNamedCheck(t, rig, first); !reflect.DeepEqual(got, first) {
		t.Fatalf("old check changed: %+v -> %+v", first, got)
	}
}

// The read in verifying opens the check the close's production term counts beside a check of the
// issue's merge that the term does not count: one of generation 0, which an older binary opened,
// and one that names no merge commit (record.ProductionCheck.CountsFor). The opening and the term
// read one rule (checkStands), so the close never waits on an opening that nothing makes.
func TestTheReadInVerifyingOpensTheCheckTheTermCounts(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		generation uint64
		merge      string
	}{
		{"beside a check of generation 0", 0, waitRootMerge},
		{"beside a check that names no merge commit", waitGeneration, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newWaitRig(t, claim.RoleTester)
			mergedRoot(t, rig)
			rig.seedCheck(waitRoot, tc.generation, tc.merge, record.CheckRecorded)
			rig.now = rig.now.Add(time.Hour)
			rig.read(waitRoot, answerOf(waitRoot, nil, noResult("c-after", waitRootMerge)))
			if check := rig.check(waitRoot); !check.Open() || check.Generation != waitGeneration || check.MergeSHA != waitRootMerge {
				t.Fatalf("the newest check after the read = %+v, want generation %d's open on %s, the check the term counts", check, waitGeneration, waitRootMerge)
			}
		})
	}
}

// An open check with no generation, one an older binary opened that no boot gave one, reads as of
// no earlier run (ofRunBefore), as a leave reads it (ranAgain): the opening of a later merge's
// check, which closes an earlier run's checks, leaves it open.
func TestAnOpenCheckWithNoGenerationIsOfNoEarlierRun(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, claim.RoleTester)
	rig.seedRoot(phase.Done, "done")
	rig.seedCheck(waitRoot, 0, waitRootMerge, "")
	unbound := rig.check(waitRoot)
	rig.now = rig.now.Add(time.Hour)
	issue := rig.issue(waitRoot)
	factTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
		return rig.engine.openCheck(ctx, tx, issue, record.Merge{Repo: waitRepo, Number: 44, SHA: waitLaterMerge}, false)
	})
	if got := readNamedCheck(t, rig, unbound); !got.Open() {
		t.Fatalf("the check with no generation after a later merge's check opened = %+v, want it open: it is of no earlier run", got)
	}
	if check := rig.check(waitRoot); !check.Open() || check.MergeSHA != waitLaterMerge {
		t.Fatalf("the newest check = %+v, want the later merge's open", check)
	}
}

// A report that names no opening, as an older fact would, reads the issue's newest check, as a
// bound and a claim failure that name none do (checkNamedOrNewest): one rule for the check a fact
// names.
func TestAReportThatNamesNoOpeningReadsTheNewestCheck(t *testing.T) {
	t.Parallel()
	rig, first, second := twoMergeChecks(t, phase.Done, "done")
	var result intake.Result
	factTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		result, err = rig.engine.checkReported(ctx, tx, intake.CheckReport{Issue: waitRoot, Look: 1, Verdict: "pass", Summary: "seen"})
		return err
	})
	if result.Refusal != nil {
		t.Fatalf("the report that names no opening was refused: %+v", result.Refusal)
	}
	if got := readNamedCheck(t, rig, second); got.Open() || got.Outcome != record.CheckRecorded {
		t.Fatalf("the newest check after the report = %+v, want it recorded", got)
	}
	if got := readNamedCheck(t, rig, first); !got.Open() {
		t.Fatalf("the first check after the report = %+v, want it still open", got)
	}
}

// A report that names an opening at which the issue has no check is refused CHECK_NOT_OPEN, and
// the refusal names the current look of the issue's newest open check in the one sentence the
// route's refusal gives too (intake.AnotherCheckOpen).
func TestAReportOfNoCheckNamesTheOpenCheckInTheRoutesWords(t *testing.T) {
	t.Parallel()
	rig, _, second := twoMergeChecks(t, phase.Done, "done")
	var result intake.Result
	factTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		result, err = rig.engine.checkReported(ctx, tx, intake.CheckReport{Issue: waitRoot, Look: 1, Verdict: "pass", Summary: "seen",
			OpenedAt: second.OpenedAt.Add(time.Minute)})
		return err
	})
	if result.Refusal == nil || result.Refusal.Code != "CHECK_NOT_OPEN" || !strings.Contains(result.Refusal.Message, intake.AnotherCheckOpen(second.Looks)) {
		t.Fatalf("the report of no check = %+v, want CHECK_NOT_OPEN naming %q", result.Refusal, intake.AnotherCheckOpen(second.Looks))
	}
}

package record

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/testpg/testdb"
)

// closedIssueFixture is key recorded as a closed root of project ACME on acme/widgets, at
// generation, whose Dispatch status is done, with GitHub's spelling of the repository its own.
func closedIssueFixture(key string, generation uint64) Issue {
	issue := issueFixture(key)
	issue.Project, issue.Tree, issue.Parent = "ACME", key, nil
	issue.Phase, issue.Status, issue.DispatchStatus, issue.Generation = phase.Done, "done", "done", generation
	issue.Repo, issue.GitHubRepo = "acme/widgets", "acme/widgets"
	return issue
}

// The class of an issue's merge history is what its rows show, and nothing else. Seven closed
// issues: one with a merge snapshot, one whose retained pull request row is merged, and one whose
// closed production check names a pull request derive ANSWERED. One whose pull request row is open,
// one whose only row is the clock a clear kept of it, and one whose production check names pull
// request 0 derive PARTIAL. The seventh holds no row that bears on a merge: it stands at
// generation 1, its repository and GitHub's spelling of it match, and nothing of a rename is
// configured. It derives NONE, since neither its generation nor its names prove that its work
// never merged. ANSWERED's known merge is the row's own fields. The reads change no row.
func TestMergeHistoryOfUsesOnlyEvidence(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	at := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	closed := at.Add(2 * time.Hour)
	head, sha := strings.Repeat("a", 40), strings.Repeat("b", 40)
	keys := []string{"ACME-1", "ACME-2", "ACME-3", "ACME-4", "ACME-5", "ACME-6", "ACME-7"}
	inTx(t, st, func(tx pgx.Tx) {
		for _, key := range keys {
			generation := uint64(2)
			if key == "ACME-7" {
				generation = 1
			}
			must(t, records.PutIssue(ctx, tx, closedIssueFixture(key, generation)))
		}
		_, err := records.PutMergeSnapshot(ctx, tx, "ACME-1", Merge{Number: 11, Head: head, SHA: sha, Base: "main", Repo: "acme/widgets", MergedAt: at})
		must(t, err)
		must(t, records.PutPullRequest(ctx, tx, PullRequest{Issue: "ACME-2", Repo: "acme/widgets", Number: 12, Branch: "legion/ACME-2", Base: "main",
			HeadSHA: head, MergeSHA: sha, State: PullRequestMerged}))
		must(t, records.PutProductionCheck(ctx, tx, ProductionCheck{Issue: "ACME-3", Project: "ACME", Tree: "ACME-3", Repo: "acme/widgets", Number: 13,
			MergeSHA: sha, OpenedAt: at, BoundAt: at.Add(time.Hour), ClosedAt: &closed, Outcome: CheckRecorded}))
		must(t, records.PutPullRequest(ctx, tx, PullRequest{Issue: "ACME-4", Repo: "acme/widgets", Number: 14, Branch: "legion/ACME-4", Base: "main",
			HeadSHA: head, State: PullRequestOpen}))
		must(t, records.PutPullRequest(ctx, tx, PullRequest{Issue: "ACME-5", Repo: "acme/widgets", Number: 15, Branch: "legion/ACME-5", Base: "main",
			HeadSHA: head, HeadUpdatedAt: at, State: PullRequestClosed}))
		_, err = records.ClearGeneration(ctx, tx, closedIssueFixture("ACME-5", 2), forgetNothing)
		must(t, err)
		must(t, records.PutProductionCheck(ctx, tx, ProductionCheck{Issue: "ACME-6", Project: "ACME", Tree: "ACME-6", Repo: "acme/widgets",
			OpenedAt: at, BoundAt: at.Add(time.Hour)}))
	})

	before := testdb.TableRows(t, st.Pool())
	histories := map[string]MergeHistoryRow{}
	inTx(t, st, func(tx pgx.Tx) {
		rows, err := records.MergeHistoryRows(ctx, tx, "ACME", nil)
		must(t, err)
		for _, history := range rows {
			histories[history.Key] = history
		}
	})
	if changed := testdb.ChangedTables(before, testdb.TableRows(t, st.Pool())); len(changed) != 0 {
		t.Fatalf("the reads of the merge history changed %v, want no row written", changed)
	}

	classes := map[string]MergeHistoryClass{}
	for key, history := range histories {
		classes[key] = history.Class
	}
	want := map[string]MergeHistoryClass{
		"ACME-1": MergeHistoryAnswered, "ACME-2": MergeHistoryAnswered, "ACME-3": MergeHistoryAnswered,
		"ACME-4": MergeHistoryPartial, "ACME-5": MergeHistoryPartial, "ACME-6": MergeHistoryPartial,
		"ACME-7": MergeHistoryNone,
	}
	if !reflect.DeepEqual(classes, want) {
		t.Fatalf("the classes = %v, want %v: three of positive evidence, three of other rows and one silent", classes, want)
	}
	for key, merge := range map[string]Merge{
		"ACME-1": {Number: 11, Head: head, SHA: sha, Base: "main", Repo: "acme/widgets", MergedAt: at},
		"ACME-2": {Number: 12, Head: head, SHA: sha, Base: "main", Repo: "acme/widgets"},
		"ACME-3": {Number: 13, SHA: sha, Repo: "acme/widgets"},
		"ACME-4": {}, "ACME-5": {}, "ACME-6": {}, "ACME-7": {},
	} {
		if got := histories[key].Evidence.Merge; got != merge {
			t.Errorf("the known merge of %s = %+v, want %+v", key, got, merge)
		}
	}
	if got, want := histories["ACME-5"].Evidence.Clocks, []MergeEvidenceClock{{Repo: "acme/widgets", Number: 15}}; !reflect.DeepEqual(got, want) {
		t.Errorf("the clocks of ACME-5 = %+v, want %+v", got, want)
	}
	if got := histories["ACME-4"].Evidence.PullRequest; got == nil || got.Number != 14 || got.State != PullRequestOpen {
		t.Errorf("the pull request of ACME-4 = %+v, want its open #14", got)
	}
	if got := histories["ACME-6"].Evidence.Check; got == nil || got.Number != 0 {
		t.Errorf("the production check of ACME-6 = %+v, want its assessment of pull request 0", got)
	}
	if silent := histories["ACME-7"].Evidence; silent.PullRequest != nil || silent.Check != nil || len(silent.Clocks) != 0 || silent.OtherRows {
		t.Errorf("the evidence of ACME-7 = %+v, want no row", silent)
	}
	for key, history := range histories {
		if missing := key == "ACME-3"; history.MissingMetadata != missing {
			t.Errorf("the missing metadata of %s = %t, want %t: only the merge-only check knows no base and no final head", key, history.MissingMetadata, missing)
		}
	}
}

func TestTheMergeHistoryOfAnIssueWithTwoCheckRowsReadsTheNewestMergesCheck(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := migratedStore(t)
	records := NewStore()
	at := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	issue := closedIssueFixture("ACME-1", 2)
	sha := strings.Repeat("a", 40)
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issue))
		for i, commit := range []string{sha, strings.Repeat("b", 40)} {
			must(t, records.PutProductionCheck(ctx, tx, ProductionCheck{Issue: issue.Key, Project: issue.Project,
				Tree: issue.Tree, Repo: issue.Repo, Number: 11 + i, MergeSHA: commit, Generation: issue.Generation,
				OpenedAt: at.Add(time.Duration(i) * time.Hour), BoundAt: at.Add(3 * time.Hour)}))
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		assert := func(want int) {
			t.Helper()
			row, err := records.MergeHistoryOf(ctx, tx, issue.Key)
			must(t, err)
			rows, err := records.MergeHistoryRows(ctx, tx, issue.Project, []string{issue.Repo})
			must(t, err)
			if row.Evidence.Check == nil || row.Evidence.Check.Number != want ||
				len(rows) != 1 || !reflect.DeepEqual(rows[0], row) {
				t.Fatalf("history check = %+v, batch = %+v, want one row showing check #%d", row.Evidence.Check, rows, want)
			}
		}
		assert(12)
		_, err := records.PutMergeSnapshot(ctx, tx, issue.Key, Merge{Number: 11, SHA: sha, Base: "main", Repo: issue.Repo, MergedAt: at})
		must(t, err)
		assert(11)
	})
}

// A merge into another issue's branch (PullRequest.MergedIntoIssueBase) is no merge of the issue,
// at each site of the record that would take a merged row as the issue's merge. Each odd issue
// holds such a merge and the even issue after it the same merge into main, its control. ACME-1 and
// ACME-2 keep their merged row: ACME-1's is another row of the evidence (PARTIAL, no known merge)
// and ACME-2's its merge (ANSWERED). ACME-3 and ACME-4 are cleared to a new generation: the clear
// saves ACME-4's merge as its snapshot and none of ACME-3's, whose clock alone stays (PARTIAL).
// ACME-5 and ACME-6 open a later pull request on the merged branch, which replaces the row with no
// clear: the replacement saves ACME-6's merge as its snapshot and none of ACME-5's.
func TestAMergeIntoAnotherIssuesBranchIsNoMergeOfTheIssue(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	at := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	head, sha := strings.Repeat("a", 40), strings.Repeat("b", 40)
	merged := func(key string, number int, stacked bool) PullRequest {
		base := "main"
		if stacked {
			base = "legion/ACME-9"
		}
		return PullRequest{Issue: key, Repo: "acme/widgets", Number: number, Branch: "legion/" + key, Base: base, HeadSHA: head, MergeSHA: sha,
			MergedAt: at, State: PullRequestMerged, MergedIntoIssueBase: stacked}
	}
	inTx(t, st, func(tx pgx.Tx) {
		for i, key := range []string{"ACME-1", "ACME-2", "ACME-3", "ACME-4", "ACME-5", "ACME-6"} {
			must(t, records.PutIssue(ctx, tx, closedIssueFixture(key, 2)))
			must(t, records.PutPullRequest(ctx, tx, merged(key, 11+i, i%2 == 0)))
		}
		for _, key := range []string{"ACME-3", "ACME-4"} {
			_, err := records.ClearGeneration(ctx, tx, closedIssueFixture(key, 2), forgetNothing)
			must(t, err)
		}
		for i, key := range []string{"ACME-5", "ACME-6"} {
			must(t, records.PutPullRequest(ctx, tx, PullRequest{Issue: key, Repo: "acme/widgets", Number: 25 + i, Branch: "legion/" + key,
				Base: "main", HeadSHA: head, State: PullRequestOpen}))
		}
	})

	histories := map[string]MergeHistoryRow{}
	snapshots := map[string]Merge{}
	inTx(t, st, func(tx pgx.Tx) {
		rows, err := records.MergeHistoryRows(ctx, tx, "ACME", nil)
		must(t, err)
		for _, history := range rows {
			histories[history.Key] = history
			issue, err := records.Issue(ctx, tx, history.Key)
			must(t, err)
			snapshots[history.Key] = issue.Merge
		}
	})
	for _, tc := range []struct {
		key      string
		class    MergeHistoryClass
		snapshot int
	}{
		{"ACME-1", MergeHistoryPartial, 0}, {"ACME-2", MergeHistoryAnswered, 0},
		{"ACME-3", MergeHistoryPartial, 0}, {"ACME-4", MergeHistoryAnswered, 14},
		{"ACME-5", MergeHistoryPartial, 0}, {"ACME-6", MergeHistoryAnswered, 16},
	} {
		history := histories[tc.key]
		if history.Class != tc.class {
			t.Errorf("the merge history of %s = %s (evidence %+v), want %s", tc.key, history.Class, history.Evidence, tc.class)
		}
		if got := snapshots[tc.key].Number; got != tc.snapshot {
			t.Errorf("the merge snapshot of %s names #%d, want #%d", tc.key, got, tc.snapshot)
		}
	}
	if stacked := histories["ACME-1"].Evidence; stacked.MergedRow || !stacked.OtherRows || stacked.Merge.Merged() ||
		stacked.PullRequest == nil || !stacked.PullRequest.MergedIntoIssueBase {
		t.Errorf("the evidence of ACME-1 = %+v, want its merged row into another issue's branch as another row, with no known merge", stacked)
	}
}

// A production check is merge evidence of the issue only where its pull request is the issue's own
// and that merge did not go into another issue's branch, as the record's rows say: the pull request
// row of the check's repository, compared without case, and number, else the clock a clear kept of
// it. ACME-9 is the base issue, whose pull request #30 merged into main and carried the work merged
// into its branch there. ACME-1 merged its #11 into legion/ACME-9, and its check opened on the
// carrier's merge, #30 (spelled Acme/Widgets), whose row is ACME-9's: PARTIAL, with no known merge,
// and the check kept as a candidate of a merge read. ACME-2 is the same with its own row cleared to
// the clock of #12. ACME-3's check names its own #13, whose row records its merge into
// legion/ACME-9: a check a release before opened on the issue's own stacked merge, PARTIAL too. The
// controls: ACME-4's check names its own #14, merged into main, and ACME-5's its own #15, which a
// clear before the merge snapshot was kept deleted, leaving the clock that names ACME-5: each check
// is positive evidence, and each issue ANSWERED with that merge. A check whose pull request no row
// and no clock names stays positive (TestMergeHistoryOfUsesOnlyEvidence's ACME-3). Each issue is one
// row of the read.
func TestAProductionCheckIsMergeEvidenceOnlyOfTheIssuesOwnMerge(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	at := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	closed := at.Add(2 * time.Hour)
	head, sha, carried := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	merged := func(key string, number int, base string) PullRequest {
		return PullRequest{Issue: key, Repo: "acme/widgets", Number: number, Branch: "legion/" + key, Base: base, HeadSHA: head, MergeSHA: sha,
			MergedAt: at, State: PullRequestMerged, MergedIntoIssueBase: base != "main"}
	}
	check := func(key, repo string, number int, mergeSHA string) ProductionCheck {
		return ProductionCheck{Issue: key, Project: "ACME", Tree: key, Repo: repo, Number: number, MergeSHA: mergeSHA, OpenedAt: at,
			BoundAt: at.Add(time.Hour), ClosedAt: &closed, Outcome: CheckRecorded}
	}
	keys := []string{"ACME-1", "ACME-2", "ACME-3", "ACME-4", "ACME-5", "ACME-9"}
	inTx(t, st, func(tx pgx.Tx) {
		for _, key := range keys {
			must(t, records.PutIssue(ctx, tx, closedIssueFixture(key, 2)))
		}
		carrier := merged("ACME-9", 30, "main")
		carrier.MergeSHA = carried
		must(t, records.PutPullRequest(ctx, tx, carrier))
		for i, key := range []string{"ACME-1", "ACME-2", "ACME-3"} {
			must(t, records.PutPullRequest(ctx, tx, merged(key, 11+i, "legion/ACME-9")))
		}
		must(t, records.PutPullRequest(ctx, tx, merged("ACME-4", 14, "main")))
		_, err := records.ClearGeneration(ctx, tx, closedIssueFixture("ACME-2", 2), forgetNothing)
		must(t, err)
		_, err = tx.Exec(ctx, `insert into cleared_pull_requests (repo, number, issue, head_updated_at, cleared_at)
			values ('acme/widgets', 15, 'ACME-5', $1, $1)`, at)
		must(t, err)
		must(t, records.PutProductionCheck(ctx, tx, check("ACME-1", "Acme/Widgets", 30, carried)))
		must(t, records.PutProductionCheck(ctx, tx, check("ACME-2", "acme/widgets", 30, carried)))
		must(t, records.PutProductionCheck(ctx, tx, check("ACME-3", "acme/widgets", 13, sha)))
		must(t, records.PutProductionCheck(ctx, tx, check("ACME-4", "acme/widgets", 14, sha)))
		must(t, records.PutProductionCheck(ctx, tx, check("ACME-5", "acme/widgets", 15, sha)))
	})

	histories := map[string]MergeHistoryRow{}
	inTx(t, st, func(tx pgx.Tx) {
		rows, err := records.MergeHistoryRows(ctx, tx, "ACME", nil)
		must(t, err)
		if len(rows) != len(keys) {
			t.Fatalf("the read answered %d rows, want one for each of the %d issues", len(rows), len(keys))
		}
		for _, history := range rows {
			histories[history.Key] = history
		}
	})
	for _, tc := range []struct {
		key        string
		class      MergeHistoryClass
		checkProof bool
		merge      Merge
		check      MergeEvidenceCheck
	}{
		{"ACME-1", MergeHistoryPartial, false, Merge{}, MergeEvidenceCheck{Repo: "Acme/Widgets", Number: 30, MergeSHA: carried}},
		{"ACME-2", MergeHistoryPartial, false, Merge{}, MergeEvidenceCheck{Repo: "acme/widgets", Number: 30, MergeSHA: carried}},
		{"ACME-3", MergeHistoryPartial, false, Merge{}, MergeEvidenceCheck{Repo: "acme/widgets", Number: 13, MergeSHA: sha}},
		{"ACME-4", MergeHistoryAnswered, true, Merge{Number: 14, Head: head, SHA: sha, Base: "main", Repo: "acme/widgets"},
			MergeEvidenceCheck{Repo: "acme/widgets", Number: 14, MergeSHA: sha}},
		{"ACME-5", MergeHistoryAnswered, true, Merge{Number: 15, SHA: sha, Repo: "acme/widgets"}, MergeEvidenceCheck{Repo: "acme/widgets", Number: 15, MergeSHA: sha}},
	} {
		evidence := histories[tc.key].Evidence
		if got := histories[tc.key].Class; got != tc.class {
			t.Errorf("the merge history of %s = %s (evidence %+v), want %s", tc.key, got, evidence, tc.class)
		}
		if evidence.MergeOnlyCheck != tc.checkProof || evidence.Merge != tc.merge {
			t.Errorf("the check of %s proves a merge %t with the known merge %+v, want %t with %+v", tc.key, evidence.MergeOnlyCheck, evidence.Merge,
				tc.checkProof, tc.merge)
		}
		if evidence.Check == nil || evidence.Check.Repo != tc.check.Repo || evidence.Check.Number != tc.check.Number ||
			evidence.Check.MergeSHA != tc.check.MergeSHA {
			t.Errorf("the production check of %s = %+v, want it kept as %+v", tc.key, evidence.Check, tc.check)
		}
	}
	if got, want := histories["ACME-2"].Evidence.Clocks, []MergeEvidenceClock{{Repo: "acme/widgets", Number: 12}}; !reflect.DeepEqual(got, want) {
		t.Errorf("the clocks of ACME-2 = %+v, want %+v", got, want)
	}
}

// A clock a clear kept counts for the issue its issue column names at the read, never for the
// issue whose repository and number match it. LEGION-1 and LEGION-2 each hold a clock of pull
// request 42, under the old name and the new one, so each derives PARTIAL. The rename of LEGION-1
// merges its clock into the row the new name holds, which then names LEGION-1: LEGION-1 still
// derives PARTIAL, and LEGION-2, which holds no other row, derives NONE.
func TestARenameMovesAClearedClockToAnotherIssue(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	const from, to = "sjawhar/legion", "cybermonklabs/legion"
	applied := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	records := NewStore()
	for _, seed := range []struct {
		key, repo        string
		clock, clearedAt time.Time
	}{
		{"LEGION-1", from, applied.Add(time.Hour), applied.Add(2 * time.Hour)},
		{"LEGION-2", to, applied, applied.Add(3 * time.Hour)},
	} {
		inTx(t, st, func(tx pgx.Tx) {
			issue := issueFixture(seed.key)
			issue.Tree, issue.Parent, issue.Repo, issue.GitHubRepo = seed.key, nil, seed.repo, seed.repo
			must(t, records.PutIssue(ctx, tx, issue))
			must(t, records.PutPullRequest(ctx, tx, PullRequest{Issue: seed.key, Repo: seed.repo, Number: 42, Branch: "legion/" + seed.key,
				HeadSHA: "head", HeadUpdatedAt: seed.clock, State: PullRequestClosed}))
			_, err := records.ClearGeneration(ctx, tx, issue, forgetNothing)
			must(t, err)
			// The clear stamps its row with its transaction's moment; the seed places each clear
			// at its own moment, the later of the two being LEGION-2's.
			_, err = tx.Exec(ctx, `update cleared_pull_requests set cleared_at = $3 where repo = $1 and number = $2`, seed.repo, 42, seed.clearedAt)
			must(t, err)
		})
	}
	classes := func() map[string]MergeHistoryClass {
		t.Helper()
		got := map[string]MergeHistoryClass{}
		inTx(t, st, func(tx pgx.Tx) {
			for _, key := range []string{"LEGION-1", "LEGION-2"} {
				history, err := records.MergeHistoryOf(ctx, tx, key)
				must(t, err)
				got[key] = history.Class
			}
		})
		return got
	}
	if got, want := classes(), map[string]MergeHistoryClass{"LEGION-1": MergeHistoryPartial, "LEGION-2": MergeHistoryPartial}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the classes before the rename = %v, want %v: each holds its own clock", got, want)
	}
	inTx(t, st, func(tx pgx.Tx) {
		_, err := RenameIssueRepository(ctx, tx, "LEGION-1", from, to)
		must(t, err)
	})
	if got, want := classes(), map[string]MergeHistoryClass{"LEGION-1": MergeHistoryPartial, "LEGION-2": MergeHistoryNone}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the classes after the rename = %v, want %v: the one clock left names LEGION-1", got, want)
	}
}

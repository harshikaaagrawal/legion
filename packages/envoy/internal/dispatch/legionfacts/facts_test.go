package legionfacts

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/legion"
	"github.com/sjawhar/envoy/internal/dispatch/legion/legiontest"
	"github.com/sjawhar/envoy/internal/dispatch/legion/metrics"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

func TestMain(m *testing.M) { os.Exit(storetest.Main(m)) }

// history is one test's seeded Legion history: the database it was written to, what the rig says
// it wrote, and the moment every computation of it is made as of.
type history struct {
	database *store.Store
	fixture  legiontest.Fixture
	now      time.Time
}

// seed writes the rig's history of trees trees, and zero asks for its default size.
func seed(t *testing.T, trees int) history {
	t.Helper()
	database := storetest.Open(t)
	now := time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)
	fixture := legiontest.Seed(t, database.Pool, legiontest.Spec{Project: "LEGION", Trees: trees, Now: now})
	return history{database: database, fixture: fixture, now: now}
}

// TestEveryIssueLegionWorkedGetsAStoredRowAndNoOtherIssueDoes: a whole read of the project writes
// one row for each issue the rig says carries Legion phase work, and none for the issues it says
// no role worked. A row means Legion worked the issue, which is what a reader of the table takes
// it for.
func TestEveryIssueLegionWorkedGetsAStoredRowAndNoOtherIssueDoes(t *testing.T) {
	seeded := seed(t, 0)
	project := seeded.fixture.Project

	rows, _, err := ComputeProject(t.Context(), seeded.database.Pool, project, seeded.now)
	if err != nil {
		t.Fatalf("compute the project's facts: %v", err)
	}
	if _, err := WriteProject(t.Context(), seeded.database.Pool, ProjectWrite{Project: project, Rows: rows, Whole: true}); err != nil {
		t.Fatalf("write the facts: %v", err)
	}
	stored, err := readStored(t.Context(), seeded.database.Pool, project, seeded.now)
	if err != nil {
		t.Fatalf("read the facts back: %v", err)
	}

	for _, key := range seeded.fixture.PhaseWork {
		if _, has := stored[key]; !has {
			t.Errorf("%s carries Legion phase work and has no stored row", key)
		}
	}
	for _, key := range seeded.fixture.NoPhaseWork {
		if row, has := stored[key]; has {
			t.Errorf("%s has the stored row %+v, and no Legion role worked it", key, row)
		}
	}
	if len(stored) != len(seeded.fixture.PhaseWork) {
		t.Errorf("the project holds %d stored rows, want the %d issues with Legion phase work",
			len(stored), len(seeded.fixture.PhaseWork))
	}
	t.Logf("project %s over %s to %s: %d issues seeded, %d with Legion phase work, %d with none, %d rows stored",
		project, seeded.fixture.From.Format(time.RFC3339), seeded.fixture.To.Format(time.RFC3339),
		len(seeded.fixture.Keys), len(seeded.fixture.PhaseWork), len(seeded.fixture.NoPhaseWork), len(stored))
}

// TestEachStoredFactEqualsTheSourceItComesFrom: the opening, the close, the merge, the slot hours,
// the depth in the tree and the waiting reason of each written row are what their own sources
// answer — the issue's own row, its pull requests' earliest merge, the rig's record of the slot it
// wrote, the parent chain, and the card rule over the newest observations of the issue.
//
// The history holds the rig's queued roots, its children moved to backlog or icebox and its merged
// pull requests, and one more phase observation: the first tree's implemented child is tested
// for an hour after its second review, which no tree of the rig does. So four facts that a split
// of a row could drop are non-zero on at least one row: the hours in backlog or icebox, the queued
// hours, merged_at and the testing hours after the first review. The fifth such part, a bar's
// ci_wait, is no measured segment and is 0 on every bar by design (legion/metrics/segments.go,
// Segments), so every stored bar is held to 0 there instead.
func TestEachStoredFactEqualsTheSourceItComesFrom(t *testing.T) {
	database := storetest.Open(t)
	now := time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)
	seeded := history{database: database, now: now, fixture: legiontest.Seed(t, database.Pool, legiontest.Spec{
		Project: "LEGION", Trees: 6, Now: now, Queued: true, InBacklogOrIcebox: true, Merged: true,
	})}
	project := seeded.fixture.Project
	// The rig writes no admission block, so without one every issue is queued by nothing and
	// every reason reads the same. This is the daemon's own block: the open child of the first
	// tree stands in the waiting line, and a blocker link holds the reviewed child.
	queued, blocked, blocker := seeded.fixture.Keys[3], seeded.fixture.Keys[2], seeded.fixture.Keys[1]
	seedAdmission(t, seeded, legion.Admission{
		Waiting: []string{queued},
		Blocked: []legion.BlockedIssue{{Issue: blocked, BlockedBy: []string{blocker}}},
	})
	tested := seeded.fixture.Keys[1]
	var reviewed time.Time
	if err := database.Pool.QueryRow(t.Context(), `
		select max(observed_at) from legion_observations where issue_key = $1 and field = $2 and value = '"reviewing"'
	`, tested, legion.FieldPhase).Scan(&reviewed); err != nil {
		t.Fatalf("read when %s was last reviewed: %v", tested, err)
	}
	seedPhase(t, seeded, tested, legion.PhaseTesting, reviewed.Add(time.Hour))

	rows, _, err := ComputeProject(t.Context(), seeded.database.Pool, project, seeded.now)
	if err != nil {
		t.Fatalf("compute the project's facts: %v", err)
	}
	if _, err := WriteProject(t.Context(), seeded.database.Pool, ProjectWrite{Project: project, Rows: rows, Whole: true}); err != nil {
		t.Fatalf("write the facts: %v", err)
	}
	stored, err := readStored(t.Context(), seeded.database.Pool, project, seeded.now)
	if err != nil {
		t.Fatalf("read the facts back: %v", err)
	}
	if len(stored) != len(seeded.fixture.PhaseWork) {
		t.Fatalf("the project holds %d stored rows, want one for each of the %d issues with Legion phase work, so the checks below would read the wrong rows",
			len(stored), len(seeded.fixture.PhaseWork))
	}
	// The four parts and the bars are columns the board's read leaves at zero, so they are read
	// with every column (readWhole).
	wide, err := readWhole(t.Context(), seeded.database.Pool, project)
	if err != nil {
		t.Fatalf("read the facts back with every column: %v", err)
	}
	merges := map[string]time.Time{}
	mergeRows, err := database.Pool.Query(t.Context(), `
		select issue_key, min(merged_at) from delivery_pull_requests where merged_at is not null and issue_key is not null group by issue_key`)
	if err != nil {
		t.Fatalf("read the pull requests' merges: %v", err)
	}
	var mergedIssue string
	var mergedAt time.Time
	if _, err := pgx.ForEachRow(mergeRows, []any{&mergedIssue, &mergedAt}, func() error {
		merges[mergedIssue] = mergedAt
		return nil
	}); err != nil {
		t.Fatalf("read the pull requests' merges: %v", err)
	}

	opened, closed, parents := issueRows(t, seeded)
	reasons := cardReasons(t, seeded)
	nonZero := map[string]int{}
	for _, key := range slices.Sorted(maps.Keys(stored)) {
		row, all := stored[key], wide[key]
		if all.ParkedHours > 0 {
			nonZero["backlog_or_icebox_hours"]++
		}
		if all.QueuedHours > 0 {
			nonZero["queued_hours"]++
		}
		if all.TestingHoursAfterFirstReview > 0 {
			nonZero["testing_after_first_review"]++
		}
		merge, merged := merges[key]
		switch {
		case merged && !sameTime(all.MergedAt, &merge):
			t.Errorf("%s merged at %v in its row and its pull requests' earliest merge is %s", key, utc(all.MergedAt), merge.UTC())
		case !merged && all.MergedAt != nil:
			t.Errorf("%s merged at %s in its row and no pull request of it merged", key, all.MergedAt.UTC())
		case merged:
			nonZero["merged_at"]++
		}
		for role, bar := range all.Bars {
			if bar.Segments.CIWait != 0 {
				t.Errorf("%s holds %g ci_wait hours in the %s bar, a segment that is not measured", key, bar.Segments.CIWait, role)
			}
		}
		if !row.OpenedAt.Equal(opened[key]) {
			t.Errorf("%s opened at %s in its row and at %s in the issues table", key, row.OpenedAt, opened[key])
		}
		switch {
		case row.ClosedAt == nil && closed[key] != nil:
			t.Errorf("%s closed at %s in the issues table and is open in its row", key, closed[key])
		case row.ClosedAt != nil && closed[key] == nil:
			t.Errorf("%s closed at %s in its row and is open in the issues table", key, row.ClosedAt)
		case row.ClosedAt != nil && !row.ClosedAt.Equal(*closed[key]):
			t.Errorf("%s closed at %s in its row and at %s in the issues table", key, row.ClosedAt, closed[key])
		}
		if want := seeded.fixture.SlotHours[key]; row.SlotHours != want {
			t.Errorf("%s held a slot for %g h in its row, want the %g h the rig wrote", key, row.SlotHours, want)
		}
		if want := depthOf(key, parents); row.TreeDepth != want {
			t.Errorf("%s is %d links below its root in its row, want the %d its parent chain holds",
				key, row.TreeDepth, want)
		}
		if row.WaitingReason != reasons[key] {
			t.Errorf("%s waits for %q in its row, want the card rule's %q", key, row.WaitingReason, reasons[key])
		}
	}
	for _, part := range []string{"backlog_or_icebox_hours", "queued_hours", "merged_at", "testing_after_first_review"} {
		if nonZero[part] == 0 {
			t.Errorf("no stored row holds a non-zero %s, so a split of the row that dropped it would pass", part)
		}
	}
	// The block above is what makes the reasons differ from each other: a check over rows that
	// all read "" would pass on a rule that answered nothing at all.
	if reasons[queued] != legion.WaitingReady || reasons[blocked] != legion.WaitingBlocked {
		t.Fatalf("the queued issue waits for %q and the blocked one for %q, want %q and %q",
			reasons[queued], reasons[blocked], legion.WaitingReady, legion.WaitingBlocked)
	}
	t.Logf("%d rows compared against their own sources; %s waits for %q and %s for %q; rows with a non-zero part: %v, %s tested after its review",
		len(stored), queued, reasons[queued], blocked, reasons[blocked], nonZero, tested)
}

// TestWriteRewritesNothingThatDidNotMove: the same rows written twice change no row the second
// time, whatever moment the second write carries, and a row whose one fact moved is the only key
// the write answers.
func TestWriteRewritesNothingThatDidNotMove(t *testing.T) {
	seeded := seed(t, 4)
	project := seeded.fixture.Project

	rows, _, err := ComputeProject(t.Context(), seeded.database.Pool, project, seeded.now)
	if err != nil {
		t.Fatalf("compute the project's facts: %v", err)
	}
	first, err := WriteProject(t.Context(), seeded.database.Pool, ProjectWrite{Project: project, Rows: rows, Whole: true})
	if err != nil {
		t.Fatalf("write the facts: %v", err)
	}
	if len(first) != len(rows) {
		t.Fatalf("the first write changed %d rows, want all %d of them", len(first), len(rows))
	}
	written, err := readStored(t.Context(), seeded.database.Pool, project, seeded.now)
	if err != nil {
		t.Fatalf("read the facts back: %v", err)
	}

	// A later moment on every row: updated_at alone is no change, so the second pass must write
	// nothing at all.
	later := seeded.now.Add(time.Hour)
	for index := range rows {
		rows[index].UpdatedAt = later
	}
	again, err := WriteProject(t.Context(), seeded.database.Pool, ProjectWrite{Project: project, Rows: rows, Whole: true})
	if err != nil {
		t.Fatalf("write the facts again: %v", err)
	}
	if len(again) != 0 {
		t.Errorf("the second write of the same rows changed %d rows (%v), want none", len(again), again)
	}
	unmoved, err := readStored(t.Context(), seeded.database.Pool, project, seeded.now)
	if err != nil {
		t.Fatalf("read the facts after the second write: %v", err)
	}
	for key, row := range unmoved {
		if !row.UpdatedAt.Equal(written[key].UpdatedAt) {
			t.Errorf("%s was last written at %s and now at %s, want the moment of the write that changed it",
				key, written[key].UpdatedAt, row.UpdatedAt)
		}
	}

	moved := rows[len(rows)/2]
	rows[len(rows)/2].ReviewRounds = moved.ReviewRounds + 1
	changed, err := WriteProject(t.Context(), seeded.database.Pool, ProjectWrite{Project: project, Rows: rows, Whole: true})
	if err != nil {
		t.Fatalf("write the moved row: %v", err)
	}
	if !slices.Equal(changed, []string{moved.Issue}) {
		t.Errorf("the write answered %v, want the one key %s whose review rounds moved", changed, moved.Issue)
	}
	after, err := readStored(t.Context(), seeded.database.Pool, project, seeded.now)
	if err != nil {
		t.Fatalf("read the facts after the move: %v", err)
	}
	if got := after[moved.Issue]; got.ReviewRounds != moved.ReviewRounds+1 || !got.UpdatedAt.Equal(later) {
		t.Errorf("%s holds %d review rounds written at %s, want %d at %s",
			moved.Issue, got.ReviewRounds, got.UpdatedAt, moved.ReviewRounds+1, later)
	}
}

// TestEveryRewriteOfARowMovesItsUpdatedAt: each page of a pass computes its rows at a moment of
// its own (readPages), and a clock that stood still or ran back between two pages gives the second
// write of an issue's row an UpdatedAt no later than the first's. This test writes both at one
// UpdatedAt. A second write that moves only the closed issue's work hours, a value the board's
// revision of the issue leaves out (api's legionBoardView), still moves the row's updated_at,
// which the revision keeps, so a page holding the first write's values is sent the second's.
func TestEveryRewriteOfARowMovesItsUpdatedAt(t *testing.T) {
	pool := factsDatabase(t)
	first, last, closed := workedAt(4, 9), workedAt(4, 17), workedAt(4, 18)
	row := workedRow("LEGION-3", &first, &last, &closed)
	row.UpdatedAt, row.WorkHours = workedAt(5, 12), 2
	stamped := func(what string) time.Time {
		t.Helper()
		if _, err := WriteProject(t.Context(), pool, ProjectWrite{Project: factsProject, Rows: []Row{row}, Whole: true}); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		var at time.Time
		if err := pool.QueryRow(t.Context(), `select updated_at from issue_facts where project_key = $1 and issue_key = $2`,
			factsProject, row.Issue).Scan(&at); err != nil {
			t.Fatalf("read the row's updated_at after %s: %v", what, err)
		}
		return at
	}
	written := stamped("the first write")
	row.WorkHours = 3
	rewritten := stamped("the write that moves the work hours alone")
	t.Logf("%s written at %s, then at %s after its work hours alone moved, both writes at UpdatedAt %s",
		row.Issue, written.UTC(), rewritten.UTC(), row.UpdatedAt)
	if !written.Equal(row.UpdatedAt) {
		t.Errorf("the first write stored updated_at %s, want the row's UpdatedAt %s", written.UTC(), row.UpdatedAt)
	}
	if !rewritten.After(written) {
		t.Errorf("the rewrite of the work hours left updated_at at %s, want it past %s", rewritten.UTC(), written.UTC())
	}
}

// TestTheStoredRowsReadBackFieldByField: the rows read with every column (readWhole, the read
// ReadClosedIn makes of a window's rows) answer what WriteProject wrote, every field of every row,
// and the board's Read answers the columns the board shows of each as of the moment it reads at
// (Row.At), every other field left at its zero value, each read out of its map by issue key.
func TestTheStoredRowsReadBackFieldByField(t *testing.T) {
	seeded := seed(t, 4)
	project := seeded.fixture.Project

	rows, _, err := ComputeProject(t.Context(), seeded.database.Pool, project, seeded.now)
	if err != nil {
		t.Fatalf("compute the project's facts: %v", err)
	}
	if _, err := WriteProject(t.Context(), seeded.database.Pool, ProjectWrite{Project: project, Rows: rows, Whole: true}); err != nil {
		t.Fatalf("write the facts: %v", err)
	}
	whole, err := readWhole(t.Context(), seeded.database.Pool, project)
	if err != nil {
		t.Fatalf("read the project's facts: %v", err)
	}
	board, err := readStored(t.Context(), seeded.database.Pool, project, seeded.now)
	if err != nil {
		t.Fatalf("read the project's facts as the board does: %v", err)
	}

	if len(whole) != len(rows) || len(board) != len(rows) {
		t.Fatalf("the project holds %d stored rows and the board reads %d, want the %d written", len(whole), len(board), len(rows))
	}
	for _, want := range rows {
		if got := whole[want.Issue]; !sameRow(got, want) {
			t.Errorf("%s reads back as\n%s\nwant\n%s", want.Issue, show(got), show(want))
		}
		shown := boardColumnsOf(want.At(seeded.now))
		if got := board[want.Issue]; !sameRow(got, shown) {
			t.Errorf("%s reads back to the board as\n%s\nwant\n%s", want.Issue, show(got), show(shown))
		}
	}
	t.Logf("%d rows read back by key, field by field", len(whole))
}

// TestAStoredRowsGrowthNamesTheBacklogOrIceboxHoursByTheirOwnKey: a stored row's growth keys the
// hours an open issue spends in backlog or icebox by the name of their column,
// backlog_or_icebox_hours, and by no earlier name. A name a release stores changes later only by
// a migration that waits a release (packages/envoy/AGENTS.md), so the growth is read back as any
// reader of the table reads it, the column's JSON by SQL, and not through Row, whose field names
// would hide the stored key. The open child of the one tree moves to backlog two hours before the
// history ends, after every other input of its own, so its hours there grow past the moment its
// row is closed at.
func TestAStoredRowsGrowthNamesTheBacklogOrIceboxHoursByTheirOwnKey(t *testing.T) {
	seeded := seed(t, 1)
	project, issue := seeded.fixture.Project, seeded.fixture.Open[0]
	moved := seeded.now.Add(-2 * time.Hour)
	if _, err := seeded.database.Pool.Exec(t.Context(), `
		insert into events (issue_key, seq, type, actor, payload, notify, created_at)
		values ($1, (select coalesce(max(seq), 0) + 1 from events where issue_key = $1),
		        'issue.updated', '{"kind":"user","id":"alice"}'::jsonb, '{"status":"backlog"}'::jsonb,
		        false, $2)
	`, issue, moved); err != nil {
		t.Fatalf("move %s to backlog: %v", issue, err)
	}

	rows, _, err := ComputeProject(t.Context(), seeded.database.Pool, project, seeded.now)
	if err != nil {
		t.Fatalf("compute the project's facts: %v", err)
	}
	if _, err := WriteProject(t.Context(), seeded.database.Pool, ProjectWrite{Project: project, Rows: rows, Whole: true}); err != nil {
		t.Fatalf("write the facts: %v", err)
	}
	var stored []byte
	if err := seeded.database.Pool.QueryRow(t.Context(),
		`select growth from issue_facts where project_key = $1 and issue_key = $2`, project, issue).Scan(&stored); err != nil {
		t.Fatalf("read the stored growth of %s: %v", issue, err)
	}
	var growth map[string]float64
	if err := json.Unmarshal(stored, &growth); err != nil {
		t.Fatalf("decode the stored growth of %s, %s: %v", issue, stored, err)
	}
	t.Logf("%s, in backlog from %s, stores the growth %s", issue, moved.UTC(), stored)
	if _, has := growth["parked_hours"]; has {
		t.Errorf("%s's stored growth %s keys its hours in backlog or icebox by an earlier name, want backlog_or_icebox_hours",
			issue, stored)
	}
	if rate := growth["backlog_or_icebox_hours"]; rate == 0 {
		t.Errorf("%s's stored growth %s holds no rate of backlog_or_icebox_hours, want the hour an hour of an issue in backlog",
			issue, stored)
	}
}

// boardColumnsOf is row as the board's Read answers it: the fields of the columns the board shows
// (boardColumns), with the moment its values are closed at and their growth, and every other
// field at its zero value.
func boardColumnsOf(row Row) Row {
	return Row{
		Project: row.Project, Issue: row.Issue, WaitingReason: row.WaitingReason, UpdatedAt: row.UpdatedAt,
		ClosedFacts: metrics.ClosedFacts{
			IssueFacts: metrics.IssueFacts{
				OpenedAt: row.OpenedAt, ClosedAt: row.ClosedAt, PhaseHours: row.PhaseHours, WorkHours: row.WorkHours,
				ReviewRounds: row.ReviewRounds, Root: row.Root, Tree: row.Tree, TreeDepth: row.TreeDepth,
				SlotHours: row.SlotHours, WorkFirstAt: row.WorkFirstAt, WorkLastAt: row.WorkLastAt,
			},
			AsOf: row.AsOf, Growth: row.Growth,
		},
	}
}

// TestTheBoardsReadLeavesTheColumnsItDoesNotReadAtZero: the board's read of the open rows
// (ReadOpen) loads the columns the board shows and leaves every other field of the row it answers
// at zero, for an open issue's row, whose stored growth names facts the read never loaded. The
// row here grows each hours fact an hour an hour, its hours in backlog or icebox, its queued and
// slot-wait hours and its hours after the first review among them, and a read two hours after the
// row's moment answers the facts the board shows grown by two hours and each of the others at zero,
// not grown from a zero it never read. The row also counts three tuples of its plans and five of
// its runs, two columns the board does not read, which the read answers at zero.
func TestTheBoardsReadLeavesTheColumnsItDoesNotReadAtZero(t *testing.T) {
	seeded := seed(t, 1)
	project, issue := seeded.fixture.Project, seeded.fixture.Keys[0]
	asOf := seeded.now
	firstWork := asOf.Add(-3 * time.Hour)
	row := Row{
		Project: project, Issue: issue, UpdatedAt: asOf, PlanTuples: 3, RunTuples: 5,
		ClosedFacts: metrics.ClosedFacts{
			IssueFacts: metrics.IssueFacts{
				OpenedAt: asOf.Add(-48 * time.Hour), Root: true, Tree: issue,
				PhaseHours: map[string]float64{"implementing": 2}, WorkHours: 2, SlotHours: 1,
				WorkFirstAt: &firstWork, WorkLastAt: &asOf,
				ParkedHours: 1, QueuedHours: 1, SlotWaitHours: 1,
				ImplementingHoursAfterFirstReview: 1, TestingHoursAfterFirstReview: 1,
			},
			AsOf: asOf,
			Growth: metrics.Growth{
				"work_hours": 1, "phase_hours.implementing": 1, "slot_hours": 1, "work_last_at": 1,
				"backlog_or_icebox_hours": 1, "queued_hours": 1, "slot_wait_hours": 1,
				"implementing_hours_after_first_review": 1, "testing_hours_after_first_review": 1,
			},
		},
	}
	if _, err := WriteProject(t.Context(), seeded.database.Pool, ProjectWrite{Project: project, Rows: []Row{row}, Stated: []string{issue}}); err != nil {
		t.Fatalf("write the row of %s: %v", issue, err)
	}

	readAt := asOf.Add(2 * time.Hour)
	board, _, err := ReadOpen(t.Context(), seeded.database.Pool, project, readAt)
	if err != nil {
		t.Fatalf("read the facts as the board does: %v", err)
	}
	got, want := board[issue], boardColumnsOf(row.At(readAt))
	if !sameRow(got, want) {
		t.Errorf("%s reads back to the board two hours on as\n%s\nwant\n%s", issue, show(got), show(want))
	}
	for _, unread := range []struct {
		name  string
		hours float64
	}{
		{"backlog_or_icebox_hours", got.ParkedHours}, {"queued_hours", got.QueuedHours}, {"slot_wait_hours", got.SlotWaitHours},
		{"implementing_after_first_review", got.ImplementingHoursAfterFirstReview},
		{"testing_after_first_review", got.TestingHoursAfterFirstReview},
	} {
		if unread.hours != 0 {
			t.Errorf("the board's read of %s answers %s %g two hours on, which it never read: want 0", issue, unread.name, unread.hours)
		}
	}
	if got.WorkHours != 4 {
		t.Errorf("the board's read of %s answers %g work hours two hours on, want the stored 2 grown to 4", issue, got.WorkHours)
	}
	t.Logf("%s read two hours on: work hours %g, slot hours %g, implementing %g; backlog or icebox %g, queued %g, slot wait %g, after first review %g and %g",
		issue, got.WorkHours, got.SlotHours, got.PhaseHours["implementing"], got.ParkedHours, got.QueuedHours,
		got.SlotWaitHours, got.ImplementingHoursAfterFirstReview, got.TestingHoursAfterFirstReview)
}

// readWhole is every column of the project's stored rows, by issue key, as ReadClosedIn reads a
// row (readRows, wide): what a check of every value a pass wrote reads, where the board's Read
// reads the columns the board shows alone.
func readWhole(ctx context.Context, q Querier, project string) (map[string]Row, error) {
	read, err := readRows(ctx, q, project, true, `where project_key = $1`, project)
	if err != nil {
		return nil, err
	}
	rows := make(map[string]Row, len(read))
	for _, row := range read {
		rows[row.Issue] = row
	}
	return rows, nil
}

// readStored is the board's two reads of every stored row of the project, joined, each as of at:
// ReadOpen, and ReadShownClosed given every key the project holds a row of, so a check of what a
// pass stored reads it through the board's own statements and columns, whichever of the rows a
// board would show.
func readStored(ctx context.Context, pool *store.Pool, project string, at time.Time) (map[string]Row, error) {
	result, err := pool.Query(ctx, `select issue_key from issue_facts where project_key = $1`, project)
	if err != nil {
		return nil, err
	}
	keys, err := pgx.CollectRows(result, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	open, _, err := ReadOpen(ctx, pool, project, at)
	if err != nil {
		return nil, err
	}
	closed, _, err := ReadShownClosed(ctx, pool, project, keys, nil, at)
	if err != nil {
		return nil, err
	}
	return Join(open, closed), nil
}

// sameRow is whether two rows hold the same facts, each field compared as its own type: the times
// by their instant, since a read answers them in the database's own zone.
func sameRow(got, want Row) bool {
	return rowDifference(got, want) == ""
}

// rowDifference names the first field two rows hold different values of, with both values, and ""
// where they hold the same facts. It is where the field list is stated, so a check that counts
// differing rows and a check that prints one read the same comparison.
//
// The maps of want are read as the table stores them (storedMap), because the one caller that
// compares a computed row to a stored one answers an empty map where the computation answered a
// nil one.
func rowDifference(got, want Row) string {
	fields := []struct {
		name string
		same bool
		got  any
		want any
	}{
		{"the project", got.Project == want.Project, got.Project, want.Project},
		{"the issue", got.Issue == want.Issue, got.Issue, want.Issue},
		{"opened_at", got.OpenedAt.Equal(want.OpenedAt), got.OpenedAt.UTC(), want.OpenedAt.UTC()},
		{"closed_at", sameTime(got.ClosedAt, want.ClosedAt), utc(got.ClosedAt), utc(want.ClosedAt)},
		{"hours_by_phase", maps.Equal(got.PhaseHours, storedMap(want.PhaseHours)), got.PhaseHours, want.PhaseHours},
		{"work_hours", got.WorkHours == want.WorkHours, got.WorkHours, want.WorkHours},
		{"review_rounds", got.ReviewRounds == want.ReviewRounds, got.ReviewRounds, want.ReviewRounds},
		{"root_key", got.Tree == want.Tree, got.Tree, want.Tree},
		{"root", got.Root == want.Root, got.Root, want.Root},
		{"tree_depth", got.TreeDepth == want.TreeDepth, got.TreeDepth, want.TreeDepth},
		{"slot_hours", got.SlotHours == want.SlotHours, got.SlotHours, want.SlotHours},
		{"waiting_reason", got.WaitingReason == want.WaitingReason, got.WaitingReason, want.WaitingReason},
		{"work_first_at", sameTime(got.WorkFirstAt, want.WorkFirstAt), utc(got.WorkFirstAt), utc(want.WorkFirstAt)},
		{"work_last_at", sameTime(got.WorkLastAt, want.WorkLastAt), utc(got.WorkLastAt), utc(want.WorkLastAt)},
		{"backlog_or_icebox_hours", got.ParkedHours == want.ParkedHours, got.ParkedHours, want.ParkedHours},
		{"queued_hours", got.QueuedHours == want.QueuedHours, got.QueuedHours, want.QueuedHours},
		{"started_at", sameTime(got.StartedAt, want.StartedAt), utc(got.StartedAt), utc(want.StartedAt)},
		{"merged_at", sameTime(got.MergedAt, want.MergedAt), utc(got.MergedAt), utc(want.MergedAt)},
		{"bars", maps.Equal(got.Bars, storedMap(want.Bars)), got.Bars, want.Bars},
		{"idle_by_role", maps.Equal(got.IdleByRole, storedMap(want.IdleByRole)), got.IdleByRole, want.IdleByRole},
		{"slot_wait_hours", got.SlotWaitHours == want.SlotWaitHours, got.SlotWaitHours, want.SlotWaitHours},
		{"sent_back", got.SentBack == want.SentBack, got.SentBack, want.SentBack},
		{"implementing_after_first_review", got.ImplementingHoursAfterFirstReview == want.ImplementingHoursAfterFirstReview,
			got.ImplementingHoursAfterFirstReview, want.ImplementingHoursAfterFirstReview},
		{"testing_after_first_review", got.TestingHoursAfterFirstReview == want.TestingHoursAfterFirstReview,
			got.TestingHoursAfterFirstReview, want.TestingHoursAfterFirstReview},
		{"children", got.Children == want.Children, got.Children, want.Children},
		{"repo", got.Repo == want.Repo, got.Repo, want.Repo},
		{"plan_tuples", got.PlanTuples == want.PlanTuples, got.PlanTuples, want.PlanTuples},
		{"run_tuples", got.RunTuples == want.RunTuples, got.RunTuples, want.RunTuples},
		{"as_of", got.AsOf.Equal(want.AsOf), got.AsOf.UTC(), want.AsOf.UTC()},
		{"growth", maps.Equal(got.Growth, storedMap(want.Growth)), got.Growth, want.Growth},
		{"updated_at", got.UpdatedAt.Equal(want.UpdatedAt), got.UpdatedAt.UTC(), want.UpdatedAt.UTC()},
	}
	for _, field := range fields {
		if !field.same {
			return fmt.Sprintf("%s is %v and %v", field.name, field.got, field.want)
		}
	}
	return ""
}

// sameTime is whether two optional moments are the same moment, or both absent.
func sameTime(got, want *time.Time) bool {
	if got == nil || want == nil {
		return got == nil && want == nil
	}
	return got.Equal(*want)
}

// show is one row written for a failure message, its times in UTC so two zones read alike.
func show(row Row) string {
	return fmt.Sprintf("opened %s closed %v hours %v work %g rounds %d root %s depth %d slot %g waiting %q work %v to %v "+
		"backlog or icebox %g queued %g started %v merged %v bars %v idle %v slot wait %g sent back %t after review %g+%g children %d repo %q "+
		"plan tuples %d run tuples %d as of %s growth %v updated %s",
		row.OpenedAt.UTC(), utc(row.ClosedAt), row.PhaseHours, row.WorkHours, row.ReviewRounds,
		row.Tree, row.TreeDepth, row.SlotHours, row.WaitingReason,
		utc(row.WorkFirstAt), utc(row.WorkLastAt), row.ParkedHours, row.QueuedHours,
		utc(row.StartedAt), utc(row.MergedAt), row.Bars, row.IdleByRole, row.SlotWaitHours, row.SentBack,
		row.ImplementingHoursAfterFirstReview, row.TestingHoursAfterFirstReview, row.Children, row.Repo,
		row.PlanTuples, row.RunTuples, row.AsOf.UTC(), row.Growth, row.UpdatedAt.UTC())
}

func utc(at *time.Time) any {
	if at == nil {
		return nil
	}
	return at.UTC()
}

// seedAdmission writes the daemon's admission block as the Legion state intake writes it: one row
// of the project under legion.AdmissionKey, which the rig itself writes none of.
func seedAdmission(t *testing.T, seeded history, admission legion.Admission) {
	t.Helper()
	value, err := json.Marshal(admission)
	if err != nil {
		t.Fatalf("encode the admission block: %v", err)
	}
	if _, err := seeded.database.Pool.Exec(t.Context(), `
		insert into legion_observations (project, issue_key, field, value, observed_at)
		values ($1, $2, $3, $4::jsonb, $5)
	`, seeded.fixture.Project, legion.AdmissionKey, legion.FieldAdmission, string(value), seeded.now); err != nil {
		t.Fatalf("seed the admission block: %v", err)
	}
}

// issueRows is what the issues table holds of the project: when each issue opened, when it closed
// and its parent. They are the sources opened_at, closed_at and tree_depth come from.
func issueRows(t *testing.T, seeded history) (map[string]time.Time, map[string]*time.Time, map[string]string) {
	t.Helper()
	rows, err := seeded.database.Pool.Query(t.Context(), `
		select key, created_at, closed_at, coalesce(parent_key, '')
		from issues where project_key = $1
	`, seeded.fixture.Project)
	if err != nil {
		t.Fatalf("read the issues: %v", err)
	}
	defer rows.Close()
	opened := map[string]time.Time{}
	closed := map[string]*time.Time{}
	parents := map[string]string{}
	for rows.Next() {
		var key, parent string
		var created time.Time
		var closedAt *time.Time
		if err := rows.Scan(&key, &created, &closedAt, &parent); err != nil {
			t.Fatalf("scan an issue: %v", err)
		}
		opened[key], closed[key], parents[key] = created, closedAt, parent
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the issues: %v", err)
	}
	return opened, closed, parents
}

// depthOf is how many parent links lie between the issue and the top of its chain, which is the
// depth the rig's trees hold: zero for a root and one for each child it filed.
func depthOf(key string, parents map[string]string) int {
	depth := 0
	for at := key; parents[at] != ""; at = parents[at] {
		depth++
	}
	return depth
}

// cardReasons is why each issue of the project waits, worked out from the newest observation of
// each of its fields, as the board reads them (api/legion_board.go's readCurrent, over
// legion.ReadCurrent's Newest), and the admission block the test wrote. It is the rule's own
// answer from the rule's own sources, which is what a stored waiting_reason must equal. A project
// whose daemon recorded no admission block is the third state of legion.Queued, which the board
// queues by Dispatch's rank.
func cardReasons(t *testing.T, seeded history) map[string]string {
	t.Helper()
	rows, err := seeded.database.Pool.Query(t.Context(), `
		select distinct on (issue_key, field) issue_key, field, value, observed_at
		from legion_observations
		where project = $1
		order by issue_key, field, observed_at desc
	`, seeded.fixture.Project)
	if err != nil {
		t.Fatalf("read the observations: %v", err)
	}
	defer rows.Close()
	phases := map[string]string{}
	since := map[string]time.Time{}
	slots := map[string]*int{}
	waits := map[string]*legion.Wait{}
	var admission legion.Admission
	admitted := false
	for rows.Next() {
		var key, field string
		var value []byte
		var at time.Time
		if err := rows.Scan(&key, &field, &value, &at); err != nil {
			t.Fatalf("scan an observation: %v", err)
		}
		switch {
		case key == legion.AdmissionKey && field == legion.FieldAdmission:
			if err := json.Unmarshal(value, &admission); err != nil {
				t.Fatalf("decode the admission block: %v", err)
			}
			admitted = true
		case field == legion.FieldPhase:
			phases[key], since[key] = legion.JSONString(value), at
		case field == legion.FieldSlot:
			var slot *int
			if err := json.Unmarshal(value, &slot); err != nil {
				t.Fatalf("decode the slot of %s: %v", key, err)
			}
			slots[key] = slot
		case field == legion.FieldWaitingOn:
			var wait struct {
				Kind       string     `json:"kind"`
				Since      *time.Time `json:"since"`
				AnsweredAt *time.Time `json:"answeredAt"`
			}
			if err := json.Unmarshal(value, &wait); err != nil {
				t.Fatalf("decode the wait of %s: %v", key, err)
			}
			waits[key] = &legion.Wait{Kind: wait.Kind, Since: wait.Since, AnsweredAt: wait.AnsweredAt}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the observations: %v", err)
	}
	places := map[string]int{}
	for _, key := range admission.Waiting {
		places[key] = len(places) + 1
	}
	blockers := map[string][]string{}
	for _, blocked := range admission.Blocked {
		blockers[blocked.Issue] = blocked.BlockedBy
	}
	reasons := map[string]string{}
	for _, key := range seeded.fixture.Keys {
		var place *int
		if numbered, named := places[key]; named {
			place = &numbered
		}
		var phaseSince *time.Time
		if at, named := since[key]; named {
			phaseSince = &at
		}
		waiting := legion.CardWaiting(legion.WaitingInput{
			Phase:        phases[key],
			Column:       legion.ColumnOf(phases[key], slots[key], queuedBy(admitted, place != nil || len(blockers[key]) > 0)),
			WaitingPlace: place,
			BlockedBy:    blockers[key],
			PhaseSince:   phaseSince,
			WaitingOn:    waits[key],
		})
		if waiting != nil {
			reasons[key] = waiting.Reason
		}
	}
	return reasons
}

// queuedBy is what the test's own sources know of one issue's place in the daemon's line, in the
// shape the column rule reads (legion.Queued): nothing at all where no observation recorded an
// admission block, and otherwise whether that block names the issue.
func queuedBy(admitted, named bool) legion.Queued {
	switch {
	case !admitted:
		return legion.QueuedUnread
	case named:
		return legion.QueuedYes
	default:
		return legion.QueuedNo
	}
}

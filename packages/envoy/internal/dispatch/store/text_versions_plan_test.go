package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/explaintest"
)

// textVersionsUnwrittenMainQuery is main's textVersionsUnwrittenQuery at 6fe28d84be, frozen
// verbatim as the oracle for the statement's answers and as the control its plan check must
// reject.
const textVersionsUnwrittenMainQuery = `
select n.near,
       case when n.near then (select min(e.created_at) from public.events e where e.id > $1 and e.id <= $1 + $2) end
  from (select coalesce(max(id), 0) between $1 and $1 + $2 as near from public.events) n`

// textVersionsUnwrittenRow is one answer of textVersionsUnwrittenQuery or of main's statement:
// whether the cursor is in the window, and the oldest created_at of the events above it, nil
// where the statement answers null.
type textVersionsUnwrittenRow struct {
	near   bool
	oldest *time.Time
}

func (r textVersionsUnwrittenRow) String() string {
	if r.oldest == nil {
		return fmt.Sprintf("(near %v, oldest null)", r.near)
	}
	return fmt.Sprintf("(near %v, oldest %s)", r.near, r.oldest.UTC().Format(textVersionsTestLayout))
}

// equal reports whether r and other answer the same in both columns.
func (r textVersionsUnwrittenRow) equal(other textVersionsUnwrittenRow) bool {
	if r.near != other.near || (r.oldest == nil) != (other.oldest == nil) {
		return false
	}
	return r.oldest == nil || r.oldest.Equal(*other.oldest)
}

// readTextVersionsUnwritten runs query, textVersionsUnwrittenQuery or main's statement, with the
// arguments ComputeTextVersionsReach gives it: the cursor and textVersionsFillWindow.
func readTextVersionsUnwritten(t *testing.T, ctx context.Context, store *Store, query string, cursor int64) textVersionsUnwrittenRow {
	t.Helper()
	var row textVersionsUnwrittenRow
	if err := store.Pool.QueryRow(ctx, query, cursor, textVersionsFillWindow).Scan(&row.near, &row.oldest); err != nil {
		t.Fatalf("read the events past the cursor %d: %v", cursor, err)
	}
	return row
}

// seedTextVersionsEvents writes count project events of CORE, which the caller has seeded, each
// published (as production's are, so the outbox's partial indexes hold none of them) at the
// created_at that createdAt, an SQL expression of n, the event's place from 1 to count, gives it.
// The ids rise with n.
func seedTextVersionsEvents(t *testing.T, ctx context.Context, store *Store, count int, createdAt string) {
	t.Helper()
	if _, err := store.Pool.Exec(ctx, `
		insert into events (project_key, seq, type, actor, payload, notify, created_at, published_at)
		select 'CORE', n, 'project.created', '{"kind":"user","id":"alice"}', '{}', false, a.at, a.at
		  from generate_series(1, $1::int) as n,
		       lateral (select `+createdAt+` as at) a
		 order by n`, count); err != nil {
		t.Fatalf("write %d events: %v", count, err)
	}
}

// textVersionsUnwrittenQuery answers what main's statement at 6fe28d84be answered, in both
// columns, under the arguments ComputeTextVersionsReach gives both ($2 textVersionsFillWindow):
// over an empty events table, whose newest id both read as 0, at cursor 0, which is in the window,
// and at cursor 5, which is past that id; and over 25,000 events at cursors inside the window
// (newest - 1, newest - 2,500), at its edges (newest, newest - 5,000 and newest - 5,001), past the
// newest event (newest + 1) and far behind it (newest - 20,000).
//
// Every 997th event is written older than every event below it, so the oldest created_at above a
// cursor is not merely that of the first id above it: at least one answer is held to differ from
// that, and each case to the window answer it must give, so the comparison cannot pass by both
// statements answering null, or false, everywhere.
func TestTextVersionsUnwrittenQueryMatchesMain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, latestVersion)

	type unwrittenCase struct {
		name   string
		cursor int64
		near   bool
	}
	compare := func(cases []unwrittenCase) []textVersionsUnwrittenRow {
		t.Helper()
		answers := make([]textVersionsUnwrittenRow, 0, len(cases))
		for _, c := range cases {
			want := readTextVersionsUnwritten(t, ctx, store, textVersionsUnwrittenMainQuery, c.cursor)
			got := readTextVersionsUnwritten(t, ctx, store, textVersionsUnwrittenQuery, c.cursor)
			if want.near != c.near {
				t.Errorf("%s (cursor %d): main's statement answers %s, want near %v", c.name, c.cursor, want, c.near)
			}
			if !got.equal(want) {
				t.Errorf("%s (cursor %d): textVersionsUnwrittenQuery answers %s, and main's statement %s", c.name, c.cursor, got, want)
			}
			answers = append(answers, got)
		}
		return answers
	}

	var events int
	if err := store.Pool.QueryRow(ctx, `select count(*) from events`).Scan(&events); err != nil {
		t.Fatalf("count the events of a migrated database: %v", err)
	}
	if events != 0 {
		t.Fatalf("a migrated database holds %d events, want none for the empty table's cases", events)
	}
	compare([]unwrittenCase{
		{"an empty table at cursor 0", 0, true},
		{"an empty table at cursor 5", 5, false},
	})

	seedCoreWithADefaultAssignee(t, store)
	seedTextVersionsEvents(t, ctx, store, 25000,
		`timestamptz '2026-11-01 00:00:00+00' + case when n % 997 = 0 then -n else n end * interval '1 second'`)
	var newest int64
	if err := store.Pool.QueryRow(ctx, `select max(id) from events`).Scan(&newest); err != nil {
		t.Fatalf("read the newest event: %v", err)
	}
	cases := []unwrittenCase{
		{"inside the window, one id behind", newest - 1, true},
		{"inside the window, 2,500 ids behind", newest - 2500, true},
		{"at the newest event", newest, true},
		{"at the window's far edge", newest - textVersionsFillWindow, true},
		{"one id past the window's far edge", newest - textVersionsFillWindow - 1, false},
		{"past the newest event", newest + 1, false},
		{"far behind", newest - 20000, false},
	}
	answers := compare(cases)

	differs := 0
	for i, c := range cases {
		var first *time.Time
		if err := store.Pool.QueryRow(ctx,
			`select (select created_at from events where id > $1 order by id limit 1)`, c.cursor).Scan(&first); err != nil {
			t.Fatalf("read the created_at of the first event above %d: %v", c.cursor, err)
		}
		if oldest := answers[i].oldest; oldest != nil && first != nil && !oldest.Equal(*first) {
			differs++
		}
	}
	if differs == 0 {
		t.Errorf("no case answers an oldest created_at other than that of the first id above its cursor, so the comparison cannot tell min(created_at) from the first id's: %v", answers)
	}
}

// textVersionsUnwrittenPlanEvents is how many events the plan test's fixture holds: enough that
// main's statement's generic plan reads events_created_at, which its control proves, so that
// read from the index's start costs hundreds of blocks rather than a handful.
const textVersionsUnwrittenPlanEvents = 200000

// TestTextVersionsUnwrittenQueryReadsEventsThroughItsPrimaryKey pins textVersionsUnwrittenQuery's
// plan on an analyzed fixture of 200,000 events whose created_at rises with id, at a cursor ten
// events behind the newest, as the fill's cursor stands while it keeps up: under the custom plan
// for its values and under the generic plan pgx's cached statement settles on, each with the
// planner's own settings. Each plan names events_created_at nowhere and reads events through
// events_pkey alone: the ids above the cursor under a condition on id, in one scan that ran and
// answered at most textVersionsFillWindow rows, and the newest id from the index's end; no other
// scan reads a relation without an index condition (requireTextVersionsUnwrittenBounded). Main's
// statement at 6fe28d84be, whose generic plan reads events_created_at from its start, must fail
// the same check; both statements' plans are logged with the shared buffers they touched.
func TestTextVersionsUnwrittenQueryReadsEventsThroughItsPrimaryKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, latestVersion)
	seedCoreWithADefaultAssignee(t, store)
	seedTextVersionsEvents(t, ctx, store, textVersionsUnwrittenPlanEvents,
		`timestamptz '2026-11-01 00:00:00+00' + n * interval '1 second'`)
	// A plan is chosen on the table's statistics, which a table just filled has none of until it
	// is analyzed; the vacuum marks its pages all-visible, as autovacuum has production's.
	if _, err := store.Pool.Exec(ctx, `vacuum analyze public.events`); err != nil {
		t.Fatalf("vacuum the events: %v", err)
	}
	var newest int64
	if err := store.Pool.QueryRow(ctx, `select max(id) from events`).Scan(&newest); err != nil {
		t.Fatalf("read the newest event: %v", err)
	}
	cursor := newest - 10

	connection, err := store.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire a connection for the generic plans: %v", err)
	}
	defer connection.Release()
	parameters := []string{"bigint", "bigint"}
	literals := []string{strconv.FormatInt(cursor, 10), strconv.Itoa(textVersionsFillWindow)}

	newValued := explaintest.AnalyzedPlanUnder(t, ctx, store.Pool, textVersionsUnwrittenQuery, nil, cursor, textVersionsFillWindow)
	newGeneric := explaintest.AnalyzedGenericPlan(t, ctx, connection, "text_versions_unwritten", textVersionsUnwrittenQuery, parameters, literals)
	mainValued := explaintest.AnalyzedPlanUnder(t, ctx, store.Pool, textVersionsUnwrittenMainQuery, nil, cursor, textVersionsFillWindow)
	mainGeneric := explaintest.AnalyzedGenericPlan(t, ctx, connection, "text_versions_unwritten_main", textVersionsUnwrittenMainQuery, parameters, literals)

	explaintest.LogPlan(t, "textVersionsUnwrittenQuery with its values", newValued)
	explaintest.LogPlan(t, "textVersionsUnwrittenQuery under the generic plan", newGeneric)
	explaintest.LogPlan(t, "main's statement at 6fe28d84be with its values", mainValued)
	explaintest.LogPlan(t, "main's statement at 6fe28d84be under the generic plan", mainGeneric)

	keys := explaintest.NewIndexKeys(store.Pool)
	requireTextVersionsUnwrittenBounded(t, keys, newValued, "textVersionsUnwrittenQuery with its values")
	requireTextVersionsUnwrittenBounded(t, keys, newGeneric, "textVersionsUnwrittenQuery under the generic plan")
	explaintest.RequireControlFails(t, "main's statement at 6fe28d84be under the generic plan", "the control",
		"a read of events_created_at from its start from a bounded read of events_pkey", mainGeneric,
		func(tb testing.TB) {
			requireTextVersionsUnwrittenBounded(tb, keys, mainGeneric, "main's statement at 6fe28d84be under the generic plan")
		})
}

// requireTextVersionsUnwrittenBounded holds plan, an analyzed plan of textVersionsUnwrittenQuery
// or of main's statement, to reading events through its primary key alone: no node names
// events_created_at; every read of events but the newest id's reads events_pkey under a condition
// on its first key column, id (a bitmap heap scan through the bitmap index scans it reads), and no
// scan but that one reads a relation without an index condition (explaintest.ScansWithoutIndexCond);
// and the read of the ids above the cursor ran and answered at most textVersionsFillWindow rows.
// Every failure is reported through t.Errorf, so explaintest.RequireControlFails can run the same
// check over main's statement.
//
// The newest id, max(id), is planned as `order by id desc limit 1` (planagg.c): a Limit over a
// scan of events_pkey from its end. planagg adds `id is not null` to that scan's conditions, and
// Postgres 17 and later drop that clause, since id is declared not null, so the scan carries no
// index condition (Postgres 18.7 plans it so). It reads the one entry at the index's end, which
// readsTheNewestID tells by its shape, and it is the one scan held to that rather than to an index
// condition.
func requireTextVersionsUnwrittenBounded(t testing.TB, keys *explaintest.IndexKeys, plan json.RawMessage, subject string) {
	t.Helper()
	outline := explaintest.Outline(t, plan)
	nodes := explaintest.Nodes(t, plan)
	newest := map[string]int{}
	for _, node := range nodes {
		if node.Index == "events_created_at" {
			t.Errorf("%s reads events_created_at (%s under %q):\n%s", subject, node, node.IndexCond, outline)
		}
		if readsTheNewestID(nodes, node) {
			newest[node.String()]++
		}
	}
	for _, scan := range explaintest.ScansWithoutIndexCond(t, plan) {
		if newest[scan] > 0 {
			newest[scan]--
			continue
		}
		t.Errorf("%s reads %s with no index condition:\n%s", subject, scan, outline)
	}

	firstKey := keys.FirstKey(t, "events_pkey")
	heaps := explaintest.BitmapHeapScans(t, plan, "events")
	ranged := false
	for _, node := range nodes {
		if node.Relation != "events" || readsTheNewestID(nodes, node) {
			continue
		}
		// A bitmap heap scan names no index: it reads the rows its bitmap index scans found, and
		// BitmapHeapScans answers those in the order the walk meets the heap scans.
		reads := []explaintest.Node{node}
		if node.Type == "Bitmap Heap Scan" {
			reads, heaps = heaps[0].BitmapIndexScans, heaps[1:]
		}
		for _, read := range reads {
			if read.Index != "events_pkey" || !explaintest.CondNamesFirstKey(read.IndexCond, firstKey) {
				t.Errorf("%s reads events by %s under %q, not by events_pkey under a condition on %s:\n%s",
					subject, read, read.IndexCond, firstKey, outline)
			}
			if strings.Contains(read.IndexCond, "id > ") && strings.Contains(read.IndexCond, "id <= ") {
				ranged = true
				if node.Loops == 0 {
					t.Errorf("%s never ran %s, its read of the ids above the cursor, so its rows say nothing:\n%s",
						subject, node, outline)
				}
			}
		}
		if rows := node.Loops * node.Rows; rows > textVersionsFillWindow {
			t.Errorf("%s reads %.0f rows of events by %s, more than the window's %d:\n%s",
				subject, rows, node, textVersionsFillWindow, outline)
		}
	}
	if !ranged {
		t.Errorf("%s reads the ids above the cursor under no index condition bounding them on both sides:\n%s", subject, outline)
	}
}

// readsTheNewestID reports whether node, one of nodes, is the read of max(id) as planagg.c plans
// it: a scan of events_pkey under no index condition and no filter, directly under a Limit, that
// answered at most one row each time it ran, and so read the one entry at the index's end.
func readsTheNewestID(nodes []explaintest.Node, node explaintest.Node) bool {
	return node.Relation == "events" && node.Index == "events_pkey" && node.IndexCond == "" && node.Filter == "" &&
		node.Parent >= 0 && nodes[node.Parent].Type == "Limit" && node.Rows <= 1
}

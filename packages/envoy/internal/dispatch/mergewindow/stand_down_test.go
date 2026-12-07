package mergewindow_test

import (
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/logtest"
)

// A later release stores a delivery-rank setting this build cannot read, and from then on only
// that release posts merge-window verdicts. While any project's setting holds such a value, a pass
// of this build posts nothing and writes none of the window's shared state, whichever project holds
// it, and the lease is free for another process's pass. Once the value is one it reads, the next
// pass posts again. Each phase has a publication pending, so a pass that runs must post.
func TestAPassStandsDownOnARefusedSetting(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	w := &writes{h: h}
	base := h.Origin.SHA("main")
	admitOneBoardOrder(t, h)

	// ACME owns every pull request of the repository. OTHER owns none and sorts after ACME, so a
	// pass that read the first project's setting alone would miss OTHER's.
	h.Issue("ACME-1", "ACME", 2, "M")
	h.Exec(`insert into projects (key, name, default_assignee) values ('OTHER', 'OTHER', 'alice')`)
	storeRankSetting(t, h, "OTHER", "priority_first")
	head1 := h.Commit(base, "one adds a file", map[string]string{"one.txt": "one\n"})
	h.Open(1, "ACME-1", head1, "b1", "main")
	h.Approve(1, head1)
	h.Settle(1, head1)
	h.Pass()
	w.require(t, "1. every setting priority_first or none", create(head1, "success", freeTitle(1)))

	storeRankSetting(t, h, "OTHER", "one_board_order")
	h.Issue("ACME-2", "ACME", 2, "Z")
	head2 := h.Commit(base, "two adds a file", map[string]string{"two.txt": "two\n"})
	h.Open(2, "ACME-2", head2, "b2", "main")
	h.Approve(2, head2)
	h.Settle(2, head2)
	requireStandsDown(t, "2. OTHER's setting refused", w, standDownLine{
		msg: "dispatch: merge window: the pass stands down: a project's delivery-rank setting is one this build cannot read",
		holds: func(record map[string]any) bool {
			return record["level"] == "WARN" && record["project"] == "OTHER" && record["value"] == "one_board_order"
		},
		want: "warning naming the project OTHER and the value one_board_order",
	})

	storeRankSetting(t, h, "OTHER", "priority_first")
	h.Pass()
	w.require(t, "3. OTHER's setting priority_first again", create(head2, "success", freeTitle(2)))
}

// A pass that cannot read the projects' delivery-rank settings cannot tell whether one holds a
// value this build cannot read, so it stands down as it does on such a value. The read fails here
// because the test renames, in its own database, the column deliveryrank.SettingColumn reads,
// which the window's snapshot (delivery.LoadWindowSnapshot) does not read.
func TestAPassStandsDownWhenTheSettingReadFails(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	w := &writes{h: h}
	h.Issue("ACME-1", "ACME", 2, "M")
	storeRankSetting(t, h, "ACME", "priority_first")
	head1 := h.Commit(h.Origin.SHA("main"), "one adds a file", map[string]string{"one.txt": "one\n"})
	h.Open(1, "ACME-1", head1, "b1", "main")
	h.Approve(1, head1)
	h.Settle(1, head1)

	h.Exec(`alter table project_rank_orders rename column rank_order to rank_order_unread`)
	requireStandsDown(t, "1. the settings' read fails", w, standDownLine{
		msg: "dispatch: merge window: the pass stands down: read the projects' delivery-rank settings",
		holds: func(record map[string]any) bool {
			failure, _ := record["error"].(string)
			return record["level"] == "ERROR" && failure != ""
		},
		want: "error naming the failed read",
	})

	h.Exec(`alter table project_rank_orders rename column rank_order_unread to rank_order`)
	h.Pass()
	w.require(t, "2. the settings' read works again", create(head1, "success", freeTitle(1)))
}

// standDownLine is the record a pass logs when it stands down: its message, and holds, which says
// whether a record of that message is the one the test expects, as want describes it.
type standDownLine struct {
	msg   string
	holds func(record map[string]any) bool
	want  string
}

// requireStandsDown runs a pass of the evaluator of w's harness and fails the test unless the pass
// posts no check run, writes none of the window's shared state, logs exactly one record of line's
// message, a record line holds of, and leaves the lease free. Then it runs a pass of a second
// evaluator and fails the test unless that pass posts nothing and writes nothing either, and its
// own log holds that record too: the pass runs only under the lease, so the record shows that the
// second evaluator took the lease the first one freed. Each evaluator logs its pass to a buffer of
// its own (logJSON), so each record check reads that pass's log alone.
func requireStandsDown(t *testing.T, step string, w *writes, line standDownLine) {
	t.Helper()
	ctx := t.Context()
	h := w.h
	before := windowState(t, h)
	logged := logJSON(h.Evaluator)
	h.Pass()
	w.require(t, step)
	requireSameState(t, step, before, windowState(t, h))
	requireLogged(t, step, logged, line)
	held, err := duty.LeaseHeld(ctx, h.Store.Pool, "merge-window")
	if err != nil {
		t.Fatalf("%s: read the lease merge-window: %v", step, err)
	}
	if held {
		t.Fatalf("%s: the lease merge-window is held after the pass, want it free", step)
	}
	second := replica(h.Evaluator)
	secondLogged := logJSON(second)
	second.Pass(ctx)
	step += ", then a second evaluator's pass"
	w.require(t, step)
	requireSameState(t, step, before, windowState(t, h))
	requireLogged(t, step, secondLogged, line)
}

// logJSON points e's log at a buffer of JSON lines and answers the buffer, which the goroutines of
// a pass may write while the test reads it.
func logJSON(e *mergewindow.Evaluator) *logtest.Buffer {
	logged := &logtest.Buffer{}
	e.Log = slog.New(slog.NewJSONHandler(logged, nil))
	return logged
}

// requireLogged fails the test unless logged holds exactly one record of line's message, and line
// holds of it.
func requireLogged(t *testing.T, step string, logged *logtest.Buffer, line standDownLine) {
	t.Helper()
	var records []map[string]any
	for _, record := range logtest.JSONLines(t, logged.String()) {
		if record["msg"] == line.msg {
			records = append(records, record)
		}
	}
	if len(records) != 1 || !line.holds(records[0]) {
		t.Fatalf("%s: logged the records %v of %q, want one %s:\n%s", step, records, line.msg, line.want, logged.String())
	}
}

// admitOneBoardOrder widens the check on project_rank_orders.rank_order, in the test's own
// database, to admit one_board_order, the value a later release's cutover stores. The migrated
// check admits only priority_first, board_rank_alone and null. The column is the one
// deliveryrank.SettingColumn reads.
func admitOneBoardOrder(t *testing.T, h *mergewindowtest.Harness) {
	t.Helper()
	h.Exec(`alter table project_rank_orders drop constraint project_rank_orders_rank_order_check,
		add constraint project_rank_orders_rank_order_check check (rank_order in ('priority_first', 'board_rank_alone', 'one_board_order'))`)
}

// storeRankSetting stores value as project's delivery-rank setting, in its row of
// project_rank_orders, the column deliveryrank.SettingColumn reads. The harness makes its projects
// in SQL, not through a create route, so a project may have no row yet. A value the migrated check
// refuses needs admitOneBoardOrder first.
func storeRankSetting(t *testing.T, h *mergewindowtest.Harness, project, value string) {
	t.Helper()
	if changed := h.Exec(`insert into project_rank_orders (project_key, rank_order)
		select key, $2::text from projects where key = $1
		on conflict (project_key) do update set rank_order = excluded.rank_order`, project, value).RowsAffected(); changed != 1 {
		t.Fatalf("storing %s's setting %q changed %d projects, want one", project, value, changed)
	}
}

// windowState is the window's shared state: by table, the rows of each table of the current schema
// whose name starts with merge_window_ or pull_request_window_, as one jsonb array in the order of
// the rows' own text, so two reads of a table nothing wrote between are equal.
func windowState(t *testing.T, h *mergewindowtest.Harness) map[string]string {
	t.Helper()
	ctx := t.Context()
	rows, err := h.Store.Pool.Query(ctx, `select table_name::text from information_schema.tables
		where table_schema = current_schema() and table_type = 'BASE TABLE'
			and (starts_with(table_name::text, 'merge_window_') or starts_with(table_name::text, 'pull_request_window_'))
		order by table_name`)
	if err != nil {
		t.Fatalf("list the window's tables: %v", err)
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("list the window's tables: %v", err)
	}
	state := make(map[string]string, len(tables))
	for _, table := range tables {
		var text string
		if err := h.Store.Pool.QueryRow(ctx, `select coalesce(jsonb_agg(to_jsonb(r) order by to_jsonb(r)::text), '[]')::text from `+
			pgx.Identifier{table}.Sanitize()+` r`).Scan(&text); err != nil {
			t.Fatalf("read the rows of %s: %v", table, err)
		}
		state[table] = text
	}
	// A read that found none of the tables a pass writes would hold every pass to nothing.
	for _, table := range []string{"merge_window_passes", "merge_window_verdicts", "merge_window_post_attempts"} {
		if _, ok := state[table]; !ok {
			t.Fatalf("the window's shared state has no table %s, only %v", table, tables)
		}
	}
	return state
}

// requireSameState fails the test, naming each table that changed, unless after is before. Both
// reads list the same tables, since no pass changes the schema.
func requireSameState(t *testing.T, step string, before, after map[string]string) {
	t.Helper()
	tables := slices.Sorted(maps.Keys(before))
	if listed := slices.Sorted(maps.Keys(after)); !slices.Equal(listed, tables) {
		t.Fatalf("%s: the window's tables were %v before it and %v after", step, tables, listed)
	}
	var changed strings.Builder
	for _, table := range tables {
		if before[table] != after[table] {
			fmt.Fprintf(&changed, "\n%s:\n  before %s\n  after  %s", table, before[table], after[table])
		}
	}
	if changed.Len() > 0 {
		t.Fatalf("%s wrote the window's shared state:%s", step, changed.String())
	}
}

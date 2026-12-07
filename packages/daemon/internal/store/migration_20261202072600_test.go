package store

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store/migrations"
)

// taskCopiesRelease names the release whose way back the migration's header carries, as a failure
// to read that block names it.
const taskCopiesRelease = "the release that gives each task of a plan its branch"

// runTheTaskCopiesWayBack runs the way back of the task copies' release on conn, as a rollback
// to a release below a migration it stands above runs it before that migration's: of every
// migration that writes outbox_kind_check, migrations.TaskCopies stands highest and writes it
// last, and the ways back of a rollback run newest first. Every migration above it writes no
// outbox_kind_check — the outbox kinds' (runTheOutboxKindsWayBack) replaced the check with a
// foreign key — so a rollback runs their ways back, newest first, before this one, and the way
// back of 20261201223438_merged_new_work or of 20261201223437_done_by_checks runs after this one,
// over the check as this one writes it again. The way back of 20261202072700_pull_requests_by_task,
// one of those above it, touches only pull_requests and pull_request_settled_heads, and it reads
// plan_tasks.branch, which this one drops.
func runTheTaskCopiesWayBack(t *testing.T, conn *wayBackConn) {
	t.Helper()
	if _, err := conn.run(t, wayBackOf(t, migrations.TaskCopies, taskCopiesRelease), ""); err != nil {
		t.Fatalf("run the way back of %s, which runs before the way back of every migration below it: %v", taskCopiesRelease, err)
	}
}

// refusedBy says whether err is the refusal of a statement by constraint, with the SQLSTATE code.
func refusedBy(err error, code, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code && pgErr.ConstraintName == constraint
}

// 20261202072600 gives each task of a plan its branch and the needs whose join conflicted, keeps
// the names a generation gave to its tasks, and lets the outbox queue a task's branch. The database
// is one the release before wrote, migrated through every version below this one, with a plan
// written in that release's columns by plain SQL: the new columns and the table are unknown before
// the migration, which is what shows the fixture is the old shape. No release before gave a task a
// branch of its own, so each task the migration finds reads no branch, which is the issue's own
// (record.PlanTask.BranchOf), and no conflicted join, and the migration gives the issue's branch to
// the generation that holds those tasks, as to the one task of a plan of one, since a task of the
// release before worked on it.
//
// The outbox refuses a task_branch row before the migration and queues it after. Every kind the
// check admitted before, read off the schema by queueing each kind of laneKindsThroughOutboxKinds,
// is still queued after, including close_read and merge_read on record.LaneDocuments and
// close_wait_publish on record.LaneBoard. The migration writes the list whole: a list that leaves
// out one kind of the list it stands above
// (20261201223438_merged_new_work) refuses that kind's rows from the migration on. A kind that is
// none is still refused. A name given twice in one generation is refused by the table's own key.
func TestMigrationTaskCopiesKeepsEachTaskAndEveryOutboxKind(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := emptyStore(t)
	migrateThrough(t, store, migrations.TaskCopies-1)
	exec := func(sql string) error {
		_, err := store.Pool().Exec(ctx, sql)
		return err
	}
	for _, seed := range []string{
		`insert into issue_plans (issue, generation, version, source, artifact_id, given_by, given_at)
			values ('LEGION-208', 1, 1, 'owner', 'artifact-208', 'legion-legion-legion-208-architect', now())`,
		`insert into plan_tasks (issue, generation, task, plan_version, block_text, state, running_kind, position)
			values ('LEGION-208', 1, 'a', 1, 'Build the widget.', 'running', 'step', 1)`,
		`insert into plan_tasks (issue, generation, task, plan_version, block_text, needs, state)
			values ('LEGION-208', 1, 'b', 1, 'Build the gadget.', '{a}', 'waiting')`,
	} {
		if err := exec(seed); err != nil {
			t.Fatalf("record before the migration: %v", err)
		}
	}
	for _, statement := range []string{
		"update plan_tasks set branch = 'legion/LEGION-208'",
		"update plan_tasks set join_conflicts = '{b}'",
		"select count(*) from plan_branches",
	} {
		if err := exec(statement); err == nil || !strings.Contains(err.Error(), "does not exist") {
			t.Fatalf("%s before the migration = %v, want the column or the table unknown: the fixture is not the old shape", statement, err)
		}
	}
	queue := func(kind string) error {
		return exec(`insert into outbox (kind, issue, payload, attempts, next_at, last_error)
			values ('` + kind + `', 'LEGION-208', '{}', 0, now(), '')`)
	}
	if err := queue(string(record.OutboxKindTaskBranch)); !refusedBy(err, "23514", "outbox_kind_check") {
		t.Fatalf("queueing a task_branch row before the migration = %v, want the kind constraint to refuse it (23514): it is the row the migration exists for", err)
	}
	// Every kind the check admits before the migration, asked of the schema by queueing each kind
	// the lanes run that a kind check at or below migrations.OutboxKinds can name
	// (laneKindsThroughOutboxKinds), including the three close kinds.
	kinds := laneKindsThroughOutboxKinds()
	var before []string
	for _, kind := range kinds {
		if err := queue(string(kind)); err == nil {
			before = append(before, string(kind))
		}
	}
	for _, kind := range kinds {
		if kind != record.OutboxKindTaskBranch && !slices.Contains(before, string(kind)) {
			t.Fatalf("the check before the migration refuses a %s row, want every kind of the release before admitted: the fixture is not that release's database (admitted: %v)", kind, before)
		}
	}
	// The rows queued to ask the schema go before the migration: gated_steps_publish
	// (20261106041346_gated_steps_publish) and project_controller_publish
	// (20261201022639_project_controller_publish) are each one row per project, so a second row of
	// either after the migration would be refused for its unique index, not for its kind.
	if err := exec("delete from outbox"); err != nil {
		t.Fatalf("clear the rows queued before the migration: %v", err)
	}

	if _, err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate through the task copies: %v", err)
	}
	var tasks []record.PlanTask
	if err := Transact(ctx, store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		plan, err := record.NewStore().Plan(ctx, tx, "LEGION-208", 1)
		if plan != nil {
			tasks = plan.Tasks
		}
		return err
	}); err != nil {
		t.Fatalf("read the plan of LEGION-208 after the migration: %v", err)
	}
	if len(tasks) != 2 {
		t.Fatalf("the plan of LEGION-208 after the migration holds %d tasks, want the 2 the release before wrote", len(tasks))
	}
	for _, task := range tasks {
		if task.Branch != "" || task.BranchOf("LEGION-208") != "legion/LEGION-208" || task.JoinConflicts != nil {
			t.Fatalf("task %s after the migration holds branch %q (works on %q) and join conflicts %#v, want no branch, so legion/LEGION-208, and none:"+
				" no release before gave a task a branch", task.Task, task.Branch, task.BranchOf("LEGION-208"), task.JoinConflicts)
		}
	}
	var conflicts []string
	if err := store.Pool().QueryRow(ctx, `select join_conflicts from plan_tasks
		where issue = 'LEGION-208' and generation = 1 and task = 'b'`).Scan(&conflicts); err != nil || conflicts == nil {
		t.Fatalf("task b's join_conflicts after the migration = %#v, %v; want '{}', not null", conflicts, err)
	}
	for _, kind := range append(before, string(record.OutboxKindTaskBranch)) {
		if err := queue(kind); err != nil {
			t.Errorf("queue a %s row after the migration: %v", kind, err)
		}
	}
	if err := queue("nope"); !refusedForItsKind(err) {
		t.Fatalf("queueing a row of a kind that is none = %v, want the foreign key of the outbox kinds to refuse it (23503)", err)
	}
	const names = `select row(issue, generation, branch, one_task)::text from plan_branches order by issue, generation, branch`
	if got, want := rowsAsText(t, store, names), []string{`(LEGION-208,1,legion/LEGION-208,t)`}; !slices.Equal(got, want) {
		t.Fatalf("the names given after the migration (issue, generation, branch, one_task) = %v, want %v: the issue's branch given to the generation of tasks a and b,"+
			" as to the one task of a plan of one, since task a of the release before worked on it", got, want)
	}
	give := `insert into plan_branches (issue, generation, branch) values ('LEGION-208', 1, 'legion/LEGION-208.b')`
	if err := exec(give); err != nil {
		t.Fatalf("record a name given: %v", err)
	}
	if err := exec(give); !refusedBy(err, "23505", "plan_branches_pkey") {
		t.Fatalf("recording the same name again in one generation = %v, want the key to refuse it (23505)", err)
	}
}

// The way back of 20261202072600, the last paragraph of its header (migrations.WayBack), leaves the
// schema of the release before: each column, constraint, function, index and version recorded of a
// database migrated through every version below this one (schemaShape), so the kind check it writes
// again is the list of 20261201223438_merged_new_work. The store here is migrated through this
// version and never applied any migration above it (migrateThrough, migrations.TaskCopies). On a
// database at this version that holds a queued task_branch row and an issue_branch row, a task
// with its branch and the needs whose join conflicted, and the names its generation gave, the way
// back deletes the task_branch row and keeps the other, writes the kind check again so that it
// refuses task_branch and admits every other kind of laneKindsThroughOutboxKinds, including
// close_read and merge_read on record.LaneDocuments and close_wait_publish on record.LaneBoard,
// drops plan_tasks.branch, plan_tasks.join_conflicts and plan_branches and keeps the task, and
// deletes the version row. The roll forward's Migrate then
// applies the file again over the rows queued meanwhile: the task reads no branch and no
// conflicted join, the generation that holds it has given the issue's branch alone, as to the one
// task of a plan of one, and the outbox queues a task_branch row again.
//
// The control: a way back that writes the kind check again with task_branch still in it, where a
// task_branch row is queued after the way back.
func TestTheTaskCopiesWayBackLeavesTheReleaseBeforesSchemaAndTheMigrationAppliesAgain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := emptyStore(t)
	migrateThrough(t, store, migrations.TaskCopies)
	exec := func(statement string) {
		t.Helper()
		if _, err := store.Pool().Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	for _, seed := range []string{
		`insert into issue_plans (issue, generation, version, source, artifact_id, given_by, given_at)
			values ('LEGION-208', 1, 1, 'owner', 'artifact-208', 'legion-legion-legion-208-architect', now())`,
		`insert into plan_tasks (issue, generation, task, plan_version, block_text, state, running_kind, position, branch, join_conflicts)
			values ('LEGION-208', 1, 'b', 1, 'Build the gadget.', 'running', 'step', 1, 'legion/LEGION-208.b', '{a}')`,
		`insert into plan_branches (issue, generation, branch) values ('LEGION-208', 1, 'legion/LEGION-208'), ('LEGION-208', 1, 'legion/LEGION-208.b')`,
		`insert into outbox (kind, issue, payload, attempts, next_at, last_error)
			values ('task_branch', 'LEGION-208', '{"generation": 1, "task": "b"}', 0, now(), '')`,
		`insert into outbox (kind, issue, payload, attempts, next_at, last_error)
			values ('issue_branch', 'LEGION-208', '{"generation": 1}', 0, now(), '')`,
	} {
		exec(seed)
	}

	exec(wayBackOf(t, migrations.TaskCopies, taskCopiesRelease))
	for _, check := range []struct {
		what, query string
		args        []any
	}{
		{what: "the columns plan_tasks.branch and plan_tasks.join_conflicts", query: `select count(*)::text from information_schema.columns
			where table_schema = current_schema() and table_name = 'plan_tasks' and column_name in ('branch', 'join_conflicts')`},
		{what: "the table plan_branches", query: `select count(*)::text from information_schema.tables
			where table_schema = current_schema() and table_name = 'plan_branches'`},
		{what: "the version row", query: `select count(*)::text from schema_version where version = $1`, args: []any{migrations.TaskCopies}},
	} {
		if got := rowsAsText(t, store, check.query, check.args...); !slices.Equal(got, []string{"0"}) {
			t.Fatalf("%s after the way back = %v, want none", check.what, got)
		}
	}
	// The release before is every migration below the task copies': a migration recorded above
	// them is a later release's, which the store under test, migrated through the task copies
	// alone, never ran.
	released := emptyStore(t)
	migrateThrough(t, released, migrations.TaskCopies-1)
	if got, want := schemaShape(t, store), schemaShape(t, released); !slices.Equal(got, want) {
		extra, missing := shapeDiff(got, want)
		t.Fatalf("the store after the way back is not the store the release before migrated:\nit holds besides: %q\nit lacks: %q", extra, missing)
	}
	const queued = `select kind || ' ' || issue from outbox order by id`
	if got, want := rowsAsText(t, store, queued), []string{"issue_branch LEGION-208"}; !slices.Equal(got, want) {
		t.Fatalf("the queued rows after the way back = %v, want %v: the task_branch row gone, the row of another kind kept", got, want)
	}
	const tasks = `select task || ' ' || block_text from plan_tasks order by task`
	if got, want := rowsAsText(t, store, tasks), []string{"b Build the gadget."}; !slices.Equal(got, want) {
		t.Fatalf("the tasks after the way back = %v, want %v: the task kept", got, want)
	}
	queue := func(kind string) error {
		_, err := store.Pool().Exec(ctx, `insert into outbox (kind, issue, payload, attempts, next_at, last_error)
			values ($1, 'LEGION-208', '{}', 0, now(), '')`, kind)
		return err
	}
	if err := queue(string(record.OutboxKindTaskBranch)); !refusedBy(err, "23514", "outbox_kind_check") {
		t.Fatalf("queueing a task_branch row after the way back = %v, want the kind constraint to refuse it (23514), as the release before's does", err)
	}
	// Every kind of 20261201223438's list: each kind the lanes run but task_branch and those no kind
	// check names (laneKindsThroughOutboxKinds), including the three close kinds.
	for _, kind := range laneKindsThroughOutboxKinds() {
		if kind == record.OutboxKindTaskBranch {
			continue
		}
		if err := queue(string(kind)); err != nil {
			t.Errorf("queue a %s row after the way back: %v, want every kind of 20261201223438's list admitted", kind, err)
		}
	}

	if _, err := store.Migrate(ctx); err != nil {
		t.Fatalf("roll forward after the way back, over a row of each kind: %v", err)
	}
	if got := rowsAsText(t, store, `select count(*)::text from schema_version where version = $1`, migrations.TaskCopies); !slices.Equal(got, []string{"1"}) {
		t.Fatalf("the version row after the roll forward = %v, want it recorded again", got)
	}
	const branches = `select row(task, branch, join_conflicts)::text from plan_tasks order by task`
	if got, want := rowsAsText(t, store, branches), []string{`(b,"",{})`}; !slices.Equal(got, want) {
		t.Fatalf("the tasks after the roll forward (task, branch, join_conflicts) = %v, want %v: the columns again at their defaults", got, want)
	}
	const names = `select row(issue, generation, branch, one_task)::text from plan_branches order by issue, generation, branch`
	if got, want := rowsAsText(t, store, names), []string{`(LEGION-208,1,legion/LEGION-208,t)`}; !slices.Equal(got, want) {
		t.Fatalf("the names given after the roll forward (issue, generation, branch, one_task) = %v, want %v: the table again,"+
			" with the issue's branch given to the generation of task b as to the one task of a plan of one, and no other name", got, want)
	}
	if err := queue(string(record.OutboxKindTaskBranch)); err != nil {
		t.Fatalf("queue a task_branch row after the roll forward: %v", err)
	}
}

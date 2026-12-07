package store

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/store/migrations"
)

// doneByChecksVersion is the version of the migration this file tests, so each test can migrate
// through everything before it whatever lands beside it.
const doneByChecksVersion = 20261201223437

// doneByChecksRelease names the release whose way back the migration's header carries, as a
// failure to read that block names it.
const doneByChecksRelease = "the release that closes an issue when its checks pass"

// doneByChecksWayBack is the migration's way back as its header's last paragraph carries it, cut in
// its two blocks: block A, which runs once for each project with <PROJECT> its key, and block B,
// which runs once after it. Each is one transaction, opened by begin and closed by commit. A block
// of another shape stops the test by name.
func doneByChecksWayBack(t *testing.T) (blockA, blockB string) {
	t.Helper()
	block := wayBackOf(t, doneByChecksVersion, doneByChecksRelease)
	blockA, blockB, found := strings.Cut(block, "\n-- Block B:")
	if !found || !strings.HasPrefix(blockA, "-- Block A:") {
		t.Fatalf("the way back of %s is not block A then block B:\n%s", doneByChecksRelease, block)
	}
	blockB = "-- Block B:" + blockB
	for name, text := range map[string]string{"A": blockA, "B": blockB} {
		lines := strings.Split(strings.TrimSpace(text), "\n")
		if len(lines) < 3 || lines[1] != "begin;" || lines[len(lines)-1] != "commit;" {
			t.Fatalf("block %s of the way back of %s is not one transaction:\n%s", name, doneByChecksRelease, text)
		}
	}
	return blockA, blockB
}

// wayBackConn is a connection of its own to store's database that keeps each notice the server
// sends it, as psql prints them: block A prints its lists as notices.
type wayBackConn struct {
	conn    *pgx.Conn
	notices []string
}

func openWayBackConn(t *testing.T, store *Store) *wayBackConn {
	t.Helper()
	w := &wayBackConn{}
	config := store.Pool().Config().ConnConfig.Copy()
	config.OnNotice = func(_ *pgconn.PgConn, notice *pgconn.Notice) {
		w.notices = append(w.notices, notice.Message)
	}
	conn, err := pgx.ConnectConfig(t.Context(), config)
	if err != nil {
		t.Fatalf("open a connection for the way back: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	w.conn = conn
	return w
}

// run runs block as an operator runs it in psql, with <PROJECT> replaced by project where it is
// block A, and answers the notices it printed. A block that fails leaves its transaction rolled
// back, as psql leaves it once the operator ends the failed transaction.
func (w *wayBackConn) run(t *testing.T, block, project string) ([]string, error) {
	t.Helper()
	w.notices = nil
	_, err := w.conn.Exec(t.Context(), strings.ReplaceAll(block, "<PROJECT>", project))
	if err != nil {
		if _, rollback := w.conn.Exec(t.Context(), "rollback"); rollback != nil {
			t.Fatalf("end the failed way back's transaction: %v", rollback)
		}
	}
	return slices.Clone(w.notices), err
}

// schemaShape is what a daemon reads of a schema: each column with its type, nullability and
// default, each constraint, each function with its definition, each index, and the versions
// recorded, each as one line, sorted.
func schemaShape(t *testing.T, store *Store) []string {
	t.Helper()
	var shape []string
	for _, query := range []string{
		`select 'column ' || table_name || '.' || column_name || ' ' || data_type || ' ' || is_nullable || ' ' || coalesce(column_default, '')
			from information_schema.columns where table_schema = current_schema()`,
		`select 'constraint ' || conrelid::regclass::text || '.' || conname || ' ' || pg_get_constraintdef(oid)
			from pg_constraint where connamespace = current_schema()::regnamespace`,
		// An extension's functions are the server's, not the migrations': the pod's test Postgres
		// puts pgvector in template1, and pg_get_functiondef refuses its aggregates.
		`select 'function ' || p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ') ' || pg_get_functiondef(p.oid)
			from pg_proc p where p.pronamespace = current_schema()::regnamespace
			and not exists (select from pg_depend d where d.classid = 'pg_proc'::regclass and d.objid = p.oid and d.deptype = 'e')`,
		`select 'index ' || indexname || ' ' || indexdef from pg_indexes where schemaname = current_schema()`,
		`select 'version ' || version::text from schema_version`,
	} {
		shape = append(shape, rowsAsText(t, store, query)...)
	}
	slices.Sort(shape)
	return shape
}

// shapeDiff is what got holds besides want and what it lacks of it, so a failure names the lines
// that differ rather than two whole schemas.
func shapeDiff(got, want []string) (extra, missing []string) {
	for _, line := range got {
		if !slices.Contains(want, line) {
			extra = append(extra, line)
		}
	}
	for _, line := range want {
		if !slices.Contains(got, line) {
			missing = append(missing, line)
		}
	}
	return extra, missing
}

// doneByChecksIssue is the insert of one issue as this release writes it: the phase, the status,
// the generation, the tree's generation and the merge it names.
func doneByChecksIssue(key, tree, phase, status string, generation, treeGeneration int) string {
	return fmt.Sprintf(`insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq,
		tree_generation, merge_number, merge_sha, close_wait_since)
		values ('%s', '%s', split_part('%s', '-', 1), '%s', '%s', %d, '%s', '%s', 1, %d, 7, '%s', now())`,
		key, tree, key, key, phase, generation, status, key, treeGeneration, strings.Repeat("7", 40))
}

func execAll(t *testing.T, store *Store, statements ...string) {
	t.Helper()
	for _, statement := range statements {
		if _, err := store.Pool().Exec(t.Context(), statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

// The migration adds the phase verifying and the records the close of an issue on its checks
// reads, and moves no row: on a database of every migration below 20261201223437, every issue the
// upgrade finds, one in each phase but verifying, keeps its phase, its status and its generation.
// After it a write of verifying is taken, and before it refused, and a hold from verifying is
// refused after it as before, since no role works the phase. Each production check it finds reads
// generation 0, which binds no generation, and relook 0. Each issue reads its tree's generation as
// its own generation, none of the wait's columns, no merge snapshot and no start of its working
// copy at its branch (branch_started_generation 0). A delivery it finds starts no working copy
// anywhere.
//
// The negative control is the migration without verifying in issues_phase_check: the write of
// verifying after it is refused, and this test fails at it.
func TestTheMigrationAddsVerifyingAndKeepsEveryRow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := emptyStore(t)
	migrateThrough(t, store, doneByChecksVersion-1)

	status := map[phase.Phase]string{
		phase.Admitted: "todo", phase.AwaitingPerson: "in_progress", phase.AwaitingChildren: "in_progress",
		phase.Planning: "in_progress", phase.Implementing: "in_progress", phase.Testing: "testing",
		phase.Reviewing: "needs_review", phase.Step: "in_progress", phase.Accepting: "needs_review", phase.Retro: "retro",
		phase.Merging: "retro", phase.Done: "done", phase.Held: "in_progress",
	}
	for n, at := range phase.All {
		// phase.All now holds phase.Verifying, the phase this migration adds to issues_phase_check;
		// writing it before the migration is what LEGION-399 below proves the check refuses. The
		// store below this migration has every other phase, so this loop writes each of those and
		// the test writes verifying itself after the migration.
		if at == phase.Verifying {
			continue
		}
		key := fmt.Sprintf("LEGION-%d", 301+n)
		columns, values := "", ""
		switch at {
		case phase.Held:
			columns, values = ", held_from", ", 'implementing'"
		case phase.AwaitingPerson:
			columns, values = ", awaiting_ask", ", 'ask-1'"
		case phase.AwaitingChildren:
			columns = ", children_wait_start, children_wait_task, children_wait_reason, children_wait_since"
			values = ", 'implementing', 'task', 'reason', now()"
		}
		execAll(t, store, fmt.Sprintf(`insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq%s)
			values ('%s', '%s', 'LEGION', '%s', '%s', %d, '%s', 'A', 1%s)`, columns, key, key, key, string(at), n+1, status[at], values))
	}
	execAll(t, store, `insert into production_checks (issue, project, tree, repo, pr_number, merge_sha, opened_at, bound_at)
		values ('LEGION-301', 'LEGION', 'LEGION-301', 'acme/widgets', 12, 'd4e5f6', now(), now() + interval '336 hours')`)
	// A claim and its pending delivery, so the migration's add of pending_task_deliveries.start_at
	// runs over a real row and the read below sees what the upgrade left on it.
	execAll(t, store,
		`insert into claims (token, project, tree, issue, role, generation, session, session_file, state,
			launch_failures, prompt_failures, prompt_retires, uncertain_streak)
			values ('legion-LEGION-301-implementer', 'LEGION', 'LEGION-301', 'LEGION-301', 'implementer', 1, '', '', 'idle', 0, 0, 0, 0)`,
		`insert into pending_task_deliveries (claim_token, delivery_id, task, queued_at)
			values ('legion-LEGION-301-implementer', 'delivery-1', 'a task', now())`)
	const kept = `select row(key, tree, phase, held_from, generation, status)::text from issues order by key`
	before := rowsAsText(t, store, kept)
	verifying := `insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq)
		values ('LEGION-399', 'LEGION-399', 'LEGION', 'merged', 'verifying', 1, 'testing', 'A', 1)`
	if _, err := store.Pool().Exec(ctx, verifying); err == nil || !strings.Contains(err.Error(), "issues_phase_check") {
		t.Fatalf("writing verifying before the migration = %v, want issues_phase_check to refuse it", err)
	}

	if _, err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate through the done-by-checks migration: %v", err)
	}

	if after := rowsAsText(t, store, kept); !reflect.DeepEqual(after, before) {
		t.Fatalf("the issues after the migration = %v, want each as the release before left it: %v", after, before)
	}
	if _, err := store.Pool().Exec(ctx, verifying); err != nil {
		t.Fatalf("write verifying after the migration: %v", err)
	}
	if _, err := store.Pool().Exec(ctx, `update issues set phase = 'held', held_from = 'verifying' where key = 'LEGION-399'`); err == nil ||
		!strings.Contains(err.Error(), "issues_held_from_check") {
		t.Fatalf("holding an issue from verifying = %v, want issues_held_from_check to refuse it: no role works the phase", err)
	}
	if got := rowsAsText(t, store, `select issue || ' ' || generation || ' ' || relook_seq from production_checks`); !reflect.DeepEqual(got, []string{"LEGION-301 0 0"}) {
		t.Fatalf("the production checks after the migration = %v, want the one found at generation 0 and relook 0", got)
	}
	const fresh = `select key || ' ' || (tree_generation = generation)::text || ' ' ||
		num_nulls(merge_number, merge_head, merge_sha, merge_base, merge_repo, merged_at, close_wait_since, close_wait,
			closed_on_checks_at, next_change, next_change_follows, standing_told_at) || ' ' || next_changes || ' ' || merger_completion_owed::text ||
		' ' || branch_started_generation
		from issues where key <> 'LEGION-399' order by key`
	for _, row := range rowsAsText(t, store, fresh) {
		if !strings.HasSuffix(row, " true 12 0 false 0") {
			t.Errorf("issue row %q after the migration, want its tree's generation at its own generation, none of the snapshot's or the wait's columns, no next change, no completion owed and no branch start", row)
		}
	}
	if got := rowsAsText(t, store, `select coalesce(start_at::text, 'null') from pending_task_deliveries`); !reflect.DeepEqual(got, []string{"null"}) {
		t.Fatalf("the delivery's start of its working copy after the migration = %v, want null: no delivery the upgrade finds starts one", got)
	}
}

// An issue an earlier daemon closed stays closed across the migration: a done issue whose
// production check is still open, and one whose production check recorded a fail, keep their
// phase, status and generation, and each check keeps every column it held. The migration queues
// nothing and records no reason of a next change for either.
func TestAReleaseLeavesEachClosedIssueClosed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := emptyStore(t)
	migrateThrough(t, store, doneByChecksVersion-1)
	execAll(t, store,
		`insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq, linger_until, dispatch_status)
			values ('LEGION-501', 'LEGION-501', 'LEGION', 'closed, its check open', 'done', 2, 'done', 'A', 1, now() + interval '1 hour', 'done')`,
		`insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq, dispatch_status)
			values ('LEGION-502', 'LEGION-502', 'LEGION', 'closed, its check failed', 'done', 1, 'done', 'B', 1, 'done')`,
		`insert into production_checks (issue, project, tree, repo, pr_number, merge_sha, opened_at, bound_at, looks)
			values ('LEGION-501', 'LEGION', 'LEGION-501', 'acme/widgets', 51, 'abc', now(), now() + interval '336 hours', 1)`,
		`insert into production_checks (issue, project, tree, repo, pr_number, merge_sha, opened_at, bound_at, looks, closed_at, outcome)
			values ('LEGION-502', 'LEGION', 'LEGION-502', 'acme/widgets', 52, 'def', now(), now() + interval '336 hours', 2, now(), 'defect')`,
	)
	const issues = `select row(key, tree, phase, generation, status, linger_until, held_from, dispatch_status)::text from issues order by key`
	const checks = `select row(issue, project, tree, repo, pr_number, merge_sha, opened_at, bound_at, role, looks, look_open, look_wake_at,
		last_wake_kind, last_wake_detail, last_wake_at, wake_at, last, closed_at, outcome)::text from production_checks order by issue`
	issuesBefore, checksBefore := rowsAsText(t, store, issues), rowsAsText(t, store, checks)

	if _, err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate through the done-by-checks migration: %v", err)
	}

	if got := rowsAsText(t, store, issues); !reflect.DeepEqual(got, issuesBefore) {
		t.Fatalf("the closed issues after the migration = %v, want them as they were: %v", got, issuesBefore)
	}
	if got := rowsAsText(t, store, checks); !reflect.DeepEqual(got, checksBefore) {
		t.Fatalf("the production checks after the migration = %v, want them as they were: %v", got, checksBefore)
	}
	if got := rowsAsText(t, store, `select (select count(*) from outbox)::text || ' ' || (select count(*) from defects)::text`); !reflect.DeepEqual(got, []string{"0 0"}) {
		t.Fatalf("outbox rows and defects after the migration = %v, want none of either", got)
	}
}

// A delivery's design-news item at a root's new generation counts after the migration. A daemon of
// the release before re-admits the root, which raises its generation and leaves tree_generation as
// it was, and a delivery rendered then names the root's new generation. design_news_credits reads
// generation, since this migration leaves the functions as the migrations below it define them, so
// the item counts. The store stops below 20261204000400_tree_run, whose functions read the tree's
// run instead (TestTheTreeRunMigrationReadsTheTreesRun).
func TestADesignNewsItemAtARootsNewGenerationCounts(t *testing.T) {
	t.Parallel()
	store := emptyStore(t)
	migrateThrough(t, store, treeRunVersion-1)
	execAll(t, store, doneByChecksIssue("ACME-1", "ACME-1", "admitted", "todo", 1, 1))
	// The release before re-admits the root: its generation rises and tree_generation stays where
	// the migration left it.
	execAll(t, store, `update issues set generation = generation + 1 where key = 'ACME-1'`)
	carried := `{"items": [{"issue": "ACME-1", "audience": "architect", "step": "spec", "from": null, "to": 2, "generation": 2, "tree_generation": 2}]}`
	counted := rowsAsText(t, store, fmt.Sprintf(`select issue || ' ' || audience from design_news_credits('%s'::jsonb)`, carried))
	if !reflect.DeepEqual(counted, []string{"ACME-1 architect"}) {
		t.Fatalf("the credits of the item at the root's new generation = %v, want it counted: design_news_credits reads generation, which the release before raised", counted)
	}
}

// doneByChecksRow is the insert of one outbox row of kind on issue, due now, that carries payload.
func doneByChecksRow(kind, issue, payload string) string {
	return fmt.Sprintf(`insert into outbox (kind, issue, payload, attempts, next_at, last_error)
		values ('%s', '%s', '%s', 0, now(), '')`, kind, issue, payload)
}

// seedTheWait is a store migrated to this release, holding what block A acts on for project: a
// root in verifying at generation 3 whose tree's generation is 2, since a next change raised its
// own, with an open defect and a withdrawn one, a child at work, the outbox rows of the kinds and
// fields the release before cannot decode, and a suspension, a release and a workspace check of the
// child that name the tree's generation 2. Its notices are one of each kind of the close on checks
// this release writes, in each outbox kind that carries it: the architect's notice of each,
// next-change-count's controller notice too, and closed-check-failed, the controller's alone. It
// queues no branch-refused notice, which the way back of 20261202160500_branch_refusals deletes
// before block A runs in these tests (TestTheWayBackOfDoneByChecks queues one after it).
func seedTheWait(t *testing.T, store *Store, project string) {
	t.Helper()
	root, child := project+"-1", project+"-2"
	row := doneByChecksRow
	notice := func(kind, noticeKind string) string {
		return row(kind, root, fmt.Sprintf(`{"kind": "%s"}`, noticeKind))
	}
	execAll(t, store,
		doneByChecksIssue(root, root, "verifying", "testing", 3, 2),
		doneByChecksIssue(child, root, "implementing", "in_progress", 1, 1),
		fmt.Sprintf(`insert into defects (issue, generation, kind, text, role, head, reported_at)
			values ('%s', 3, 'defect', 'the open defect', 'merger', '%s', now())`, root, strings.Repeat("b", 40)),
		fmt.Sprintf(`insert into defects (issue, generation, kind, text, role, head, reported_at, withdrawn_at, withdraw_reason)
			values ('%s', 3, 'defect', 'the withdrawn defect', 'merger', '%s', now(), now(), 'same as the open one')`, root, strings.Repeat("b", 40)),
		row("close_read", root, `{"generation": 3}`),
		row("close_wait_publish", root, `{"generation": 3}`),
		notice("notice", "close-waits"),
		notice("notice", "check-failed"),
		notice("notice", "check-unknown"),
		notice("notice", "defect-reported"),
		notice("notice", "next-change"),
		notice("notice", "close-wait-no-result"),
		notice("notice", "close-wait-standing"),
		notice("notice", "checks-unapproved"),
		notice("notice", "next-change-count"),
		notice("controller_notice", "next-change-count"),
		notice("notice", "next-change-workspace"),
		notice("controller_notice", "closed-check-failed"),
		notice("notice", "worker-died"),
		row("issue_branch", root, `{"generation": 3, "from": {"base": "main", "mergedHead": "`+strings.Repeat("c", 40)+`"}}`),
		row("issue_branch", child, `{"generation": 1}`),
		row("supervise", root, `{"op": "start", "tree": "`+root+`", "role": "planner", "generation": 3, "startAt": {"bookmark": "legion/`+root+`", "base": "main"}}`),
		row("supervise", child, `{"op": "start", "tree": "`+root+`", "role": "implementer", "generation": 1}`),
		row("issue_suspend", child, `{"tree": "`+root+`", "generation": 1, "treeGeneration": 2}`),
		row("issue_release", child, `{"tree": "`+root+`", "generation": 1, "treeGeneration": 2}`),
		row("issue_bundle", child, `{"tree": "`+root+`", "generation": 1, "treeGeneration": 2, "role": "implementer"}`),
	)
}

// The way back of the release that closes an issue when its checks pass, run as its header carries it:
// block A for the one project, then block B. Block A prints the list a person keeps, the issue that
// stood in verifying and its open defect, moves that issue to merging with status retro, and deletes
// the rows the release before cannot decode and keeps every other. Twenty migrations stand above
// this one. The test migrates the store through 20261207001429_production_check_of_each_merge,
// so it holds all of them, and their ways back run first, newest first: the production
// check of each merge's, 20261205212853_claim_launch_failure_times', which takes its keys
// off the queued supervise starts and notices and drops its columns of claims, issues
// and plan_tasks, 20261205174728_release_cyber_policy_holds', which deletes only its
// version row, 20261205154717_claim_starting_since's, which drops claims.starting_since,
// 20261204085751_cap_prompt's, which deletes that kind's row of outbox_kinds before the outbox
// kinds' way back drops the table, 20261204000500_stacked_merge_snapshots', which deletes
// only its version row, 20261204000400_tree_run's, which gives each pod row of the outbox
// its root's generation, 3, those of the four below it, 20261204000300_delivery_branch's,
// 20261204000201_waited_starts', 20261204000200_step_wait's and 20261204000100_task_held's,
// which take their keys off the queued supervise starts and drop their columns of plan_tasks
// and pending_task_deliveries, 20261203110224_claim_session_agent's, which takes the key
// agent off queued supervise rows and drops claims.session_agent and claim_agent_from_steps,
// 20261203085337_phase_step_key's, which writes the key (issue, role) of phases again, the outbox
// kinds' 20261203030347, which replaced outbox_kind_check with a foreign key and writes the check
// again from its table, 20261203030000_merged_into_issue_base's, 20261202160500_branch_refusals'
// and 20261202072700_pull_requests_by_task's, which write no check, the task copies',
// which wrote the check last (runTheWaysBackFromTheTreeRunThroughTheTaskCopies),
// and 20261201223438_merged_new_work's, which changes this migration's table of
// defects. 20261205224500_pod_releases_issue_suspending carries no way back: a rollback leaves
// its index and its version row standing, and the release before reads and writes pod_releases
// the same with the index in place. Block B then leaves the store exactly as the store of
// every migration below this one with that index beside it, which is the store the release
// before boots on: each column, constraint, function, index and version recorded. That includes
// 20261201022639's outbox check, with project_controller_publish among its kinds. A difference
// shows what the block leaves of this migration or what it takes from the earlier store.
//
// Block A also deletes each branch-refused notice, which this release writes and the release before
// does not decode. The way back of 20261202160500_branch_refusals deletes them too, but a rollback
// to a release that holds that migration does not run that way back. So the test queues a
// branch-refused notice and controller notice after that way back ran, and block A deletes both.
//
// The negative control is block B without its drop of pending_task_deliveries.start_at: the store
// then holds that column, which the store it is compared with lacks. Block A without
// branch-refused among its notice kinds leaves the two branch-refused rows, and the test fails at
// the outbox after block A.
func TestTheWayBackOfDoneByChecks(t *testing.T) {
	t.Parallel()
	store := emptyStore(t)
	migrateThrough(t, store, checkOfEachMergeVersion)
	seedTheWait(t, store, "ACME")
	blockA, blockB := doneByChecksWayBack(t)
	conn := openWayBackConn(t, store)
	if _, err := conn.run(t, wayBackOf(t, checkOfEachMergeVersion, "production check of each merge"), ""); err != nil {
		t.Fatalf("run the way back of the production check of each merge: %v", err)
	}
	if _, err := conn.run(t, wayBackOf(t, claimLaunchFailureTimesVersion, claimLaunchFailureTimesRelease), ""); err != nil {
		t.Fatalf("run the way back of %s, which runs before this one: %v", claimLaunchFailureTimesRelease, err)
	}
	runTheReleaseHoldsWayBack(t, conn)
	if _, err := conn.run(t, wayBackOf(t, claimStartingSinceVersion, claimStartingSinceRelease), ""); err != nil {
		t.Fatalf("run the way back of %s, which runs before this one: %v", claimStartingSinceRelease, err)
	}
	if _, err := conn.run(t, wayBackOf(t, capPromptVersion, capPromptRelease), ""); err != nil {
		t.Fatalf("run the way back of %s, which runs before this one: %v", capPromptRelease, err)
	}
	runTheStackedMergeSnapshotsWayBack(t, conn)
	runTheWaysBackFromTheTreeRunThroughTheTaskCopies(t, conn)
	if _, err := conn.run(t, wayBackOf(t, mergedNewWorkVersion, mergedNewWorkRelease), ""); err != nil {
		t.Fatalf("run the way back of %s, which runs before this one: %v", mergedNewWorkRelease, err)
	}
	execAll(t, store,
		doneByChecksRow("notice", "ACME-1", `{"kind": "branch-refused", "role": "architect", "reason": "GitHub refused the move of legion/ACME-1"}`),
		doneByChecksRow("controller_notice", "ACME-1", `{"kind": "branch-refused", "reason": "GitHub refused the move of legion/ACME-1"}`),
	)

	notices, err := conn.run(t, blockA, "ACME")
	if err != nil {
		t.Fatalf("run block A for ACME: %v", err)
	}
	if len(notices) != 2 || !strings.Contains(notices[0], `"key":"ACME-1"`) || !strings.Contains(notices[1], `"text":"the open defect"`) ||
		strings.Contains(notices[1], "the withdrawn defect") {
		t.Fatalf("block A printed %q, want the issue in verifying and then its open defect alone", notices)
	}
	if got := rowsAsText(t, store, `select key || ' ' || phase || ' ' || status from issues order by key`); !reflect.DeepEqual(got, []string{
		"ACME-1 merging retro", "ACME-2 implementing in_progress",
	}) {
		t.Fatalf("the issues after block A = %v, want the root in merging with status retro and the child as it was", got)
	}
	if got := rowsAsText(t, store, `select kind || ' ' || issue || ' ' || coalesce(payload->>'kind', '') || coalesce(payload->>'treeGeneration', '')
		from outbox order by id`); !reflect.DeepEqual(got, []string{
		"notice ACME-1 worker-died", "issue_branch ACME-2 ", "supervise ACME-2 ",
		"issue_suspend ACME-2 3", "issue_release ACME-2 3", "issue_bundle ACME-2 3",
	}) {
		t.Fatalf("the outbox after block A = %v, want the rows of the release before alone, each of the child's pod rows at its root's generation", got)
	}

	if _, err := conn.run(t, blockB, ""); err != nil {
		t.Fatalf("run block B: %v", err)
	}

	before := emptyStore(t)
	migrateThrough(t, before, doneByChecksVersion-1)
	all, err := migrations.All()
	if err != nil {
		t.Fatalf("read the embedded migrations: %v", err)
	}
	for _, migration := range all {
		if migration.Version != podReleasesIssueSuspendingVersion {
			continue
		}
		if _, err := before.apply(t.Context(), migration); err != nil {
			t.Fatalf("apply %s, which carries no way back: %v", migration.Name, err)
		}
	}
	if got, want := schemaShape(t, store), schemaShape(t, before); !reflect.DeepEqual(got, want) {
		extra, missing := shapeDiff(got, want)
		t.Fatalf("the store after the way back is not the store of every migration below 20261201223437 with %d's index:\nit holds besides: %q\nit lacks: %q", podReleasesIssueSuspendingVersion, extra, missing)
	}
}

// Block A runs once for each project in any order, and block B after the last. Each project
// rolled back first moves its own issue in verifying to merging and prints its own list, and leaves
// the other project's alone. Block B, run while another project's issue still stands in verifying,
// refuses with the words that say what to do, and changes nothing: the table of defects, the
// columns and the migration's version all stand, and the
// other project's issue still stands in verifying. Once that project's block A ran, block B runs.
//
// The negative control is block B without its refusal: run first, it fails on outbox_kind_check
// instead, with no words for the operator, and this test fails at the words it wants.
func TestTheWayBackRunsForEachProjectInAnyOrder(t *testing.T) {
	t.Parallel()
	blockA, blockB := doneByChecksWayBack(t)
	// The store holds every migration, fourteen of them above the outbox kinds, and seeded
	// runs the ways back of eleven of those first, newest first, as a rollback past them
	// runs them: 20261205212853_claim_launch_failure_times', which takes its keys off
	// the queued supervise starts and notices and drops its columns of claims, issues and
	// plan_tasks, 20261205174728_release_cyber_policy_holds', which deletes only its version
	// row, 20261205154717_claim_starting_since's, which drops claims.starting_since,
	// 20261204000500_stacked_merge_snapshots', which deletes only its version row,
	// 20261204000400_tree_run's, which gives each pod row of the outbox its root's generation,
	// those of the four below it, 20261204000300_delivery_branch's, 20261204000201_waited_starts',
	// 20261204000200_step_wait's and 20261204000100_task_held's, which take their keys off the
	// queued supervise starts and drop their columns of plan_tasks and pending_task_deliveries,
	// 20261203110224_claim_session_agent's, which drops claims.session_agent and its function, and
	// 20261203085337_phase_step_key's, which writes the key (issue, role) of phases again. Seeded
	// runs neither the production check of each merge's, which touches only its own version
	// row, production_checks and queued check_bound rows, nor 20261204085751_cap_prompt's, and
	// 20261205224500_pod_releases_issue_suspending carries none. This test compares the store only
	// with itself before block B.
	seeded := func(t *testing.T) (*Store, *wayBackConn) {
		store := migratedStore(t)
		seedTheWait(t, store, "ACME")
		seedTheWait(t, store, "OTHER")
		conn := openWayBackConn(t, store)
		if _, err := conn.run(t, wayBackOf(t, claimLaunchFailureTimesVersion, claimLaunchFailureTimesRelease), ""); err != nil {
			t.Fatalf("run the way back of %s, which runs first of them: %v", claimLaunchFailureTimesRelease, err)
		}
		runTheReleaseHoldsWayBack(t, conn)
		if _, err := conn.run(t, wayBackOf(t, claimStartingSinceVersion, claimStartingSinceRelease), ""); err != nil {
			t.Fatalf("run the way back of %s, which runs before this one: %v", claimStartingSinceRelease, err)
		}
		runTheStackedMergeSnapshotsWayBack(t, conn)
		runTheWaysBackFromTheTreeRunThroughTheTaskCopies(t, conn)
		if _, err := conn.run(t, wayBackOf(t, mergedNewWorkVersion, mergedNewWorkRelease), ""); err != nil {
			t.Fatalf("run the way back of %s, which runs before this one: %v", mergedNewWorkRelease, err)
		}
		return store, conn
	}
	phases := func(t *testing.T, store *Store) []string {
		return rowsAsText(t, store, `select key || ' ' || phase from issues where key like '%-1' order by key`)
	}

	t.Run("the second project first", func(t *testing.T) {
		store, conn := seeded(t)
		for _, step := range []struct {
			project string
			other   string
			want    []string
		}{
			{"OTHER", "ACME-1", []string{"ACME-1 verifying", "OTHER-1 merging"}},
			{"ACME", "OTHER-1", []string{"ACME-1 merging", "OTHER-1 merging"}},
		} {
			notices, err := conn.run(t, blockA, step.project)
			if err != nil {
				t.Fatalf("run block A for %s: %v", step.project, err)
			}
			if len(notices) != 2 || !strings.Contains(notices[0], `"key":"`+step.project+`-1"`) || !strings.Contains(notices[1], `"issue":"`+step.project+`-1"`) {
				t.Fatalf("block A for %s printed %q, want that project's issue in verifying and its open defect", step.project, notices)
			}
			if strings.Contains(strings.Join(notices, "\n"), step.other) {
				t.Fatalf("block A for %s printed %q, which names the other project's issue", step.project, notices)
			}
			if got := phases(t, store); !reflect.DeepEqual(got, step.want) {
				t.Fatalf("the roots after block A for %s = %v, want %v", step.project, got, step.want)
			}
		}
		if _, err := conn.run(t, blockB, ""); err != nil {
			t.Fatalf("run block B after block A ran for both projects: %v", err)
		}
		if got := timesRecorded(t, store, doneByChecksVersion); got != 0 {
			t.Fatalf("the migration's version rows after block B = %d, want none, so the roll forward applies it again", got)
		}
	})

	t.Run("block B before the second project's block A", func(t *testing.T) {
		store, conn := seeded(t)
		if _, err := conn.run(t, blockA, "ACME"); err != nil {
			t.Fatalf("run block A for ACME: %v", err)
		}
		before := schemaShape(t, store)
		_, err := conn.run(t, blockB, "")
		var refusal *pgconn.PgError
		if !errors.As(err, &refusal) || refusal.Message != "an issue still stands in verifying: run block A for its project first" {
			t.Fatalf("block B while OTHER-1 stands in verifying = %v, want its refusal, which says to run block A for that project first", err)
		}
		if after := schemaShape(t, store); !reflect.DeepEqual(after, before) {
			t.Fatalf("the refused block B changed the schema")
		}
		if got := phases(t, store); !reflect.DeepEqual(got, []string{"ACME-1 merging", "OTHER-1 verifying"}) {
			t.Fatalf("the roots after the refused block B = %v, want OTHER-1 still in verifying", got)
		}
		if _, err := conn.run(t, blockA, "OTHER"); err != nil {
			t.Fatalf("run block A for OTHER: %v", err)
		}
		if _, err := conn.run(t, blockB, ""); err != nil {
			t.Fatalf("run block B once block A ran for OTHER: %v", err)
		}
		// Block A run again after block B reads no table and no column it dropped.
		if notices, err := conn.run(t, blockA, "ACME"); err != nil || len(notices) != 0 {
			t.Fatalf("block A again after block B = %q, %v, want nothing printed and no failure", notices, err)
		}
	})
}

// A database of every migration below 20261201223437, upgraded with this release, ends at the
// schema a fresh database of this release holds: each column, constraint, function, index and
// version recorded. The migrations it lacks are this one and the twenty above it,
// merged_new_work, task_copies, pull_requests_by_task, branch_refusals, merged_into_issue_base,
// the outbox kinds', 20261203085337_phase_step_key, 20261203110224_claim_session_agent, the held
// task's 20261204000100_task_held, the step wait's 20261204000200_step_wait, the waited starts'
// 20261204000201_waited_starts, the delivery branch's 20261204000300_delivery_branch,
// 20261204000400_tree_run, 20261204000500_stacked_merge_snapshots, the cap prompt's
// 20261204085751_cap_prompt, the starting time's 20261205154717_claim_starting_since, the release
// holds' 20261205174728_release_cyber_policy_holds, the claim launch failure times'
// 20261205212853_claim_launch_failure_times, the stranded report's index
// 20261205224500_pod_releases_issue_suspending and the production check of each merge's
// 20261207001429_production_check_of_each_merge, with any later one, and the upgrade applies them
// in version order, as a fresh database does. A database of every migration below
// 20261202072600_task_copies is compared in migration_20261202072600_test.go,
// migration_20261202072700_test.go builds a database through the version below
// 20261202072700_pull_requests_by_task and migrates it, a database that lacks the outbox kinds
// alone, as their way back leaves one, is rolled forward and compared with the store migrated
// through them in migration_20261203030347_test.go, and migration_20261204000100_test.go,
// migration_20261204000200_test.go, migration_20261204000201_test.go,
// migration_20261204000300_test.go, migration_20261205154717_test.go and
// migration_20261205212853_test.go build databases through the versions below
// 20261204000100_task_held, 20261204000200_step_wait, 20261204000201_waited_starts,
// 20261204000300_delivery_branch, 20261205154717_claim_starting_since and
// 20261205212853_claim_launch_failure_times and migrate them.
func TestADatabaseMainMigratedEndsAtTheSchemaOfAFreshDatabase(t *testing.T) {
	t.Parallel()
	fresh := migratedStore(t)
	upgraded := emptyStore(t)
	migrateThrough(t, upgraded, doneByChecksVersion-1)
	if _, err := upgraded.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade the database of every migration below 20261201223437: %v", err)
	}
	if got, want := schemaShape(t, upgraded), schemaShape(t, fresh); !reflect.DeepEqual(got, want) {
		extra, missing := shapeDiff(got, want)
		t.Fatalf("the database of every migration below 20261201223437, upgraded, is not a fresh database of this release:\nit holds besides: %q\nit lacks: %q", extra, missing)
	}
}

// A kind list that leaves out the kind of a waiting row fails its migration. A database migrated
// through 20261201022640 can hold a waiting retro_bound row (added by 20261126164240 and
// kept by 20261129041016 and 20261201022639), and ADD CONSTRAINT … CHECK validates every row the
// table holds, so this migration's list, which it writes whole, must name that kind. A copy of the
// migration with retro_bound cut from its list, which this test crafts and never ships, fails
// Migrate over that row with SQLSTATE 23514 on outbox_kind_check and records no version. Two
// controls hold the cause to the waiting row's kind: the migration as it ships applies over the
// same row and keeps it, and the cut copy applies over the same database without the row.
func TestAKindListWithoutTheKindOfAWaitingRowFailsItsMigration(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	all, err := migrations.All()
	if err != nil {
		t.Fatalf("read the embedded migrations: %v", err)
	}
	index := slices.IndexFunc(all, func(migration migrations.Migration) bool { return migration.Version == doneByChecksVersion })
	if index < 0 {
		t.Fatalf("no embedded migration is %d", doneByChecksVersion)
	}
	// The kind as the migration's list names it, followed by project_controller_publish at the end
	// of its line. Block B of the header names the two last, before the parenthesis that closes its
	// list, so the cut can reach the migration's list alone.
	const named = "'retro_bound', 'project_controller_publish',\n"
	if count := strings.Count(all[index].SQL, named); count != 1 {
		t.Fatalf("the migration holds %q %d times, want once, in its kind list", named, count)
	}
	for _, tc := range []struct {
		name         string
		cut, waiting bool
	}{
		{"the list as it ships, over a waiting retro_bound row", false, true},
		{"the list without retro_bound, over no such row", true, false},
		{"the list without retro_bound, over a waiting retro_bound row", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := emptyStore(t)
			migrateThrough(t, store, doneByChecksVersion-1)
			if tc.waiting {
				if err := queueRowOfKind(store, "retro_bound"); err != nil {
					t.Fatalf("queue the waiting retro_bound row: %v", err)
				}
			}
			// The set ends at this migration, so no migration above it reaches the rows read below.
			set := slices.Clone(all[:index+1])
			if tc.cut {
				set[index].SQL = strings.Replace(set[index].SQL, named, "'project_controller_publish',\n", 1)
			}
			_, err := store.migrate(ctx, set)
			recorded := timesRecorded(t, store, doneByChecksVersion)
			if !tc.cut || !tc.waiting {
				if err != nil {
					t.Fatalf("migrate = %v, want the migration applied", err)
				}
				if recorded != 1 {
					t.Fatalf("the migration's version rows = %d, want one", recorded)
				}
				want := "0"
				if tc.waiting {
					want = "1"
				}
				if got := rowsAsText(t, store, `select count(*)::text from outbox where kind = 'retro_bound'`); !reflect.DeepEqual(got, []string{want}) {
					t.Fatalf("the retro_bound rows after the migration = %v, want the %s the database held", got, want)
				}
				return
			}
			var refused *pgconn.PgError
			if !errors.As(err, &refused) || refused.Code != "23514" || refused.ConstraintName != "outbox_kind_check" {
				t.Fatalf("migrate = %v, want SQLSTATE 23514 on outbox_kind_check: the list leaves out the waiting row's kind", err)
			}
			if recorded != 0 {
				t.Fatalf("the migration's version rows after the refused migration = %d, want none", recorded)
			}
			t.Logf("the list without retro_bound is refused over the waiting row: %v", err)
		})
	}
}

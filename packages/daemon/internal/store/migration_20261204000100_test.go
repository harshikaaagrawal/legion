package store

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// taskHeldVersion is the version of the migration this file tests, so the test can migrate through
// everything before it whatever lands beside it.
const taskHeldVersion = 20261204000100

// taskHeldRelease names the release whose way back the migration's header carries, as a failure to
// read that block names it.
const taskHeldRelease = "the release that holds a task where it stands"

// taskHeldAddedFields are the fields the release of this migration added to the outbox payloads
// the release before decodes: the plan task a start starts the step of
// (record.SuperviseRequest.PlanTask).
var taskHeldAddedFields = []string{"PlanTask"}

// decodeWithout decodes payload strictly (record.DecodeOutboxPayload's DisallowUnknownFields) into
// shape's type without the fields added: the type as a release before the one that added them
// decodes it.
func decodeWithout(payload []byte, shape any, added []string) error {
	of := reflect.TypeOf(shape)
	var fields []reflect.StructField
	for i := range of.NumField() {
		if field := of.Field(i); !slices.Contains(added, field.Name) {
			fields = append(fields, field)
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	return decoder.Decode(reflect.New(reflect.StructOf(fields)).Interface())
}

// keptAllBut fails the test unless payload, what the way back left of a row queued with queued,
// holds every key of queued but keys, each with the value it was queued with. what names the row
// in the failure.
func keptAllBut(t *testing.T, what, queued string, payload []byte, keys ...string) {
	t.Helper()
	var before, after map[string]any
	if err := json.Unmarshal([]byte(queued), &before); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(payload, &after); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		delete(before, key)
	}
	if !maps.EqualFunc(before, after, func(a, b any) bool { return reflect.DeepEqual(a, b) }) {
		t.Fatalf("%s after the way back = %v, want %v: %v taken off and every other key kept", what, after, before, keys)
	}
}

// 20261204000100 lets a task be held where it stands, for the reason of its hold, and keeps the
// start of a task that the open Dispatch children of its issue hold on the task's own row. The
// database is one the release before wrote, migrated through every version below this one (the
// newest of them 20261203110224_claim_session_agent), with its issues and plans written
// in that release's columns by plain SQL: hold_reason is unknown before the migration, which is
// what shows the fixture is the old shape. The running task of an issue held at the upgrade reads
// held with the issue's hold reason, so the hold is one fact of the task: a hold for a failed claim
// (no reason, NULL on the issue), an escalated hold and a hold for the issue's children alike, each
// at its place and with its counts. A task of another generation, the task of an issue that is not
// held, and the stopped task of an issue held because its task was stopped keep their state. No
// task holds a start after the upgrade: LEGION-213, which waits on its children at the upgrade, keeps
// its wait on the issue alone, where the release before wrote it. The store refuses a hold reason on
// a task that is not held, a reason that holds no task, a state that is none, a held start of a
// phase no child holds, and a task or a reason of a held start beside no start. It adds
// pending_task_deliveries.plan_task, unknown before it: the pending task of LEGION-211's
// implementer, which the release before wrote in its own columns, reads empty there, not null,
// and the store reads that claim with the task the release before wrote and no plan task; and the
// release before's write of a pending task, which names no plan_task, writes the tester's after
// it, which the store reads with no plan task too. The way back the migration's header gives
// writes each held task running again with no reason and drops the column of the hold's reason and
// the three of a task's held start, after LEGION-213's task held a start, and leaves the issue's
// one wait as it stood: LEGION-213 reads the wait the release before wrote. It takes planTask off
// each queued start that names its plan task, of every project that shares the database, and
// leaves every other key and a start that names none as they stood, so the release before's strict
// decode reads each start, and it drops pending_task_deliveries.plan_task. Migrate then holds the
// task of each held issue again, no task holds a start, and the plan task's column stands again.
// The way back runs again with no error, as each project's session of a rollback runs it: where
// the columns are gone, and where plan_tasks is gone, which the way back of 20261117034837 drops.
//
// The fault it catches is an upgrade that leaves the running task of a held issue running (its
// control: the migration without its update, where the task of each held issue reads running), a
// way back that leaves a column of a task's held start standing (its control: the way back without
// the drop of those columns, where a write of children_wait_start after it finds the column), a way
// back that leaves planTask on a queued start (its control: the way back without its update of the
// outbox, where the release before's decode of that start refuses the key), a plan task's column
// that a pending task the release before wrote reads as null (its control: the column added with no
// default and no not null, where the plan_task of LEGION-211's implementer reads null), and one the
// release before's write of a pending task cannot fill (its control: the column's default dropped
// once it is added, where that write of the tester's is refused with 23502).
func TestMigrationTaskHeldHoldsTheTaskOfEachHeldIssue(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := emptyStore(t)
	migrateThrough(t, st, taskHeldVersion-1)
	exec := func(sql string, args ...any) error {
		_, err := st.Pool().Exec(ctx, sql, args...)
		return err
	}
	issue := func(key, phase string, generation int, heldFrom, reason any) {
		t.Helper()
		if err := exec(`insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq, held_from, hold_reason)
			values ($1, $1, 'LEGION', 'root', $2, $3, 'in_progress', 'A', 1, $4, $5)`, key, phase, generation, heldFrom, reason); err != nil {
			t.Fatalf("record %s before the migration: %v", key, err)
		}
	}
	task := func(key string, generation int, state, kind string, position int) {
		t.Helper()
		if err := exec(`insert into issue_plans (issue, generation, version, source, artifact_id, given_by, given_at)
			values ($1, $2, 1, 'owner', 'artifact', 'legion-legion-legion-208-architect', now())`, key, generation); err != nil {
			t.Fatalf("record the plan of %s at generation %d before the migration: %v", key, generation, err)
		}
		if err := exec(`insert into plan_tasks (issue, generation, task, plan_version, block_text, state, running_kind, position, pass)
			values ($1, $2, 'a', 1, 'Build the widget.', $3, $4, $5, 3)`, key, generation, state, kind, position); err != nil {
			t.Fatalf("record task a of %s at generation %d before the migration: %v", key, generation, err)
		}
	}
	issue("LEGION-208", "held", 1, "implementing", "escalated")
	task("LEGION-208", 1, "running", "step", 2)
	issue("LEGION-209", "held", 2, "reviewing", nil)
	task("LEGION-209", 2, "running", "step", 2)
	task("LEGION-209", 1, "running", "step", 2)
	issue("LEGION-210", "held", 1, "implementing", "task-stopped")
	task("LEGION-210", 1, "stopped", "step", 2)
	issue("LEGION-211", "implementing", 1, nil, nil)
	task("LEGION-211", 1, "running", "step", 2)
	issue("LEGION-212", "held", 1, "retro", "children")
	task("LEGION-212", 1, "running", "retro", 0)
	// LEGION-213 waits on its open child LEGION-214 at the upgrade, holding the start of reviewing,
	// its wait on the issue alone, as the release before writes every wait.
	const reason = "the implementer completed implementing, while these Dispatch children of LEGION-213 were open: LEGION-214 (todo)"
	if err := exec(`insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq,
		children_wait_start, children_wait_task, children_wait_reason, children_wait_since, children_wait_children, children_waited_at)
		values ('LEGION-213', 'LEGION-213', 'LEGION', 'root', 'awaiting_children', 1, 'in_progress', 'A', 1,
		'reviewing', 'Review the widget.', $1, '2026-11-29 12:00:00+00', '{LEGION-214}', '2026-11-29 12:00:00+00')`, reason); err != nil {
		t.Fatalf("record LEGION-213 waiting on its children before the migration: %v", err)
	}
	task("LEGION-213", 1, "running", "step", 2)
	const issueWait = `select phase || ' ' || children_wait_start || ' ' || children_wait_task || ' ' || children_wait_reason || ' ' ||
		children_wait_since::text || ' ' || children_wait_children::text || ' ' || children_waited_at::text from issues where key = 'LEGION-213'`
	waitBefore := rowsAsText(t, st, issueWait)
	if len(waitBefore) != 1 || !strings.HasPrefix(waitBefore[0], "awaiting_children reviewing Review the widget.") {
		t.Fatalf("LEGION-213's wait before the migration = %v, want awaiting_children holding reviewing", waitBefore)
	}
	const taskWait = `select children_wait_start || '|' || children_wait_task || '|' || children_wait_reason
		from plan_tasks where issue = 'LEGION-213' and task = 'a'`
	if err := exec("update plan_tasks set hold_reason = ''"); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("update plan_tasks set hold_reason before the migration = %v, want the column unknown: the fixture is not the old shape", err)
	}
	const planTaskWrite = "update pending_task_deliveries set plan_task = ''"
	if err := exec(planTaskWrite); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("a write of pending_task_deliveries.plan_task before the migration = %v, want the column unknown", err)
	}
	// The claims of LEGION-211's implementer and tester, and the implementer's pending task, as the
	// release before writes them. Its write of a pending task (its claim store's putDelivery) names
	// each column of pending_task_deliveries but plan_task, which it does not know; this one names
	// the columns of a task of a run, and the others take their defaults.
	claimed := func(role claim.Role) claim.Token {
		t.Helper()
		token, err := claim.NewToken("legion", "LEGION-211", role)
		if err != nil {
			t.Fatal(err)
		}
		if err := exec(`insert into claims (token, project, tree, issue, role, generation, session, session_file,
			state, launch_failures, prompt_failures, prompt_retires, uncertain_streak)
			values ($1, 'legion', 'LEGION-211', 'LEGION-211', $2, 1, $3, '/session.jsonl', 'idle', 0, 0, 0, 0)`,
			string(token), string(role), "ses-"+string(role)); err != nil {
			t.Fatalf("record the claim of LEGION-211's %s before the migration: %v", role, err)
		}
		return token
	}
	implementer, tester := claimed(claim.RoleImplementer), claimed(claim.RoleTester)
	const releaseBeforeDelivery = `insert into pending_task_deliveries (claim_token, delivery_id, task, phase, generation, entry, queued_at)
		values ($1, $2, $3, $4, 1, $5, now())`
	if err := exec(releaseBeforeDelivery, string(implementer), "outbox:7", "Build the widget.", "implementing", 2); err != nil {
		t.Fatalf("the release before's write of the pending task of LEGION-211's implementer: %v", err)
	}
	type pending struct {
		id, task, planTask string
		phase              phase.Phase
		generation         uint64
		entry              int64
	}
	// pendingOf is the pending task of token's claim as the store reads it (ReadClaim, as a daemon's
	// start reads each claim).
	pendingOf := func(token claim.Token) pending {
		t.Helper()
		held := onlyClaimOf(t, st, token).Pending
		if held == nil {
			t.Fatalf("the store reads the claim %s with no pending task, want the one the release before wrote", token)
		}
		return pending{id: held.ID, task: held.Task, planTask: held.PlanTask, phase: held.Phase, generation: held.Generation, entry: held.Entry}
	}

	if _, err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate through the held task: %v", err)
	}
	const implementersPlanTask = `select coalesce(plan_task, 'null') from pending_task_deliveries where delivery_id = 'outbox:7'`
	if got := rowsAsText(t, st, implementersPlanTask); !slices.Equal(got, []string{""}) {
		t.Errorf("the plan_task of the pending task the release before wrote, after the migration = %q, want '': a task that names no plan task", got)
	}
	if got, want := pendingOf(implementer), (pending{id: "outbox:7", task: "Build the widget.", phase: phase.Implementing, generation: 1, entry: 2}); got != want {
		t.Errorf("the pending task of LEGION-211's implementer after the migration = %+v, want %+v: the task the release before wrote, with no plan task", got, want)
	}
	if err := exec(planTaskWrite); err != nil {
		t.Fatalf("a write of pending_task_deliveries.plan_task after the migration = %v, want the column to stand", err)
	}
	if err := exec(releaseBeforeDelivery, string(tester), "outbox:8", "Test the widget.", "testing", 3); err != nil {
		t.Fatalf("the release before's write of the pending task of LEGION-211's tester after the migration = %v, want it written: the write names no plan_task", err)
	}
	if got, want := pendingOf(tester), (pending{id: "outbox:8", task: "Test the widget.", phase: phase.Testing, generation: 1, entry: 3}); got != want {
		t.Errorf("the pending task the release before wrote for LEGION-211's tester after the migration = %+v, want %+v: the task it wrote, with no plan task", got, want)
	}
	type stands struct {
		state, reason, kind string
		position, pass      int
	}
	read := func(key string, generation int) stands {
		t.Helper()
		var s stands
		if err := st.Pool().QueryRow(ctx, `select state, hold_reason, running_kind, position, pass
			from plan_tasks where issue = $1 and generation = $2 and task = 'a'`, key, generation).Scan(
			&s.state, &s.reason, &s.kind, &s.position, &s.pass); err != nil {
			t.Fatalf("read task a of %s at generation %d: %v", key, generation, err)
		}
		return s
	}
	wants := []struct {
		key        string
		generation int
		want       stands
	}{
		{"LEGION-208", 1, stands{state: "held", reason: "escalated", kind: "step", position: 2, pass: 3}},
		{"LEGION-209", 2, stands{state: "held", reason: "", kind: "step", position: 2, pass: 3}},
		{"LEGION-209", 1, stands{state: "running", kind: "step", position: 2, pass: 3}},
		{"LEGION-210", 1, stands{state: "stopped", kind: "step", position: 2, pass: 3}},
		{"LEGION-211", 1, stands{state: "running", kind: "step", position: 2, pass: 3}},
		{"LEGION-212", 1, stands{state: "held", reason: "children", kind: "retro", position: 0, pass: 3}},
		{"LEGION-213", 1, stands{state: "running", kind: "step", position: 2, pass: 3}},
	}
	for _, w := range wants {
		if got := read(w.key, w.generation); got != w.want {
			t.Errorf("task a of %s at generation %d after the migration = %+v, want %+v", w.key, w.generation, got, w.want)
		}
	}
	if got := rowsAsText(t, st, taskWait); len(got) != 1 || got[0] != "||" {
		t.Fatalf("the held start of LEGION-213's task after the migration = %v, want none: the issue keeps the wait the release before wrote", got)
	}
	if err := exec(`update plan_tasks set children_wait_start = 'reviewing', children_wait_task = 'Review the widget.', children_wait_reason = $1
		where issue = 'LEGION-213'`, reason); err != nil {
		t.Fatalf("hold the start of LEGION-213's task: %v", err)
	}
	for sql, constraint := range map[string]string{
		`update plan_tasks set hold_reason = 'escalated' where issue = 'LEGION-211'`:    "plan_tasks_hold_reason_held_check",
		`update plan_tasks set hold_reason = 'task-stopped' where issue = 'LEGION-208'`: "plan_tasks_hold_reason_check",
		`update plan_tasks set state = 'paused' where issue = 'LEGION-211'`:             "plan_tasks_state_check",
		`update plan_tasks set children_wait_start = 'merging', children_wait_task = 'Merge it.', children_wait_reason = 'a child is open'
			where issue = 'LEGION-211'`: "plan_tasks_children_wait_start_check",
		`update plan_tasks set children_wait_task = 'Review the widget.' where issue = 'LEGION-211'`: "plan_tasks_children_wait_task_check",
		`update plan_tasks set children_wait_reason = 'a child is open' where issue = 'LEGION-211'`:  "plan_tasks_children_wait_reason_check",
	} {
		if err := exec(sql); !refusedBy(err, "23514", constraint) {
			t.Errorf("%s = %v, want the check %s to refuse it (23514)", sql, err, constraint)
		}
	}

	// Three starts this release queued: two name their plan task, one of them a start of another
	// project that shares the database, and one names none.
	starts := []struct{ issue, payload string }{
		{"LEGION-211", `{"op":"start","tree":"LEGION-211","role":"implementer","generation":1,"task":"Build the widget.","planTask":"a"}`},
		{"ACME-7", `{"op":"start","tree":"ACME-7","role":"tester","generation":2,"task":"Test the widget.","planTask":"b"}`},
		{"LEGION-208", `{"op":"start","tree":"LEGION-208","role":"implementer","generation":1,"task":"Build the widget."}`},
	}
	startIDs := make([]int64, len(starts))
	for i, s := range starts {
		err := decodeWithout([]byte(s.payload), record.SuperviseRequest{}, taskHeldAddedFields)
		if names := strings.Contains(s.payload, `"planTask"`); names != (err != nil) || names && !strings.Contains(err.Error(), `unknown field "planTask"`) {
			t.Fatalf("the release before decoding %s's start %s = %v, want the strict decode's refusal of planTask alone", s.issue, s.payload, err)
		}
		if err := st.Pool().QueryRow(ctx, `insert into outbox (kind, issue, payload, attempts, next_at, last_error, lease_token)
			values ('supervise', $1, $2, 0, now(), '', '') returning id`, s.issue, s.payload).Scan(&startIDs[i]); err != nil {
			t.Fatalf("queue %s's start: %v", s.issue, err)
		}
	}

	wayBack := wayBackOf(t, taskHeldVersion, taskHeldRelease)
	for run := 1; run <= 2; run++ {
		if err := exec(wayBack); err != nil {
			t.Fatalf("run %d of the migration's way back: %v", run, err)
		}
	}
	for i, s := range starts {
		var payload []byte
		if err := st.Pool().QueryRow(ctx, `select payload from outbox where id = $1`, startIDs[i]).Scan(&payload); err != nil {
			t.Fatalf("read %s's start after the way back: %v", s.issue, err)
		}
		if err := decodeWithout(payload, record.SuperviseRequest{}, taskHeldAddedFields); err != nil {
			t.Errorf("the release before decoding %s's start after the way back = %v, want it decoded: %s", s.issue, err, payload)
		}
		keptAllBut(t, s.issue+"'s start", s.payload, payload, "planTask")
	}
	for _, w := range wants {
		var state string
		if err := st.Pool().QueryRow(ctx, `select state from plan_tasks where issue = $1 and generation = $2 and task = 'a'`,
			w.key, w.generation).Scan(&state); err != nil {
			t.Fatalf("read task a of %s at generation %d after the way back: %v", w.key, w.generation, err)
		}
		want := w.want.state
		if want == "held" {
			want = "running"
		}
		if state != want {
			t.Errorf("task a of %s at generation %d after the way back = %q, want %q, a state the release before reads", w.key, w.generation, state, want)
		}
	}
	if err := exec(`update plan_tasks set state = 'held' where issue = 'LEGION-211'`); !refusedBy(err, "23514", "plan_tasks_state_check") {
		t.Fatalf("a write of a held task after the way back = %v, want the state check of the release before to refuse it (23514)", err)
	}
	if err := exec(`update plan_tasks set hold_reason = ''`); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("a write of hold_reason after the way back = %v, want the column gone", err)
	}
	for _, column := range []string{"children_wait_start", "children_wait_task", "children_wait_reason"} {
		if err := exec(`update plan_tasks set ` + column + ` = ''`); err == nil || !strings.Contains(err.Error(), "does not exist") {
			t.Fatalf("a write of plan_tasks.%s after the way back = %v, want the column gone", column, err)
		}
	}
	if err := exec(planTaskWrite); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("a write of pending_task_deliveries.plan_task after the way back = %v, want the column gone", err)
	}
	if got := rowsAsText(t, st, issueWait); !slices.Equal(got, waitBefore) {
		t.Fatalf("LEGION-213's wait after the way back = %v, want %v, the issue's one wait as the release before wrote it", got, waitBefore)
	}
	if got := rowsAsText(t, st, `select count(*)::text from schema_version where version = 20261204000100`); len(got) != 1 || got[0] != "0" {
		t.Fatalf("the version row after the way back = %v, want none", got)
	}
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate again after the way back: %v", err)
	}
	if err := exec(planTaskWrite); err != nil {
		t.Fatalf("a write of pending_task_deliveries.plan_task after the roll forward = %v, want the column to stand again", err)
	}
	for _, w := range wants {
		if got := read(w.key, w.generation); got != w.want {
			t.Errorf("task a of %s at generation %d after the roll forward = %+v, want %+v", w.key, w.generation, got, w.want)
		}
	}
	if got := rowsAsText(t, st, taskWait); len(got) != 1 || got[0] != "||" {
		t.Fatalf("the held start of LEGION-213's task after the roll forward = %v, want none", got)
	}

	// The way back of 20261117034837 drops plan_tasks, and a project's session after the first
	// runs this way back again once the table is gone.
	if err := exec(wayBack); err != nil {
		t.Fatalf("run the way back to drop the column again: %v", err)
	}
	if err := exec(`drop table plan_tasks cascade`); err != nil {
		t.Fatalf("drop plan_tasks as the way back of 20261117034837 does: %v", err)
	}
	if err := exec(wayBack); err != nil {
		t.Fatalf("the way back once plan_tasks is gone: %v, want each statement to run with no error", err)
	}
}

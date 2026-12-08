package store

import (
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store/migrations"
)

// signOffWakeVersion is the migration that adds the owed sign-off and the merger's mark of it.
const signOffWakeVersion = 20261206053940

// signOffSeed writes, in SQL, the records an issue's run left before the migration.
type signOffSeed struct {
	t  *testing.T
	st *Store
}

func (s signOffSeed) exec(sql string, args ...any) {
	s.t.Helper()
	if _, err := s.st.Pool().Exec(s.t.Context(), sql, args...); err != nil {
		s.t.Fatalf("%s: %v", sql, err)
	}
}

// issue records key standing in at, at generation, held from heldFrom for reason where it is held.
func (s signOffSeed) issue(key, at string, generation int, heldFrom, reason any) {
	s.t.Helper()
	s.exec(`insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq, held_from, hold_reason)
		values ($1, $1, 'LEGION', 'root', $2, $3, 'in_progress', 'A', 1, $4, $5)`, key, at, generation, heldFrom, reason)
}

// plan gives key at generation the plan of one task, a, that merges and walks roles, standing in
// state (held for holdReason) at the place of kind and position.
func (s signOffSeed) plan(key string, generation int, state, holdReason, kind string, position int, roles ...string) {
	s.t.Helper()
	s.exec(`insert into issue_plans (issue, generation, version, source, artifact_id, given_by, given_at)
		values ($1, $2, 1, 'owner', 'artifact', 'legion-legion-legion-208-architect', now())`, key, generation)
	s.exec(`insert into plan_tasks (issue, generation, task, plan_version, block_text, merges, state, hold_reason, running_kind, position)
		values ($1, $2, 'a', 1, 'Build the widget.', true, $3, $4, $5, $6)`, key, generation, state, holdReason, kind, position)
	for at, role := range roles {
		s.exec(`insert into plan_steps (issue, generation, task, position, role, type) values ($1, $2, 'a', $3, $4, 'review')`,
			key, generation, at+1, role)
	}
}

// start is the row of key's starts of task at kind and place: the latest start's run and moment,
// and the role and generation its record names.
func (s signOffSeed) start(key, task, kind string, place int, run, role string, generation int, at any) {
	s.t.Helper()
	s.exec(`insert into step_starts (issue, task, kind, place, starts, agent, run, started_at, record)
		values ($1, $2, $3, $4, 1, '', $5, $6::timestamptz, jsonb_build_object('role', $7::text, 'generation', $8::bigint))`,
		key, task, kind, place, run, at, role, generation)
}

// entry is role's phases row of key at task and place, whose entry a move from from raised, back
// or forward, and whose task was given at given, the generation the raise stamps.
func (s signOffSeed) entry(key, role, task string, place int, from string, movedBack bool, given int) {
	s.t.Helper()
	s.exec(`insert into phases (issue, role, claim, handoff_commit, rounds, verdict, step_task, step_place, entry, entry_from,
		entry_moved_back, entry_given_entry, entry_given_generation)
		values ($1, $2, '', '', 0, '', $3, $4, 3, $5, $6, 3, $7)`, key, role, task, place, from, movedBack, given)
}

// signOffsOwed is each owed sign-off, "<issue> <generation>", in issue order.
func signOffsOwed(t *testing.T, st *Store) []string {
	t.Helper()
	return rowsAsText(t, st, `select issue || ' ' || sign_off_generation::text from step_starts
		where sign_off_generation is not null and sign_off_unproved is null order by issue`)
}

// signOffsUnproved is each sign-off the backfill could prove neither owed nor used,
// "<issue> <generation>", in issue order.
func signOffsUnproved(t *testing.T, st *Store) []string {
	t.Helper()
	return rowsAsText(t, st, `select issue || ' ' || sign_off_generation::text from step_starts
		where sign_off_unproved is not null and sign_off_unproved <> '' order by issue`)
}

// After a rollback to a release before step_starts, whose roll forward runs again before this
// migration, an issue that release moved from the acceptance into a merge held for children is
// unproved, since that release may have started a merger the store never counted; one it moved
// into the retro is still owed, since a merger's start and the move back to the retro would have
// raised the pass that roll forward reads.
func TestSignOffWakeBackfillsOnlyTheSignOffsTheRecordsEstablish(t *testing.T) {
	t.Parallel()
	st := emptyStore(t)
	migrateThrough(t, st, signOffWakeVersion-1)
	s := signOffSeed{t: t, st: st}
	accepted := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	earlier := accepted.Add(-time.Hour)
	before := []string{"implementer", "acceptance", "reviewer"}

	// Plans whose acceptance is step 2 of 3, or 3 of 3.
	s.issue("LEGION-301", "reviewing", 1, nil, nil)
	s.plan("LEGION-301", 1, "running", "", "step", 3, before...)
	s.start("LEGION-301", "a", "step", 2, "ended", "acceptance", 1, accepted)

	s.issue("LEGION-302", "held", 1, "merging", "children")
	s.plan("LEGION-302", 1, "held", "children", "merge", 0, "implementer", "reviewer", "acceptance")
	s.start("LEGION-302", "a", "step", 3, "ended", "acceptance", 1, accepted)

	s.issue("LEGION-303", "merging", 1, nil, nil)
	s.plan("LEGION-303", 1, "running", "", "merge", 0, before...)
	s.start("LEGION-303", "a", "step", 2, "ended", "acceptance", 1, accepted)
	s.start("LEGION-303", "a", "merge", 0, "open", "merger", 1, accepted)

	s.issue("LEGION-304", "reviewing", 1, nil, nil)
	s.plan("LEGION-304", 1, "running", "", "step", 3, before...)
	s.start("LEGION-304", "a", "step", 2, "ended", "acceptance", 1, accepted)
	s.start("LEGION-304", "a", "merge", 0, "ended", "merger", 1, earlier)
	s.entry("LEGION-304", "reviewer", "a", 3, "merging", true, 1)

	s.issue("LEGION-305", "reviewing", 2, nil, nil)
	s.plan("LEGION-305", 2, "running", "", "step", 3, before...)
	s.start("LEGION-305", "a", "step", 2, "ended", "acceptance", 2, accepted)
	s.start("LEGION-305", "a", "merge", 0, "ended", "merger", 1, accepted)

	s.issue("LEGION-306", "reviewing", 2, nil, nil)
	s.plan("LEGION-306", 2, "running", "", "step", 3, before...)
	s.start("LEGION-306", "a", "step", 2, "ended", "acceptance", 1, accepted)

	s.issue("LEGION-307", "accepting", 1, nil, nil)
	s.plan("LEGION-307", 1, "running", "", "step", 2, before...)
	s.start("LEGION-307", "a", "step", 2, "open", "acceptance", 1, accepted)

	s.issue("LEGION-308", "reviewing", 1, nil, nil)
	s.plan("LEGION-308", 1, "running", "", "step", 3, before...)
	s.start("LEGION-308", "a", "step", 2, "ended", "acceptance", 1, accepted)
	s.start("LEGION-308", "a", "merge", 0, "ended", "merger", 1, accepted)
	s.entry("LEGION-308", "reviewer", "a", 3, "accepting", false, 1)

	s.issue("LEGION-309", "reviewing", 1, nil, nil)
	s.plan("LEGION-309", 1, "running", "", "step", 3, before...)
	s.exec(`update plan_tasks set step_wait = 'agent', step_wait_since = now() where issue = 'LEGION-309'`)
	s.start("LEGION-309", "a", "step", 2, "ended", "acceptance", 1, accepted)
	s.start("LEGION-309", "a", "merge", 0, "ended", "merger", 1, accepted)
	s.entry("LEGION-309", "reviewer", "a", 3, "accepting", false, 1)

	s.issue("LEGION-316", "reviewing", 1, nil, nil)
	s.plan("LEGION-316", 1, "running", "", "step", 2, "implementer", "reviewer")
	s.start("LEGION-316", "a", "step", 2, "ended", "reviewer", 1, accepted)

	s.issue("LEGION-318", "reviewing", 1, nil, nil)
	s.plan("LEGION-318", 1, "running", "", "step", 3, before...)
	s.start("LEGION-318", "a", "step", 2, "ended", "acceptance", 1, accepted)
	s.start("LEGION-318", "a", "merge", 0, "uncounted", "merger", 0, earlier)

	// Runs with no plan rows walk today's line, whose acceptance is step 5 of the task default.
	s.issue("LEGION-310", "retro", 1, nil, nil)
	s.start("LEGION-310", "default", "step", 5, "ended", "acceptance", 1, accepted)

	s.issue("LEGION-311", "held", 1, "retro", "children")
	s.start("LEGION-311", "default", "step", 5, "ended", "acceptance", 1, accepted)

	s.issue("LEGION-312", "held", 1, "retro", nil)
	s.start("LEGION-312", "default", "step", 5, "ended", "acceptance", 1, accepted)
	s.start("LEGION-312", "default", "merge", 0, "ended", "merger", 1, earlier)
	s.entry("LEGION-312", "implementer", "", 0, "accepting", false, 1)

	s.issue("LEGION-313", "retro", 1, nil, nil)
	s.start("LEGION-313", "default", "step", 5, "ended", "acceptance", 1, accepted)
	s.start("LEGION-313", "default", "merge", 0, "ended", "merger", 1, earlier)
	s.entry("LEGION-313", "implementer", "", 0, "merging", true, 1)

	s.issue("LEGION-314", "retro", 1, nil, nil)
	s.start("LEGION-314", "default", "step", 5, "ended", "acceptance", 1, nil)
	s.exec(`update step_starts set starts = 0 where issue = 'LEGION-314'`)

	s.issue("LEGION-315", "merging", 1, nil, nil)
	s.start("LEGION-315", "default", "step", 5, "ended", "acceptance", 1, accepted)
	s.start("LEGION-315", "default", "merge", 0, "open", "merger", 1, accepted)

	s.issue("LEGION-317", "retro", 1, nil, nil)
	s.start("LEGION-317", "default", "step", 5, "ended", "acceptance", 1, earlier)
	s.start("LEGION-317", "default", "merge", 0, "ended", "merger", 1, accepted)
	s.entry("LEGION-317", "implementer", "", 0, "accepting", false, 1)

	s.issue("LEGION-319", "held", 1, "retro", "children")
	s.start("LEGION-319", "default", "step", 5, "ended", "acceptance", 1, accepted)
	s.start("LEGION-319", "default", "merge", 0, "ended", "merger", 1, earlier)
	s.entry("LEGION-319", "implementer", "", 0, "accepting", false, 1)

	s.issue("LEGION-320", "retro", 1, nil, nil)
	s.start("LEGION-320", "default", "step", 5, "ended", "acceptance", 1, accepted)
	s.start("LEGION-320", "default", "merge", 0, "ended", "merger", 1, earlier)
	s.entry("LEGION-320", "implementer", "", 0, "accepting", false, 0)

	s.issue("LEGION-321", "retro", 1, nil, nil)
	s.start("LEGION-321", "default", "step", 5, "ended", "acceptance", 1, accepted)
	s.start("LEGION-321", "default", "merge", 0, "ended", "merger", 1, earlier)
	s.entry("LEGION-321", "implementer", "", 0, "held", false, 1)

	s.issue("LEGION-322", "retro", 1, nil, nil)

	s.issue("LEGION-323", "retro", 1, nil, nil)
	s.start("LEGION-323", "default", "step", 5, "uncounted", "acceptance", 1, accepted)

	// An acceptance row naming another role or none proves no sign-off.
	s.issue("LEGION-324", "retro", 1, nil, nil)
	s.start("LEGION-324", "default", "step", 5, "ended", "reviewer", 1, accepted)

	s.issue("LEGION-325", "retro", 1, nil, nil)
	s.exec(`insert into step_starts (issue, task, kind, place, starts, agent, run, started_at, record)
		values ('LEGION-325', 'default', 'step', 5, 1, '', 'ended', $1, '{"generation": 1}')`, accepted)

	if _, err := st.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := []string{"LEGION-301 1", "LEGION-302 1", "LEGION-305 2", "LEGION-308 1", "LEGION-310 1", "LEGION-311 1",
		"LEGION-312 1", "LEGION-314 1", "LEGION-317 1"}
	if got := signOffsOwed(t, st); !slices.Equal(got, want) {
		t.Fatalf("the backfill owes the sign-offs %v; want %v", got, want)
	}
	unproved := []string{"LEGION-309 1", "LEGION-318 1", "LEGION-319 1", "LEGION-320 1", "LEGION-321 1", "LEGION-322 1", "LEGION-323 1",
		"LEGION-324 1", "LEGION-325 1"}
	if got := signOffsUnproved(t, st); !slices.Equal(got, unproved) {
		t.Fatalf("the backfill could not prove the sign-offs %v; want %v", got, unproved)
	}
	if got := rowsAsText(t, st, `select starts::text || ' ' || run from step_starts where issue = 'LEGION-322'`); !slices.Equal(got, []string{"0 ended"}) {
		t.Fatalf("the backfill wrote the acceptance of LEGION-322 as %v; want one row at the count 0, ended", got)
	}

	t.Run("after a rollback to a release before step_starts", func(t *testing.T) {
		t.Parallel()
		st := emptyStore(t)
		migrateThrough(t, st, signOffWakeVersion-1)
		s := signOffSeed{t: t, st: st}
		for _, key := range []string{"LEGION-331", "LEGION-332"} {
			s.issue(key, "accepting", 1, nil, nil)
			s.start(key, "default", "step", 5, "open", "acceptance", 1, accepted)
		}
		// The rollback keeps its witnesses and re-arms the roll forward of the release that records
		// each step. The earlier release signs both off: LEGION-331 goes on into merging, may start a
		// merger it counts nowhere, and is held there for children; LEGION-332 stands in its retro.
		wayBack, err := migrations.WayBack(20261117064152)
		if err != nil {
			t.Fatal(err)
		}
		execAll(t, st, wayBack,
			`update issues set phase = 'held', held_from = 'merging', hold_reason = 'children' where key = 'LEGION-331'`,
			`update issues set phase = 'retro' where key = 'LEGION-332'`)
		// The roll forward also applies each migration stamped above this one, which the store
		// migrated only below it never held.
		all, err := migrations.All()
		if err != nil {
			t.Fatal(err)
		}
		later := 0
		for _, migration := range all {
			if migration.Version > signOffWakeVersion {
				later++
			}
		}
		if applied, err := st.Migrate(t.Context()); err != nil || applied != 2+later {
			t.Fatalf("the roll forward applied %d migrations, %v; want the roll forward of step_starts, this one and the %d above it", applied, err, later)
		}
		if got := rowsAsText(t, st, `select issue || ' ' || run from step_starts where kind = 'step' order by issue`); !slices.Equal(got,
			[]string{"LEGION-331 ended", "LEGION-332 ended"}) {
			t.Fatalf("the roll forward left the acceptances %v; want both ended, so only this backfill tells them apart", got)
		}
		if got := signOffsOwed(t, st); !slices.Equal(got, []string{"LEGION-332 1"}) {
			t.Fatalf("after the rollback the backfill owes the sign-offs %v; want LEGION-332's alone", got)
		}
		if got := signOffsUnproved(t, st); !slices.Equal(got, []string{"LEGION-331 1"}) {
			t.Fatalf("after the rollback the backfill could not prove the sign-offs %v; want LEGION-331's", got)
		}
	})
}

// The migration marks no claim it finds. Its way back, which an operator runs before a release
// from before it starts, takes the key afterSignOff off every supervise row and leaves every other
// key, so that release, which decodes a payload strictly, decodes the merger's start the workflow
// marked; it clears every claim's mark, every owed sign-off and every one the backfill could not
// prove, which that release would leave standing for the roll forward to read as still waiting;
// and it deletes the migration's version row, so the roll forward runs the file again. A
// supervise row with no such key stays as it is.
// Under the earlier release LEGION-402 is signed off, which it records as it always did, and
// LEGION-401, owed its sign-off at the upgrade, enters merging and is sent back to its retro. The
// roll forward then owes LEGION-402's sign-off and not LEGION-401's, and keeps the claim's other
// columns and the outbox rows as the earlier release left them.
func TestSignOffWakeUpgradeAndWayBack(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := emptyStore(t)
	migrateThrough(t, st, signOffWakeVersion-1)
	s := signOffSeed{t: t, st: st}
	accepted := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	s.issue("LEGION-401", "retro", 1, nil, nil)
	s.start("LEGION-401", "default", "step", 5, "ended", "acceptance", 1, accepted)
	s.issue("LEGION-402", "accepting", 1, nil, nil)
	s.start("LEGION-402", "default", "step", 5, "open", "acceptance", 1, accepted)
	execAll(t, st, `insert into claims (token, project, tree, issue, role, generation, session, session_file, state,
		launch_failures, prompt_failures, prompt_retires, uncertain_streak)
		values ('legion-legion-legion-208-merger', 'legion', 'LEGION-208', 'LEGION-208', 'merger', 1,
		'session', '/session.jsonl', 'queued', 0, 0, 0, 0)`)
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	read := func(query string) bool {
		t.Helper()
		var got bool
		if err := st.Pool().QueryRow(ctx, query).Scan(&got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	if !read(`select sign_off_mark_row is null and sign_off_mark_at is null and sign_off_mark_entry is null from claims`) {
		t.Fatal("the migration marked a claim it found")
	}
	if got := signOffsOwed(t, st); !slices.Equal(got, []string{"LEGION-401 1"}) {
		t.Fatalf("the upgrade owes the sign-offs %v; want LEGION-401's alone", got)
	}
	execAll(t, st, `update claims set sign_off_mark_row = 7, sign_off_mark_at = now(), sign_off_mark_entry = 3`,
		`update step_starts set sign_off_generation = 1, sign_off_unproved = 'a merger start of this generation is recorded'
			where issue = 'LEGION-402'`)
	const (
		marked = `{"op":"start","tree":"LEGION-208","role":"merger","generation":1,"phase":"merging","task":"Merge LEGION-208.","entry":3,"afterSignOff":true}`
		paused = `{"op":"start","tree":"LEGION-208","role":"merger","generation":1,"wakeKind":"pause","pause":4,"afterSignOff":true}`
		plain  = `{"op":"start","tree":"LEGION-208","role":"tester","generation":1,"phase":"testing","task":"Test LEGION-208.","entry":2}`
	)
	execAll(t, st, `insert into outbox (kind, issue, payload, attempts, next_at, last_error) values
		('supervise', 'LEGION-208', '`+marked+`', 0, now(), ''),
		('supervise', 'LEGION-208', '`+paused+`', 0, now(), ''),
		('supervise', 'LEGION-208', '`+plain+`', 0, now(), '')`)
	for _, payload := range []string{marked, paused} {
		if err := decodeWithout([]byte(payload), record.SuperviseRequest{}, []string{"AfterSignOff"}); err == nil {
			t.Fatalf("the release before decoded %s; the way back has nothing to undo", payload)
		}
	}
	wayBack, err := migrations.WayBack(signOffWakeVersion)
	if err != nil {
		t.Fatal(err)
	}
	execAll(t, st, wayBack)
	rows, err := st.Pool().Query(ctx, `select payload from outbox where kind = 'supervise' order by id`)
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		t.Fatal(err)
	}
	if len(payloads) != 3 {
		t.Fatalf("the way back left %d supervise rows, want the 3 it found", len(payloads))
	}
	keptAllBut(t, "the merger's start", marked, payloads[0], "afterSignOff")
	keptAllBut(t, "the pause's start of the merger", paused, payloads[1], "afterSignOff")
	for _, payload := range payloads[:2] {
		if err := decodeWithout(payload, record.SuperviseRequest{}, []string{"AfterSignOff"}); err != nil {
			t.Fatalf("the release before refuses the start %s the way back left: %v", payload, err)
		}
	}
	keptAllBut(t, "the tester's start", plain, payloads[2], "afterSignOff")
	if !read(`select sign_off_mark_row is null and sign_off_mark_at is null and sign_off_mark_entry is null from claims`) {
		t.Fatal("the way back left a claim's sign-off mark standing")
	}
	if owed, unproved := signOffsOwed(t, st), signOffsUnproved(t, st); len(owed) != 0 || len(unproved) != 0 {
		t.Fatalf("the way back left the sign-offs %v owed and %v unproved", owed, unproved)
	}
	if read(`select exists (select 1 from schema_version where version = 20261206053940)`) {
		t.Fatal("the way back left the migration's version row, so the roll forward would run no backfill")
	}

	// The earlier release: its sign-off of LEGION-402 ends the acceptance's run and starts the
	// retro from accepting; LEGION-401's retro moves it into merging, whose merger sends it back.
	execAll(t, st,
		`update step_starts set run = 'ended' where issue = 'LEGION-402'`,
		`update issues set phase = 'retro' where key = 'LEGION-402'`,
		`insert into step_starts (issue, task, kind, place, starts, agent, run, started_at, record)
			values ('LEGION-401', 'default', 'merge', 0, 1, '', 'ended', now(), '{"role":"merger","generation":1}')`,
		`update claims set session = 'session-later'`)
	s.entry("LEGION-402", "implementer", "", 0, "accepting", false, 1)
	s.entry("LEGION-401", "implementer", "", 0, "merging", true, 1)

	applied, err := st.Migrate(ctx)
	if err != nil {
		t.Fatalf("the roll forward: %v", err)
	}
	if applied != 1 {
		t.Fatalf("the roll forward applied %d migrations, want this one again", applied)
	}
	if got := signOffsOwed(t, st); !slices.Equal(got, []string{"LEGION-402 1"}) {
		t.Fatalf("the roll forward owes the sign-offs %v; want LEGION-402's alone", got)
	}
	if got := signOffsUnproved(t, st); len(got) != 0 {
		t.Fatalf("the roll forward could not prove the sign-offs %v; want each proved", got)
	}
	if !read(`select session = 'session-later' and sign_off_mark_row is null from claims`) {
		t.Fatal("the roll forward changed the claim the earlier release wrote")
	}
	if got := rowsAsText(t, st, `select payload::text from outbox where kind = 'supervise' order by id`); len(got) != 3 {
		t.Fatalf("the roll forward left the supervise rows %v, want the 3 the way back left", got)
	}
}

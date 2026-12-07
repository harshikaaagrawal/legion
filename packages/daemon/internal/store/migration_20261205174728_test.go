package store

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store/migrations"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// releaseHoldsVersion is the version of the migration this file tests.
const releaseHoldsVersion = 20261205174728

// runTheReleaseHoldsWayBack runs this migration's way back, which deletes its version row alone,
// on conn: a test that walks the way backs of every migration above an older one down to that one
// runs it after the way back of 20261205212853_claim_launch_failure_times and before that of
// 20261205154717_claim_starting_since, since the ways back of a rollback run newest first.
func runTheReleaseHoldsWayBack(t *testing.T, conn *wayBackConn) {
	t.Helper()
	const release = "the release that holds claims for OpenAI's cyber-policy refusal"
	if _, err := conn.run(t, wayBackOf(t, releaseHoldsVersion, release), ""); err != nil {
		t.Fatalf("run the way back of %s: %v", release, err)
	}
}

// heldFailure is the sentence the release before wrote for a claim it failed and held on OpenAI's
// cyber-policy refusal.
const heldFailure = "a provider error that cannot clear ended a turn this claim's agent ran with no prompt of the daemon's: OpenAI's cyber_policy refusal of this session's content"

// 20261205174728 releases every claim the release before held for OpenAI's cyber-policy refusal
// and takes the outbox key `decided` off every supervise row (dispatch://LINUX-2309). The
// database is one the release before wrote, migrated through every version below this one, with
// its rows written by plain SQL as that release's claim store and outbox wrote them: a failed
// claim it held (failure_cause `provider_error` beside held_for `cyber_policy`, with its session
// and its sentence), a held claim an operator stopped after it failed, and the control, a claim
// failed under `provider_error` that it never held; a start someone decided, carrying `decided`
// beside `resendEntry`, a start without it, and a notice carrying a `decided` of its own at the
// top and under `catch_up`.
//
// Before the migration this release's decoder refuses the decided start (DisallowUnknownFields),
// which is why the migration takes the key off. After it, held_for is empty on every claim and
// every other column stands, and the claim store reads each held claim back as a claim failed (or
// retired) under `provider_error`, with its session and its sentence: a claim every start of the
// daemon's own retries, resuming that session (the daemon's
// TestAHeldClaimAndADecidedStartTheReleaseBeforeWroteRunOnceTheMigrationRuns runs one over a
// store this migration released, and supervise's
// TestEveryRetryResumesAClaimAnEarlierDaemonHeldForCyberPolicy runs each retry). The decided start
// decodes as the start it was, `resendEntry` kept; the start without the key is unchanged, and so
// is the notice, both its keys kept. A second run of the file changes nothing.
func TestTheReleaseOfTheCyberPolicyHoldsLeavesFailedClaimsAndStartsThatDecode(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := emptyStore(t)
	migrateThrough(t, store, releaseHoldsVersion-1)

	claims := []struct{ token, state, heldFor string }{
		{"legion-LEGION-208-tester", "failed", "cyber_policy"},
		{"legion-LEGION-209-tester", "retired", "cyber_policy"},
		{"legion-LEGION-210-tester", "failed", ""},
	}
	for _, c := range claims {
		if _, err := store.pool.Exec(ctx, `insert into claims (token, project, tree, issue, role, generation,
			session, session_file, state, failure, launch_failures, prompt_failures, prompt_retires, uncertain_streak,
			failure_cause, held_for)
			values ($1, 'legion', 'LEGION-208', 'LEGION-208', 'tester', 1, 'ses-refused', '/tmp/refused.jsonl', $2, $3, 0, 0, 0, 0,
			'provider_error', $4)`, c.token, c.state, heldFailure, c.heldFor); err != nil {
			t.Fatalf("record %s as the release before stored it: %v", c.token, err)
		}
	}
	insert := `insert into outbox (kind, issue, payload, attempts, next_at, last_error)
		values ($1, 'LEGION-208', $2, 0, now(), '') returning id`
	var decided, plain, notice int64
	for _, row := range []struct {
		id            *int64
		kind, payload string
	}{
		{&decided, "supervise", `{"op":"start","tree":"LEGION-208","role":"tester","task":"test it","generation":1,"phase":"testing","entry":1,"resendEntry":true,"decided":true}`},
		{&plain, "supervise", `{"op":"start","tree":"LEGION-208","role":"tester","task":"test it","generation":1,"phase":"testing","entry":1,"resendEntry":true}`},
		{&notice, "notice", `{"kind":"worker-died","decided":"kept","catch_up":{"decided":"kept too"}}`},
	} {
		if err := store.pool.QueryRow(ctx, insert, row.kind, row.payload).Scan(row.id); err != nil {
			t.Fatalf("queue the %s row as the release before wrote it: %v", row.kind, err)
		}
	}
	if got, err := decodeRow(t, store, decided); err == nil || !strings.Contains(err.Error(), `unknown field "decided"`) {
		t.Fatalf("the decided start decoded as %#v, %v before the migration, want the refusal that names the field: it is the row the migration exists for", got, err)
	}
	payloads := func() []string {
		t.Helper()
		return rowsAsText(t, store, `select payload::text from outbox where id in ($1, $2, $3) order by id`, decided, plain, notice)
	}
	before := payloads()
	want := record.SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: "tester", Task: "test it", Generation: 1, Phase: "testing", Entry: 1, ResendEntry: true}

	for run, apply := range []func() error{
		func() error { _, err := store.Migrate(ctx); return err },
		func() error {
			_, err := store.pool.Exec(ctx, migrationNamed(t, "20261205174728_release_cyber_policy_holds.up.sql"))
			return err
		},
	} {
		if err := apply(); err != nil {
			t.Fatalf("run %d of the release of the holds: %v", run+1, err)
		}
		if got, wantRows := rowsAsText(t, store, `select row(token, state, failure, failure_cause, pending_cause, held_for, session)::text from claims order by token`), []string{
			`(legion-LEGION-208-tester,failed,"` + heldFailure + `",provider_error,"","",ses-refused)`,
			`(legion-LEGION-209-tester,retired,"` + heldFailure + `",provider_error,"","",ses-refused)`,
			`(legion-LEGION-210-tester,failed,"` + heldFailure + `",provider_error,"","",ses-refused)`,
		}; !reflect.DeepEqual(got, wantRows) {
			t.Fatalf("run %d: the claims (token, state, failure, failure_cause, pending_cause, held_for, session) = %v, want %v", run+1, got, wantRows)
		}
		read, err := store.Claims(ctx)
		if err != nil {
			t.Fatalf("run %d: read the claims: %v", run+1, err)
		}
		if len(read) != len(claims) {
			t.Fatalf("run %d: the store reads %d claims, want %d", run+1, len(read), len(claims))
		}
		for i, c := range read {
			if string(c.Token) != claims[i].token || string(c.State) != claims[i].state || c.FailureCause != supervise.CauseProviderError ||
				c.Failure != heldFailure || c.Session != "ses-refused" || c.SessionFile != "/tmp/refused.jsonl" {
				t.Fatalf("run %d: the store reads %s %s under %q (%q) recording %q (%s), want %s %s under provider_error with its sentence and ses-refused",
					run+1, c.Token, c.State, c.FailureCause, c.Failure, c.Session, c.SessionFile, claims[i].token, claims[i].state)
			}
		}
		for _, id := range []int64{decided, plain} {
			got, err := decodeRow(t, store, id)
			if err != nil {
				t.Fatalf("run %d: decode row %d after the migration: %v", run+1, id, err)
			}
			if got != want {
				t.Fatalf("run %d: row %d decodes as %#v, want %#v", run+1, id, got, want)
			}
		}
		if got := payloads(); got[0] != before[1] || got[1] != before[1] || got[2] != before[2] {
			t.Fatalf("run %d: the outbox payloads = %v, want the decided start as the plain one, %s, and the notice as it was, %s",
				run+1, got, before[1], before[2])
		}
	}

	// The way back deletes the version row alone and changes no row, so the roll-forward runs the
	// file again over a hold the release before wrote meanwhile.
	runTheReleaseHoldsWayBack(t, openWayBackConn(t, store))
	const version = `select count(*)::text from schema_version where version = $1`
	if got := rowsAsText(t, store, version, releaseHoldsVersion); !reflect.DeepEqual(got, []string{"0"}) {
		t.Fatalf("the version rows of %d after the way back = %v, want none", releaseHoldsVersion, got)
	}
	if _, err := store.pool.Exec(ctx, `update claims set held_for = 'cyber_policy' where token = 'legion-LEGION-210-tester'`); err != nil {
		t.Fatalf("hold a claim as the release before holds one: %v", err)
	}
	if _, err := store.Migrate(ctx); err != nil {
		t.Fatalf("roll forward after the way back: %v", err)
	}
	if got := rowsAsText(t, store, `select count(*)::text from claims where held_for <> ''`); !reflect.DeepEqual(got, []string{"0"}) {
		t.Fatalf("the held claims after the roll forward = %v, want none: the roll-forward runs the file again", got)
	}
}

// migrationNamed is the SQL of the embedded migration of that file name.
func migrationNamed(t *testing.T, name string) string {
	t.Helper()
	all, err := migrations.All()
	if err != nil {
		t.Fatalf("read the embedded migrations: %v", err)
	}
	for _, migration := range all {
		if migration.Name == name {
			return migration.SQL
		}
	}
	t.Fatalf("no embedded migration %s", name)
	return ""
}

package store

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/store/migrations"
)

// mergedNewWorkVersion is the version of the migration this file tests, so each test can migrate
// through everything before it whatever lands beside it.
const mergedNewWorkVersion = 20261201223438

// mergedNewWorkRelease names the release whose way back the migration's header carries, as a
// failure to read that block names it.
const mergedNewWorkRelease = "the release that adds the request kind, the merge read kind and the never-merged column"

// The statements of the three things the migration admits, for issue ACME-1 at generation 2: a
// request for new work, a merge read of its history, and a read of its never-merged confirmation.
const (
	mergedNewWorkRequest = `insert into defects (issue, generation, kind, text, role, reported_at)
		values ('ACME-1', 2, 'request', 'Reopened after an early close: the export drops its header', 'person', now())`
	mergedNewWorkRead = `insert into outbox (kind, issue, payload, attempts, next_at, last_error)
		values ('merge_read', 'ACME-1', '{"issue": "ACME-1", "generation": 2, "requester": "person", "request": "todo"}', 0, now(), '')`
	mergedNewWorkConfirmed = `select never_merged_confirmed::text from issues where key = 'ACME-1'`
)

// The migration admits a request for new work among the reasons of a next change, a merge read
// among the outbox's kinds, and an issue's never-merged confirmation, which every issue the
// upgrade finds holds false. Before it, the defects' kind check refuses the request, the outbox's
// kind check the merge read, and the issues hold no such column. It moves no row.
//
// Its way back, run as the migration's header carries it, prints the three lists a person keeps:
// each open request, each issue whose merge read was pending, and each issue whose confirmation
// was not taken. Each is seeded alone, so a list is held to its own rows and the two others print
// empty. It deletes the rows the release before cannot read, the requests, the merge reads and
// the merge-unread notices, and keeps every other notice. Eighteen migrations stand above it. The
// store is migrated through the outbox kinds' 20261203030347, so it holds five of them, and their
// ways back run before this one, newest first: the outbox kinds', which writes outbox_kind_check
// again from its table, the stacked merge record's 20261203030000_merged_into_issue_base, the
// branch refusals' and 20261202072700_pull_requests_by_task's, which write no check, and the task
// copies', which writes the check again last, over the seeded merge read, which both lists keep.
// The store holds no migration above 20261203030347, so none of the thirteen above it,
// 20261203085337_phase_step_key, 20261203110224_claim_session_agent, 20261204000100_task_held,
// 20261204000200_step_wait, 20261204000201_waited_starts, 20261204000300_delivery_branch,
// 20261204000400_tree_run, 20261204000500_stacked_merge_snapshots, 20261204085751_cap_prompt,
// 20261205154717_claim_starting_since, 20261205174728_release_cyber_policy_holds,
// 20261205212853_claim_launch_failure_times and 20261207001429_production_check_of_each_merge,
// whose own ways back would run before theirs, newest first.
// It is then exactly the store the release before migrated, every migration below this one, which
// is the store that release boots on.
//
// The negative controls are the migration absent, where each of the three is refused after Migrate
// as before and the test fails at the first, and the way back without its restore of the defects'
// kind check, where the store after it holds that check with request in it.
func TestTheMigrationOfMergedNewWork(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := emptyStore(t)
	migrateThrough(t, store, mergedNewWorkVersion-1)
	execAll(t, store, doneByChecksIssue("ACME-1", "ACME-1", "done", "done", 2, 2))
	for name, statement := range map[string]string{"a request": mergedNewWorkRequest, "a merge read": mergedNewWorkRead, "the confirmation": mergedNewWorkConfirmed} {
		if _, err := store.Pool().Exec(ctx, statement); err == nil {
			t.Fatalf("%s before the migration was taken, want it refused: %s", name, statement)
		}
	}
	const kept = `select row(key, tree, phase, generation, status)::text from issues order by key`
	before := rowsAsText(t, store, kept)

	if _, err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate through the merged-new-work migration: %v", err)
	}

	for name, statement := range map[string]string{"a request": mergedNewWorkRequest, "a merge read": mergedNewWorkRead} {
		if _, err := store.Pool().Exec(ctx, statement); err != nil {
			t.Fatalf("%s after the migration = %v, want it taken", name, err)
		}
	}
	if got := rowsAsText(t, store, mergedNewWorkConfirmed); !reflect.DeepEqual(got, []string{"false"}) {
		t.Fatalf("the confirmation of the issue the upgrade found = %v, want false", got)
	}
	if got := rowsAsText(t, store, kept); !reflect.DeepEqual(got, before) {
		t.Fatalf("the issues after the migration = %v, want them as they were: %v", got, before)
	}

	block := wayBackOf(t, mergedNewWorkVersion, mergedNewWorkRelease)
	lines := strings.Split(strings.TrimSpace(block), "\n")
	if len(lines) < 3 || lines[0] != "begin;" || lines[len(lines)-1] != "commit;" {
		t.Fatalf("the way back of %s is not one transaction:\n%s", mergedNewWorkRelease, block)
	}
	notice := func(kind, noticeKind string) string {
		return `insert into outbox (kind, issue, payload, attempts, next_at, last_error)
			values ('` + kind + `', 'ACME-1', '{"kind": "` + noticeKind + `"}', 0, now(), '')`
	}

	released := emptyStore(t)
	migrateThrough(t, released, mergedNewWorkVersion-1)
	releasedShape := schemaShape(t, released)
	for _, tc := range []struct {
		name  string
		seed  []string
		lists [3]string
		// outbox is each row the outbox holds after the way back, as its kind and its notice kind.
		outbox []string
	}{
		{name: "an open request", seed: []string{
			mergedNewWorkRequest,
			`insert into defects (issue, generation, kind, text, role, reported_at, withdrawn_at, withdraw_reason)
				values ('ACME-1', 2, 'request', 'a withdrawn request', 'controller', now(), now(), 'the work is done')`,
		}, lists: [3]string{`"text":"Reopened after an early close: the export drops its header"`, "[]", "[]"}},
		{name: "a pending merge read", seed: []string{
			mergedNewWorkRead, notice("notice", "merge-unread"), notice("controller_notice", "merge-unread"), notice("notice", "worker-died"),
		}, lists: [3]string{"[]", `"issue":"ACME-1"`, "[]"}, outbox: []string{"notice worker-died"}},
		{name: "an unconsumed confirmation", seed: []string{
			doneByChecksIssue("ACME-2", "ACME-2", "done", "backlog", 2, 2),
			`update issues set never_merged_confirmed = true where key = 'ACME-2'`,
		}, lists: [3]string{"[]", "[]", `["ACME-2"]`}},
	} {
		t.Run("its way back of "+tc.name, func(t *testing.T) {
			store := emptyStore(t)
			migrateThrough(t, store, migrations.OutboxKinds)
			execAll(t, store, doneByChecksIssue("ACME-1", "ACME-1", "done", "todo", 2, 2))
			execAll(t, store, tc.seed...)
			conn := openWayBackConn(t, store)
			runTheOutboxKindsWayBack(t, conn)
			runTheMergedIntoIssueBaseWayBack(t, conn)
			if _, err := conn.run(t, wayBackOf(t, branchRefusalsVersion, branchRefusalsRelease), ""); err != nil {
				t.Fatalf("run the way back of %s, which runs before this one: %v", branchRefusalsRelease, err)
			}
			if _, err := conn.run(t, wayBackOf(t, pullRequestsByTaskVersion, pullRequestsByTaskRelease), ""); err != nil {
				t.Fatalf("run the way back of %s, which runs before this one: %v", pullRequestsByTaskRelease, err)
			}
			runTheTaskCopiesWayBack(t, conn)
			notices, err := conn.run(t, block, "")
			if err != nil {
				t.Fatalf("run the way back: %v", err)
			}
			if len(notices) != 3 {
				t.Fatalf("the way back printed %q, want its three lists", notices)
			}
			for i, want := range tc.lists {
				if want == "[]" && !strings.HasSuffix(notices[i], ": []") || want != "[]" && !strings.Contains(notices[i], want) {
					t.Fatalf("list %d of the way back = %q, want it to hold %s", i+1, notices[i], want)
				}
			}
			if strings.Contains(notices[0], "a withdrawn request") {
				t.Fatalf("the list of open requests = %q, which names a withdrawn one", notices[0])
			}
			if got := rowsAsText(t, store, `select kind || ' ' || coalesce(payload->>'kind', '') from outbox order by id`); !slices.Equal(got, tc.outbox) {
				t.Fatalf("the outbox after the way back = %v, want %v: the merge reads and the merge-unread notices go, and every other row stays", got, tc.outbox)
			}
			if got := schemaShape(t, store); !reflect.DeepEqual(got, releasedShape) {
				extra, missing := shapeDiff(got, releasedShape)
				t.Fatalf("the store after the way back is not the store the release before migrated:\nit holds besides: %q\nit lacks: %q", extra, missing)
			}
		})
	}
}

// Run out of the guide's order — after the two blocks of the done-by-checks way back, not before
// them — this release's way back still ends the store at the release before done-by-checks and
// leaves neither version row, rather than failing on the defects table block B dropped and
// stranding its own version. Block B has taken the done-by-checks version row, so the statements
// that read the defects table and restore the two kind checks are guarded off, and the
// unconditional deletes, the column drop and the version-row delete still run. The store is
// migrated through 20261204000400_tree_run, and the ways back of the twelve of the eighteen
// migrations above this one that it holds run first, newest first, as a rollback runs them:
// the tree run's, those of the four below it, the delivery branch's 20261204000300, the waited
// starts' 20261204000201, the step wait's 20261204000200 and the held task's 20261204000100,
// the claim session agent's 20261203110224, the phase step key's 20261203085337, the outbox
// kinds' 20261203030347, the stacked merge record's 20261203030000_merged_into_issue_base,
// the branch refusals', 20261202072700_pull_requests_by_task's and then the task copies'. The
// store holds no migration above 20261204000400, so none of the six above it,
// 20261204000500_stacked_merge_snapshots, 20261204085751_cap_prompt,
// 20261205154717_claim_starting_since, 20261205174728_release_cyber_policy_holds,
// 20261205212853_claim_launch_failure_times and 20261207001429_production_check_of_each_merge,
// whose own ways back would run before theirs, newest first. So the release before done-by-checks
// is the database of every migration below 20261201223437.
//
// It fails on the migration before the guard: the way back's first notice reads the dropped
// defects table and the whole transaction rolls back with SQLSTATE 42P01.
func TestTheWayBackOfMergedNewWorkRunsAfterTheDoneByChecksBlocks(t *testing.T) {
	t.Parallel()
	store := emptyStore(t)
	migrateThrough(t, store, treeRunVersion)
	seedTheWait(t, store, "ACME")
	blockA, blockB := doneByChecksWayBack(t)
	conn := openWayBackConn(t, store)
	runTheWaysBackFromTheTreeRunThroughTheTaskCopies(t, conn)
	if _, err := conn.run(t, blockA, "ACME"); err != nil {
		t.Fatalf("run block A of the done-by-checks way back for ACME: %v", err)
	}
	if _, err := conn.run(t, blockB, ""); err != nil {
		t.Fatalf("run block B of the done-by-checks way back: %v", err)
	}

	if _, err := conn.run(t, wayBackOf(t, mergedNewWorkVersion, mergedNewWorkRelease), ""); err != nil {
		t.Fatalf("run this release's way back after the done-by-checks blocks: %v", err)
	}

	released := emptyStore(t)
	migrateThrough(t, released, doneByChecksVersion-1)
	if got, want := schemaShape(t, store), schemaShape(t, released); !reflect.DeepEqual(got, want) {
		extra, missing := shapeDiff(got, want)
		t.Fatalf("the store after the way back is not the store the release before done-by-checks migrated:\nit holds besides: %q\nit lacks: %q", extra, missing)
	}
	if got := timesRecorded(t, store, doneByChecksVersion); got != 0 {
		t.Fatalf("the done-by-checks version rows after the way back = %d, want none", got)
	}
	if got := timesRecorded(t, store, mergedNewWorkVersion); got != 0 {
		t.Fatalf("this migration's version rows after the way back = %d, want none, so the roll forward applies it again", got)
	}
}

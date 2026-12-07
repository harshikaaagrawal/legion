package store

import (
	"context"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store/migrations"
)

// The done-by-checks migration adds close_read and close_wait_publish, and the merged-new-work
// migration adds merge_read. close_read and merge_read run on record.LaneDocuments, and
// close_wait_publish runs on record.LaneBoard. This test and
// TestTheOutboxCheckAdmitsEveryKindWhicheverOrderTheMigrationsRan read these kinds from the lanes,
// seed whichever the starting schema admits, and queue each after the upgrade.
//
// The outbox admits every kind of a lane, project_controller_publish and task_branch among them,
// and refuses merge_holds_changed on each database shape
// that TestTheOutboxCheckAdmitsEveryKindWhicheverOrderTheMigrationsRan builds, seeded and
// upgraded as it does them, and on one more: a database of every migration below
// 20261201223437_done_by_checks. It lacks that one and the twenty above it,
// 20261201223438_merged_new_work, the task copies' 20261202072600_task_copies, the pull requests
// by task's 20261202072700_pull_requests_by_task, 20261202160500_branch_refusals,
// 20261203030000_merged_into_issue_base, the outbox kinds' 20261203030347_outbox_kinds,
// 20261203085337_phase_step_key, 20261203110224_claim_session_agent, the held task's
// 20261204000100_task_held, the step wait's 20261204000200_step_wait, the waited starts'
// 20261204000201_waited_starts, the delivery branch's 20261204000300_delivery_branch,
// 20261204000400_tree_run, 20261204000500_stacked_merge_snapshots, the cap prompt's
// 20261204085751_cap_prompt, the starting time's 20261205154717_claim_starting_since, the release
// holds' 20261205174728_release_cyber_policy_holds, the claim launch failure times'
// 20261205212853_claim_launch_failure_times, the stranded report's index
// 20261205224500_pod_releases_issue_suspending and the production check of each merge's
// 20261207001429_production_check_of_each_merge, with any later migration, and the upgrade
// applies them after every other list, in version order, as a fresh database does.
// The task copies' 20261202072600 is the last migration that writes outbox_kind_check: of the
// migrations above it, the outbox kinds' 20261203030347 replaces it and every other writes none.
// It stands above the merged-new-work migration's 20261201223438, the done-by-checks
// 20261201223437, the controller publication's 20261201022639, the removal of the merge holds'
// 20261129041016, the run retros' 20261126164240, the state events' 20261126163320, the merge
// holds' 20261126110259, the basis seeds' 20261122154643, the design news's 20261119203047 and the
// merge forward's 20261119003157, which write it too. The outbox kinds' 20261203030347, above
// every migration that writes a kind list, puts its list in the table outbox_kinds and replaces
// the check with a foreign key to that table. So that list is the last word on every shape: it
// must name every kind 20261201223438 names, which are those of 20261201022639,
// project_controller_publish among them, plus close_read, close_wait_publish and merge_read,
// beside its own task_branch, and it must not name merge_holds_changed. 20261201223437,
// 20261201223438, 20261202072600 and 20261203030347 are this release's (inThisRelease), so that
// the case of a database of every migration outside this release applies each of them after
// every other list: the first three because the lists outside it leave out the four kinds, and
// the outbox kinds' because each list applied after it would write the check again beside the
// foreign key.
func TestTheOutboxCheckAdmitsTheKindsOfTheCloseWhicheverOrderTheMigrationsRan(t *testing.T) {
	t.Parallel()
	all, err := migrations.All()
	if err != nil {
		t.Fatalf("read the embedded migrations: %v", err)
	}
	var kinds []record.OutboxKind
	for _, lane := range record.OutboxLanes() {
		kinds = append(kinds, record.LaneKinds(lane)...)
	}
	insert := "insert into outbox (kind, issue, payload, attempts, next_at, last_error) values ($1, 'LEGION-208', '{}', 0, now(), '')"
	for _, tc := range []struct {
		name  string
		first func(migrations.Migration) bool
	}{
		{"a fresh database", func(migrations.Migration) bool { return false }},
		{"a database that ran 0020 before 0016", func(m migrations.Migration) bool { return m.Version <= 20 && m.Version != 16 }},
		{"a database that ran 0031 through 0038 before 0029 and 0030", func(m migrations.Migration) bool { return m.Version <= 28 || (m.Version >= 31 && m.Version <= 38) }},
		{"a database of every migration outside thisRelease", func(m migrations.Migration) bool { return !inThisRelease(m.Version) }},
		{"a database at the idle release", func(m migrations.Migration) bool {
			return !inThisRelease(m.Version) && m.Version <= idleRelease
		}},
		{"a database of every migration below done_by_checks", func(m migrations.Migration) bool {
			return m.Version < doneByChecksVersion
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := emptyStore(t)
			for _, migration := range all {
				if !tc.first(migration) {
					continue
				}
				if _, err := store.apply(ctx, migration); err != nil {
					t.Fatalf("apply %s: %v", migration.Name, err)
				}
			}
			version, err := store.SchemaVersion(ctx)
			if err != nil {
				t.Fatalf("read the schema version: %v", err)
			}
			// Every kind the schema admits where this database stands, seeded before the upgrade
			// runs, so the upgrade validates each list it writes over a row of each.
			seeded := 0
			for _, kind := range append(kinds, retiredOutboxKinds...) {
				if _, err := store.pool.Exec(ctx, insert, string(kind)); err == nil {
					seeded++
				}
			}
			if version > 0 && seeded == 0 {
				t.Fatalf("the schema at %d admitted no kind at all, so this case seeds nothing", version)
			}
			if _, err := store.Migrate(ctx); err != nil {
				t.Fatalf("migrate: %v", err)
			}
			// gated_steps_publish is one row per project, so the seeded rows go before the final
			// inserts, which would else be refused for that index rather than for the kind.
			if _, err := store.pool.Exec(ctx, "delete from outbox"); err != nil {
				t.Fatalf("clear the seeded rows: %v", err)
			}
			for _, kind := range kinds {
				if _, err := store.pool.Exec(ctx, insert, string(kind)); err != nil {
					t.Errorf("an outbox row of kind %s: %v", kind, err)
				}
			}
			if _, err := store.pool.Exec(ctx, insert, "merge_holds_changed"); err == nil {
				t.Errorf("an outbox row of kind merge_holds_changed was admitted, want it refused: 20261129041016 and the lists above it leave it out")
			}
		})
	}
}

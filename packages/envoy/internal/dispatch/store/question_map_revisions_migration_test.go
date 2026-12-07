package store

import (
	"context"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/sjawhar/envoy/internal/pgmigrate"
)

// OpenLatestMigratedTestStore returns a store on a fresh database carrying every embedded
// migration, cloned from the package's template cache. External store_test tests call this
// because package store's TestMain manages migratedTemplates rather than storetest.Main.
func OpenLatestMigratedTestStore(t *testing.T) *Store {
	t.Helper()
	entries, err := fs.ReadDir(migrationFiles, "migrations")
	if err != nil {
		t.Fatalf("read embedded migrations: %v", err)
	}
	latest := 0
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".up.sql") {
			continue
		}
		digits, _, _ := strings.Cut(entry.Name(), "_")
		number, err := strconv.Atoi(digits)
		if err != nil {
			t.Fatalf("%s: %v", entry.Name(), err)
		}
		if number > latest {
			latest = number
		}
	}
	if latest == 0 {
		t.Fatal("no embedded up migration found")
	}
	return openMigratedTestStore(t, latest)
}

// The question-map revisions migration creates four new tables, their indexes and plpgsql
// functions, replaces the body of one plpgsql function, creates no trigger, and reads or rewrites
// no stored row, so it touches no existing table: with TableLimit at one byte the census admits it
// by its statement kinds and counts 0. Each of the nine migrations above it that create its
// triggers, one table each, touches that one existing table, above the limit, and the census
// admits it by its statement kinds too. Adding one DML statement on an existing table (`update
// asks`) to the question-map revisions migration voids the exemption, and it is refused on size.
func TestCensusExemptsTheQuestionMapRevisionsFromTheTableLimit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	targetUp := questionMapUpFile(t, questionMapRevisionsVersion)
	database := openMigratedTestStore(t, migrationBefore(t, questionMapRevisionsVersion))
	report, err := census(ctx, database.Pool.Config().ConnString(), migrationsThrough(t, questionMapRevisionsVersion), pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if report.Refused() {
		t.Errorf("the question-map revisions migration was refused: %v", refusals(report))
	}
	if len(report.Pending) != 1 || report.Pending[0].Migration.Version != questionMapRevisionsVersion {
		t.Fatalf("pending = %+v, want %s alone", report.Pending, targetUp)
	}
	pending := report.Pending[0]
	if pending.Count == nil || *pending.Count != 0 {
		t.Errorf("census count = %v, want 0", pending.Count)
	}
	const wantExemption = "set and create table and create index and create function"
	if pending.TableSizeExemption != wantExemption {
		t.Errorf("TableSizeExemption = %q, want %q", pending.TableSizeExemption, wantExemption)
	}
	for _, table := range pending.Tables {
		if table.Exists {
			t.Errorf("%s touches the existing table %s, want only the tables it creates", targetUp, table.Name)
		}
	}

	// The nine trigger migrations, over a database that carries the question-map revisions
	// migration: each touches its own table alone, above the one-byte limit, and is admitted by
	// its statement kinds.
	triggers := openMigratedTestStore(t, questionMapRevisionsVersion)
	last := questionMapTriggerVersion(len(questionMapTriggerTables) - 1)
	triggerReport, err := census(ctx, triggers.Pool.Config().ConnString(), migrationsThrough(t, last), pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census of the trigger migrations: %v", err)
	}
	if triggerReport.Refused() {
		t.Errorf("the question-map revision trigger migrations were refused: %v", refusals(triggerReport))
	}
	if len(triggerReport.Pending) != len(questionMapTriggerTables) {
		t.Fatalf("pending = %+v, want the %d trigger migrations", triggerReport.Pending, len(questionMapTriggerTables))
	}
	const wantTriggerExemption = "set and create trigger"
	for i, table := range questionMapTriggerTables {
		entry := triggerReport.Pending[i]
		if entry.Migration.Version != questionMapTriggerVersion(i) {
			t.Errorf("pending migration %d is %s, want version %d", i, entry.Migration.Name, questionMapTriggerVersion(i))
			continue
		}
		if entry.Count == nil || *entry.Count != 0 {
			t.Errorf("%s census count = %v, want 0", entry.Migration.Name, entry.Count)
		}
		if entry.TableSizeExemption != wantTriggerExemption {
			t.Errorf("%s TableSizeExemption = %q, want %q", entry.Migration.Name, entry.TableSizeExemption, wantTriggerExemption)
		}
		var existing []string
		for _, touched := range entry.Tables {
			if touched.Exists {
				existing = append(existing, touched.Name)
			}
		}
		if len(existing) != 1 || existing[0] != table {
			t.Errorf("%s touches the existing tables %v, want %s alone", entry.Migration.Name, existing, table)
		}
		if out := reportText(triggerReport); !strings.Contains(out, fmt.Sprintf("%s touches %s: ", entry.Migration.Name, table)) ||
			!strings.Contains(out, "from which the migration is exempt because its statements are only "+wantTriggerExemption) {
			t.Errorf("%s is not reported as exempt above the limit on %s; report:\n%s", entry.Migration.Name, table, out)
		}
	}

	// Negative control: adding one `update asks` voids the catalog-only exemption, so the census
	// refuses the migration on the size of asks.
	withDML := migrationsThrough(t, questionMapRevisionsVersion)
	orig := withDML["migrations/"+targetUp]
	mutated := append([]byte(nil), orig.Data...)
	mutated = append(mutated, []byte("\nupdate asks set question = question;\n")...)
	withDML["migrations/"+targetUp] = &fstest.MapFile{Data: mutated}
	control, err := census(ctx, database.Pool.Config().ConnString(), withDML, pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("negative control census: %v", err)
	}
	if !control.Refused() {
		t.Fatalf("negative control with update asks was not refused; report:\n%s", reportText(control))
	}
	if len(control.Pending) != 1 {
		t.Errorf("negative control pending = %d migrations (%+v), want %s alone", len(control.Pending), control.Pending, targetUp)
	} else if control.Pending[0].TableSizeExemption != "" {
		t.Errorf("negative control TableSizeExemption = %q, want empty", control.Pending[0].TableSizeExemption)
	}
	if got := strings.Join(refusals(control), "\n"); !strings.Contains(got, "asks") || !strings.Contains(got, "above the ") {
		t.Errorf("negative control refusals = %q, want a table-size refusal of asks", got)
	}
}

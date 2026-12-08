package textcheck

// This test reads the roll forward's header through migrations.WayBack, whose embed is in the
// go list closure of the text-check run, as the row above says, so the guide and the rollback
// files are its rows.
//ci:reads docs/kubernetes.md `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for TestTheStepRecordsMigrationsEntriesLinkTheirWayBack and TestTheStepRecordsWayBackIsOneTextInTheRollForwardAndTheGuide (through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads docs/rollbacks/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads them under ../../../.. (shippedText) for TestTheStepRecordsMigrationsEntriesLinkTheirWayBack and TestTheStepRecordsWayBackIsOneTextInTheRollForwardAndTheGuide (through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/store/migrations"
)

// The way back of the release that records each step stands in the header of its roll forward,
// 20261117064152_step_starts_roll_forward, which ships it with the migration it re-arms, and in a
// fenced block on its migration page, which is where an operator reads it at a rollback.
// internal/store's TestTheRollForwardMarksUncountedEachIssueTheEarlierReleaseMoved runs the
// header's block; this holds the migration page's block to it, byte for byte. The header is read
// from the embedded migrations (internal/store/migrations, as the migration-page checks are), so
// neither half reads a file of another package.
const (
	// stepRecordsWayBackFirst opens the block in the header and on the migration page.
	stepRecordsWayBackFirst = "insert into step_starts_rollback (issue, tree, witness, taken_at)"
	// stepRecordsWayBackSection is the heading of the migration page's section that gives the
	// block, which the entry of each migration of the release links.
	stepRecordsWayBackSection = "Rolling back the release that records each step"
)

// stepRecordsMigrations are the versions of the release's migrations: the outbox kind's, the
// tables' and the roll forward's.
var stepRecordsMigrations = []int{20261117000528, 20261117004117, migrations.StepRecordsRollForward}

// stepRecordsWayBackMark is the line that deletes the roll forward's version row, which closes the
// block and which no other rollback's block carries.
var stepRecordsWayBackMark = fmt.Sprintf("delete from schema_version where version = %d;", migrations.StepRecordsRollForward)

// The migration page's way back of the release that records each step is the block its roll
// forward's header carries, line for line: an edit to either alone fails here, since the store's
// test runs the header's and an operator runs the migration page's.
func TestTheStepRecordsWayBackIsOneTextInTheRollForwardAndTheGuide(t *testing.T) {
	name := "the header of " + migrationNames(t, migrations.StepRecordsRollForward)[0]
	header := headersWayBack(t, migrations.StepRecordsRollForward, name)
	if first, _, _ := strings.Cut(header, "\n"); first != stepRecordsWayBackFirst {
		t.Fatalf("the way back of migration %d opens %q, want %q", migrations.StepRecordsRollForward, first, stepRecordsWayBackFirst)
	}
	assertIsTheGuidesBlock(t, heldBlock{Text: header, Name: name, Label: "the header",
		Why: "the store's test runs the header's block and an operator the guide's"},
		stepRecordsWayBackSection, stepRecordsWayBackMark)
}

// Migration entries send an operator from each migration page of the release that records each
// step to that release's own way back: each entry links the section that gives the block, which
// the page carries under that one heading. The migration-page checks hold their names alone
// (phase_entry_migrations_doc_test.go), so an entry that kept its name and lost the link, or linked
// another rollback's section, and a heading renamed under its links, would pass them and leave an
// operator who rolls back below this release with the phase entry's block alone. Each is held
// where a reader follows it: the section on the one page that holds it (sectionPage), found once
// so that a heading renamed is reported once, and each entry's link to that page (entryLinkTo).
func TestTheStepRecordsMigrationsEntriesLinkTheirWayBack(t *testing.T) {
	pages := shippedPages(t)
	section, err := sectionPage(pages, stepRecordsWayBackSection)
	if err != nil {
		t.Fatalf("find the page of %q: %v", stepRecordsWayBackSection, err)
	}
	for _, migration := range migrationNames(t, stepRecordsMigrations...) {
		entry := rollbackFile(migration)
		link := pageLink(entry, section) + "#" + sectionAnchor(stepRecordsWayBackSection)
		if err := entryLinkTo(pages, section, migration, stepRecordsWayBackSection); err != nil {
			t.Errorf("%s's migration entry: %v: link it to [%s](%s), since a rollback to a release before %s "+
				"takes that section's steps with the phase entry's block", entry, err, stepRecordsWayBackSection, link,
				migration)
		}
	}
}

// migrationNames is the name the guide writes of each version given, read from the embedded
// migrations: the migration's file name without its `.up.sql`. A version the set does not hold
// stops the test by name, since the entry that names it is what the caller holds the guide to.
func migrationNames(t *testing.T, versions ...int) []string {
	t.Helper()
	all, err := migrations.All()
	if err != nil {
		t.Fatalf("read the embedded migrations: %v", err)
	}
	var names []string
	for _, migration := range all {
		if slices.Contains(versions, migration.Version) {
			names = append(names, strings.TrimSuffix(migration.Name, ".up.sql"))
		}
	}
	if len(names) != len(versions) {
		t.Fatalf("the daemon embeds %v of the migrations %v", names, versions)
	}
	return names
}

package textcheck

// This test reads the status-write-ids migration through migrations.WayBack, as the other ways
// back of this package do, and the guide and the rollback files under ../../../.., so those are its
// rows.
//ci:reads docs/kubernetes.md `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for TestTheStatusWriteIDsWayBackIsOneTextInTheHeaderAndTheRollbackFile (through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads docs/rollbacks/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads them under ../../../.. (shippedText) for TestTheStatusWriteIDsWayBackIsOneTextInTheHeaderAndTheRollbackFile (through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)

import "testing"

// The way back of the release that keeps the identities of a next change's writes stands in two
// files: the header of store migration 20261207052802_status_write_ids, which ships the block with
// the migration, and a fenced block of the migration's rollback file,
// docs/rollbacks/20261207052802_status_write_ids.md, under "Rolling back the release that keeps the
// identities of a next change's writes", which is where an operator reads it at a rollback.
// internal/store's TestTheStatusWriteIDsMigrationAndItsWayBack runs the header's block.
const (
	statusWriteIDsVersion        = 20261207052802
	statusWriteIDsWayBackSection = "Rolling back the release that keeps the identities of a next change's writes"
	// statusWriteIDsWayBackMark is the line that picks the queued rows of the next change's
	// status-row kind, which no other rollback's block carries.
	statusWriteIDsWayBackMark = "where kind = 'dispatch_status' and payload->>'kind' = 'next-change-todo'"
)

// The rollback file's way back of the release that keeps the identities of a next change's writes
// is the block the migration's header carries, line for line, and its entry links that section.
// An edit to either side alone fails here: a line changed in the rollback file and not in the
// header would otherwise never reach the store's test that runs the header's block.
func TestTheStatusWriteIDsWayBackIsOneTextInTheHeaderAndTheRollbackFile(t *testing.T) {
	migration := migrationNames(t, statusWriteIDsVersion)[0]
	name := "the header of " + migration
	assertIsTheGuidesBlock(t, heldBlock{Text: headersWayBack(t, statusWriteIDsVersion, name), Name: name, Label: "the header",
		Why: "the store's tests run the header's block and an operator the rollback file's"},
		statusWriteIDsWayBackSection, statusWriteIDsWayBackMark)
	if err := entryLinkIn(shippedPages(t), migration, statusWriteIDsWayBackSection); err != nil {
		t.Error(err)
	}
}

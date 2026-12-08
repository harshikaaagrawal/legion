package textcheck

// This test reads the told migration through migrations.All, as owner_steps_way_back_doc_test.go
// reads the plan rows' migration, and the copy of the procedure page's delete in internal/store,
// whose owner_acceptance_way_back_test.go runs that copy and reads no text outside its package, so
// the guide and the rollback files are this one's rows.
//ci:reads docs/kubernetes.md `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for TestTheOwnerToldWayBackIsOneTextInTheHeaderAndTheGuide and TestTheOwnerStepDeleteExtractIsTheGuidesBlock (through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads docs/rollbacks/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads them under ../../../.. (shippedText) for TestTheOwnerToldWayBackIsOneTextInTheHeaderAndTheGuide and TestTheOwnerStepDeleteExtractIsTheGuidesBlock (through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads packages/daemon/internal/store/owner_does_a_step_way_back_extract.txt quotedBody reads it as ../store/owner_does_a_step_way_back_extract.txt (readExtract) for TestTheOwnerStepDeleteExtractIsTheGuidesBlock, the committed copy it holds the procedure block to

import "testing"

// The way back of the release whose owner does a step stands in three places: the header of
// store migration 20261128211638_step_owner_told, which ships the drop of the told columns with
// the migration; the copy internal/store's TestTheOwnersAcceptanceWayBackLeavesTheReleaseBeforeRowsItReads
// runs of the delete of the queued owner-step rows (owner_does_a_step_way_back_extract.txt); and
// its migration page, under "Rolling back below the release whose owner does a step", which is
// where an operator reads both at a rollback. These tests hold the procedure page's two blocks to
// the header and to the copy, so the blocks an operator runs are the blocks the tests of the store run.
const (
	// ownerToldVersion is the migration whose header carries the drop.
	ownerToldVersion = 20261128211638
	// ownerToldWayBackSection is the heading of the procedure page's section that gives the way back.
	ownerToldWayBackSection = "Rolling back below the release whose owner does a step"
	// ownerToldWayBackMark is the line that deletes the migration's version row, which no other
	// rollback's block carries.
	ownerToldWayBackMark = "delete from schema_version where version = 20261128211638;"
	// ownerStepDeleteExtract is the copy of the delete, read from the package whose test runs it.
	ownerStepDeleteExtract = "../store/owner_does_a_step_way_back_extract.txt"
	// ownerStepDeleteMark is the line that deletes the queued owner-step rows of one project, which
	// no other rollback's block carries.
	ownerStepDeleteMark = "delete from outbox where kind = 'notice' and payload->>'kind' = 'owner-step' and split_part(issue, '-', 1) = '<PROJECT>';"
)

// The procedure page's drop of the told columns is the block the migration's header carries, line for line.
// An edit to either side alone fails here.
func TestTheOwnerToldWayBackIsOneTextInTheHeaderAndTheGuide(t *testing.T) {
	name := "the header of " + migrationNames(t, ownerToldVersion)[0]
	assertIsTheGuidesBlock(t, heldBlock{Text: headersWayBack(t, ownerToldVersion, name), Name: name, Label: "the header",
		Why: "internal/daemon's upgrade test boots the migration and an operator runs the procedure page's block"},
		ownerToldWayBackSection, ownerToldWayBackMark)
}

// The copy of the delete internal/store runs is the procedure page's block, line for line. An edit
// to either side alone fails here: a line changed in the page and not in the copy would otherwise
// never reach the test that runs the copy.
func TestTheOwnerStepDeleteExtractIsTheGuidesBlock(t *testing.T) {
	copied := quotedBody(t, ownerStepDeleteExtract)
	if copied == "" {
		t.Fatalf("%s carries nothing under its `#` header: internal/store's test of the way back has no copy of the procedure page's block to run",
			ownerStepDeleteExtract)
	}
	assertIsTheGuidesBlock(t, heldBlock{Text: copied, Name: ownerStepDeleteExtract, Label: "the extract",
		Why: "internal/store's test runs the copy and an operator the procedure page's block"},
		ownerToldWayBackSection, ownerStepDeleteMark)
}

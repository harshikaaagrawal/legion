package textcheck

//ci:reads docs/kubernetes.md `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for TestTheSlotBindingWayBackIsOneTextInTheHeaderAndTheGuide (through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads docs/rollbacks/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads them under ../../../.. (shippedText) for TestTheSlotBindingWayBackIsOneTextInTheHeaderAndTheGuide (through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads docs/rollbacks/sections/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads section-only pages for TestTheSlotBindingWayBackIsOneTextInTheHeaderAndTheGuide (through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)

import "testing"

// The way back of the release that binds a slot to a review approval stands in two places:
// the migration's header, which internal/store's TestTheSlotBindingMigrationAndItsWayBack runs,
// and its rollback procedure page, which an operator reads at a rollback. Hold the two blocks to
// one text so the operator runs the SQL the store test checks.
func TestTheSlotBindingWayBackIsOneTextInTheHeaderAndTheGuide(t *testing.T) {
	const version = 20261201135504
	const heading = "Rolling back the release that binds an admission slot to a review approval"
	const mark = "update issues set slot_binding_tree = null, slot_binding_generation = null, slot_binding_task = null,"
	name := "the header of " + migrationNames(t, version)[0]
	assertIsTheGuidesBlock(t, heldBlock{Text: headersWayBack(t, version, name), Name: name, Label: "the header",
		Why: "internal/store's test runs the header's block and an operator the guide's"}, heading, mark)
}

package textcheck

// This test reads the production-check-of-each-merge migration through migrations.WayBack, as the
// other ways back of this package do, and the guide and the rollback files under ../../../.., so
// those are its rows.
//ci:reads docs/kubernetes.md `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for TestTheProductionChecksWayBackMatchesTheGuide (through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads docs/rollbacks/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads them under ../../../.. (shippedText) for TestTheProductionChecksWayBackMatchesTheGuide (through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)

import "testing"

func TestTheProductionChecksWayBackMatchesTheGuide(t *testing.T) {
	const version = 20261207001429
	name := "the header of " + migrationNames(t, version)[0]
	assertIsTheGuidesBlock(t, heldBlock{Text: headersWayBack(t, version, name), Name: name, Label: "the header",
		Why: "the store's tests run the header's block and an operator runs the guide's"},
		"Rolling back the release that keeps a production check for each merge",
		"delete from schema_version where version = 20261207001429;")
}

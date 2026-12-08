package textcheck

// internal/store's plan_needs_way_back_test.go runs the committed copy beside it and reads no text
// outside its package; these lines hold the copy to its rollback procedure page in the text-check
// job.
//ci:reads docs/kubernetes.md `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for TestThePlanNeedsWayBackExtractIsTheGuidesWayBackBlock (`packages/daemon/internal/textcheck/way_back_doc_test.go#assertTheExtractIsTheGuidesBlock`, through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads docs/rollbacks/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads them under ../../../.. (shippedText) for TestThePlanNeedsWayBackExtractIsTheGuidesWayBackBlock (`packages/daemon/internal/textcheck/way_back_doc_test.go#assertTheExtractIsTheGuidesBlock`, through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads packages/daemon/internal/store/plan_needs_way_back_extract.txt `packages/daemon/internal/textcheck/waiting_line_texts_test.go#readExtract` reads it as ../store/plan_needs_way_back_extract.txt for `packages/daemon/internal/textcheck/way_back_doc_test.go#assertTheExtractIsTheGuidesBlock`, the committed copy it holds the procedure block for the needs' way back to (`packages/daemon/internal/textcheck/waiting_line_texts_test.go#quotedBody`)

import "testing"

// The way back of the release that records each task's needs runs no migration, so no migration
// header carries it. It stands in two files: its fenced block on the rollback procedure page,
// under "Rolling back the release that records each task's needs", which is where an operator
// reads it at a rollback, and its committed copy beside internal/store, whose
// TestThePlanNeedsWayBackLetsTheReleaseBeforeDecodeItsProjectsPlanRecords runs the copy over
// queued rows of two projects and decodes what it leaves as the release before does.
const (
	// planNeedsWayBackExtract is the committed copy, read from the package whose test runs it.
	planNeedsWayBackExtract = "../store/plan_needs_way_back_extract.txt"
	// planNeedsWayBackSection is the heading of the procedure page's section that gives the way back.
	planNeedsWayBackSection = "Rolling back the release that records each task's needs"
	// planNeedsWayBackMark is the first line of the statement, which no other rollback's block
	// carries.
	planNeedsWayBackMark = "update outbox set payload = jsonb_set(payload, '{tasks}',"
)

// The committed copy of the needs' way back is the procedure page's block, line for line. An edit
// to either side alone fails here: a line changed in the page and not in the copy would otherwise
// never reach the store's test, which runs the copy and not the page.
func TestThePlanNeedsWayBackExtractIsTheGuidesWayBackBlock(t *testing.T) {
	assertTheExtractIsTheGuidesBlock(t, planNeedsWayBackExtract, planNeedsWayBackSection, planNeedsWayBackMark)
}

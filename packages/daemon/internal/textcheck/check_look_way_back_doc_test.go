package textcheck

// internal/store's check_look_way_back_test.go runs the committed copy beside it and reads no
// text outside its package; these lines hold the copy to its rollback procedure page in the
// text-check job.
//ci:reads docs/kubernetes.md `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for TestTheCheckLookWayBackExtractIsTheGuidesWayBackBlock (`packages/daemon/internal/textcheck/way_back_doc_test.go#assertTheExtractIsTheGuidesBlock`, through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads docs/rollbacks/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads them under ../../../.. (shippedText) for TestTheCheckLookWayBackExtractIsTheGuidesWayBackBlock (`packages/daemon/internal/textcheck/way_back_doc_test.go#assertTheExtractIsTheGuidesBlock`, through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads packages/daemon/internal/store/check_look_way_back_extract.txt `packages/daemon/internal/textcheck/waiting_line_texts_test.go#readExtract` reads it as ../store/check_look_way_back_extract.txt for `packages/daemon/internal/textcheck/way_back_doc_test.go#assertTheExtractIsTheGuidesBlock`, the committed copy it holds the procedure block to (`packages/daemon/internal/textcheck/waiting_line_texts_test.go#quotedBody`)

import "testing"

func TestTheCheckLookWayBackExtractIsTheGuidesWayBackBlock(t *testing.T) {
	t.Parallel()
	assertTheExtractIsTheGuidesBlock(t, "../store/check_look_way_back_extract.txt",
		"Rolling back the release whose check report names its check",
		"UPDATE claims AS c")
}

package textcheck

// internal/store's followed_topic_way_back_test.go runs the committed copy beside it and reads no
// text outside its package; these lines hold the copy to its rollback procedure page in the
// text-check job.
//ci:reads docs/kubernetes.md `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for TestTheFollowedTopicWayBackExtractIsTheGuidesWayBackBlock (`packages/daemon/internal/textcheck/way_back_doc_test.go#assertTheExtractIsTheGuidesBlock`, through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads docs/rollbacks/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads them under ../../../.. (shippedText) for TestTheFollowedTopicWayBackExtractIsTheGuidesWayBackBlock (`packages/daemon/internal/textcheck/way_back_doc_test.go#assertTheExtractIsTheGuidesBlock`, through `packages/daemon/internal/textcheck/way_back_doc_test.go#wayBackBlockOfTheGuide`)
//ci:reads packages/daemon/internal/store/followed_topic_way_back_extract.txt `packages/daemon/internal/textcheck/waiting_line_texts_test.go#readExtract` reads it as ../store/followed_topic_way_back_extract.txt for `packages/daemon/internal/textcheck/way_back_doc_test.go#assertTheExtractIsTheGuidesBlock`, the committed copy it holds the procedure block to (`packages/daemon/internal/textcheck/waiting_line_texts_test.go#quotedBody`)

import "testing"

func TestTheFollowedTopicWayBackExtractIsTheGuidesWayBackBlock(t *testing.T) {
	t.Parallel()
	assertTheExtractIsTheGuidesBlock(t, "../store/followed_topic_way_back_extract.txt",
		"Rolling back the release that wakes a role on a followed topic",
		`update outbox set payload = jsonb_set(payload, '{wakeKind}', '"agent_message"')`)
}

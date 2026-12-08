package textcheck

//ci:reads docs/kubernetes.md The rollback entry lookup uses shippedPages, which reads the guide and rollback pages.
//ci:reads docs/rollbacks/*.md TestTheRecordedStackedMergeWayBackIsTheDocsBlock compares the operator's rollback block with the migration header.

import "testing"

func TestTheRecordedStackedMergeWayBackIsTheDocsBlock(t *testing.T) {
	const version = 20261203030000
	const section = "Rolling back the release that records stacked merges"
	const mark = "alter table pull_requests drop column if exists merged_into_issue_base;"
	migration := migrationNames(t, version)[0]
	name := "the header of " + migration
	assertIsTheGuidesBlock(t, heldBlock{Text: headersWayBack(t, version, name), Name: name, Label: "the header",
		Why: "the store test runs the header's block and an operator runs the guide's"}, section, mark)
	if err := entryLinkIn(shippedPages(t), migration, section); err != nil {
		t.Error(err)
	}
}

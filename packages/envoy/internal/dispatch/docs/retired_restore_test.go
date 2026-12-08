package docs

import (
	"context"
	"errors"
	"testing"
)

// The decisions restore leaves an issue for a later pass while a document of it owes its block
// index (restoreIssueDecisions' owing read, errBlockIndexOwed), and that read leaves a retired
// document out: a retired document takes no new version (retiredWriteRefusal), and the block
// index's owed pass is to leave it as it stands, so its null version is a debt no pass
// pays, and an issue held back by it would be left on every pass for as long as the document
// stands.
//
// DOC-1's spec holds the answered ask q-store, its decisions document a section citing that ask,
// and its notes, a third document, owe their block index. A first pass leaves DOC-1 for its block
// index and writes nothing, so the owing read reads the shape. The notes are then retired, their
// version still null, and the next pass writes the section as a reading into q-store's block and
// retires the decisions document. With the retirement test taken out of the owing read, the
// retired notes leave DOC-1 again.
func TestARetiredDocumentThatOwesItsBlockIndexHoldsNoRestoreBack(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const title = "The corpus lives in the database"
	const words = "The person ruled it in"
	issue := newRestoreIssue(t, "# Spec\n\n:::requirement{#r1}\nThe store holds the corpus.\n:::\n\n"+
		":::ask{#q-store urgency=\"med\" multiple=\"false\"}\nWhich store holds the corpus?\n:::\n")
	stored := issue.answer(issue.spec, "q-store", "The seeded database.")
	notes := issue.document("notes-md", "notes.md", false, "", "# Notes\n\nThe corpus is large.\n")
	decisions := issue.document("decisions-md", "decisions.md", false, "decisions", "# Decisions\n\n## "+title+"\n\n"+
		words+" dispatch://DOC-1/ask/"+stored+", which shapes dispatch://DOC-1/spec#b-r1.\n")
	heading := issue.headingID(decisions, title)
	if _, err := issue.database.Pool.Exec(ctx, `update document_block_versions set version = null where artifact_id = $1`, notes); err != nil {
		t.Fatalf("leave the notes owing their block index: %v", err)
	}
	step := NewDecisionStep(issue.database, "", nil)
	step.UseDocuments(issue.service)

	pass, err := step.RestoreAndConvert(ctx, "DOC", true, false)
	if err != nil || len(pass.Done) != 0 || len(pass.Failed) != 0 ||
		len(pass.Left) != 1 || pass.Left[0].Issue != "DOC-1" || !errors.Is(pass.Left[0].Reason, errBlockIndexOwed) {
		t.Fatalf("the pass while the live notes owe their block index answered %v, touched %+v, failed %+v and left %+v, want DOC-1 left for its block index",
			err, pass.Done, pass.Failed, pass.Left)
	}
	if readRetired(t, issue.database, decisions) || specVersions(t, issue.database, decisions) != 1 {
		t.Fatalf("the pass that left DOC-1 wrote its decisions document: retired %t at %d versions, want it standing at one",
			readRetired(t, issue.database, decisions), specVersions(t, issue.database, decisions))
	}

	retireCommitted(t, issue.database, notes)
	if indexed := issue.indexedVersion(notes); indexed != 0 {
		t.Fatalf("the retired notes' block index stands at version %d, want it owed (null)", indexed)
	}
	pass, err = step.RestoreAndConvert(ctx, "DOC", true, false)
	if err != nil || len(pass.Failed) != 0 || len(pass.Left) != 0 {
		t.Fatalf("the pass once the notes that owe their block index are retired answered %v, failed %+v and left %+v, want DOC-1 taken",
			err, pass.Failed, pass.Left)
	}
	if len(pass.Done) != 1 || pass.Done[0].Issue != "DOC-1" || pass.Done[0].Readings != 1 || !pass.Done[0].Retired {
		t.Fatalf("the pass once the notes are retired touched %+v, want DOC-1's section a reading and its decisions document retired", pass.Done)
	}
	issue.requireReadingWithLinks(decisions, heading, stored, issue.spec, "q-store", words)
}

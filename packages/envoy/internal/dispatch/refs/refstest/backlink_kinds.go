// Package refstest holds what the tests of refs and of other packages read of refs and no code of
// refs reads: the node kinds refs.BacklinkCounts answers for (BacklinkKinds); the count's
// statement as refs.backlinkCountSQL wrote it at main 16d6d3e2ae80, for the shapes the issue read
// sends (Main16d6d3e2BacklinkCountSQL), the oracle and the slow control of the count's tests; and
// the whole-view count a release before refs.BacklinkCounts read graph_edges arm by arm ran, which
// the arms of the count must add up to (ViewBacklinkCountSQL, ViewBacklinkCounts). It is an
// ordinary package rather than a _test.go file because Go cannot share test-only code across
// packages, and it imports nothing of refs, so refs's own tests can import it: refs's
// TestRefstestBacklinkKindsAreTheArmTablesKinds holds the copy of the kinds kept here to refs's
// own table.
//
// Main's statement at 16d6d3e2 plays two parts. For api's TestBacklinkCountEqualsTodaysStatement
// and TestIssueReadAnswerUnchangedInEveryForm it is the oracle every later count is held to. For
// refs's TestBacklinkCountStatementReadsEveryArmThroughAnIndex and
// TestIssueBacklinkCountReadsInProportionToItsSources it is the slow control their plan checks
// must fail on: the first finds a sort in a correlated subplan of the statement's plan, the second
// a read of more buffers than its bound. A statement that has neither passes both checks, so it
// cannot be that control, which is why these files stay as they are. A change that means only to
// make the count cheaper is held to them in both parts. A change that means a count to answer
// otherwise keeps them as the refs cases' control, changes what the two api equality cases expect
// for the counts it alters, and lists in its pull request which counts differ and why.
package refstest

// BacklinkKinds is every node kind refs.BacklinkCounts answers for, sorted, a fresh slice for each
// caller: a copy of the keys of refs's arm table, which is what the count refuses a kind for not
// holding, held equal to them by refs's TestRefstestBacklinkKindsAreTheArmTablesKinds. A test
// outside refs counts the same kinds the count itself declares rather than keeping a list of its
// own (docs.TestGraphEdgesLosesEveryArmOverAMovedKind).
func BacklinkKinds() []string {
	return []string{"artifact", "ask", "ask_block", "block", "comment", "comment_block", "component",
		"constraint", "interaction", "issue", "lens", "lens_block", "lens_kind", "message", "message_block",
		"page", "person", "risk", "role", "session"}
}

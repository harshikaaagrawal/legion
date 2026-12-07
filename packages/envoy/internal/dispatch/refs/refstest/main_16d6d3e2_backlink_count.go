package refstest

import (
	"embed"
	"slices"
	"strings"
	"testing"
)

// main16d6d3e2BacklinkCount is the count's statement as refs.backlinkCountSQL wrote it at main
// 16d6d3e2ae80 of cybermonklabs/legion, for the shapes the issue read sends: one file for each, an
// issue's own count and its open asks' counts, each over one address and over an array of them.
// The package comment says what a change that means a count to answer otherwise does with these
// files.
//
//go:embed main-16d6d3e2-backlink-count/*.sql
var main16d6d3e2BacklinkCount embed.FS

// askExclusions is refs.AskBacklinkExclusions, the kinds every ask count leaves out, as the ask
// files were written with them. A copy, since this package imports nothing of refs.
var askExclusions = []string{"replies_to", "part_of"}

// Main16d6d3e2BacklinkCountSQL is the statement api's TestBacklinkCountEqualsTodaysStatement and
// TestIssueReadAnswerUnchangedInEveryForm hold refs's statement to, and the slow control refs's
// TestBacklinkCountStatementReadsEveryArmThroughAnIndex and
// TestIssueBacklinkCountReadsInProportionToItsSources require their plan checks to fail on: main's
// statement at 16d6d3e2 (main16d6d3e2BacklinkCount) for toKind's addresses with excludeKinds left
// out, binding one address as itself where one is set (refs.backlinkCountStatement). It binds the
// same parameters as the statement it stands for, so an api case sends it in that one's place
// (refs.WithCountStatement) and compares what each counts, and a refs case plans it with the same
// arguments beside that one. It holds the issue read's two shapes alone, an issue with no
// exclusion and an ask with refs.AskBacklinkExclusions; ok is false for any other.
func Main16d6d3e2BacklinkCountSQL(toKind string, excludeKinds []string, one bool) (string, bool) {
	switch {
	case toKind == "issue" && len(excludeKinds) == 0:
	case toKind == "ask" && slices.Equal(excludeKinds, askExclusions):
	default:
		return "", false
	}
	shape := "many"
	if one {
		shape = "one"
	}
	text, err := main16d6d3e2BacklinkCount.ReadFile("main-16d6d3e2-backlink-count/" + toKind + "-" + shape + ".sql")
	if err != nil {
		return "", false
	}
	return strings.TrimSuffix(string(text), "\n"), true
}

// countHead and countTail are what every count's statement is written between: the union of its
// arms, grouped by the address each counts (refs.backlinkCountSQL).
const (
	countHead = `select to_id, count(*)::int from (`
	countTail = `) edge (to_id) group by to_id`
)

// WithBlockTupleArmTwice is statement, a count's statement of main's at 16d6d3e2 or of refs's,
// with each of its block-tuples arms, the store's links of document blocks, read twice: the
// control the count's equality tests must fail on, since a seed whose tuples those arms count then
// counts each twice. An ask's count holds two, one over the ask and one over its current parts. ok
// is false where statement is no count's statement or holds no such arm.
func WithBlockTupleArmTwice(statement string) (string, bool) {
	if !strings.HasPrefix(statement, countHead) || !strings.HasSuffix(statement, countTail) {
		return "", false
	}
	var arms []string
	doubled := false
	for _, arm := range strings.Split(statement[len(countHead):len(statement)-len(countTail)], " union all ") {
		arms = append(arms, arm)
		if strings.Contains(arm, "graph_tuples") && strings.Contains(arm, "from_kind = 'block'") &&
			strings.Contains(arm, "block_ref_listed(block_pointer_targets(") {
			arms = append(arms, arm)
			doubled = true
		}
	}
	if !doubled {
		return "", false
	}
	return countHead + strings.Join(arms, " union all ") + countTail, true
}

// mainCredential is the acting credential, bound as $3, as main's statements at 16d6d3e2 read it:
// main bound the author the credential proved, its kind and id, as the whole argument. This build
// binds the credential with that author beside it, under "author" (graphstore.ActingCredential),
// and compares that author (graphstore.AuthorIsSQL), so provedAuthor is the same author read off
// this build's argument.
const (
	mainCredential = `($3::jsonb)`
	provedAuthor   = `($3::jsonb -> 'author')`
)

// Main16d6d3e2Statement is the rewrite of a count's statement (refs.CountStatement) that sends
// main's statement at 16d6d3e2 (Main16d6d3e2BacklinkCountSQL) in its place: the oracle the count's
// statement is held to. Each read of the acting credential in main's text becomes a read of the
// author this build binds beside it (mainCredential, provedAuthor), so the oracle compares the
// author main's compared; the files stay as main wrote them, which the refs cases plan as their
// control. It is a plain func type, which refs.WithCountStatement takes as a refs.CountStatement,
// since this package imports nothing of refs. A count main's statements at 16d6d3e2 do not hold,
// and a statement of main's that reads no credential to rewrite, fails t and sends the statement
// it was given, so the read still runs a statement and answers.
func Main16d6d3e2Statement(t testing.TB) func(statement, toKind string, excludeKinds []string, one bool) string {
	return func(statement, toKind string, excludeKinds []string, one bool) string {
		atMain, ok := Main16d6d3e2BacklinkCountSQL(toKind, excludeKinds, one)
		if !ok {
			t.Errorf("no statement of main's at 16d6d3e2 for a %s count excluding %v; the count's own is sent", toKind, excludeKinds)
			return statement
		}
		if !strings.Contains(atMain, mainCredential) {
			t.Errorf("main's statement at 16d6d3e2 for a %s count excluding %v reads no %s to rewrite to %s; the count's own is sent",
				toKind, excludeKinds, mainCredential, provedAuthor)
			return statement
		}
		return strings.ReplaceAll(atMain, mainCredential, provedAuthor)
	}
}

// BlockTuplesTwice is the rewrite of a count's statement (refs.CountStatement) that sends it with
// its block-tuples arms read twice (WithBlockTupleArmTwice): the control a comparison with the
// oracle must fail on, which it can only where the seed fills those arms. A statement that holds
// no such arm fails t and is sent as it is, so the read still runs a statement and answers.
func BlockTuplesTwice(t testing.TB) func(statement, toKind string, excludeKinds []string, one bool) string {
	return func(statement, toKind string, _ []string, _ bool) string {
		twice, ok := WithBlockTupleArmTwice(statement)
		if !ok {
			t.Errorf("the %s count's statement holds no block-tuples arm to read twice; it is sent as it is", toKind)
			return statement
		}
		return twice
	}
}

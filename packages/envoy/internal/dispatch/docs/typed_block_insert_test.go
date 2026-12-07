package docs

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
)

// typedInsertFixture holds a requirement, an ask with its question and two options, a check, a
// callout holding a list, and a paragraph at the document's own level.
const typedInsertFixture = ":::requirement{#r1}\nThe read succeeds.\n:::\n\n" +
	":::ask{#a1 urgency=\"med\" multiple=\"false\" state=\"open\"}\nWhich transport?\n\n- NATS\n- HTTP\n:::\n\n" +
	":::check{#k1 serves=\"dispatch://CORE-1/spec#b-r1\" surface=\"cli\" run=\"go test ./...\"}\nThe read returns 200.\n:::\n\n" +
	":::callout{#c1 kind=\"note\"}\n- one\n- two\n:::\n\n" +
	"After.\n"

// An insert anchored on a block inside a typed block lands beside that block, inside the typed
// block, whether the anchor names the block or quotes its text, after it or before it: the
// typed block's children are where the anchor names. A list item is such a parent too, so a
// paragraph anchored on the text of an item of a list in a callout lands in that item, beside its
// text; list content anchored on an ask's option joins the options. An anchor at the document's own
// level, or on a typed block's own block, lands beside that block, among the document's blocks.
func TestAnInsertLandsInsideTheTypedBlockHoldingItsAnchor(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		op   func(t *testing.T, tree *pmdoc.Node) model.EditOp
		// old and new are the stretch of the fixture's rendering the insert rewrites.
		old, new string
	}{
		{
			name: "after a requirement's paragraph, by its block",
			op: func(t *testing.T, tree *pmdoc.Node) model.EditOp {
				return model.EditOp{Op: "insert", After: "block:" + blockIDOfText(t, tree, "The read succeeds."), Markdown: "Within a second."}
			},
			old: "The read succeeds.\n:::\n", new: "The read succeeds.\n\nWithin a second.\n:::\n",
		},
		{
			name: "before a requirement's paragraph, by its block",
			op: func(t *testing.T, tree *pmdoc.Node) model.EditOp {
				return model.EditOp{Op: "insert", Before: "block:" + blockIDOfText(t, tree, "The read succeeds."), Markdown: "First."}
			},
			old: "{#r1}\nThe read succeeds.\n", new: "{#r1}\nFirst.\n\nThe read succeeds.\n",
		},
		{
			name: "after a requirement's paragraph, by a quote of it",
			op: func(*testing.T, *pmdoc.Node) model.EditOp {
				return model.EditOp{Op: "insert", After: "read succeeds", Markdown: "Within a second."}
			},
			old: "The read succeeds.\n:::\n", new: "The read succeeds.\n\nWithin a second.\n:::\n",
		},
		{
			name: "after an ask's question",
			op: func(t *testing.T, tree *pmdoc.Node) model.EditOp {
				return model.EditOp{Op: "insert", After: "block:" + blockIDOfText(t, tree, "Which transport?"), Markdown: "The one the daemon holds."}
			},
			old: "Which transport?\n\n- NATS", new: "Which transport?\n\nThe one the daemon holds.\n\n- NATS",
		},
		{
			name: "an option after an ask's option",
			op: func(t *testing.T, tree *pmdoc.Node) model.EditOp {
				return model.EditOp{Op: "insert", After: "block:" + blockIDOfText(t, tree, "NATS"), Markdown: "- gRPC"}
			},
			old: "- NATS\n- HTTP\n", new: "- NATS\n- gRPC\n- HTTP\n",
		},
		{
			name: "after a check's paragraph",
			op: func(t *testing.T, tree *pmdoc.Node) model.EditOp {
				return model.EditOp{Op: "insert", After: "block:" + blockIDOfText(t, tree, "The read returns 200."), Markdown: "Within a second."}
			},
			old: "The read returns 200.\n:::\n", new: "The read returns 200.\n\nWithin a second.\n:::\n",
		},
		{
			name: "a paragraph after the text of an item of a callout's list",
			op: func(t *testing.T, tree *pmdoc.Node) model.EditOp {
				return model.EditOp{Op: "insert", After: "block:" + blockIDOfText(t, tree, "one"), Markdown: "Noted."}
			},
			old: "- one\n- two\n:::\n", new: "- one\n\n  Noted.\n- two\n:::\n",
		},
		{
			name: "after a paragraph at the document's level",
			op: func(t *testing.T, tree *pmdoc.Node) model.EditOp {
				return model.EditOp{Op: "insert", After: "block:" + blockIDOfText(t, tree, "After."), Markdown: "Closing."}
			},
			old: "After.\n", new: "After.\n\nClosing.\n",
		},
		{
			name: "after a requirement's own block",
			op: func(*testing.T, *pmdoc.Node) model.EditOp {
				return model.EditOp{Op: "insert", After: "block:r1", Markdown: "Beside it."}
			},
			old: "The read succeeds.\n:::\n\n", new: "The read succeeds.\n:::\n\nBeside it.\n\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := parseInput(typedInsertFixture)
			if err != nil {
				t.Fatal(err)
			}
			before, err := renderTree(tree)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(before, test.old) {
				t.Fatalf("the fixture renders %q, which holds no %q", before, test.old)
			}
			out, err := applyAlone(tree, test.op(t, tree))
			if err != nil {
				t.Fatal(err)
			}
			markdown, err := renderTree(out)
			if err != nil {
				t.Fatal(err)
			}
			if want := strings.Replace(before, test.old, test.new, 1); markdown != want {
				t.Fatalf("after the insert = %q, want %q", markdown, want)
			}
		})
	}
}

// An insert anchored inside a typed block whose content rule cannot hold its markdown there is
// refused, naming the anchor, the typed block, its rule and what breaks it, and the anchor that
// writes the markdown beside the typed block instead. A paragraph after an ask's options is
// anchored on the options list's own block: one anchored on an option's text lands in that
// option's item, beside its text (TestAnInsertLandsInsideTheListItemOrQuoteHoldingItsAnchor).
func TestAnInsertATypedBlocksRuleCannotHoldIsRefused(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, text, markdown, holder string
		// list anchors the insert on the list holding text, where text's own block is anchored
		// otherwise.
		before, list bool
		rule         pmdoc.BlockContentRule
		broken, says string
	}{
		{
			name: "a heading in a requirement", text: "The read succeeds.", markdown: "## Latency",
			holder: "r1", rule: pmdoc.BlockContentParagraphs, broken: "a heading",
			says: `lands inside the requirement block "r1", whose content rule, paragraph+, cannot hold a heading there; write what that rule holds there, or anchor the insert on the requirement block itself (after: "block:r1") to write the markdown beside it`,
		},
		{
			name: "a list in a check", text: "The read returns 200.", markdown: "- one more", before: true,
			holder: "k1", rule: pmdoc.BlockContentParagraphs, broken: "a bullet list",
			says: `(before: "block:k1")`,
		},
		{
			name: "a paragraph after an ask's options", text: "HTTP", list: true, markdown: "Pick one by Friday.",
			holder: "a1", rule: pmdoc.BlockContentParagraphsOptionalBulletList, broken: "a paragraph after its options",
			says: `cannot hold a paragraph after its options there`,
		},
		{
			name: "a second option list after an ask's question", text: "Which transport?", markdown: "- gRPC",
			holder: "a1", rule: pmdoc.BlockContentParagraphsOptionalBulletList, broken: "a second bullet list",
			says: `cannot hold a second bullet list there`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := parseInput(typedInsertFixture)
			if err != nil {
				t.Fatal(err)
			}
			anchor := "block:" + blockIDOfText(t, tree, test.text)
			if test.list {
				anchor = "block:" + listIDOfText(t, tree, test.text)
			}
			op := model.EditOp{Op: "insert", After: anchor, Markdown: test.markdown}
			field := "after"
			if test.before {
				op, field = model.EditOp{Op: "insert", Before: anchor, Markdown: test.markdown}, "before"
			}
			_, err = applyAlone(tree, op)
			var refusal *ErrInsertDoesNotFit
			if !errors.As(err, &refusal) {
				t.Fatalf("insert of %q at %q: error = %v, want ErrInsertDoesNotFit", test.markdown, test.text, err)
			}
			if refusal.Field != field || refusal.Anchor != anchor || refusal.HolderID != test.holder || refusal.Rule != test.rule || refusal.Broken != test.broken {
				t.Fatalf("refusal = %+v, want %s %q in %q under %s, broken by %s", refusal, field, anchor, test.holder, test.rule, test.broken)
			}
			if !isEditRefusal(err) {
				t.Fatalf("isEditRefusal(%v) = false: the route would bury the refusal", err)
			}
			if !strings.Contains(err.Error(), test.says) || !strings.Contains(err.Error(), "insert "+field+" "+`"`+anchor+`"`) {
				t.Fatalf("refusal = %q, want it to name the anchor and say %q", err.Error(), test.says)
			}
		})
	}
}

// readingFixture holds a paragraph the rows move, a decision closing with two readings, an ask
// closing with one after its question and its two options, as a stored document holds them
// (pmdoc.ParseRendering), and a paragraph at the document's own level.
const readingFixture = "Moved.\n\n::::decision{#d1}\nWe ship on Friday.\n\n" +
	":::reading{#r1}\nThe agent reads it as Friday.\n:::\n\n:::reading{#r2}\nThe agent reads it as Monday.\n:::\n::::\n\n" +
	"::::ask{#a1 urgency=\"med\" multiple=\"false\" state=\"open\"}\nWhich day?\n\n- Friday\n- Monday\n\n:::reading{#r3}\nThe agent reads it as Sunday.\n:::\n::::\n\n" +
	"After.\n"

// readingHeadingFixture holds a heading the row moves and a decision closing with two readings.
const readingHeadingFixture = "## Latency\n\n::::decision{#d1}\nWe ship on Friday.\n\n" +
	":::reading{#r1}\nThe agent reads it as Friday.\n:::\n\n:::reading{#r2}\nThe agent reads it as Monday.\n:::\n::::\n"

// freeTextAskFixture holds an ask with a question and no options, closing with two readings.
const freeTextAskFixture = "::::ask{#a2 urgency=\"med\" multiple=\"false\" state=\"open\"}\nWhich day?\n\n" +
	":::reading{#r4}\nThe agent reads it as Friday.\n:::\n\n:::reading{#r5}\nThe agent reads it as Monday.\n:::\n::::\n"

// readingOutline is blocks as the rows of TestAWriteIntoABlockClosingWithReadingsIsWeighedOverItsContent
// write a document, joined by " | ": a paragraph as its text, a heading as "# " and its text, a
// bullet list as each item's text after "- ", and any other block, a typed block, as its id and
// its children in brackets.
func readingOutline(blocks []*pmdoc.Node) string {
	parts := make([]string, len(blocks))
	for index, block := range blocks {
		switch block.Type {
		case "paragraph":
			parts[index] = pmdoc.TextContent(block)
		case "heading":
			parts[index] = "# " + pmdoc.TextContent(block)
		case "bullet_list":
			items := make([]string, len(block.Children))
			for at, item := range block.Children {
				items[at] = "- " + pmdoc.TextContent(item)
			}
			parts[index] = strings.Join(items, " ")
		default:
			parts[index] = blockID(block) + "[" + readingOutline(block.Children) + "]"
		}
	}
	return strings.Join(parts, " | ")
}

// readingAnswer is an edit's answer as those rows write it: the outline of the document it writes
// (readingOutline), or the code its refusal answers with.
func readingAnswer(tree *pmdoc.Node, err error) string {
	var doesNotFit *ErrInsertDoesNotFit
	var invalid *ErrInvalidOp
	switch {
	case err == nil:
		return readingOutline(tree.Children)
	case errors.As(err, &doesNotFit):
		return "INSERT_DOES_NOT_FIT"
	case errors.As(err, &invalid):
		return "INVALID_OP"
	}
	return err.Error()
}

// namedAnchor is an anchor a refusal names on a block, ` (after: "block:d1")`: its field and the
// block's id.
var namedAnchor = regexp.MustCompile(`\((after|before): "block:([^"]*)"\)`)

// The readings a decision or an ask closes with are no part of its content rule
// (pmdoc.TypedContent), so a write into such a block is weighed by that rule over the content
// before them. In the decision, whose rule holds any block, a paragraph or a moved block lands
// ahead of the readings, and one that would stand after a reading, between the readings or after
// the last, is refused naming the first reading, before which it fits, and the decision itself; a
// heading inserted or moved inside a reading is refused naming the decision, since an anchor on
// the reading's own block lands among the readings. A reading inserted beside one of the
// decision's readings, or after its paragraph, lands among the readings it closes with; markdown
// holding a reading that the rule cannot hold where it lands is refused naming no anchor outside
// the decision, where a reading stands nowhere. In the ask, whose rule holds no paragraph and no
// second list after its options, such a write is refused before its reading and after it alike,
// naming the rule, what breaks it and the ask itself; in an ask with no options, whose rule holds
// a paragraph ahead of its readings, a paragraph after its last reading is refused naming its
// first reading and the ask itself, as in the decision, and one the ask's length limit cannot
// hold ahead of its readings, inserted or moved there, is refused naming the ask alone. Each
// anchor a refusal names is followed: the edit sent again with its last op on that anchor is
// taken, by the batch and by the ask check the route runs over the tree the batch writes
// (validateEditedAskBlocks), and the row says where that op lands. A delete of a reading keeping
// a paragraph an earlier insert wrote into it is taken where the paragraph then stands ahead of
// the decision's other reading, and refused where it would stand after a reading or after the
// ask's options; a delete of the decision keeping a reading an earlier insert wrote into it is
// refused advising that reading's own delete alone; a move of a reading is refused naming the
// block holding it. Each row says main's answer, and why the edit's answer differs where it does.
func TestAWriteIntoABlockClosingWithReadingsIsWeighedOverItsContent(t *testing.T) {
	t.Parallel()
	tree, err := pmdoc.ParseRendering(readingFixture)
	if err != nil {
		t.Fatal(err)
	}
	decisionText := "block:" + blockIDOfText(t, tree, "We ship on Friday.")
	firstReadingText := "block:" + blockIDOfText(t, tree, "The agent reads it as Friday.")
	lastReadingText := "block:" + blockIDOfText(t, tree, "The agent reads it as Monday.")
	askReadingText := "block:" + blockIDOfText(t, tree, "The agent reads it as Sunday.")
	question := "block:" + blockIDOfText(t, tree, "Which day?")
	movedBlock := blockIDOfText(t, tree, "Moved.")
	headed, err := pmdoc.ParseRendering(readingHeadingFixture)
	if err != nil {
		t.Fatal(err)
	}
	headingBlock := blockIDOfText(t, headed, "Latency")
	headedReadingText := "block:" + blockIDOfText(t, headed, "The agent reads it as Monday.")
	freeText, err := pmdoc.ParseRendering(freeTextAskFixture)
	if err != nil {
		t.Fatal(err)
	}
	// long is a paragraph that puts the free-text ask over its length limit wherever the ask holds
	// it, and longFirst a document holding it ahead of that ask.
	long := strings.Repeat("a", contracts.DispatchEventBodyMax)
	longFirst, err := pmdoc.ParseRendering(long + "\n\n" + freeTextAskFixture)
	if err != nil {
		t.Fatal(err)
	}
	longBlock := blockIDOfText(t, longFirst, long)
	const limit = contracts.DispatchEventBodyMax
	longAsk := AskWordingUnits("Which day?\n\n"+long, nil)
	const (
		moved, decided, asked, options, closing = "Moved.", "We ship on Friday.", "Which day?", "- Friday - Monday", "After."
		r1, r2, r3                              = "r1[The agent reads it as Friday.]", "r2[The agent reads it as Monday.]", "r3[The agent reads it as Sunday.]"
		r4, r5, r9                              = "r4[The agent reads it as Friday.]", "r5[The agent reads it as Monday.]", "r9[The agent reads it as Tuesday.]"
		said, kept, heading, sunday             = "And say so.", "Kept.", "# Latency", "- Sunday"
		reading                                 = ":::reading{#r9}\nThe agent reads it as Tuesday.\n:::"
		askRule                                 = pmdoc.BlockContentParagraphsOptionalBulletList
	)
	outline := func(blocks ...string) string { return strings.Join(blocks, " | ") }
	d1 := func(children ...string) string { return "d1[" + outline(children...) + "]" }
	a1 := func(children ...string) string { return "a1[" + outline(children...) + "]" }
	a2 := func(children ...string) string { return "a2[" + outline(children...) + "]" }
	decision, theAsk, freeTextAsk := d1(decided, r1, r2), a1(asked, options, r3), a2(asked, r4, r5)
	type followed struct {
		// field and block are an anchor the refusal names, and want the edit's answer once its last
		// op is sent again on that anchor.
		field, block, want string
	}
	for _, test := range []struct {
		name string
		// tree is the document the edit is sent to, readingFixture's where it is nil.
		tree *pmdoc.Node
		ops  []model.EditOp
		// want is the edit's answer (readingAnswer) and main main's, written as want is; why says
		// what makes want better where the two differ.
		want, main, why string
		// holder, rule and broken are what an INSERT_DOES_NOT_FIT refusal names: the block the write
		// lands in, its content rule and what breaks it. says is a stretch of the refusal's text,
		// and saysNot one it does not hold.
		holder                string
		rule                  pmdoc.BlockContentRule
		broken, says, saysNot string
		// follow is each anchor the refusal names, in the order it names them.
		follow []followed
	}{
		{
			name: "a paragraph after the decision's paragraph",
			ops:  []model.EditOp{{Op: "insert", After: decisionText, Markdown: said}},
			want: outline(moved, d1(decided, said, r1, r2), theAsk, closing),
			main: outline(moved, decision, said, theAsk, closing),
			why:  "main writes the paragraph beside the decision, at the document's level; R3 lands it beside the decision's paragraph, inside the decision, ahead of its readings",
		},
		{
			name: "a paragraph before the decision's first reading",
			ops:  []model.EditOp{{Op: "insert", Before: "block:r1", Markdown: said}},
			want: outline(moved, d1(decided, said, r1, r2), theAsk, closing),
			main: outline(moved, said, decision, theAsk, closing),
			why:  "main writes the paragraph before the decision, at the document's level; R3 lands it beside the first reading, inside the decision, ahead of its readings",
		},
		{
			name: "a paragraph after the decision's first reading, between its readings",
			ops:  []model.EditOp{{Op: "insert", After: "block:r1", Markdown: said}},
			want: "INSERT_DOES_NOT_FIT", main: outline(moved, decision, said, theAsk, closing),
			why:    "main writes the paragraph beside the decision, where the anchor on the decision the refusal names writes it too; R3 lands it in the decision, whose rule cannot hold it after a reading",
			holder: "d1", rule: pmdoc.BlockContentBlocks, broken: "a reading",
			says: `insert after "block:r1" lands inside the decision block "d1", after its reading "r1", and the readings it closes with stand last, after its content; anchor the insert on that reading (before: "block:r1") to write the markdown ahead of them, or anchor the insert on the decision block itself (after: "block:d1") to write the markdown beside it`,
			follow: []followed{
				{field: "before", block: "r1", want: outline(moved, d1(decided, said, r1, r2), theAsk, closing)},
				{field: "after", block: "d1", want: outline(moved, decision, said, theAsk, closing)},
			},
		},
		{
			name: "a paragraph after the decision's last reading",
			ops:  []model.EditOp{{Op: "insert", After: "block:r2", Markdown: said}},
			want: "INSERT_DOES_NOT_FIT", main: outline(moved, decision, said, theAsk, closing),
			why:    "main writes the paragraph beside the decision, where the anchor on the decision the refusal names writes it too; R3 lands it in the decision, whose rule cannot hold it after a reading",
			holder: "d1", rule: pmdoc.BlockContentBlocks, broken: "a reading",
			says: `insert after "block:r2" lands inside the decision block "d1", after its reading "r1", and the readings it closes with stand last, after its content; anchor the insert on that reading (before: "block:r1") to write the markdown ahead of them, or anchor the insert on the decision block itself (after: "block:d1") to write the markdown beside it`,
			follow: []followed{
				{field: "before", block: "r1", want: outline(moved, d1(decided, said, r1, r2), theAsk, closing)},
				{field: "after", block: "d1", want: outline(moved, decision, said, theAsk, closing)},
			},
		},
		{
			name: "a reading after the decision's first reading, between its readings",
			ops:  []model.EditOp{{Op: "insert", After: "block:r1", Markdown: reading}},
			want: outline(moved, d1(decided, r1, r9, r2), theAsk, closing), main: "INVALID_OP",
			why: "main reads the reading at the document's level, where it writes the insert, and refuses it there; R3 lands it beside the first reading, inside the decision, among the readings it closes with",
		},
		{
			name: "a reading before the decision's first reading",
			ops:  []model.EditOp{{Op: "insert", Before: "block:r1", Markdown: reading}},
			want: outline(moved, d1(decided, r9, r1, r2), theAsk, closing), main: "INVALID_OP",
			why: "main reads the reading at the document's level, where it writes the insert, and refuses it there; R3 lands it beside the first reading, inside the decision, first of the readings it closes with",
		},
		{
			name: "a reading after the decision's last reading",
			ops:  []model.EditOp{{Op: "insert", After: "block:r2", Markdown: reading}},
			want: outline(moved, d1(decided, r1, r2, r9), theAsk, closing), main: "INVALID_OP",
			why: "main reads the reading at the document's level, where it writes the insert, and refuses it there; R3 lands it beside the last reading, inside the decision, last of the readings it closes with",
		},
		{
			name: "a reading after the decision's paragraph",
			ops:  []model.EditOp{{Op: "insert", After: decisionText, Markdown: reading}},
			want: outline(moved, d1(decided, r9, r1, r2), theAsk, closing), main: "INVALID_OP",
			why: "main reads the reading at the document's level, where it writes the insert, and refuses it there; R3 lands it beside the decision's paragraph, inside the decision, at the end of its content, ahead of its readings",
		},
		{
			name: "a paragraph and a reading after the decision's first reading",
			ops:  []model.EditOp{{Op: "insert", After: "block:r1", Markdown: said + "\n\n" + reading}},
			want: "INSERT_DOES_NOT_FIT", main: "INVALID_OP",
			why:    "main reads the reading at the document's level and refuses it there; R3 lands both in the decision, whose rule cannot hold the paragraph after a reading, and names only the anchor before the first reading, since no anchor outside the decision writes a reading",
			holder: "d1", rule: pmdoc.BlockContentBlocks, broken: "a reading",
			says:    `insert after "block:r1" lands inside the decision block "d1", after its reading "r1", and the readings it closes with stand last, after its content; anchor the insert on that reading (before: "block:r1") to write the markdown ahead of them`,
			saysNot: `(after: "block:d1")`,
			follow:  []followed{{field: "before", block: "r1", want: outline(moved, d1(decided, said, r9, r1, r2), theAsk, closing)}},
		},
		{
			name: "a reading before the decision's paragraph",
			ops:  []model.EditOp{{Op: "insert", Before: decisionText, Markdown: reading}},
			want: "INSERT_DOES_NOT_FIT", main: "INVALID_OP",
			why:    "main reads the reading at the document's level and refuses it there; R3 lands it in the decision, whose rule cannot hold a reading ahead of its content, and names no anchor, since no anchor outside the decision writes a reading",
			holder: "d1", rule: pmdoc.BlockContentBlocks, broken: "a reading",
			says:    `lands inside the decision block "d1", whose content rule, block+, cannot hold a reading there; write what that rule holds there; a reading stands only at the end of the decision block, after its content, and nowhere outside it`,
			saysNot: `(before: "block:d1")`,
		},
		{
			name: "a heading beside the decision",
			ops:  []model.EditOp{{Op: "insert", After: "block:d1", Markdown: "## Latency"}},
			want: outline(moved, decision, heading, theAsk, closing), main: outline(moved, decision, heading, theAsk, closing),
		},
		{
			name: "a heading inside the decision's last reading",
			ops:  []model.EditOp{{Op: "insert", After: lastReadingText, Markdown: "## Latency"}},
			want: "INSERT_DOES_NOT_FIT", main: outline(moved, decision, heading, theAsk, closing),
			why:    "main writes the heading beside the decision, where the anchor the refusal names writes it too; R3 lands it in the reading, which holds paragraphs alone",
			holder: "r2", rule: pmdoc.BlockContentParagraphs, broken: "a heading",
			says:   `lands inside the reading block "r2", whose content rule, paragraph+, cannot hold a heading there; write what that rule holds there, or anchor the insert on the decision block holding it (after: "block:d1") to write the markdown beside that block`,
			follow: []followed{{field: "after", block: "d1", want: outline(moved, decision, heading, theAsk, closing)}},
		},
		{
			name: "a heading moved into the decision's last reading",
			tree: headed,
			ops:  []model.EditOp{{Op: "move", Block: headingBlock, After: headedReadingText}},
			want: "INSERT_DOES_NOT_FIT", main: outline(decision, heading),
			why:    "main lands the heading beside the decision, where the anchor the refusal names lands it too; R3 lands it in the reading, which holds paragraphs alone",
			holder: "r2", rule: pmdoc.BlockContentParagraphs, broken: "a heading",
			says:   `lands inside the reading block "r2", whose content rule, paragraph+, cannot hold a heading there; anchor the move on the decision block holding it (after: "block:d1") to land the block beside that block`,
			follow: []followed{{field: "after", block: "d1", want: outline(decision, heading)}},
		},
		{
			name: "a block moved before the decision's first reading",
			ops:  []model.EditOp{{Op: "move", Block: movedBlock, Before: "block:r1"}},
			want: outline(d1(decided, moved, r1, r2), theAsk, closing), main: outline(moved, decision, theAsk, closing),
			why: "main lands the block before the decision, where it already stands; R3 lands it beside the first reading, inside the decision, ahead of its readings",
		},
		{
			name: "a block moved after the decision's first reading, between its readings",
			ops:  []model.EditOp{{Op: "move", Block: movedBlock, After: "block:r1"}},
			want: "INSERT_DOES_NOT_FIT", main: outline(decision, moved, theAsk, closing),
			why:    "main lands the block beside the decision, where the anchor on the decision the refusal names lands it too; R3 lands it in the decision, whose rule cannot hold it after a reading",
			holder: "d1", rule: pmdoc.BlockContentBlocks, broken: "a reading",
			says: `move after "block:r1" lands inside the decision block "d1", after its reading "r1", and the readings it closes with stand last, after its content; anchor the move on that reading (before: "block:r1") to land the block ahead of them, or anchor the move on the decision block itself (after: "block:d1") to land the block beside it`,
			follow: []followed{
				{field: "before", block: "r1", want: outline(d1(decided, moved, r1, r2), theAsk, closing)},
				{field: "after", block: "d1", want: outline(decision, moved, theAsk, closing)},
			},
		},
		{
			name: "a block moved after the decision's last reading",
			ops:  []model.EditOp{{Op: "move", Block: movedBlock, After: "block:r2"}},
			want: "INSERT_DOES_NOT_FIT", main: outline(decision, moved, theAsk, closing),
			why:    "main lands the block beside the decision, where the anchor on the decision the refusal names lands it too; R3 lands it in the decision, whose rule cannot hold it after a reading",
			holder: "d1", rule: pmdoc.BlockContentBlocks, broken: "a reading",
			says: `move after "block:r2" lands inside the decision block "d1", after its reading "r1", and the readings it closes with stand last, after its content; anchor the move on that reading (before: "block:r1") to land the block ahead of them, or anchor the move on the decision block itself (after: "block:d1") to land the block beside it`,
			follow: []followed{
				{field: "before", block: "r1", want: outline(d1(decided, moved, r1, r2), theAsk, closing)},
				{field: "after", block: "d1", want: outline(decision, moved, theAsk, closing)},
			},
		},
		{
			name: "a move of the decision's reading",
			ops:  []model.EditOp{{Op: "move", Block: "r1", After: "block:r2"}},
			want: "INVALID_OP", main: "INVALID_OP",
			says: `invalid document operation field "block": outside Proof schema: reading "r1" moves only with the decision "d1" holding it; move that decision`,
		},
		{
			name: "the delete of the decision's first reading after an insert into it",
			ops:  []model.EditOp{{Op: "insert", After: firstReadingText, Markdown: kept}, {Op: "delete", Block: "r1"}},
			want: outline(moved, d1(decided, kept, r2), theAsk, closing), main: outline(moved, d1(decided, r2), kept, theAsk, closing),
			why: "main writes the paragraph beside the decision, so the delete takes the reading alone; R3 writes it in the reading, and the delete keeps it where the reading stood, ahead of the other reading",
		},
		{
			name: "the delete of the decision's last reading after an insert into it",
			ops:  []model.EditOp{{Op: "insert", After: lastReadingText, Markdown: kept}, {Op: "delete", Block: "r2"}},
			want: "INVALID_OP", main: outline(moved, d1(decided, r1), kept, theAsk, closing),
			why:  "main writes the paragraph beside the decision, so the delete takes the reading alone; R3 writes it in the reading, and the delete would keep it after the other reading, where the decision's rule cannot hold it",
			says: `they would stand in the decision "d1", after its reading "r1", and the readings it closes with stand last, after its content`,
		},
		{
			name: "the delete of the decision after an insert of a reading into it",
			ops:  []model.EditOp{{Op: "insert", Into: "block:d1", Markdown: reading}, {Op: "delete", Block: "d1"}},
			want: "INVALID_OP", main: outline(moved, theAsk, closing),
			why:     "main's delete takes the decision with the reading the insert wrote into it; this change's delete keeps where the decision stood the blocks an earlier insert of the edit wrote inside it, and a reading stands nowhere outside a decision or an ask",
			says:    `typed block "reading" "r9" stands only at the end of a decision or an ask, after that block's own content; delete those blocks by an operation of their own`,
			saysNot: "write them outside that block",
		},
		{
			name: "a second option list after the ask's question",
			ops:  []model.EditOp{{Op: "insert", After: question, Markdown: sunday}},
			want: "INSERT_DOES_NOT_FIT", main: outline(moved, decision, theAsk, sunday, closing),
			why:    "main writes the list beside the ask, where the anchor the refusal names writes it too; R3 lands it in the ask, whose rule cannot hold a second list",
			holder: "a1", rule: askRule, broken: "a second bullet list",
			says:   `lands inside the ask block "a1", whose content rule, paragraph+ bullet_list?, cannot hold a second bullet list there; write what that rule holds there, or anchor the insert on the ask block itself (after: "block:a1") to write the markdown beside it`,
			follow: []followed{{field: "after", block: "a1", want: outline(moved, decision, theAsk, sunday, closing)}},
		},
		{
			name: "a paragraph after the ask's reading",
			ops:  []model.EditOp{{Op: "insert", After: "block:r3", Markdown: said}},
			want: "INSERT_DOES_NOT_FIT", main: outline(moved, decision, theAsk, said, closing),
			why:    "main writes the paragraph beside the ask, where the anchor the refusal names writes it too; R3 lands it in the ask, whose rule cannot hold a paragraph after its options, ahead of its reading or after it",
			holder: "a1", rule: askRule, broken: "a paragraph after its options",
			says:   `insert after "block:r3" lands inside the ask block "a1", whose content rule, paragraph+ bullet_list?, cannot hold a paragraph after its options there; write what that rule holds there, or anchor the insert on the ask block itself (after: "block:a1") to write the markdown beside it`,
			follow: []followed{{field: "after", block: "a1", want: outline(moved, decision, theAsk, said, closing)}},
		},
		{
			name: "an option list after the ask's reading",
			ops:  []model.EditOp{{Op: "insert", After: "block:r3", Markdown: sunday}},
			want: "INSERT_DOES_NOT_FIT", main: outline(moved, decision, theAsk, sunday, closing),
			why:    "main writes the list beside the ask, where the anchor the refusal names writes it too; R3 lands it in the ask, whose rule cannot hold a second list, ahead of its reading or after it",
			holder: "a1", rule: askRule, broken: "a second bullet list",
			says:   `insert after "block:r3" lands inside the ask block "a1", whose content rule, paragraph+ bullet_list?, cannot hold a second bullet list there; write what that rule holds there, or anchor the insert on the ask block itself (after: "block:a1") to write the markdown beside it`,
			follow: []followed{{field: "after", block: "a1", want: outline(moved, decision, theAsk, sunday, closing)}},
		},
		{
			name: "a paragraph before the ask's reading",
			ops:  []model.EditOp{{Op: "insert", Before: "block:r3", Markdown: said}},
			want: "INSERT_DOES_NOT_FIT", main: outline(moved, decision, said, theAsk, closing),
			why:    "main writes the paragraph before the ask, where the anchor the refusal names writes it too; R3 lands it in the ask, whose rule cannot hold a paragraph after its options",
			holder: "a1", rule: askRule, broken: "a paragraph after its options",
			says:   `insert before "block:r3" lands inside the ask block "a1", whose content rule, paragraph+ bullet_list?, cannot hold a paragraph after its options there; write what that rule holds there, or anchor the insert on the ask block itself (before: "block:a1") to write the markdown beside it`,
			follow: []followed{{field: "before", block: "a1", want: outline(moved, decision, said, theAsk, closing)}},
		},
		{
			name: "an option list before the ask's reading",
			ops:  []model.EditOp{{Op: "insert", Before: "block:r3", Markdown: sunday}},
			want: "INSERT_DOES_NOT_FIT", main: outline(moved, decision, sunday, theAsk, closing),
			why:    "main writes the list before the ask, where the anchor the refusal names writes it too; R3 lands it in the ask, whose rule cannot hold a second list",
			holder: "a1", rule: askRule, broken: "a second bullet list",
			says:   `insert before "block:r3" lands inside the ask block "a1", whose content rule, paragraph+ bullet_list?, cannot hold a second bullet list there; write what that rule holds there, or anchor the insert on the ask block itself (before: "block:a1") to write the markdown beside it`,
			follow: []followed{{field: "before", block: "a1", want: outline(moved, decision, sunday, theAsk, closing)}},
		},
		{
			name: "a paragraph after the last reading of an ask with no options",
			tree: freeText,
			ops:  []model.EditOp{{Op: "insert", After: "block:r5", Markdown: said}},
			want: "INSERT_DOES_NOT_FIT", main: outline(freeTextAsk, said),
			why:    "main writes the paragraph beside the ask, where the anchor on the ask the refusal names writes it too; R3 lands it in the ask, whose rule cannot hold it after a reading",
			holder: "a2", rule: askRule, broken: "a reading",
			says: `insert after "block:r5" lands inside the ask block "a2", after its reading "r4", and the readings it closes with stand last, after its content; anchor the insert on that reading (before: "block:r4") to write the markdown ahead of them, or anchor the insert on the ask block itself (after: "block:a2") to write the markdown beside it`,
			follow: []followed{
				{field: "before", block: "r4", want: a2(asked, said, r4, r5)},
				{field: "after", block: "a2", want: outline(freeTextAsk, said)},
			},
		},
		{
			name: "a paragraph over the ask's length limit after the last reading of an ask with no options",
			tree: freeText,
			ops:  []model.EditOp{{Op: "insert", After: "block:r5", Markdown: long}},
			want: "INSERT_DOES_NOT_FIT", main: outline(freeTextAsk, long),
			why:    "main writes the paragraph beside the ask, where the anchor on the ask the refusal names writes it too; R3 lands it in the ask, whose rule cannot hold it after a reading, and the ask's length limit cannot hold it ahead of its readings",
			holder: "a2", rule: askRule, broken: "a reading",
			says: fmt.Sprintf(`insert after "block:r5" lands inside the ask block "a2", after its reading "r4", and the readings it closes with stand last, after its content; ahead of them, ask block "a2" is %d characters over the %d-character limit on its question and options (%d/%d); anchor the insert on the ask block itself (after: "block:a2") to write the markdown beside it`,
				longAsk-limit, limit, longAsk, limit),
			saysNot: `(before: "block:r4")`,
			follow:  []followed{{field: "after", block: "a2", want: outline(freeTextAsk, long)}},
		},
		{
			name: "a paragraph over the ask's length limit moved after the last reading of an ask with no options",
			tree: longFirst,
			ops:  []model.EditOp{{Op: "move", Block: longBlock, After: "block:r5"}},
			want: "INSERT_DOES_NOT_FIT", main: outline(freeTextAsk, long),
			why:    "main lands the paragraph beside the ask, where the anchor on the ask the refusal names lands it too; R3 lands it in the ask, whose rule cannot hold it after a reading, and the ask's length limit cannot hold it ahead of its readings",
			holder: "a2", rule: askRule, broken: "a reading",
			says: fmt.Sprintf(`move after "block:r5" lands inside the ask block "a2", after its reading "r4", and the readings it closes with stand last, after its content; ahead of them, ask block "a2" is %d characters over the %d-character limit on its question and options (%d/%d); anchor the move on the ask block itself (after: "block:a2") to land the block beside it`,
				longAsk-limit, limit, longAsk, limit),
			saysNot: `(before: "block:r4")`,
			follow:  []followed{{field: "after", block: "a2", want: outline(freeTextAsk, long)}},
		},
		{
			name: "a block moved before the ask's reading",
			ops:  []model.EditOp{{Op: "move", Block: movedBlock, Before: "block:r3"}},
			want: "INSERT_DOES_NOT_FIT", main: outline(decision, moved, theAsk, closing),
			why:    "main lands the block before the ask, where the anchor the refusal names lands it too; R3 lands it in the ask, whose rule cannot hold a paragraph after its options",
			holder: "a1", rule: askRule, broken: "a paragraph after its options",
			says:   `move before "block:r3" lands inside the ask block "a1", whose content rule, paragraph+ bullet_list?, cannot hold a paragraph after its options there; anchor the move on the ask block itself (before: "block:a1") to land the block beside it`,
			follow: []followed{{field: "before", block: "a1", want: outline(decision, moved, theAsk, closing)}},
		},
		{
			name: "a block moved after the ask's reading",
			ops:  []model.EditOp{{Op: "move", Block: movedBlock, After: "block:r3"}},
			want: "INSERT_DOES_NOT_FIT", main: outline(decision, theAsk, moved, closing),
			why:    "main lands the block beside the ask, where the anchor the refusal names lands it too; R3 lands it in the ask, whose rule cannot hold a paragraph after its options, ahead of its reading or after it",
			holder: "a1", rule: askRule, broken: "a paragraph after its options",
			says:   `move after "block:r3" lands inside the ask block "a1", whose content rule, paragraph+ bullet_list?, cannot hold a paragraph after its options there; anchor the move on the ask block itself (after: "block:a1") to land the block beside it`,
			follow: []followed{{field: "after", block: "a1", want: outline(decision, theAsk, moved, closing)}},
		},
		{
			name: "a move of the ask's reading",
			ops:  []model.EditOp{{Op: "move", Block: "r3", Before: question}},
			want: "INVALID_OP", main: "INVALID_OP",
			says: `invalid document operation field "block": outside Proof schema: reading "r3" moves only with the ask "a1" holding it; move that ask`,
		},
		{
			name: "the delete of the ask's reading after an insert into it",
			ops:  []model.EditOp{{Op: "insert", After: askReadingText, Markdown: kept}, {Op: "delete", Block: "r3"}},
			want: "INVALID_OP", main: outline(moved, decision, a1(asked, options), kept, closing),
			why:  "main writes the paragraph beside the ask, so the delete takes the reading alone; R3 writes it in the reading, and the delete would keep it after the ask's options, where its rule cannot hold it",
			says: `they would stand in the ask "a1", whose content rule, paragraph+ bullet_list?, cannot hold a paragraph after its options there`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree := cmp.Or(test.tree, tree)
			if test.want != test.main && test.why == "" {
				t.Fatalf("want %q is not main's answer %q, and the row says no why", test.want, test.main)
			}
			batch, err := applyOperations(tree, test.ops)
			if got := readingAnswer(batch.tree, err); got != test.want {
				t.Fatalf("%+v answers %s (%v), want %s", test.ops, got, err, test.want)
			}
			if err == nil {
				return
			}
			var named []followed
			for _, anchor := range namedAnchor.FindAllStringSubmatch(err.Error(), -1) {
				ops := slices.Clone(test.ops)
				last := &ops[len(ops)-1]
				last.After, last.Before = "", ""
				if anchor[1] == "after" {
					last.After = "block:" + anchor[2]
				} else {
					last.Before = "block:" + anchor[2]
				}
				again, refused := applyOperations(tree, ops)
				if refused == nil {
					refused = validateEditedAskBlocks(tree, again.tree)
				}
				if refused != nil {
					t.Errorf("the refusal names %s: %q, and the edit sent again on it is refused: %v", anchor[1], "block:"+anchor[2], refused)
				}
				named = append(named, followed{field: anchor[1], block: anchor[2], want: readingAnswer(again.tree, refused)})
			}
			if !slices.Equal(named, test.follow) {
				t.Errorf("the anchors the refusal names, followed, answer %+v, want %+v; the refusal: %v", named, test.follow, err)
			}
			if !strings.Contains(err.Error(), test.says) {
				t.Errorf("refusal = %q, want it to say %q", err.Error(), test.says)
			}
			if test.saysNot != "" && strings.Contains(err.Error(), test.saysNot) {
				t.Errorf("refusal = %q, want it not to say %q", err.Error(), test.saysNot)
			}
			var refusal *ErrInsertDoesNotFit
			if errors.As(err, &refusal) && (refusal.HolderID != test.holder || refusal.Rule != test.rule || refusal.Broken != test.broken) {
				t.Errorf("refusal = %+v, want it in %q under %s, broken by %s", refusal, test.holder, test.rule, test.broken)
			}
		})
	}
}

// listIDOfText is the id of the innermost list holding text.
func listIDOfText(t *testing.T, tree *pmdoc.Node, text string) string {
	t.Helper()
	var id string
	pmdoc.Walk(tree, func(node *pmdoc.Node) bool {
		if (node.Type == "bullet_list" || node.Type == "ordered_list") && strings.Contains(pmdoc.TextContent(node), text) {
			id = blockID(node)
		}
		return true
	})
	if id == "" {
		t.Fatalf("no list holding %q carries an id", text)
	}
	return id
}

// listAndQuoteFixture holds a list of two items, a blockquote and a paragraph at the document's
// own level.
const listAndQuoteFixture = "- one\n- two\n\n> Quoted.\n\nAfter.\n"

// An insert goes next to the block its anchor names, inside that block's own parent, and a list
// item and a blockquote are parents as a typed block is: a paragraph anchored on an item's text
// lands in that item, beside its text, and one anchored on a quote's paragraph lands in the quote.
// An item holding a second block is written with a blank line inside it, which reads back as a
// spread item, and the write stores it so. List content anchored on an item's text still joins that
// item's list, as a sibling of the item; anchored on a quote's paragraph, it lands in the quote, as
// a paragraph does.
func TestAnInsertLandsInsideTheListItemOrQuoteHoldingItsAnchor(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, text, markdown string
		before               bool
		// old and new are the stretch of the fixture's rendering the insert rewrites.
		old, new string
	}{
		{
			name: "a paragraph after an item's text", text: "one", markdown: "Noted.",
			old: "- one\n- two\n", new: "- one\n\n  Noted.\n- two\n",
		},
		{
			name: "a paragraph before an item's text", text: "two", markdown: "First.", before: true,
			old: "- one\n- two\n", new: "- one\n- First.\n\n  two\n",
		},
		{
			name: "a paragraph after a quote's paragraph", text: "Quoted.", markdown: "Noted.",
			old: "> Quoted.\n", new: "> Quoted.\n>\n> Noted.\n",
		},
		{
			name: "list content after an item's text joins its list", text: "one", markdown: "- three",
			old: "- one\n- two\n", new: "- one\n- three\n- two\n",
		},
		{
			name: "list content after a quote's paragraph lands in the quote", text: "Quoted.", markdown: "- three",
			old: "> Quoted.\n", new: "> Quoted.\n>\n> - three\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := parseInput(listAndQuoteFixture)
			if err != nil {
				t.Fatal(err)
			}
			before, err := renderTree(tree)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(before, test.old) {
				t.Fatalf("the fixture renders %q, which holds no %q", before, test.old)
			}
			op := model.EditOp{Op: "insert", After: "block:" + blockIDOfText(t, tree, test.text), Markdown: test.markdown}
			if test.before {
				op.After, op.Before = "", op.After
			}
			out, err := applyAlone(tree, op)
			if err != nil {
				t.Fatal(err)
			}
			markdown, err := renderTree(out)
			if err != nil {
				t.Fatal(err)
			}
			if want := strings.Replace(before, test.old, test.new, 1); markdown != want {
				t.Fatalf("after the insert = %q, want %q", markdown, want)
			}
		})
	}
}

// An insert anchored on a list item's text that would put a block other than a paragraph ahead
// of that text is refused: a list item's content rule, paragraph block*, opens with the item's
// text, so a heading before it cannot stand there. The refusal names the list item, its rule and
// what breaks it, and the anchor on the list item itself, which writes the markdown before the
// whole list.
func TestAnInsertAListItemCannotHoldIsRefused(t *testing.T) {
	t.Parallel()
	tree, err := parseInput(listAndQuoteFixture)
	if err != nil {
		t.Fatal(err)
	}
	anchor := "block:" + blockIDOfText(t, tree, "two")
	_, err = applyAlone(tree, model.EditOp{Op: "insert", Before: anchor, Markdown: "## Heading"})
	var refusal *ErrInsertDoesNotFit
	if !errors.As(err, &refusal) {
		t.Fatalf("insert of a heading before %q: error = %v, want ErrInsertDoesNotFit", anchor, err)
	}
	if refusal.Field != "before" || refusal.Anchor != anchor || refusal.HolderType != "list_item" || refusal.HolderID == "" ||
		refusal.Rule != "paragraph block*" || refusal.Broken != "a heading before its text" {
		t.Fatalf("refusal = %+v, want before %q in a list item under paragraph block*, broken by a heading before its text", refusal, anchor)
	}
	if !isEditRefusal(err) {
		t.Fatalf("isEditRefusal(%v) = false: the route would bury the refusal", err)
	}
	says := `insert before "` + anchor + `" lands inside the list item "` + refusal.HolderID + `", whose content rule, paragraph block*, cannot hold a heading before its text there; write what that rule holds there, or anchor the insert on the list item itself (before: "block:` + refusal.HolderID + `") to write the markdown before the list holding it`
	if !strings.Contains(err.Error(), says) {
		t.Fatalf("refusal = %q, want it to say %q", err.Error(), says)
	}
}

// An insert anchored on a list item's text lands inside that item, after its text, as a paragraph
// does (TestAnInsertLandsInsideTheListItemOrQuoteHoldingItsAnchor). A block other than a
// paragraph lands there too and nothing else is written: the item holds its text and then that
// block, with no empty paragraph between them. An empty paragraph renders as a line of
// indentation alone, which a read of the stored markdown drops, so the stored text and the tree
// it came from would disagree.
func TestABlockInsertedAfterAListItemsTextWritesNoEmptyParagraph(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, markdown, firstLine, blockType string
	}{
		{name: "a heading", markdown: "## Heading", firstLine: "## Heading", blockType: "heading"},
		{name: "a code block", markdown: "```\ncode here\n```", firstLine: "```", blockType: "code_block"},
		{name: "a quote", markdown: "> Quoted aside.", firstLine: "> Quoted aside.", blockType: "blockquote"},
		{name: "a table", markdown: "| a | b |\n|---|---|\n| 1 | 2 |", firstLine: "| a", blockType: "table"},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := parseInput(listAndQuoteFixture)
			if err != nil {
				t.Fatal(err)
			}
			op := model.EditOp{Op: "insert", After: "block:" + blockIDOfText(t, tree, "one"), Markdown: test.markdown}
			out, err := applyAlone(tree, op)
			if err != nil {
				t.Fatalf("insert of %s after the item's text: %v", test.name, err)
			}
			item := firstNodeOfType(out, "list_item")
			if item == nil {
				t.Fatal("the document holds no list item after the insert")
			}
			var kinds []string
			empty := false
			for _, child := range item.Children {
				kinds = append(kinds, child.Type)
				empty = empty || (child.Type == "paragraph" && strings.TrimSpace(pmdoc.TextContent(child)) == "")
			}
			if empty {
				t.Errorf("the item holds an empty paragraph: its children are %v", kinds)
			}
			if len(kinds) != 2 || kinds[0] != "paragraph" || kinds[1] != test.blockType {
				t.Errorf("the item's children are %v, want [paragraph %s]", kinds, test.blockType)
			}
			markdown, err := renderTree(out)
			if err != nil {
				t.Fatal(err)
			}
			for _, line := range strings.Split(markdown, "\n") {
				if line != "" && strings.TrimSpace(line) == "" {
					t.Errorf("the stored markdown holds a line of indentation alone: %q", markdown)
					break
				}
			}
			if !strings.Contains(markdown, "\n  "+test.firstLine) {
				t.Errorf("the stored markdown %q does not hold %q inside the item", markdown, test.firstLine)
			}
			reread, err := parseInput(markdown)
			if err != nil {
				t.Fatal(err)
			}
			if again, err := renderTree(reread); err != nil || again != markdown {
				t.Errorf("a read of the stored markdown renders %q, %v; want the same %q", again, err, markdown)
			}
		})
	}
}

// insertParentsFixture holds a callout, a requirement, a list item and a blockquote, each holding
// two paragraphs, and a paragraph at the document's own level.
const insertParentsFixture = ":::callout{#c1 kind=\"note\"}\nFirst.\n\nSecond.\n:::\n\n" +
	":::requirement{#r1}\nThe read succeeds.\n\nWithin a second.\n:::\n\n" +
	"- one\n\n  more\n- two\n\n" +
	"> Quoted.\n>\n> Again.\n\n" +
	"After.\n"

// An insert anchored on a child of a block that holds blocks - a typed block, a list item, a
// blockquote - writes the blocks its markdown holds and nothing else, before the first child,
// after it or after a later one: that block's children grow by exactly the blocks the markdown
// holds, in the place the anchor names; no empty paragraph stands anywhere; and the stored
// markdown holds no line of indentation alone and reads back as itself. A block the parent's
// content rule cannot hold there is refused: anything but a paragraph in a
// requirement, whose rule is paragraph+, and anything but a paragraph ahead of a list item's
// text, whose rule is paragraph block*.
func TestAnInsertIntoATypedBlockAListItemOrAQuoteWritesOnlyItsBlocks(t *testing.T) {
	t.Parallel()
	parents := []struct {
		name string
		// children are the texts of the parent's two paragraphs, which the anchors name.
		children [2]string
		// broken is what a refusal names as breaking the parent's rule for blocks landing at index
		// among its children, the first of them that is no paragraph being noun ("" for paragraphs
		// alone), or "" where the rule holds them there.
		broken func(index int, noun string) string
	}{
		{name: "a callout", children: [2]string{"First.", "Second."}, broken: func(int, string) string { return "" }},
		{name: "a requirement", children: [2]string{"The read succeeds.", "Within a second."}, broken: func(_ int, noun string) string { return noun }},
		{name: "a list item", children: [2]string{"one", "more"}, broken: func(index int, noun string) string {
			if index > 0 || noun == "" {
				return ""
			}
			return noun + " before its text"
		}},
		{name: "a blockquote", children: [2]string{"Quoted.", "Again."}, broken: func(int, string) string { return "" }},
	}
	blocks := []struct {
		name, markdown string
		kinds          []string
		// noun names the first of kinds that is no paragraph, as a refusal names it, or is "" for
		// paragraphs alone.
		noun string
	}{
		{name: "a paragraph", markdown: "Noted.", kinds: []string{"paragraph"}},
		{name: "a heading", markdown: "## Heading", kinds: []string{"heading"}, noun: "a heading"},
		{name: "a code block", markdown: "```\ncode here\n```", kinds: []string{"code_block"}, noun: "a code block"},
		{name: "a quote", markdown: "> Quoted aside.", kinds: []string{"blockquote"}, noun: "a blockquote"},
		{name: "a table", markdown: "| a | b |\n|---|---|\n| 1 | 2 |", kinds: []string{"table"}, noun: "a table"},
		{name: "a heading and a paragraph", markdown: "## Heading\n\nNoted.", kinds: []string{"heading", "paragraph"}, noun: "a heading"},
	}
	places := []struct {
		name string
		// child is the index of the parent's child the anchor names, and index the place among the
		// parent's children the blocks take.
		child, index int
		after        bool
	}{
		{name: "before the first child", child: 0, index: 0},
		{name: "after the first child", child: 0, index: 1, after: true},
		{name: "after a later child", child: 1, index: 2, after: true},
	}
	for _, parent := range parents {
		for _, place := range places {
			for _, block := range blocks {
				t.Run(parent.name+", "+place.name+", "+block.name, func(t *testing.T) {
					tree, err := parseInput(insertParentsFixture)
					if err != nil {
						t.Fatal(err)
					}
					childID := blockIDOfText(t, tree, parent.children[place.child])
					anchor, holderID := "block:"+childID, parentIDOfBlock(t, tree, childID)
					var kinds []string
					for _, child := range blockByID(tree, holderID).Children {
						kinds = append(kinds, child.Type)
					}
					if len(kinds) != 2 {
						t.Fatalf("%s holds %v in the fixture, want two paragraphs", parent.name, kinds)
					}
					op, field := model.EditOp{Op: "insert", Before: anchor, Markdown: block.markdown}, "before"
					if place.after {
						op, field = model.EditOp{Op: "insert", After: anchor, Markdown: block.markdown}, "after"
					}
					out, err := applyAlone(tree, op)
					if broken := parent.broken(place.index, block.noun); broken != "" {
						var refusal *ErrInsertDoesNotFit
						if !errors.As(err, &refusal) {
							t.Fatalf("insert of %s: error = %v, want ErrInsertDoesNotFit", block.name, err)
						}
						if refusal.Field != field || refusal.Anchor != anchor || refusal.HolderID != holderID || refusal.Broken != broken {
							t.Fatalf("refusal = %+v, want %s %q in %q, broken by %s", refusal, field, anchor, holderID, broken)
						}
						return
					}
					if err != nil {
						t.Fatalf("insert of %s: %v", block.name, err)
					}
					want := append(append(append([]string(nil), kinds[:place.index]...), block.kinds...), kinds[place.index:]...)
					holder := blockByID(out, holderID)
					if holder == nil {
						t.Fatalf("the document holds no block %q after the insert", holderID)
					}
					var got []string
					for _, child := range holder.Children {
						got = append(got, child.Type)
					}
					if !slices.Equal(got, want) {
						t.Errorf("%s holds %v after the insert, want %v: its %d children and the %d blocks the markdown holds", parent.name, got, want, len(kinds), len(block.kinds))
					}
					empty := false
					pmdoc.Walk(out, func(node *pmdoc.Node) bool {
						empty = empty || node.Type == "paragraph" && strings.TrimSpace(pmdoc.TextContent(node)) == ""
						return !empty
					})
					if empty {
						t.Errorf("the document holds an empty paragraph: %s holds %v", parent.name, got)
					}
					markdown, err := renderTree(out)
					if err != nil {
						t.Fatal(err)
					}
					for _, line := range strings.Split(markdown, "\n") {
						if line != "" && strings.TrimSpace(line) == "" {
							t.Errorf("the stored markdown holds a line of indentation alone: %q", markdown)
							break
						}
					}
					reread, err := parseInput(markdown)
					if err != nil {
						t.Fatal(err)
					}
					if again, err := renderTree(reread); err != nil || again != markdown {
						t.Errorf("a read of the stored markdown renders %q, %v; want the same %q", again, err, markdown)
					}
				})
			}
		}
	}
}

func firstNodeOfType(node *pmdoc.Node, kind string) *pmdoc.Node {
	if node.Type == kind {
		return node
	}
	for _, child := range node.Children {
		if found := firstNodeOfType(child, kind); found != nil {
			return found
		}
	}
	return nil
}

// parentIDOfBlock is the id of the block whose children hold the block carrying childID.
func parentIDOfBlock(t *testing.T, tree *pmdoc.Node, childID string) string {
	t.Helper()
	var id string
	pmdoc.Walk(tree, func(node *pmdoc.Node) bool {
		for _, child := range node.Children {
			if child.Attrs[pmdoc.BlockIDAttr] == childID {
				id, _ = node.Attrs[pmdoc.BlockIDAttr].(string)
			}
		}
		return id == ""
	})
	if id == "" {
		t.Fatalf("no block carrying an id holds the block %q", childID)
	}
	return id
}

// typedMoveFixture holds the paragraph the rows move, a requirement and a plan task each holding
// one paragraph, and a paragraph at the document's own level.
const typedMoveFixture = "Moved.\n\n" +
	":::requirement{#r1}\nThe read succeeds.\n:::\n\n" +
	":::plan_task{#t1 steps=\"implementer reviewer\"}\nDo the change.\n:::\n\n" +
	"After.\n"

// anchorOnBlock is a move's anchor naming the block whose text holds text by its id, and
// anchorAs one written as it is: a quote, or a typed block's own block:<id>.
func anchorOnBlock(text string) func(*testing.T, *pmdoc.Node) string {
	return func(t *testing.T, tree *pmdoc.Node) string {
		t.Helper()
		return "block:" + blockIDOfText(t, tree, text)
	}
}

func anchorAs(anchor string) func(*testing.T, *pmdoc.Node) string {
	return func(*testing.T, *pmdoc.Node) string { return anchor }
}

// A move lands where an insert anchored on the same block lands: beside that block, inside the
// typed block holding it, whether the anchor names the block or quotes its text, after it or
// before it, in a requirement and in a plan task. A move anchored on a block at the document's own
// level, or on a typed block's own block, lands beside that block among the document's blocks.
func TestAMoveLandsInsideTheTypedBlockHoldingItsAnchor(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		anchor func(*testing.T, *pmdoc.Node) string
		before bool
		// old and new are the stretch of the fixture's rendering, Moved. taken out, the move rewrites.
		old, new string
	}{
		{
			name: "after a requirement's paragraph, by its block", anchor: anchorOnBlock("The read succeeds."),
			old: "The read succeeds.\n:::\n", new: "The read succeeds.\n\nMoved.\n:::\n",
		},
		{
			name: "before a requirement's paragraph, by its block", anchor: anchorOnBlock("The read succeeds."), before: true,
			old: "{#r1}\nThe read succeeds.\n", new: "{#r1}\nMoved.\n\nThe read succeeds.\n",
		},
		{
			name: "after a requirement's paragraph, by a quote of it", anchor: anchorAs("read succeeds"),
			old: "The read succeeds.\n:::\n", new: "The read succeeds.\n\nMoved.\n:::\n",
		},
		{
			name: "before a requirement's paragraph, by a quote of it", anchor: anchorAs("read succeeds"), before: true,
			old: "{#r1}\nThe read succeeds.\n", new: "{#r1}\nMoved.\n\nThe read succeeds.\n",
		},
		{
			name: "after a plan task's paragraph, by its block", anchor: anchorOnBlock("Do the change."),
			old: "Do the change.\n:::\n", new: "Do the change.\n\nMoved.\n:::\n",
		},
		{
			name: "before a plan task's paragraph, by its block", anchor: anchorOnBlock("Do the change."), before: true,
			old: "}\nDo the change.\n", new: "}\nMoved.\n\nDo the change.\n",
		},
		{
			name: "after a plan task's paragraph, by a quote of it", anchor: anchorAs("the change"),
			old: "Do the change.\n:::\n", new: "Do the change.\n\nMoved.\n:::\n",
		},
		{
			name: "before a plan task's paragraph, by a quote of it", anchor: anchorAs("the change"), before: true,
			old: "}\nDo the change.\n", new: "}\nMoved.\n\nDo the change.\n",
		},
		{
			name: "after a paragraph at the document's level", anchor: anchorOnBlock("After."),
			old: "After.\n", new: "After.\n\nMoved.\n",
		},
		{
			name: "after a requirement's own block", anchor: anchorAs("block:r1"),
			old: "The read succeeds.\n:::\n\n", new: "The read succeeds.\n:::\n\nMoved.\n\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := parseInput(typedMoveFixture)
			if err != nil {
				t.Fatal(err)
			}
			before, err := renderTree(tree)
			if err != nil {
				t.Fatal(err)
			}
			rest, ok := strings.CutPrefix(before, "Moved.\n\n")
			if !ok || !strings.Contains(rest, test.old) {
				t.Fatalf("the fixture renders %q, which opens with no Moved. or holds no %q", before, test.old)
			}
			op := model.EditOp{Op: "move", Block: blockIDOfText(t, tree, "Moved."), After: test.anchor(t, tree)}
			if test.before {
				op.After, op.Before = "", op.After
			}
			out, err := applyAlone(tree, op)
			if err != nil {
				t.Fatal(err)
			}
			markdown, err := renderTree(out)
			if err != nil {
				t.Fatal(err)
			}
			if want := strings.Replace(rest, test.old, test.new, 1); markdown != want {
				t.Fatalf("after the move = %q, want %q", markdown, want)
			}
		})
	}
}

// refusedMoveFixture holds a heading, which the rows move, a requirement holding one paragraph,
// and a list of two items.
const refusedMoveFixture = "## Latency\n\n:::requirement{#r1}\nThe read succeeds.\n:::\n\n- one\n- two\n"

// A moved block the content rule of the block it lands in cannot hold there is refused as an
// insert of it there is, with ErrInsertDoesNotFit naming the move, its anchor, the block it lands
// in, that block's rule and what breaks it, and the anchor on that block itself, which lands the
// moved block outside it: a heading beside a requirement's paragraph, by its block or by a quote of
// it, after it or before it, and a heading before a list item's text, where the anchor on the item
// lands it before the whole list. The refusal is the batch's, which writes nothing.
func TestAMovedBlockATypedBlocksRuleCannotHoldIsRefused(t *testing.T) {
	t.Parallel()
	requirement := func(*testing.T, *pmdoc.Node) string { return "r1" }
	for _, test := range []struct {
		name   string
		anchor func(*testing.T, *pmdoc.Node) string
		before bool
		// holder is the id of the block the heading would land in, holderType its type and noun
		// how the refusal names it, rule its content rule, broken what of it the heading breaks,
		// and outside where the anchor on that block lands the heading.
		holder           func(*testing.T, *pmdoc.Node) string
		holderType, noun string
		rule             pmdoc.BlockContentRule
		broken, outside  string
	}{
		{
			name: "a heading after a requirement's paragraph, by its block", anchor: anchorOnBlock("The read succeeds."),
			holder: requirement, holderType: "requirement", noun: "requirement block",
			rule: pmdoc.BlockContentParagraphs, broken: "a heading", outside: "beside it",
		},
		{
			name: "a heading before a requirement's paragraph, by a quote of it", anchor: anchorAs("read succeeds"), before: true,
			holder: requirement, holderType: "requirement", noun: "requirement block",
			rule: pmdoc.BlockContentParagraphs, broken: "a heading", outside: "beside it",
		},
		{
			name: "a heading before a list item's text", anchor: anchorOnBlock("two"), before: true,
			holder:     func(t *testing.T, tree *pmdoc.Node) string { return listItemBlockID(t, tree, "two") },
			holderType: "list_item", noun: "list item",
			rule: "paragraph block*", broken: "a heading before its text", outside: "before the list holding it",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := parseInput(refusedMoveFixture)
			if err != nil {
				t.Fatal(err)
			}
			before, err := renderTree(tree)
			if err != nil {
				t.Fatal(err)
			}
			anchor, holder := test.anchor(t, tree), test.holder(t, tree)
			op, field := model.EditOp{Op: "move", Block: blockIDOfText(t, tree, "Latency"), After: anchor}, "after"
			if test.before {
				op.After, op.Before, field = "", anchor, "before"
			}
			batch, err := applyOperations(tree, []model.EditOp{op})
			var refusal *ErrInsertDoesNotFit
			if !errors.As(err, &refusal) {
				t.Fatalf("move of a heading %s %q: error = %v, want ErrInsertDoesNotFit", field, anchor, err)
			}
			if refusal.Op != "move" || refusal.Field != field || refusal.Anchor != anchor || refusal.HolderType != test.holderType ||
				refusal.HolderID != holder || refusal.Rule != test.rule || refusal.Broken != test.broken {
				t.Fatalf("refusal = %+v, want move %s %q in the %s %q under %s, broken by %s", refusal, field, anchor, test.holderType, holder, test.rule, test.broken)
			}
			if !isEditRefusal(err) {
				t.Fatalf("isEditRefusal(%v) = false: the route would bury the refusal", err)
			}
			want := fmt.Sprintf("operation 0: move %s %q lands inside the %s %q, whose content rule, %s, cannot hold %s there; anchor the move on the %s itself (%s: %q) to land the block %s",
				field, anchor, test.noun, holder, test.rule, test.broken, test.noun, field, "block:"+holder, test.outside)
			if err.Error() != want {
				t.Fatalf("refusal = %q, want %q", err.Error(), want)
			}
			if batch.tree != nil {
				t.Fatalf("the refused batch wrote a tree")
			}
			if after, err := renderTree(tree); err != nil || after != before {
				t.Fatalf("the refused move left the document %q, %v; want %q", after, err, before)
			}
		})
	}
}

// A move anchored on a list item's text lands in that item, beside its text, and one anchored on a
// quote's paragraph lands in the quote, as an insert there does
// (TestAnInsertLandsInsideTheListItemOrQuoteHoldingItsAnchor). The item holding a second block is
// written with a blank line inside it, which reads back as a spread item, and the move stores it
// so: what it writes reads back as itself.
func TestAMoveLandsInsideTheListItemOrQuoteHoldingItsAnchor(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, text string
		before     bool
		// old and new are the stretch of the fixture's rendering, Moved. taken out, the move rewrites.
		old, new string
	}{
		{name: "after an item's text", text: "one", old: "- one\n- two\n", new: "- one\n\n  Moved.\n- two\n"},
		{name: "before an item's text", text: "two", before: true, old: "- one\n- two\n", new: "- one\n- Moved.\n\n  two\n"},
		{name: "after a quote's paragraph", text: "Quoted.", old: "> Quoted.\n", new: "> Quoted.\n>\n> Moved.\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := parseInput("Moved.\n\n" + listAndQuoteFixture)
			if err != nil {
				t.Fatal(err)
			}
			before, err := renderTree(tree)
			if err != nil {
				t.Fatal(err)
			}
			rest, ok := strings.CutPrefix(before, "Moved.\n\n")
			if !ok || !strings.Contains(rest, test.old) {
				t.Fatalf("the fixture renders %q, which opens with no Moved. or holds no %q", before, test.old)
			}
			op := model.EditOp{Op: "move", Block: blockIDOfText(t, tree, "Moved."), After: "block:" + blockIDOfText(t, tree, test.text)}
			if test.before {
				op.After, op.Before = "", op.After
			}
			out, err := applyAlone(tree, op)
			if err != nil {
				t.Fatal(err)
			}
			markdown, err := renderTree(out)
			if err != nil {
				t.Fatal(err)
			}
			if want := strings.Replace(rest, test.old, test.new, 1); markdown != want {
				t.Fatalf("after the move = %q, want %q", markdown, want)
			}
			if err := pmdoc.RefuseMisreadWrite(tree, out); err != nil {
				t.Fatalf("the moved document reads back otherwise: %v", err)
			}
		})
	}
}

// A move out of a list item stores what its markdown reads back as: an item that gives up the
// paragraph beside its text is written tight, and so is its list once no item of it is spread,
// and a spread list that gives up an item of one paragraph and keeps one is written tight too. So
// both are stored tight, whether the block lands beside a requirement's paragraph, inside the
// requirement, or among the document's blocks. A list item moved from one list into another
// leaves each list stored as its markdown reads back, the one it left and the one it joined.
func TestAMoveOutOfASpreadListItemStoresWhatItsMarkdownReadsBack(t *testing.T) {
	t.Parallel()
	const spreadItem = "- one\n\n  two\n- three\n\n:::requirement{#r1}\nThe read succeeds.\n:::\n\nAfter.\n"
	for _, test := range []struct {
		// block is the text of the paragraph moved, "two" where the row names none.
		name, markdown, block, anchor string
		// want is the document the move writes.
		want string
	}{
		{
			name: "a spread list's item, into another list", markdown: "- a\n\n- b\n\nMid.\n\n- x\n- y\n", block: "b", anchor: "x",
			want: "- a\n\nMid.\n\n- x\n- b\n- y\n",
		},
		{
			name: "a tight list's item, into a spread list", markdown: "- x\n\n- y\n\nMid.\n\n- a\n- b\n", block: "b", anchor: "x",
			want: "- x\n\n- b\n\n- y\n\nMid.\n\n- a\n",
		},
		{
			name: "an item's second paragraph, after a requirement's paragraph", markdown: spreadItem, anchor: "The read succeeds.",
			want: "- one\n- three\n\n:::requirement{#r1}\nThe read succeeds.\n\ntwo\n:::\n\nAfter.\n",
		},
		{
			name: "an item's second paragraph, after a paragraph at the document's level", markdown: spreadItem, anchor: "After.",
			want: "- one\n- three\n\n:::requirement{#r1}\nThe read succeeds.\n:::\n\nAfter.\n\ntwo\n",
		},
		{
			name: "the only paragraph of a spread list's item, after a paragraph at the document's level", markdown: "- one\n\n- two\n\nAfter.\n", anchor: "After.",
			want: "- one\n\nAfter.\n\ntwo\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := parseInput(test.markdown)
			if err != nil {
				t.Fatal(err)
			}
			block := cmp.Or(test.block, "two")
			out, err := applyAlone(tree, model.EditOp{Op: "move", Block: blockIDOfText(t, tree, block), After: "block:" + blockIDOfText(t, tree, test.anchor)})
			if err != nil {
				t.Fatal(err)
			}
			if markdown, err := renderTree(out); err != nil || markdown != test.want {
				t.Fatalf("after the move = %q, %v; want %q", markdown, err, test.want)
			}
			if err := pmdoc.RefuseMisreadWrite(tree, out); err != nil {
				t.Fatalf("the moved document reads back otherwise: %v", err)
			}
		})
	}
}

// A move that empties the quote it is anchored on is refused, and writes nothing: a nested quote's
// only paragraph, moved beside that quote, takes both quotes with it, the one an insert anchored
// there joins included, so nothing is left to land beside. That is so at the document's level and
// in a callout that keeps another block, after the quote and before it.
func TestAMoveThatEmptiesTheQuoteItIsAnchoredOnIsRefused(t *testing.T) {
	t.Parallel()
	const (
		atDocumentLevel = "> > Only.\n\nAfter.\n"
		inACallout      = ":::callout{#c1 kind=\"note\"}\n> > Only.\n\nKeep.\n:::\n"
	)
	for _, test := range []struct {
		name, markdown string
		before         bool
	}{
		{name: "after a nested quote at the document's level", markdown: atDocumentLevel},
		{name: "before a nested quote at the document's level", markdown: atDocumentLevel, before: true},
		{name: "after a nested quote in a callout", markdown: inACallout},
		{name: "before a nested quote in a callout", markdown: inACallout, before: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := parseInput(test.markdown)
			if err != nil {
				t.Fatal(err)
			}
			before, err := renderTree(tree)
			if err != nil {
				t.Fatal(err)
			}
			moved := blockIDOfText(t, tree, "Only.")
			op := model.EditOp{Op: "move", Block: moved, After: "block:" + parentIDOfBlock(t, tree, moved)}
			if test.before {
				op.After, op.Before = "", op.After
			}
			batch, err := applyOperations(tree, []model.EditOp{op})
			var invalid *ErrInvalidOp
			if !errors.As(err, &invalid) || invalid.Field != "block" || !strings.Contains(invalid.Reason, "the anchor block was emptied by moving block") {
				t.Fatalf("move of a nested quote's only paragraph beside that quote: error = %v, want an invalid block naming the emptied anchor", err)
			}
			if !isEditRefusal(err) {
				t.Fatalf("isEditRefusal(%v) = false: the route would bury the refusal", err)
			}
			if batch.tree != nil {
				t.Fatalf("the refused batch wrote a tree")
			}
			if after, err := renderTree(tree); err != nil || after != before {
				t.Fatalf("the refused move left the document %q, %v; want %q", after, err, before)
			}
		})
	}
}

// listMoveFixture holds a list whose first item holds a nested list, a callout holding a list, and
// a paragraph at the document's own level.
const listMoveFixture = "- alpha\n  - xray\n  - yankee\n- bravo\n\n" +
	":::callout{#c1 kind=\"note\"}\n- one\n- two\n:::\n\n" +
	"After.\n"

// A move of a list item, written against the paragraph a listing shows it as, moves the item among
// the items of the innermost list holding its anchor, beside the item the anchor stands in,
// whether the anchor names that item's text by its block or quotes it, and whether that list
// stands in another list or in a typed block: a list item stands in a list alone.
func TestAMovedListItemJoinsItsAnchorsList(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		anchor func(*testing.T, *pmdoc.Node) string
		before bool
		// edits are the stretches of the fixture's rendering the move rewrites, old to new, in turn.
		edits [][2]string
	}{
		{
			name: "after a nested item's text, by a quote of it", anchor: anchorAs("xray"),
			edits: [][2]string{{"- alpha\n  - xray\n  - yankee\n- bravo\n", "- alpha\n  - xray\n  - bravo\n  - yankee\n"}},
		},
		{
			name: "before a nested item's text, by its block", anchor: anchorOnBlock("xray"), before: true,
			edits: [][2]string{{"- alpha\n  - xray\n  - yankee\n- bravo\n", "- alpha\n  - bravo\n  - xray\n  - yankee\n"}},
		},
		{
			name: "after the text of an item of a callout's list", anchor: anchorOnBlock("one"),
			edits: [][2]string{
				{"- alpha\n  - xray\n  - yankee\n- bravo\n", "- alpha\n  - xray\n  - yankee\n"},
				{"- one\n- two\n", "- one\n- bravo\n- two\n"},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree, err := parseInput(listMoveFixture)
			if err != nil {
				t.Fatal(err)
			}
			want, err := renderTree(tree)
			if err != nil {
				t.Fatal(err)
			}
			for _, edit := range test.edits {
				if !strings.Contains(want, edit[0]) {
					t.Fatalf("the fixture renders %q, which holds no %q", want, edit[0])
				}
				want = strings.Replace(want, edit[0], edit[1], 1)
			}
			op := model.EditOp{Op: "move", Block: blockIDOfText(t, tree, "bravo"), After: test.anchor(t, tree)}
			if test.before {
				op.After, op.Before = "", op.After
			}
			out, err := applyAlone(tree, op)
			if err != nil {
				t.Fatal(err)
			}
			if markdown, err := renderTree(out); err != nil || markdown != want {
				t.Fatalf("after the move = %q, %v; want %q", markdown, err, want)
			}
		})
	}
}

// A delete of a typed block keeps a block an earlier move of the same edit landed inside it, as it
// keeps the blocks an earlier insert wrote there (TestADeleteKeepsTheBlocksAnEarlierMoveWroteInsideIt):
// a paragraph moved into a requirement that the edit then deletes stays where the requirement stood.
func TestADeleteKeepsABlockAnEarlierMoveLandedInsideItsTypedBlock(t *testing.T) {
	t.Parallel()
	tree, err := parseInput(typedMoveFixture)
	if err != nil {
		t.Fatal(err)
	}
	before, err := renderTree(tree)
	if err != nil {
		t.Fatal(err)
	}
	const requirement = ":::requirement{#r1}\nThe read succeeds.\n:::\n\n"
	if !strings.HasPrefix(before, "Moved.\n\n"+requirement) {
		t.Fatalf("the fixture renders %q, which opens with no Moved. and requirement", before)
	}
	batch, err := applyOperations(tree, []model.EditOp{
		{Op: "move", Block: blockIDOfText(t, tree, "Moved."), After: "The read succeeds."},
		{Op: "delete", Block: "r1"},
	})
	if err != nil {
		t.Fatalf("move, then delete = %v, want both applied", err)
	}
	want := strings.Replace(before, requirement, "", 1)
	if markdown, err := renderTree(batch.tree); err != nil || markdown != want {
		t.Fatalf("after the move and the delete = %q, %v; want %q", markdown, err, want)
	}
}

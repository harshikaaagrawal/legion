package pmdoc

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestBlockInsertAtParagraphAnchorFollowsEnclosingParagraph(t *testing.T) {
	t.Parallel()
	doc, err := Parse("Before anchor after.\n\nNext.\n")
	if err != nil {
		t.Fatal(err)
	}
	anchor, err := FindQuote(doc, "anchor", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	position, err := blockBoundary(doc, anchor, true)
	if err != nil {
		t.Fatal(err)
	}
	with, err := Parse("## Added\n")
	if err != nil {
		t.Fatal(err)
	}
	out, err := splice(doc, Range{From: position, To: position}, with)
	if err != nil {
		t.Fatal(err)
	}
	assertRenderedMarkdown(t, out, "Before anchor after.\n\n## Added\n\nNext.\n")
}

func TestBlockInsertAtTableCellAnchorFollowsEnclosingTable(t *testing.T) {
	t.Parallel()
	doc, err := Parse("| Key | Value |\n| --- | --- |\n| A10 | old |\n\nNext.\n")
	if err != nil {
		t.Fatal(err)
	}
	anchor, err := FindQuote(doc, "A10", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	position, err := blockBoundary(doc, anchor, true)
	if err != nil {
		t.Fatal(err)
	}
	with, err := Parse("## Added\n")
	if err != nil {
		t.Fatal(err)
	}
	out, err := splice(doc, Range{From: position, To: position}, with)
	if err != nil {
		t.Fatal(err)
	}
	assertRenderedMarkdown(t, out, "| Key | Value |\n| --- | --- |\n| A10 | old |\n\n## Added\n\nNext.\n")
}

func TestTableRowInsertAfterCellAnchorExtendsContainingTable(t *testing.T) {
	t.Parallel()
	doc, err := Parse("| Key | Value |\n| --- | --- |\n| A10 | old |\n")
	if err != nil {
		t.Fatal(err)
	}
	anchor, err := FindQuote(doc, "A10", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	out, inserted, err := insertTableRows(doc, anchor, "| A11 | new |\n", true, NewWriteBudget())
	if err != nil {
		t.Fatal(err)
	}
	if !inserted {
		t.Fatal("row fragment was not inserted into the table")
	}
	markdown := renderedMarkdown(t, out)
	if strings.Contains(markdown, "||") || strings.Contains(markdown, "\\| A11") {
		t.Fatalf("table row rendered as inline text: %q", markdown)
	}
	assertRenderedMarkdown(t, out, "| Key | Value |\n| --- | --- |\n| A10 | old |\n| A11 | new |\n")
}

func TestTableRowInsertBeforeCellAnchorExtendsContainingTable(t *testing.T) {
	t.Parallel()
	doc, err := Parse("| Key | Value |\n| --- | --- |\n| A10 | old |\n| A12 | later |\n")
	if err != nil {
		t.Fatal(err)
	}
	anchor, err := FindQuote(doc, "A12", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	out, inserted, err := insertTableRows(doc, anchor, "| A11 | new |\n", false, NewWriteBudget())
	if err != nil {
		t.Fatal(err)
	}
	if !inserted {
		t.Fatal("row fragment was not inserted into the table")
	}
	assertRenderedMarkdown(t, out, "| Key | Value |\n| --- | --- |\n| A10 | old |\n| A11 | new |\n| A12 | later |\n")
}

func TestTableRowInsertRejectsRowsWiderThanContainingTable(t *testing.T) {
	t.Parallel()
	doc, err := Parse("| Key | Value |\n| --- | --- |\n| A10 | old |\n")
	if err != nil {
		t.Fatal(err)
	}
	anchor, err := FindQuote(doc, "A10", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = insertTableRows(doc, anchor, "| A11 | new | extra |\n", true, NewWriteBudget())
	if !errors.Is(err, ErrTableWidth) {
		t.Fatalf("InsertTableRows() error = %v, want ErrTableWidth", err)
	}
}

// A table-row insert answers as a whole-document write of the same rows does, wherever in the
// fragment a row stands: both drop a blank cell past the table's width, refuse a cell there
// holding text, refuse a line the two parsers read as another block, and store an accepted row as
// the same markdown. Both count the cells as the browser editor's parser splits them, so a `|`
// after an even run of backslashes ends a cell on either path, and a line opening a block that
// interrupts a paragraph is no table row to either.
func TestTableRowInsertAnswersAsTheDocumentWrite(t *testing.T) {
	t.Parallel()
	const table = "| Key | Value |\n| --- | --- |\n| A10 | old |\n"
	for _, test := range []struct {
		row string
		// stored is the row as both paths store it, where both accept it as rows.
		stored string
		// refusal is the insert's refusal where both paths refuse the markdown: ErrTableWidth for a
		// row too wide, ErrSchema for one the two parsers read as different blocks. The document
		// write refuses either as ErrSchema.
		refusal error
		// blocks marks markdown that is no table rows: the insert reports it is not rows, for the
		// edit route to write as blocks, and the document write stores it as a block after the table.
		blocks bool
	}{
		{row: "| A11 | new | |", stored: "| A11 | new |"},
		{row: "| A11 | new |   |  |", stored: "| A11 | new |"},
		{row: "| A11 | new | extra |", refusal: ErrTableWidth},
		{row: "| A11 | `x | y` |", refusal: ErrTableWidth},
		{row: `| A11 | new | z \|`, refusal: ErrTableWidth},
		{row: `| A11 | new \| extra |`, stored: `| A11 | new \| extra |`},
		{row: `| A11 | new \\| extra |`, refusal: ErrTableWidth},
		// A space outside ASCII at the fragment's first or last edge is a cell's text to goldmark and
		// to the browser editor's parser, as it is on the fragment's other lines: the browser reads
		// `| A11 | new |` then U+00A0 as three cells, and a U+00A0 before the row's first `|` moves
		// A11 into the second column.
		{row: "| A11 | new |\u00a0", refusal: ErrTableWidth},
		{row: "\u00a0| A11 | new |", refusal: ErrTableWidth},
		{row: "| A11 | x |\n| A12 | y |\u3000", refusal: ErrTableWidth},
		{row: "| A11 | x |\u00a0\n| A12 | y |", refusal: ErrTableWidth},
		// So are a vertical tab and a form feed, which goldmark's table transformer trims from no row.
		{row: "| A11 | new |\v", refusal: ErrTableWidth},
		{row: "| A11 | new |\f", refusal: ErrTableWidth},
		{row: "\f| A11 | new |", refusal: ErrTableWidth},
		// Beside a lone `|` or a line of hyphen cells, such a space is a cell too: the line yields a
		// cell and an unescaped `|`, and is not delimiter-shaped, so the fragment is rows alone.
		{row: "| A11 | x |\n\u00a0|", stored: "| A11 | x |\n| \u00a0 |  |"},
		{row: "| A11 | x | y |\n\u00a0|", refusal: ErrTableWidth},
		{row: "| A11 | x | y |\n|\f", refusal: ErrTableWidth},
		{row: "| --- | --- |\u00a0", refusal: ErrTableWidth},
		{row: "| \u00a0--- | --- |", stored: "| \u00a0--- | --- |"},
		// The first row's indentation is read as any row's: three spaces are nothing, four or a tab
		// open indented code, which the browser editor's parser reads after the table.
		{row: "   | A11 | new |", stored: "| A11 | new |"},
		{row: "    | A11 | new |", refusal: ErrSchema},
		{row: "\t| A11 | new |", refusal: ErrSchema},
		{row: "| A11 | x |\n    | A12 | y |", refusal: ErrSchema},
		// A line markBlockRows refuses is refused as the upload refuses it, however many cells it
		// holds: a list item that cannot interrupt a paragraph, here also too wide, is refused as
		// that block, the refusal walk reading blocks before widths.
		{row: "2. | a | b |", refusal: ErrSchema},
		// A line that opens a list or a quote is no table row to either parser, so its marker is no
		// cell and the insert is not a table-row insert: `- | a |` is written as a list after the
		// table, and `- | a | b |` must be as well.
		{row: "- | a | b |", blocks: true},
		{row: "> | a | b |", blocks: true},
		{row: "- | a |", blocks: true},
	} {
		doc, err := Parse(table)
		if err != nil {
			t.Fatal(err)
		}
		anchor, err := FindQuote(doc, "A10", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		inserted, rows, insertErr := insertTableRows(doc, anchor, test.row+"\n", true, NewWriteBudget())
		written, writeErr := ParseForWrite(table+test.row+"\n", nil)
		switch {
		case test.blocks:
			if insertErr != nil || rows || writeErr != nil {
				t.Errorf("%q: insert = %v with rows %v, document write = %v, want no table rows and both accepted", test.row, insertErr, rows, writeErr)
			}
		case test.refusal != nil:
			// A too-wide row is TABLE_WIDTH alone: an insert refusal that also read as a schema
			// refusal would answer INVALID_OP on the edit route (docs.invalidSchemaOp).
			if !errors.Is(insertErr, test.refusal) || (test.refusal == ErrTableWidth && errors.Is(insertErr, ErrSchema)) || !errors.Is(writeErr, ErrSchema) {
				t.Errorf("%q: insert = %v, document write = %v, want both refused, the insert with %v", test.row, insertErr, writeErr, test.refusal)
			}
		default:
			if insertErr != nil || !rows || writeErr != nil {
				t.Errorf("%q: insert = %v with rows %v, document write = %v, want both accepted as rows", test.row, insertErr, rows, writeErr)
				continue
			}
			for _, path := range []struct {
				name string
				doc  *Node
			}{{"insert", inserted}, {"document write", written}} {
				got, err := Render(path.doc)
				if err != nil {
					t.Fatal(err)
				}
				if want := table + test.stored + "\n"; got != want {
					t.Errorf("%q: the %s stored %q, want %q", test.row, path.name, got, want)
				}
			}
		}
	}
}

func TestTableRowInsertPadsRowsToContainingTableWidth(t *testing.T) {
	t.Parallel()
	doc, err := Parse("| Key | Value |\n| --- | --- |\n| A10 | old |\n")
	if err != nil {
		t.Fatal(err)
	}
	anchor, err := FindQuote(doc, "A10", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	out, inserted, err := insertTableRows(doc, anchor, "| A11 |\n", true, NewWriteBudget())
	if err != nil {
		t.Fatal(err)
	}
	if !inserted {
		t.Fatal("short row fragment was not inserted into the table")
	}
	assertRenderedMarkdown(t, out, "| Key | Value |\n| --- | --- |\n| A10 | old |\n| A11 |  |\n")
}

// List content anchored on a block inside a list is spliced into that list, beside the item
// holding the anchor: the boundary ListBoundary answers, where the splice's own fitting rule takes
// the content as items of that list (fitReplacement).
func TestListBoundaryPlacesContentBesideTheAnchoredItem(t *testing.T) {
	t.Parallel()
	doc, err := Parse("- a\n  - x\n  - y\n- b\n")
	if err != nil {
		t.Fatal(err)
	}
	anchor, err := FindQuote(doc, "x", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	with, err := Parse("- z\n")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		after bool
		want  string
	}{
		{after: true, want: "- a\n  - x\n  - z\n  - y\n- b\n"},
		{after: false, want: "- a\n  - z\n  - x\n  - y\n- b\n"},
	} {
		position, err := listBoundary(doc, anchor, test.after)
		if err != nil {
			t.Fatal(err)
		}
		out, err := splice(doc, Range{From: position, To: position}, with)
		if err != nil {
			t.Fatal(err)
		}
		assertRenderedMarkdown(t, out, test.want)
	}
}

// A list's own block takes the content as an item of that list: its last for an after anchor and
// its first for a before anchor. Beside the list, markdown would write a second list of the same
// kind, which reads back as one list with it.
func TestListBoundaryOnTheListsOwnBlockTakesTheContentAsAnItem(t *testing.T) {
	sequentialBlockIDs(t)
	doc := parseFixture(t, "- a\n- b\n")
	target, err := blockRange(doc, "b1")
	if err != nil {
		t.Fatal(err)
	}
	with, err := Parse("- c\n")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		after bool
		want  string
	}{
		{after: true, want: "- a\n- b\n- c\n"},
		{after: false, want: "- c\n- a\n- b\n"},
	} {
		position, err := listBoundary(doc, target, test.after)
		if err != nil {
			t.Fatal(err)
		}
		out, err := splice(doc, Range{From: position, To: position}, with)
		if err != nil {
			t.Fatal(err)
		}
		assertRenderedMarkdown(t, out, test.want)
	}
}

// A target in no list takes the boundary BlockBoundary answers: no list holds it for list content
// to join, so the content lands beside the anchor's block as any other content does.
func TestListBoundaryOfATargetInNoListIsBlockBoundary(t *testing.T) {
	t.Parallel()
	doc, err := Parse("Intro.\n\n- a\n")
	if err != nil {
		t.Fatal(err)
	}
	anchor, err := FindQuote(doc, "Intro.", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	listed, listErr := listBoundary(doc, anchor, true)
	block, blockErr := blockBoundary(doc, anchor, true)
	if listErr != nil || blockErr != nil || listed != block {
		t.Fatalf("list boundary of a paragraph anchor = %d, %v; want the block boundary %d, %v", listed, listErr, block, blockErr)
	}
}

// moveFixture holds a requirement holding two paragraphs, a plan task holding one, a list of two
// items, a quote, a callout holding a quote and a paragraph, and a paragraph at the document's own
// level, then the paragraph the rows of TestMoveBlockLandsWhereAnInsertAnchoredThereLands move.
const moveFixture = ":::requirement{#r1}\nThe read succeeds.\n\nWithin a second.\n:::\n\n" +
	":::plan_task{#t1}\nDo the change.\n:::\n\n" +
	"- one\n- two\n\n" +
	"> Quoted.\n\n" +
	":::callout{#c1 kind=\"note\"}\n> Aside.\n\nNoted.\n:::\n\n" +
	"After.\n\nMoved.\n"

// blockOfText is the id and the range of the innermost block carrying an id whose text holds text.
func blockOfText(t *testing.T, doc *Node, text string) (string, Range) {
	t.Helper()
	quote, err := FindQuote(doc, text, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := BlockIDForRange(doc, quote)
	if err != nil || id == "" {
		t.Fatalf("no block carrying an id holds %q: %q, %v", text, id, err)
	}
	r, err := blockRange(doc, id)
	if err != nil {
		t.Fatal(err)
	}
	return id, r
}

// A move lands where an insert anchored on the same target lands (BlockBoundary): beside the
// anchor's block, inside that block's own parent - a requirement, a plan task, a list item, a
// quote - whether the target is the block or a quote inside it, after it or before it; beside a
// block at the document's own level, or a typed block's own block, among the document's blocks;
// and at the document's start for the empty target there. The moved block keeps its id, and the
// document reads back as itself, a list item that took the block beside its text included.
func TestMoveBlockLandsWhereAnInsertAnchoredThereLands(t *testing.T) {
	t.Parallel()
	whole := func(text string) func(*testing.T, *Node) Range {
		return func(t *testing.T, doc *Node) Range {
			t.Helper()
			_, r := blockOfText(t, doc, text)
			return r
		}
	}
	quote := func(text string) func(*testing.T, *Node) Range {
		return func(t *testing.T, doc *Node) Range {
			t.Helper()
			r, err := FindQuote(doc, text, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			return r
		}
	}
	for _, test := range []struct {
		name   string
		target func(*testing.T, *Node) Range
		after  bool
		// old and new are the stretch of the fixture's rendering, Moved. taken out, the move rewrites.
		old, new string
	}{
		{
			name: "after a requirement's paragraph, by its block", target: whole("The read succeeds."), after: true,
			old: "The read succeeds.\n\nWithin a second.\n", new: "The read succeeds.\n\nMoved.\n\nWithin a second.\n",
		},
		{
			name: "before a requirement's paragraph, by a quote of it", target: quote("read succeeds"),
			old: "{#r1}\nThe read succeeds.\n", new: "{#r1}\nMoved.\n\nThe read succeeds.\n",
		},
		{
			name: "after a plan task's paragraph, by a quote of it", target: quote("the change"), after: true,
			old: "Do the change.\n:::\n", new: "Do the change.\n\nMoved.\n:::\n",
		},
		{
			name: "before a plan task's paragraph, by its block", target: whole("Do the change."),
			old: "}\nDo the change.\n", new: "}\nMoved.\n\nDo the change.\n",
		},
		{
			name: "after a list item's text", target: whole("one"), after: true,
			old: "- one\n- two\n", new: "- one\n\n  Moved.\n- two\n",
		},
		{
			name: "after a quote's paragraph", target: whole("Quoted."), after: true,
			old: "> Quoted.\n", new: "> Quoted.\n>\n> Moved.\n",
		},
		{
			name: "after a requirement's own block", target: func(t *testing.T, doc *Node) Range {
				t.Helper()
				r, err := blockRange(doc, "r1")
				if err != nil {
					t.Fatal(err)
				}
				return r
			}, after: true,
			old: "Within a second.\n:::\n\n", new: "Within a second.\n:::\n\nMoved.\n\n",
		},
		{
			name: "before a paragraph at the document's level", target: whole("After."),
			old: "After.\n", new: "Moved.\n\nAfter.\n",
		},
		{
			name: "at the document's start", target: func(*testing.T, *Node) Range { return Range{} },
			old: ":::requirement{#r1}", new: "Moved.\n\n:::requirement{#r1}",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc, err := Parse(moveFixture)
			if err != nil {
				t.Fatal(err)
			}
			rest, ok := strings.CutSuffix(renderedMarkdown(t, doc), "\nMoved.\n")
			if !ok || !strings.Contains(rest, test.old) {
				t.Fatalf("the fixture renders %q, which ends with no Moved. or holds no %q", rest, test.old)
			}
			moved, _ := blockOfText(t, doc, "Moved.")
			out, err := MoveBlock(doc, moved, test.target(t, doc), test.after)
			if err != nil {
				t.Fatal(err)
			}
			markdown := renderedMarkdown(t, out)
			if want := strings.Replace(rest, test.old, test.new, 1); markdown != want {
				t.Fatalf("after the move = %q, want %q", markdown, want)
			}
			if id, _ := blockOfText(t, out, "Moved."); id != moved {
				t.Errorf("the moved block carries %q, want %q", id, moved)
			}
			// What is stored is the rendering, so the tree the move writes must be the one its
			// markdown reads back as, a list item's spread included.
			if err := RefuseMisreadWrite(doc, out); err != nil {
				t.Errorf("the moved tree reads back otherwise: %v", err)
			}
		})
	}
}

// A move finds its anchor again once the block is out of its place, so it lands beside the anchor
// wherever that removal shifted it: the block stood before the anchor in the same parent, the
// block was a quote's only paragraph, so the quote went with it, before the anchor in the same
// parent, and the quote that went stood before the anchor's parent among the document's blocks.
func TestMoveBlockFindsItsAnchorAgainOnceTheBlockIsOut(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, moved, anchor string
		// edits are the stretches of the fixture's rendering the move rewrites, old to new, in turn.
		edits [][2]string
	}{
		{
			name: "a block before its anchor in the same parent", moved: "The read succeeds.", anchor: "Within a second.",
			edits: [][2]string{{"The read succeeds.\n\nWithin a second.\n", "Within a second.\n\nThe read succeeds.\n"}},
		},
		{
			name: "a quote's only paragraph, the quote before its anchor in the same parent", moved: "Aside.", anchor: "Noted.",
			edits: [][2]string{{"> Aside.\n\nNoted.\n", "Noted.\n\nAside.\n"}},
		},
		{
			name: "a quote's only paragraph, the quote before its anchor's parent", moved: "Quoted.", anchor: "Noted.",
			edits: [][2]string{{"> Quoted.\n\n", ""}, {"Noted.\n", "Noted.\n\nQuoted.\n"}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc, err := Parse(moveFixture)
			if err != nil {
				t.Fatal(err)
			}
			want := renderedMarkdown(t, doc)
			for _, edit := range test.edits {
				if !strings.Contains(want, edit[0]) {
					t.Fatalf("the fixture renders %q, which holds no %q", want, edit[0])
				}
				want = strings.Replace(want, edit[0], edit[1], 1)
			}
			moved, _ := blockOfText(t, doc, test.moved)
			_, anchor := blockOfText(t, doc, test.anchor)
			out, err := MoveBlock(doc, moved, anchor, true)
			if err != nil {
				t.Fatal(err)
			}
			assertRenderedMarkdown(t, out, want)
		})
	}
}

// A moved block the content rule of the parent it lands in cannot hold there is refused, as an
// insert of it there is, with a *MoveDoesNotFitError naming that parent, its rule and what breaks
// it, which is ErrSchema: a heading beside a requirement's paragraph, whose rule is paragraph+, and
// a heading before a list item's text, whose rule is paragraph block*. After the item's text, the
// rule holds the heading, and the move lands it there.
func TestMoveBlockRefusesABlockItsParentCannotHold(t *testing.T) {
	t.Parallel()
	const fixture = ":::requirement{#r1}\nThe read succeeds.\n:::\n\n- one\n- two\n\n## Latency\n"
	itemOf := func(t *testing.T, doc *Node, text string) string {
		t.Helper()
		var id string
		Walk(doc, func(node *Node) bool {
			if node.Type == "list_item" && TextContent(node) == text {
				id, _ = node.Attrs[BlockIDAttr].(string)
			}
			return id == ""
		})
		if id == "" {
			t.Fatalf("no list item carrying an id holds %q alone", text)
		}
		return id
	}
	for _, test := range []struct {
		name, anchor string
		after        bool
		// holderType is the type of the parent the heading would land in, holder its id ("" for the
		// item holding anchor), rule its content rule, and broken what of it the heading breaks.
		holderType, holder string
		rule               BlockContentRule
		broken             string
	}{
		{
			name: "a heading after a requirement's paragraph", anchor: "The read succeeds.", after: true,
			holderType: "requirement", holder: "r1", rule: BlockContentParagraphs, broken: "a heading",
		},
		{
			name: "a heading before a requirement's paragraph", anchor: "The read succeeds.",
			holderType: "requirement", holder: "r1", rule: BlockContentParagraphs, broken: "a heading",
		},
		{
			name: "a heading before a list item's text", anchor: "two",
			holderType: "list_item", rule: listItemContentRule, broken: "a heading before its text",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc, err := Parse(fixture)
			if err != nil {
				t.Fatal(err)
			}
			before := renderedMarkdown(t, doc)
			heading, _ := blockOfText(t, doc, "Latency")
			_, anchor := blockOfText(t, doc, test.anchor)
			holder := test.holder
			if holder == "" {
				holder = itemOf(t, doc, test.anchor)
			}
			_, err = MoveBlock(doc, heading, anchor, test.after)
			var refusal *MoveDoesNotFitError
			if !errors.As(err, &refusal) || !errors.Is(err, ErrSchema) {
				t.Fatalf("move of a heading %s = %v, want a MoveDoesNotFitError that is ErrSchema", test.name, err)
			}
			if *refusal != (MoveDoesNotFitError{RuleBreak: RuleBreak{HolderType: test.holderType, HolderID: holder, Rule: test.rule, Broken: test.broken}}) {
				t.Fatalf("refusal = %+v, want the %s %q under %s, broken by %s", *refusal, test.holderType, holder, test.rule, test.broken)
			}
			if after := renderedMarkdown(t, doc); after != before {
				t.Fatalf("the refused move left the document %q, want %q", after, before)
			}
		})
	}
	doc, err := Parse(fixture)
	if err != nil {
		t.Fatal(err)
	}
	heading, _ := blockOfText(t, doc, "Latency")
	_, anchor := blockOfText(t, doc, "two")
	out, err := MoveBlock(doc, heading, anchor, true)
	if err != nil {
		t.Fatalf("move of a heading after a list item's text = %v, want it landed in the item", err)
	}
	var kinds []string
	for _, child := range out.Children[1].Children[1].Children {
		kinds = append(kinds, child.Type)
	}
	if !slices.Equal(kinds, []string{"paragraph", "heading"}) {
		t.Fatalf("the item after the move holds %v, want its text and the heading", kinds)
	}
}

// ListContent is what the caller of ListBoundary weighs: a fragment holding lists alone.
func TestListContentIsAFragmentOfListsAlone(t *testing.T) {
	t.Parallel()
	for markdown, want := range map[string]bool{
		"- z\n":           true,
		"1. z\n":          true,
		"- z\n- w\n":      true,
		"Plain.\n":        false,
		"- z\n\nPlain.\n": false,
		"## Heading\n":    false,
		"> - z\n":         false,
		"":                false,
	} {
		fragment, err := ParseFragment(markdown, false, NewWriteBudget())
		if err != nil {
			t.Fatal(err)
		}
		if got := ListContent(fragment); got != want {
			t.Fatalf("ListContent(%q) = %v, want %v", markdown, got, want)
		}
	}
}

// A splice that lands blocks after a list item's text writes them as they are, whether an insert
// lands them beside one of the item's children (BlockBoundary) or a range replacement over the
// item's text keeps some of it ahead of the range: the item holds what it kept and the blocks,
// and no empty paragraph. An empty paragraph between the item's text and a first block that is no
// paragraph would render as a line of indentation alone that a read of the markdown drops. The
// item's content rule, paragraph block*, asks for a paragraph ahead of a block only where that
// block would open the item.
func TestASpliceAfterAListItemsTextWritesNoEmptyParagraph(t *testing.T) {
	t.Parallel()
	quote := func(text string) func(*testing.T, *Node) Range {
		return func(t *testing.T, doc *Node) Range {
			t.Helper()
			r, err := FindQuote(doc, text, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			return r
		}
	}
	beside := func(text string, after bool) func(*testing.T, *Node) Range {
		return func(t *testing.T, doc *Node) Range {
			t.Helper()
			position, err := blockBoundary(doc, quote(text)(t, doc), after)
			if err != nil {
				t.Fatal(err)
			}
			return Range{From: position, To: position}
		}
	}
	for _, place := range []struct {
		name string
		at   func(*testing.T, *Node) Range
		// ahead and behind count the item's paragraphs the splice keeps before the blocks and
		// after them.
		ahead, behind int
	}{
		{name: "inserted after the item's text", at: beside("one", true), ahead: 1, behind: 1},
		{name: "inserted before a later child", at: beside("more", false), ahead: 1, behind: 1},
		{name: "inserted after a later child", at: beside("more", true), ahead: 2},
		{name: "over a later child's text", at: quote("more"), ahead: 1},
		{name: "over the end of the item's text", at: quote("ne"), ahead: 1, behind: 1},
	} {
		for _, block := range []struct {
			name, markdown string
			kinds          []string
		}{
			{name: "a heading", markdown: "## Heading\n", kinds: []string{"heading"}},
			{name: "a code block", markdown: "```\ncode here\n```\n", kinds: []string{"code_block"}},
			{name: "a quote", markdown: "> Quoted aside.\n", kinds: []string{"blockquote"}},
			{name: "a table", markdown: "| a | b |\n|---|---|\n| 1 | 2 |\n", kinds: []string{"table"}},
			{name: "a list", markdown: "1. three\n", kinds: []string{"ordered_list"}},
			{name: "a heading and a paragraph", markdown: "## Heading\n\nNoted.\n", kinds: []string{"heading", "paragraph"}},
		} {
			t.Run(place.name+", "+block.name, func(t *testing.T) {
				doc, err := Parse("- one\n\n  more\n- two\n")
				if err != nil {
					t.Fatal(err)
				}
				with, err := Parse(block.markdown)
				if err != nil {
					t.Fatal(err)
				}
				out, err := splice(doc, place.at(t, doc), with)
				if err != nil {
					t.Fatal(err)
				}
				want := make([]string, 0, place.ahead+len(block.kinds)+place.behind)
				for range place.ahead {
					want = append(want, "paragraph")
				}
				want = append(want, block.kinds...)
				for range place.behind {
					want = append(want, "paragraph")
				}
				var kinds []string
				for _, child := range out.Children[0].Children[0].Children {
					kinds = append(kinds, child.Type)
				}
				if !slices.Equal(kinds, want) {
					t.Errorf("the item's children are %v, want %v", kinds, want)
				}
				empty := false
				Walk(out, func(node *Node) bool {
					empty = empty || node.Type == "paragraph" && len(node.Children) == 0
					return !empty
				})
				if empty {
					t.Errorf("the document holds an empty paragraph: the item's children are %v", kinds)
				}
				markdown := renderedMarkdown(t, out)
				for _, line := range strings.Split(markdown, "\n") {
					if line != "" && strings.TrimSpace(line) == "" {
						t.Errorf("the markdown holds a line of indentation alone: %q", markdown)
						break
					}
				}
				reread, err := Parse(markdown)
				if err != nil {
					t.Fatal(err)
				}
				if again := renderedMarkdown(t, reread); again != markdown {
					t.Errorf("a read of %q renders %q", markdown, again)
				}
			})
		}
	}
}

func renderedMarkdown(t *testing.T, doc *Node) string {
	t.Helper()
	markdown, err := Render(doc)
	if err != nil {
		t.Fatal(err)
	}
	return markdown
}

func assertRenderedMarkdown(t *testing.T, doc *Node, want string) {
	t.Helper()
	if got := renderedMarkdown(t, doc); got != want {
		t.Fatalf("rendered markdown = %q, want %q", got, want)
	}
}

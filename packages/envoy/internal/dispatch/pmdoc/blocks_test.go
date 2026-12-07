package pmdoc

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
)

// sequentialBlockIDs makes Parse stamp b1, b2, … in document order so tests can name
// untyped blocks.
func sequentialBlockIDs(t *testing.T) {
	t.Helper()
	next := 0
	SetBlockIDGenerator(func() string {
		next++
		return fmt.Sprintf("b%d", next)
	})
	t.Cleanup(func() { SetBlockIDGenerator(nil) })
}

func parseFixture(t *testing.T, markdown string) *Node {
	t.Helper()
	doc, err := Parse(markdown)
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestDeleteBlockRemovesAnyBlockByID(t *testing.T) {
	sequentialBlockIDs(t)
	// b1 heading, b2 ask body paragraph, b3 paragraph, b4 ordered list, b5 item, b6 item paragraph.
	doc := parseFixture(t, "# Title\n\n:::ask{#decision urgency=\"high\" multiple=\"false\" state=\"open\"}\nWhich?\n:::\n\nBody.\n\n1. one\n")
	for _, test := range []struct {
		name, id, want string
	}{
		{name: "typed block", id: "decision", want: "# Title\n\nBody.\n\n1. one\n"},
		{name: "heading", id: "b1", want: ":::ask{#decision urgency=\"high\" multiple=\"false\" state=\"open\"}\nWhich?\n:::\n\nBody.\n\n1. one\n"},
		{name: "list", id: "b4", want: "# Title\n\n:::ask{#decision urgency=\"high\" multiple=\"false\" state=\"open\"}\nWhich?\n:::\n\nBody.\n"},
		{name: "last list item removes the list", id: "b5", want: "# Title\n\n:::ask{#decision urgency=\"high\" multiple=\"false\" state=\"open\"}\nWhich?\n:::\n\nBody.\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			out, err := DeleteBlock(doc, test.id)
			if err != nil {
				t.Fatal(err)
			}
			assertRenderedMarkdown(t, out, test.want)
		})
	}
}

func TestDeleteBlockLeavesAnEmptyParagraphWhenTheDocumentEmpties(t *testing.T) {
	sequentialBlockIDs(t)
	doc := parseFixture(t, "Only.\n")
	out, err := DeleteBlock(doc, "b1")
	if err != nil {
		t.Fatal(err)
	}
	if !EmptyDocument(out) {
		t.Fatalf("emptied document = %#v, want one empty paragraph", out.Children)
	}
}

func TestDeleteBlockReportsUnknownAndUnremovableBlocks(t *testing.T) {
	sequentialBlockIDs(t)
	doc := parseFixture(t, ":::ask{#decision urgency=\"high\" multiple=\"false\" state=\"open\"}\nWhich?\n:::\n")
	if _, err := DeleteBlock(doc, "missing"); !errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("unknown block error = %v, want ErrTargetNotFound", err)
	}
	// b1 is the ask's only paragraph; removing it leaves an ask with no body.
	if _, err := DeleteBlock(doc, "b1"); !errors.Is(err, ErrSchema) {
		t.Fatalf("emptied typed block error = %v, want ErrSchema", err)
	}
}

// heldExcept is the ids blockID's block and the blocks inside it carry, but for except: the held
// a caller passes DeleteBlockKeeping where an earlier write of its edit put the blocks except
// names inside that block.
func heldExcept(t *testing.T, doc *Node, blockID string, except ...string) map[string]struct{} {
	t.Helper()
	valid, err := ValidateDocument(doc, "BlockDescendantIDs")
	if err != nil {
		t.Fatal(err)
	}
	ids, err := valid.BlockDescendantIDs(blockID)
	if err != nil {
		t.Fatal(err)
	}
	held := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		held[id] = struct{}{}
	}
	for _, id := range except {
		delete(held, id)
	}
	return held
}

// A delete of a block keeps the blocks inside it that held does not name, where the block stood:
// a list keeps them as a list of its own under a new id, a list item whose kept blocks open with
// a paragraph stays an item under a new id, one whose kept blocks are lists gives way to their
// items, and a typed block gives way to its kept blocks. Kept blocks that cannot stand there - a
// table's row outside the table - refuse the delete. A nil held keeps nothing, as DeleteBlock does.
func TestDeleteBlockKeepingKeepsTheBlocksHeldDoesNotName(t *testing.T) {
	t.Parallel()
	id := func(node *Node) string {
		blockID, _ := storedBlockID(node)
		return blockID
	}
	items := parseFixture(t, "Intro.\n\n- one\n- two\n- three\n")
	list := items.Children[1]
	nested := parseFixture(t, "- one\n  - nested\n")
	item := nested.Children[0].Children[0]
	nestedItem := item.Children[1].Children[0]
	requirement := parseFixture(t, ":::requirement{#r1}\nThe read succeeds.\n\nIt answers within a second.\n:::\n\nAfter.\n")
	for _, test := range []struct {
		name, block string
		doc         *Node
		held        map[string]struct{}
		want        string
	}{
		{
			name: "a list keeps an item it did not hold as a list of its own", doc: items, block: id(list),
			held: heldExcept(t, items, id(list), id(list.Children[2]), id(list.Children[2].Children[0])),
			want: "Intro.\n\n- three\n",
		},
		{
			name: "a nil held keeps nothing", doc: items, block: id(list),
			want: "Intro.\n",
		},
		{
			name: "a list item whose kept blocks are a list gives way to its items", doc: nested, block: id(item),
			held: heldExcept(t, nested, id(item), id(nestedItem), id(nestedItem.Children[0])),
			want: "- nested\n",
		},
		{
			name: "a typed block gives way to its kept paragraph", doc: requirement, block: "r1",
			held: heldExcept(t, requirement, "r1", id(requirement.Children[0].Children[1])),
			want: "It answers within a second.\n\nAfter.\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			valid, err := ValidateDocument(test.doc, "DeleteBlockKeeping")
			if err != nil {
				t.Fatal(err)
			}
			out, err := valid.DeleteBlockKeeping(test.block, test.held)
			if err != nil {
				t.Fatal(err)
			}
			assertRenderedMarkdown(t, out, test.want)
			if _, _, found := findBlock(out, test.block); found {
				t.Fatalf("the deleted block %q is still in %#v", test.block, out.Children)
			}
		})
	}
	// A list item holding a paragraph it did not hold keeps it as an item of its own, under a new
	// id.
	loose := parseFixture(t, "- one\n- two\n\n  Detail.\n")
	second := loose.Children[0].Children[1]
	valid, err := ValidateDocument(loose, "DeleteBlockKeeping")
	if err != nil {
		t.Fatal(err)
	}
	out, err := valid.DeleteBlockKeeping(id(second), heldExcept(t, loose, id(second), id(second.Children[1])))
	if err != nil {
		t.Fatal(err)
	}
	kept := out.Children[0].Children
	if len(kept) != 2 || kept[1].Type != "list_item" || id(kept[1]) == "" || id(kept[1]) == id(second) || TextContent(kept[1]) != "Detail." {
		t.Fatalf("after deleting the item holding Detail. = %#v, want Detail. an item under a new id", kept)
	}
	// A row kept from a deleted table cannot stand outside it.
	table := parseFixture(t, "| a |\n| --- |\n| b |\n| c |\n")
	valid, err = ValidateDocument(table, "DeleteBlockKeeping")
	if err != nil {
		t.Fatal(err)
	}
	_, err = valid.DeleteBlockKeeping(id(table.Children[0]), heldExcept(t, table, id(table.Children[0]), id(table.Children[0].Children[2])))
	if !errors.Is(err, ErrKeptBlocksDoNotFit) || !errors.Is(err, ErrSchema) {
		t.Fatalf("a table's kept row = %v, want ErrKeptBlocksDoNotFit and ErrSchema", err)
	}
}

func TestDeleteTextblockRemovesTheBlockWhoseWholeTextIsDeleted(t *testing.T) {
	sequentialBlockIDs(t)
	const fixture = "- first item\n- second item\n\nA paragraph.\n\n| Key | Value |\n| --- | --- |\n| A10 | old |\n"
	const table = "| Key | Value |\n| --- | --- |\n| A10 | old |\n"
	for _, test := range []struct {
		name, quote string
		removed     bool
		want        string
	}{
		{name: "list item text removes the item", quote: "first item", removed: true, want: "- second item\n\nA paragraph.\n\n" + table},
		{name: "paragraph text removes the paragraph", quote: "A paragraph.", removed: true, want: "- first item\n- second item\n\n" + table},
		{name: "partial text keeps the block", quote: "paragraph"},
		{name: "table cell text keeps the cell", quote: "old"},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc := parseFixture(t, fixture)
			r, err := FindQuote(doc, test.quote, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			out, removed, err := deleteTextblock(doc, r)
			if err != nil || removed != test.removed {
				t.Fatalf("DeleteTextblock(%q) removed=%t err=%v, want removed=%t", test.quote, removed, err, test.removed)
			}
			if removed {
				assertRenderedMarkdown(t, out, test.want)
			}
		})
	}
}

// Deleting a parent bullet's text hoists its nested list's items into its place, the way an
// outliner does; the hoisted items keep their ids.
func TestDeleteTextblockHoistsANestedListIntoTheParentBulletsPlace(t *testing.T) {
	for _, test := range []struct {
		name, markdown, want string
		hoisted              []string
	}{
		{
			name:     "bullet list",
			markdown: "- Parent\n  - child one\n  - child two\n- Sibling\n",
			want:     "- child one\n- child two\n- Sibling\n",
			// b1 list, b2 Parent item, b3 paragraph, b4 nested list, b5 child one, b6, b7 child two, b8, b9 Sibling.
			hoisted: []string{"b5", "b7", "b9"},
		},
		{
			name:     "ordered list with a nested bullet list",
			markdown: "1. Parent\n   - child one\n   - child two\n2. Sibling\n",
			want:     "1. child one\n2. child two\n3. Sibling\n",
			hoisted:  []string{"b5", "b7", "b9"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			sequentialBlockIDs(t)
			doc := parseFixture(t, test.markdown)
			r, err := FindQuote(doc, "Parent", nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			out, removed, err := deleteTextblock(doc, r)
			if err != nil || !removed {
				t.Fatalf("DeleteTextblock(Parent) removed=%t err=%v", removed, err)
			}
			assertRenderedMarkdown(t, out, test.want)
			for index, want := range test.hoisted {
				if got := out.Children[0].Children[index].Attrs[BlockIDAttr]; got != want {
					t.Fatalf("hoisted item %d id = %v, want %s", index, got, want)
				}
			}
		})
	}
}

func TestDeleteTextblockRefusesABulletWithOtherContentAndNamesTheItem(t *testing.T) {
	sequentialBlockIDs(t)
	// b1 list, b2 Parent item, b3 paragraph, b4 extra paragraph, b5 Sibling item.
	doc := parseFixture(t, "- Parent\n\n  Extra paragraph.\n\n- Sibling\n")
	r, err := FindQuote(doc, "Parent", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = deleteTextblock(doc, r)
	if !errors.Is(err, ErrListItemContent) || !errors.Is(err, ErrSchema) || !strings.Contains(err.Error(), `delete {block:"b2"}`) {
		t.Fatalf("delete of a bullet with other content = %v, want ErrListItemContent naming delete {block:\"b2\"}", err)
	}
}

func TestBlockRangeCoversTheBlock(t *testing.T) {
	sequentialBlockIDs(t)
	doc := parseFixture(t, "Intro.\n\n- item\n")
	r, err := blockRange(doc, "b2")
	if err != nil {
		t.Fatal(err)
	}
	// "Intro." paragraph is 8 positions; the list wraps the item.
	if r != (Range{From: 8, To: 8 + nodeSize(doc.Children[1])}) {
		t.Fatalf("list range = %#v", r)
	}
	if _, err := blockRange(doc, "missing"); !errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("unknown block error = %v, want ErrTargetNotFound", err)
	}
}

func TestMoveBlockRelocatesTheBlockWithItsIdentity(t *testing.T) {
	sequentialBlockIDs(t)
	const ask = ":::ask{#decision urgency=\"high\" multiple=\"false\" state=\"open\"}\nWhich?\n:::\n"
	doc := parseFixture(t, ask+"\n# Context\n\nThe context ends with no drift.\n\n## Next\n")
	anchor, err := FindQuote(doc, "no drift.", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	out, err := MoveBlock(doc, "decision", anchor, true)
	if err != nil {
		t.Fatal(err)
	}
	assertRenderedMarkdown(t, out, "# Context\n\nThe context ends with no drift.\n\n"+ask+"\n## Next\n")
	if got := out.Children[2].Attrs[BlockIDAttr]; got != "decision" {
		t.Fatalf("moved block id = %v, want decision", got)
	}

	heading, err := FindHeading(doc, "Next", nil)
	if err != nil {
		t.Fatal(err)
	}
	out, err = MoveBlock(doc, "b2", heading, false)
	if err != nil {
		t.Fatal(err)
	}
	assertRenderedMarkdown(t, out, ask+"\nThe context ends with no drift.\n\n# Context\n\n## Next\n")

	out, err = MoveBlock(doc, "b4", Range{}, false)
	if err != nil {
		t.Fatal(err)
	}
	assertRenderedMarkdown(t, out, "## Next\n\n"+ask+"\n# Context\n\nThe context ends with no drift.\n")
}

func TestMoveBlockRejectsAnAnchorInsideTheMovedBlock(t *testing.T) {
	sequentialBlockIDs(t)
	doc := parseFixture(t, ":::ask{#decision urgency=\"high\" multiple=\"false\" state=\"open\"}\nWhich transport?\n:::\n\nAfter.\n")
	inside, err := FindQuote(doc, "transport", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := MoveBlock(doc, "decision", inside, true); !errors.Is(err, ErrMoveInsideItself) {
		t.Fatalf("quote inside moved block error = %v, want ErrMoveInsideItself", err)
	}
	self, err := blockRange(doc, "decision")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := MoveBlock(doc, "decision", self, false); !errors.Is(err, ErrMoveInsideItself) {
		t.Fatalf("block anchored to itself error = %v, want ErrMoveInsideItself", err)
	}
	if _, err := MoveBlock(doc, "missing", Range{}, false); !errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("unknown block error = %v, want ErrTargetNotFound", err)
	}
}

func TestMoveBlockRejectsABlockThatCannotStandAtDocumentLevel(t *testing.T) {
	sequentialBlockIDs(t)
	// b1 list, b2 item, b3 item paragraph, b4 paragraph.
	doc := parseFixture(t, "- item\n\nAfter.\n")
	anchor, err := FindQuote(doc, "After.", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := MoveBlock(doc, "b2", anchor, true); !errors.Is(err, ErrSchema) {
		t.Fatalf("moving a list item to document level error = %v, want ErrSchema", err)
	}
}

// A list item moved onto an anchor inside a list is relocated inside that list, beside the item
// holding the anchor: the boundary an insert of list content takes there. The boundary any other
// block takes there, beside the anchor inside the item holding it, could not take the item at all.
func TestMoveBlockRelocatesAListItemInsideTheAnchorsList(t *testing.T) {
	sequentialBlockIDs(t)
	// b1 top list, b2 item a, b3 its paragraph, b4 nested list, b5 item x, b6 its paragraph,
	// b7 item y, b8 its paragraph, b9 item b, b10 its paragraph.
	doc := parseFixture(t, "- a\n  - x\n  - y\n- b\n")
	anchor, err := blockRange(doc, "b6")
	if err != nil {
		t.Fatal(err)
	}
	out, err := MoveBlock(doc, "b9", anchor, true)
	if err != nil {
		t.Fatal(err)
	}
	assertRenderedMarkdown(t, out, "- a\n  - x\n  - b\n  - y\n")
	out, err = MoveBlock(doc, "b9", anchor, false)
	if err != nil {
		t.Fatal(err)
	}
	assertRenderedMarkdown(t, out, "- a\n  - b\n  - x\n  - y\n")
}

// A move onto a list's own block takes the item as that list's last or first item.
func TestMoveBlockOntoAListsOwnBlockTakesTheItemIntoIt(t *testing.T) {
	sequentialBlockIDs(t)
	// b1 top list, b2 item a, b3 its paragraph, b4 nested list, b5 item x, b6 its paragraph,
	// b7 item b, b8 its paragraph.
	doc := parseFixture(t, "- a\n  - x\n- b\n")
	nested, err := blockRange(doc, "b4")
	if err != nil {
		t.Fatal(err)
	}
	out, err := MoveBlock(doc, "b7", nested, true)
	if err != nil {
		t.Fatal(err)
	}
	assertRenderedMarkdown(t, out, "- a\n  - x\n  - b\n")
}

// A caller names a list's item by the paragraph a listing shows it as (documentBlocks lists no
// list_item of its own), so a move written against that paragraph moves the item. An item that
// holds more than that paragraph is not taken that way: moving it by the paragraph's id would
// carry the nested list nobody named, so the paragraph moves alone.
func TestMoveBlockTakesTheItemAParagraphIsTheWholeOf(t *testing.T) {
	sequentialBlockIDs(t)
	// b1 top list, b2 item a, b3 its paragraph, b4 nested list, b5 item x, b6 its paragraph,
	// b7 item y, b8 its paragraph, b9 item b, b10 its paragraph.
	doc := parseFixture(t, "- a\n  - x\n  - y\n- b\n")
	anchor, err := blockRange(doc, "b6")
	if err != nil {
		t.Fatal(err)
	}
	out, err := MoveBlock(doc, "b10", anchor, true)
	if err != nil {
		t.Fatal(err)
	}
	assertRenderedMarkdown(t, out, "- a\n  - x\n  - b\n  - y\n")

	// Item a holds its paragraph and the nested list, so naming its paragraph names that
	// paragraph alone, and taking it out would leave item a opening with its nested list.
	if _, err := MoveBlock(doc, "b3", anchor, true); !errors.Is(err, ErrSchema) {
		t.Fatalf("moving the paragraph of an item that holds a nested list = %v, want ErrSchema", err)
	}
}

// A move that empties the very list it anchored on has nowhere to put the item, and says so.
func TestMoveBlockRejectsAListAnchorTheMoveEmpties(t *testing.T) {
	sequentialBlockIDs(t)
	// b1 list, b2 item, b3 its paragraph, b4 paragraph.
	doc := parseFixture(t, "- only\n\nAfter.\n")
	list, err := blockRange(doc, "b1")
	if err != nil {
		t.Fatal(err)
	}
	_, err = MoveBlock(doc, "b2", list, true)
	if !errors.Is(err, ErrSchema) || !strings.Contains(err.Error(), "emptied") {
		t.Fatalf("moving a list's only item into that list error = %v, want ErrSchema naming the emptied list", err)
	}
}

// A move that empties the quote it anchored on has nowhere to put the block either, and says so,
// though the quote stands in another quote, whose children an insert anchored there joins: taking
// a nested quote's only paragraph out takes both quotes, the one holding the anchor included,
// whether they stand at the document's level or in a typed block that keeps another block. The
// refused move writes nothing.
func TestMoveBlockRejectsAQuoteAnchorTheMoveEmpties(t *testing.T) {
	t.Parallel()
	const (
		atDocumentLevel = "> > Only.\n\nAfter.\n"
		inACallout      = ":::callout{#c1 kind=\"note\"}\n> > Only.\n\nKeep.\n:::\n"
	)
	for _, test := range []struct {
		name, markdown string
		after          bool
	}{
		{name: "after a nested quote at the document's level", markdown: atDocumentLevel, after: true},
		{name: "before a nested quote at the document's level", markdown: atDocumentLevel},
		{name: "after a nested quote in a callout", markdown: inACallout, after: true},
		{name: "before a nested quote in a callout", markdown: inACallout},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc := parseFixture(t, test.markdown)
			before := renderedMarkdown(t, doc)
			moved, _ := blockOfText(t, doc, "Only.")
			var quote string
			Walk(doc, func(node *Node) bool {
				if node.Type == "blockquote" && node.Children[0].Type == "paragraph" {
					quote, _ = node.Attrs[BlockIDAttr].(string)
				}
				return quote == ""
			})
			anchor, err := blockRange(doc, quote)
			if err != nil {
				t.Fatal(err)
			}
			out, err := MoveBlock(doc, moved, anchor, test.after)
			if !errors.Is(err, ErrSchema) || !strings.Contains(err.Error(), "the anchor block was emptied") || out != nil {
				t.Fatalf("moving a nested quote's only paragraph beside that quote = %v, %v; want ErrSchema naming the emptied anchor", out, err)
			}
			if after := renderedMarkdown(t, doc); after != before {
				t.Fatalf("the refused move left the document %q, want %q", after, before)
			}
		})
	}
}

func TestRetypeBlockRetypesATypedBlock(t *testing.T) {
	sequentialBlockIDs(t)
	doc := parseFixture(t, ":::ask{#decision urgency=\"high\" multiple=\"false\" state=\"open\"}\nWhich?\n\n- A: first\n:::\n")
	out, err := RetypeBlock(doc, "decision", "callout", Attrs{"kind": "note"})
	if err != nil {
		t.Fatalf("retype ask block: %v", err)
	}
	assertRenderedMarkdown(t, out, ":::callout{#decision kind=\"note\" title=\"\"}\nWhich?\n\n- A: first\n:::\n")
}

func TestRetypeBlockRejectsBlocksThatAreNeitherParagraphsNorTyped(t *testing.T) {
	sequentialBlockIDs(t)
	doc := parseFixture(t, "# Heading\n")
	_, err := RetypeBlock(doc, "b1", "callout", nil)
	if !errors.Is(err, ErrSchema) || errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("retype heading error = %v, want a schema error, not target not found", err)
	}
}

func TestPadTablesBoundsShortRowsBeforeAllocation(t *testing.T) {
	const maximumAllocation = 8 << 20
	doc := shortTableForPadding(500, 500)

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	padded, err := PadTables(doc, 0, 0, NewWriteBudget())
	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	t.Logf("allocated=%d", allocated)
	if !errors.Is(err, ErrTablePadding) {
		t.Fatalf("PadTables error = %v, want ErrTablePadding", err)
	}
	if padded != nil {
		t.Fatalf("PadTables returned a document after refusing excessive padding")
	}
	if allocated > maximumAllocation {
		t.Fatalf("allocated %d bytes, want at most %d", allocated, maximumAllocation)
	}
}

func TestPadTablesSharesThePaddingBudgetAcrossTables(t *testing.T) {
	t.Parallel()
	doc := shortTableForPadding(70, 70)
	doc.Children = append(doc.Children, shortTableForPadding(70, 70).Children...)
	doc.Children = append(doc.Children, shortTableForPadding(70, 70).Children...)

	_, err := PadTables(doc, 0, 2, NewWriteBudget())
	if !errors.Is(err, ErrTablePadding) || !strings.Contains(err.Error(), "table 3") {
		t.Fatalf("PadTables error = %v, want ErrTablePadding naming table 3", err)
	}
}

func shortTableForPadding(width, bodyRows int) *Node {
	header := &Node{Type: "table_header_row", Children: make([]*Node, width)}
	for index := range header.Children {
		header.Children[index] = emptyTableCellForPadding("table_header")
	}
	table := &Node{Type: "table", Children: []*Node{header}}
	for range bodyRows {
		table.Children = append(table.Children, &Node{Type: "table_row", Children: []*Node{emptyTableCellForPadding("table_cell")}})
	}
	return &Node{Type: "doc", Children: []*Node{table}}
}

func emptyTableCellForPadding(kind string) *Node {
	return &Node{Type: kind, Children: []*Node{{Type: "paragraph"}}}
}

// Each table with a block id lists every block id below it once, in document order: not its own,
// not an inline node's, and not twice for an id two of its blocks carry. A table without an id has
// no entry.
func TestTableDescendantIDsListsEachTablesBlockIDsOnce(t *testing.T) {
	t.Parallel()
	block := func(typ, id string, children ...*Node) *Node {
		node := &Node{Type: typ, Children: children}
		if id != "" {
			node.Attrs = Attrs{BlockIDAttr: id}
		}
		return node
	}
	cell := func(typ, cellID, paragraphID string, inline ...*Node) *Node {
		if len(inline) == 0 {
			inline = []*Node{{Type: "text", Text: "x"}}
		}
		return block(typ, cellID, block("paragraph", paragraphID, inline...))
	}
	image := &Node{Type: "image", Attrs: Attrs{BlockIDAttr: "image", "src": "https://example.com/i.png"}}
	first := block("table", "t1",
		block("table_header_row", "t1-head", cell("table_header", "t1-h1", "t1-h1-p"), cell("table_header", "", "t1-h2-p")),
		block("table_row", "t1-row1", cell("table_cell", "dup", "t1-c1-p", image), cell("table_cell", "dup", "t1-c2-p")),
		block("table_row", "", cell("table_cell", "t1-c3", ""), cell("table_cell", "t1-c4", "t1-c4-p")),
	)
	second := block("table", "t2",
		block("table_header_row", "", cell("table_header", "", "t2-h1-p")),
		block("table_row", "t2-row1", cell("table_cell", "t2-c1", "t1-c1-p")),
	)
	anonymous := block("table", "",
		block("table_header_row", "a-head", cell("table_header", "a-h1", "a-h1-p")),
		block("table_row", "a-row1", cell("table_cell", "a-c1", "a-c1-p")),
	)
	doc := block("doc", "", block("paragraph", "before", &Node{Type: "text", Text: "Before."}), first, anonymous, second)

	got, err := TableDescendantIDs(doc)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{
		"t1": {"t1-head", "t1-h1", "t1-h1-p", "t1-h2-p", "t1-row1", "dup", "t1-c1-p", "t1-c2-p", "t1-c3", "t1-c4", "t1-c4-p"},
		"t2": {"t2-h1-p", "t2-row1", "t2-c1", "t1-c1-p"},
	}
	if len(got) != len(want) {
		t.Fatalf("TableDescendantIDs = %v, want %v", got, want)
	}
	for table, ids := range want {
		if !equalStrings(got[table], ids) {
			t.Fatalf("table %q: descendant ids %v, want %v", table, got[table], ids)
		}
	}
}

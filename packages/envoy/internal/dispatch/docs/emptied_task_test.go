package docs

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/reearth/ygo/crdt"

	"github.com/sjawhar/envoy/internal/dispatch/docs/docstest"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testcleanup"
)

// A document whose stored tree holds a task item whose first paragraph is empty and that holds a
// block after it loads, the tree written straight into its stored history with no editor, as a
// document already stored holds it: every read answers its text, the item written as the plain
// item, the same list with the emptied item's box removed, and the blocks under it and its sibling
// keep their text and their own boxes, before the room loads and after. A tree the store still
// refuses, as a crafted client writes it, is still refused.
func TestAStoredEmptiedTaskHoldingABlockLoads(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := storetest.Open(t)
	service := newSchemaRepairService(database)
	testcleanup.Add(t, func() {
		if err := docstest.Shutdown(t, context.Background(), service); err != nil {
			t.Errorf("shutdown document service: %v", err)
		}
	})

	t.Run("an emptied task over a sublist", func(t *testing.T) {
		item := func(checked any, children ...*pmdoc.Node) *pmdoc.Node {
			return &pmdoc.Node{Type: "list_item", Attrs: pmdoc.Attrs{"checked": checked, "label": "•", "listType": "bullet", "spread": false}, Children: children}
		}
		paragraph := func(text string) *pmdoc.Node {
			if text == "" {
				return &pmdoc.Node{Type: "paragraph"}
			}
			return &pmdoc.Node{Type: "paragraph", Children: []*pmdoc.Node{{Type: "text", Text: text}}}
		}
		list := func(items ...*pmdoc.Node) *pmdoc.Node {
			return &pmdoc.Node{Type: "bullet_list", Attrs: pmdoc.Attrs{"spread": false}, Children: items}
		}
		tree := &pmdoc.Node{Type: "doc", Children: []*pmdoc.Node{
			paragraph("Intro."),
			list(
				item(true, paragraph(""), list(item(true, paragraph("C")), item(false, paragraph("D")))),
				item(false, paragraph("S")),
			),
		}}
		// The document's stored history is this tree alone, its blocks carrying ids as a browser's
		// do, written while no room holds it.
		pmdoc.EnsureBlockIDs(tree)
		artifactID := createDocument(t, database, "")
		doc := crdt.New()
		fragment := doc.GetXmlFragment(fragmentName)
		if err := doc.TransactE(func(transaction *crdt.Transaction) error {
			return pmdoc.Update(transaction, fragment, tree)
		}); err != nil {
			t.Fatalf("write the emptied task: %v", err)
		}
		if _, err := NewPgVersioned(database).AppendUpdate(ctx, artifactID, crdt.EncodeStateAsUpdateV1(doc, nil)); err != nil {
			t.Fatalf("store the emptied task: %v", err)
		}
		const want = "Intro.\n\n- - [x] C\n  - [ ] D\n- [ ] S\n"
		read := func(when string) {
			t.Helper()
			if text, err := service.Text(ctx, artifactID); err != nil || text != want {
				t.Fatalf("%s: Text = %q, %v, want %q", when, text, err, want)
			}
			text, blocks, err := service.TextWithBlocks(ctx, artifactID)
			if err != nil || text != want {
				t.Fatalf("%s: TextWithBlocks = %q, %v, want %q", when, text, err, want)
			}
			// The first list of the blocks, in document order, is the outer list.
			index := slices.IndexFunc(blocks, func(block model.ArtifactBlock) bool { return block.Type == "bullet_list" })
			if index < 0 || text[blocks[index].From:blocks[index].To] != "- - [x] C\n  - [ ] D\n- [ ] S" {
				t.Fatalf("%s: TextWithBlocks blocks = %+v, want the whole list among them", when, blocks)
			}
		}
		read("a cold read")
		if err := service.warmLiveDocument(ctx, artifactID); err != nil {
			t.Fatalf("load the document's room: %v", err)
		}
		read("a read of the room")
	})

	t.Run("a tree the store still refuses", func(t *testing.T) {
		artifactID := createDocument(t, database, "")
		if err := AppendRenderOnlySchemaViolationForTest(ctx, database, artifactID); err != nil {
			t.Fatal(err)
		}
		if text, err := service.Text(ctx, artifactID); !errors.Is(err, ErrDocOutsideSchema) {
			t.Fatalf("Text = %q, %v, want ErrDocOutsideSchema", text, err)
		}
	})
}

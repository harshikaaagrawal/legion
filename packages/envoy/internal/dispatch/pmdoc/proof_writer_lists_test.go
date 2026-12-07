package pmdoc

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// The Proof editor writes each list item where the tree has it: Go and the browser editor's engine
// both read what it writes back as the tree it wrote, each empty item an empty item at its level,
// each sublist under its item with its start number and each item's words unchanged. The first rows
// are an emptied sub-item holding a sublist (an item whose first child is an empty paragraph and
// whose second child is a bullet or ordered list), under an item with words and under an empty
// item; the next are the bare markers an empty item is written as: at the first level after an item
// with words, as the last item, and as the first sub-item of an item with words; each in a bullet,
// an ordered, a task and a quoted list. The last row is an item with words that holds an ordered
// sublist starting at 2, which interrupts no paragraph either. The tree is written by the live
// editor (`createProofEditor`, gen.ts's `serialize`), because the live editor's serializer is the
// one a person's browser runs. Every list is made tight, as the editor's Enter and Tab make it: a
// tight list writes no blank line between an item's blocks, which is where a written marker can
// read back as words, a heading underline or a rule. A row of an emptied sub-item holding a sublist
// also gives the exact Markdown the Proof editor writes for its tree (`written`), the sublist's
// first line on the sub-item's marker line, and Go's Render must write the same form.
func TestTheProofWriterKeepsEveryListItemWhereTheTreeHasIt(t *testing.T) {
	t.Parallel()
	rows := []struct{ name, markdown, written string }{
		{"an emptied sub-item holding a sublist, under an item with words, bullet", "- P\n  - - B\n", "* P\n  * * B\n"},
		{"an emptied sub-item holding a sublist, under an item with words, ordered", "1. P\n   1. 1. B\n", "1. P\n   1. 1. B\n"},
		{"an emptied sub-item holding a sublist, under an item with words, task", "- [ ] P\n  - - B\n", "* [ ] P\n  * * B\n"},
		{"an emptied sub-item holding a sublist, under an item with words, quoted", "> - P\n>   - - B\n", "> * P\n>   * * B\n"},
		{"an emptied sub-item holding a sublist, under an empty item, bullet", "- A\n- - - B\n", "* A\n* * * B\n"},
		{"an emptied sub-item holding a sublist, under an empty item, ordered", "1. A\n2. 1. 1. B\n", "1. A\n2. 1. 1. B\n"},
		{"an emptied sub-item holding a sublist, under an empty item, task", "- [ ] A\n- - - B\n", "* [ ] A\n* * * B\n"},
		{"an emptied sub-item holding a sublist, under an empty item, quoted", "> - A\n> - - - B\n", "> * A\n> * * * B\n"},
		{"empty item after an item with words, bullet", "- A\n-\n- C\n", ""},
		{"empty item after an item with words, ordered", "1. A\n2.\n3. C\n", ""},
		{"empty item after an item with words, task", "- [ ] A\n-\n- [ ] C\n", ""},
		{"empty item after an item with words, quoted", "> - A\n> -\n> - C\n", ""},
		{"empty last item, bullet", "- A\n-\n", ""},
		{"empty last item, ordered", "1. A\n2.\n", ""},
		{"empty last item, task", "- [ ] A\n-\n", ""},
		{"empty last item, quoted", "> - A\n> -\n", ""},
		{"empty first sub-item under an item with words, bullet", "- A\n\n  -\n", ""},
		{"empty first sub-item under an item with words, ordered", "1. A\n\n   1.\n", ""},
		{"empty first sub-item under an item with words, task", "- [ ] A\n\n  -\n", ""},
		{"empty first sub-item under an item with words, quoted", "> - A\n>\n>   -\n", ""},
		{"ordered sublist starting at 2 under an item with words", "- P\n\n  2. B\n", ""},
	}
	nodes := make([]*Node, len(rows))
	trees := make([]itemTree, len(rows))
	docs := make([]string, len(rows))
	for index, row := range rows {
		doc, err := ParseWithBlockIDs(row.markdown, counterBlockIDs())
		if err != nil {
			t.Fatalf("%s: ParseWithBlockIDs(%q): %v", row.name, row.markdown, err)
		}
		Walk(doc, func(node *Node) bool {
			switch node.Type {
			case "bullet_list", "ordered_list", "list_item":
				node.Attrs["spread"] = false
			}
			return true
		})
		encoded, err := doc.JSON()
		if err != nil {
			t.Fatalf("%s: the JSON of %q's tree: %v", row.name, row.markdown, err)
		}
		nodes[index], trees[index], docs[index] = doc, itemTreeOf(doc), string(encoded)
	}
	writings := proofEditorWritings(t, docs)
	readings := engineReadings(t, writings)
	for index, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			want, markdown := trees[index], writings[index]
			if markdown == "" {
				t.Fatalf("the Proof editor writes %q's tree %s as nothing", row.markdown, want)
			}
			if back, err := Parse(markdown); err != nil {
				t.Errorf("the Proof editor writes %q's tree %s as %q, which Go does not read: %v", row.markdown, want, markdown, err)
			} else if got := itemTreeOf(back); !reflect.DeepEqual(got, want) {
				t.Errorf("the Proof editor writes %q's tree as %q, which Go reads back as\n\t%s\nwant\n\t%s", row.markdown, markdown, got, want)
			}
			if engine := readings[index]; engine == nil {
				t.Errorf("the Proof editor writes %q's tree %s as %q, which the engine does not read", row.markdown, want, markdown)
			} else if got := itemTreeOf(engine); !reflect.DeepEqual(got, want) {
				t.Errorf("the Proof editor writes %q's tree as %q, which the engine reads back as\n\t%s\nwant\n\t%s", row.markdown, markdown, got, want)
			}
			if row.written == "" {
				return
			}
			if markdown != row.written {
				t.Errorf("the Proof editor writes %q's tree as %q, want %q", row.markdown, markdown, row.written)
			}
			// Go writes a bullet marker as `-` where the Proof editor writes `*`; no other `* `
			// stands in these rows' Markdown.
			goWants := strings.ReplaceAll(row.written, "* ", "- ")
			if rendered, err := Render(nodes[index]); err != nil {
				t.Errorf("Go does not render %q's tree: %v", row.markdown, err)
			} else if rendered != goWants {
				t.Errorf("Go renders %q's tree as %q, want %q, the Proof editor's %q with `-` bullets", row.markdown, rendered, goWants, row.written)
			}
		})
	}
}

// proofEditorWritings returns the markdown the live Proof editor writes for each document's JSON:
// the engine's `serialize` answer.
func proofEditorWritings(t *testing.T, docs []string) []string {
	t.Helper()
	const kind = "serialize"
	answers := answerEngineQuestions(t, kind, docs...)
	written := make([]string, len(docs))
	for index, answer := range answers {
		if err := json.Unmarshal(answer, &written[index]); err != nil {
			t.Fatalf("engine %s answer for %.80q is no markdown: %s", kind, docs[index], answer)
		}
	}
	return written
}

// itemTree is a node as the Proof writer's list test compares it: its type, which is a list's kind,
// a list item's checked attribute, an ordered list's start number, a text node's text, and its
// children. Spread, block ids and every other attribute are left out.
type itemTree struct {
	kind     string
	checked  any
	order    int
	text     string
	children []itemTree
}

func itemTreeOf(node *Node) itemTree {
	tree := itemTree{kind: node.Type, text: node.Text}
	switch node.Type {
	case "list_item":
		tree.checked = node.Attrs["checked"]
	case "ordered_list":
		// Go's reader holds the start as an int, the engine's JSON as a float64.
		tree.order = int(num(node.Attrs["order"], 1))
	}
	for _, child := range node.Children {
		tree.children = append(tree.children, itemTreeOf(child))
	}
	return tree
}

// String writes the tree on one line: a text node as its quoted text, any other node as its type,
// an ordered list's start and a checked attribute that is set in brackets, and its children in
// parentheses.
func (tree itemTree) String() string {
	if tree.kind == "text" {
		return fmt.Sprintf("%q", tree.text)
	}
	var out strings.Builder
	out.WriteString(tree.kind)
	if tree.kind == "ordered_list" {
		fmt.Fprintf(&out, "[order=%d]", tree.order)
	}
	if tree.checked != nil {
		fmt.Fprintf(&out, "[checked=%v]", tree.checked)
	}
	if len(tree.children) > 0 {
		out.WriteByte('(')
		for index, child := range tree.children {
			if index > 0 {
				out.WriteString(", ")
			}
			out.WriteString(child.String())
		}
		out.WriteByte(')')
	}
	return out.String()
}

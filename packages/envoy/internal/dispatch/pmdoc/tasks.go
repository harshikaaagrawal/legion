package pmdoc

import (
	"fmt"
	"maps"
	"regexp"
	"slices"

	"github.com/yuin/goldmark/ast"
	extensionast "github.com/yuin/goldmark/extension/ast"
)

type TaskProgress struct {
	Done  int
	Total int
}

// CountTasksMarkdown is CountTasks of a stored rendering read as markdown alone: the task items
// goldmark's tree holds, counted before the Proof schema's refusals (refuseBlocks, Validate) and
// without converting the tree. A document the schema refuses still has its checkboxes read as
// Parse reads them, since the task-list extension sets each item's checkbox on the goldmark tree
// and conversion only copies it (taskCheckbox, which parseListItem reads too). Front matter is
// read as Parse reads it, an unclosed opener included, so the two agree on every document both
// can read; a task item emptied of its text is skipped as CountTasks skips it. What is still an
// error is what the reader itself refuses: markdown nested past its bounds (parseSource). A
// read-back's budget counts no elements and this read checks no table padding, so neither refuses.
func CountTasksMarkdown(markdown string) (progress TaskProgress, err error) {
	defer recoverPanic(&progress, &err, "counting task items")
	source := []byte(LineFeeds(markdown))
	_, rest, unclosed := parseFrontmatterBlock(source)
	root, _, _, err := blockReader.read(source[rest:], unclosed, readBackBudget(), 0)
	if err != nil {
		return TaskProgress{}, err
	}
	err = ast.Walk(root, func(node ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		item, ok := node.(*ast.ListItem)
		if !ok {
			return ast.WalkContinue, nil
		}
		checkbox := taskCheckbox(item)
		if checkbox == nil {
			return ast.WalkContinue, nil
		}
		// The checkbox is the paragraph's first inline; an item whose paragraph holds nothing
		// else is the empty item CountTasks skips, which the renderer writes as a plain `- `.
		if checkbox.NextSibling() == nil && item.FirstChild().NextSibling() == nil {
			return ast.WalkContinue, nil
		}
		progress.Total++
		if checkbox.IsChecked {
			progress.Done++
		}
		return ast.WalkContinue, nil
	})
	return progress, err
}

func taskCheckbox(item *ast.ListItem) *extensionast.TaskCheckBox {
	first := item.FirstChild()
	if first == nil {
		return nil
	}
	checkbox, _ := first.FirstChild().(*extensionast.TaskCheckBox)
	return checkbox
}

// CountTasks counts the document's task items as its rendering carries them, nested lists and
// lists inside callouts and quotes included. A task item is a list item whose `checked` attribute
// is set (Parse sets it from `- [ ]` and `- [x]`, and leaves it nil for a plain item) and whose
// first paragraph holds text: the renderer writes an item whose first paragraph is empty as a
// plain item (render.go, opensWithEmptyParagraph), so a blank checkbox a browser has just added is
// not a task until it has words, nor is a task emptied of its words above blocks of its own, and
// the count of a live tree equals the count of the markdown its version stores. Code is never a
// list, so nothing inside a code block counts.
func CountTasks(doc *Node) TaskProgress {
	var progress TaskProgress
	Walk(doc, func(node *Node) bool {
		if node.Type != "list_item" {
			return true
		}
		checked, task := node.Attrs["checked"].(bool)
		if !task || opensWithEmptyParagraph(node) {
			return true
		}
		progress.Total++
		if checked {
			progress.Done++
		}
		return true
	})
	return progress
}

var leadingTaskCheckbox = regexp.MustCompile(`^\[([ xX])\][ \t]+`)

func LeadingTaskCheckbox(markdown string) (checked, found bool, width int) {
	match := leadingTaskCheckbox.FindStringSubmatch(markdown)
	if match == nil {
		return false, false, 0
	}
	return match[1] != " ", true, len(match[0])
}

func TaskItemAt(doc *Node, position int) bool {
	return taskItemPathAt(doc, position) != nil
}

func SetTaskChecked(doc *Node, position int, checked bool) (*Node, error) {
	path := taskItemPathAt(doc, position)
	if path == nil {
		return nil, fmt.Errorf("%w: task item at position %d", ErrTargetNotFound, position)
	}
	out := cloneNode(doc)
	item := nodeAtPath(out, path)
	item.Attrs = maps.Clone(item.Attrs)
	item.Attrs["checked"] = checked
	if err := out.Validate(); err != nil {
		return nil, err
	}
	return out, nil
}

func taskItemPathAt(doc *Node, position int) []int {
	var item []int
	walk(doc, func(node *Node, path []int, pos, _ int) bool {
		if node.Type != "paragraph" || pos+1 != position {
			return true
		}
		if path[len(path)-1] != 0 {
			return false
		}
		parent := nodeAtPath(doc, path[:len(path)-1])
		if _, task := parent.Attrs["checked"].(bool); parent.Type == "list_item" && task {
			item = slices.Clone(path[:len(path)-1])
		}
		return false
	})
	return item
}

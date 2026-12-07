package api

import (
	"strings"
	"testing"
)

// A move of one of the document's own blocks to beside a block inside a typed block, a list item
// or a quote lands it inside that parent, under the id it had. The read-back of that move names no
// block removed: the document still holds the moved block, and a read-back that says it removed it
// tells the caller its text is gone, so the caller may write it again and hold it twice. The
// read-back shows the parent the block landed in, holding it.
func TestTheReadBackOfAMoveIntoAParentNamesNoBlockRemoved(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, spec, anchor, holds string
	}{
		{
			name: "into a requirement", spec: "Moved.\n\n:::requirement{#r1}\nThe read succeeds.\n:::\n\nAfter.\n",
			anchor: "The read succeeds.", holds: ":::requirement{#r1}\nThe read succeeds.\n\nMoved.\n:::",
		},
		{
			name: "into a list item", spec: "Moved.\n\n- Parent\n- Other\n\nAfter.\n",
			anchor: "Parent", holds: "- Parent\n\n  Moved.",
		},
		{
			name: "into a quote", spec: "Moved.\n\n> Quoted.\n\nAfter.\n",
			anchor: "Quoted.", holds: "> Quoted.\n>\n> Moved.",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler := newTestHandler(t)
			issue := createInteractionIssue(t, handler, "MOVE", "Move read-back", test.spec)
			moved := paragraphIDOf(t, handler, issue.PrimaryArtifactID, "Moved.")
			edited := applyEdit(t, handler, issue.PrimaryArtifactID, map[string]any{
				"ops": []map[string]any{{"op": "move", "block": moved, "after": test.anchor}},
			})
			if got := paragraphIDOf(t, handler, issue.PrimaryArtifactID, "Moved."); got != moved {
				t.Fatalf("the moved paragraph's id after the move = %q, want %q kept", got, moved)
			}
			if markdown := documentMarkdown(t, handler, issue.PrimaryArtifactID); !strings.Contains(markdown, test.holds) {
				t.Fatalf("document after the move = %q, want it to hold %q", markdown, test.holds)
			}
			// The read-back names a block by its id only on a line that names the block, so the moved
			// paragraph's id anywhere in it is such a line: the document holds the paragraph.
			if strings.Contains(edited.Written, moved) {
				t.Fatalf("written = %q, want no line naming the moved paragraph %s: the document holds it", edited.Written, moved)
			}
			if !strings.Contains(edited.Written, test.holds) {
				t.Fatalf("written = %q, want the parent the block landed in, holding it: %q", edited.Written, test.holds)
			}
		})
	}
}

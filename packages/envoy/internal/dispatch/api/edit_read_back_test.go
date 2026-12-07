package api

import (
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// The edits route answers what the batch wrote (INFRA-1520 R6): `Applied 1 ops (version 2)` reads
// the same whether the edit wrote a list or a paragraph of dashes, so the answer carries the
// markdown of every block the write left that the document did not hold before, and names each
// block it removed or emptied.

// editReadBack is the part of the edits route's answer these cases read.
type editReadBack struct {
	Applied int    `json:"applied"`
	Changed bool   `json:"changed"`
	Written string `json:"written"`
}

// applyEdit sends ops to the document's edits route and answers what it wrote.
func applyEdit(t *testing.T, handler http.Handler, artifactID string, body map[string]any) editReadBack {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+artifactID+"/edits", body, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("edit: status=%d body=%s", response.Code, response.Body.String())
	}
	return decodeBody[editReadBack](t, response)
}

// listedBlocks are the document's blocks as GET /blocks lists them, in document order.
func listedBlocks(t *testing.T, handler http.Handler, artifactID string) []model.ArtifactBlock {
	t.Helper()
	return decodeBody[[]model.ArtifactBlock](t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/artifacts/"+artifactID+"/blocks", nil, "alice"))
}

// A replace with an empty `with` deletes the text it matched and leaves the block standing with
// nothing in it. The read-back names that block, the visibility a caller whose replace emptied a
// block lacked: the answer read the same as one that wrote a paragraph. (A replace with no `with`
// at all is refused, TestAReplaceWithoutItsWithIsRefused.)
func TestDocumentEditReadBackNamesAnEmptiedBlock(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Emptied block", "Intro.\n\nPlanning notes.\n\nOutro.\n")
	blocks := listedBlocks(t, handler, issue.PrimaryArtifactID)
	if len(blocks) != 3 {
		t.Fatalf("blocks = %#v, want the three paragraphs", blocks)
	}
	edited := applyEdit(t, handler, issue.PrimaryArtifactID, map[string]any{
		"ops": []map[string]any{{"op": "replace", "find": "Planning notes.", "with": ""}},
	})
	if want := blocks[1].ID + " paragraph: emptied"; edited.Written != want {
		t.Fatalf("written = %q, want %q", edited.Written, want)
	}
}

// A batch that only moves a block says which block moved and where it now stands, so it does not
// read as a batch that changed nothing.
func TestDocumentEditReadBackNamesAMovedBlock(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Moved block", "Alpha.\n\nBravo.\n\nCharlie.\n")
	blocks := listedBlocks(t, handler, issue.PrimaryArtifactID)
	if len(blocks) != 3 {
		t.Fatalf("blocks = %#v, want the three paragraphs", blocks)
	}
	alpha, bravo, charlie := blocks[0].ID, blocks[1].ID, blocks[2].ID

	toStart := applyEdit(t, handler, issue.PrimaryArtifactID, map[string]any{
		"ops": []map[string]any{{"op": "move", "block": bravo, "before": "block:" + alpha}},
	})
	if want := bravo + " paragraph: moved to the start of the document"; toStart.Written != want {
		t.Fatalf("move to the start: written = %q, want %q", toStart.Written, want)
	}
	if !toStart.Changed {
		t.Fatalf("move to the start: changed = false, want a changed document")
	}

	// The document now reads Bravo, Alpha, Charlie; Charlie moved up past Alpha is one move.
	afterBravo := applyEdit(t, handler, issue.PrimaryArtifactID, map[string]any{
		"ops": []map[string]any{{"op": "move", "block": charlie, "after": "block:" + bravo}},
	})
	if want := charlie + " paragraph: moved after " + bravo; afterBravo.Written != want {
		t.Fatalf("move after a block: written = %q, want %q", afterBravo.Written, want)
	}
}

// A batch that leaves the document exactly as it found it wrote no markdown, and says so by
// carrying none.
func TestDocumentEditReadBackOfABatchThatChangedNothingIsEmpty(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Unchanged", "Alpha.\n\nBravo.\n")
	edited := applyEdit(t, handler, issue.PrimaryArtifactID, map[string]any{
		"ops": []map[string]any{{"op": "replace", "find": "Alpha.", "with": "Alpha."}},
	})
	if edited.Changed || edited.Written != "" {
		t.Fatalf("written = %q, changed = %v, want no markdown for a batch that changed nothing", edited.Written, edited.Changed)
	}
}

// longReadBackOps are four replaces whose text is longer than the read-back's bound together, and
// the markdown each one leaves. The third holds multi-byte runes, so the cut that lands in it
// must fall on a rune boundary.
func longReadBackOps() (ops []map[string]any, written []string) {
	for _, replacement := range []struct{ find, with string }{
		{find: "Alpha.", with: strings.TrimSpace(strings.Repeat("alpha ", 134))},
		{find: "Bravo.", with: strings.TrimSpace(strings.Repeat("bravo ", 134))},
		{find: "Charlie.", with: strings.TrimSpace(strings.Repeat("charlié ", 100))},
		{find: "Delta.", with: strings.TrimSpace(strings.Repeat("delta ", 134))},
	} {
		ops = append(ops, map[string]any{"op": "replace", "find": replacement.find, "with": replacement.with})
		written = append(written, replacement.with)
	}
	return ops, written
}

// checkBoundedReadBack reads a read-back that ran past its bound: the blocks it printed whole, the
// block it cut, and the line that names what it left out.
func checkBoundedReadBack(t *testing.T, got string, blocks []string) {
	t.Helper()
	if held := utf8.RuneCountInString(got); held > 2000 {
		t.Fatalf("written holds %d characters, want the 2,000-character bound", held)
	}
	if !utf8.ValidString(got) {
		t.Fatalf("written = %q, want a cut that never splits a rune", got)
	}
	entries := strings.Split(got, "\n\n")
	if len(entries) != 4 {
		t.Fatalf("written = %q, want two whole blocks, a cut one and the line that names the rest", got)
	}
	if entries[0] != blocks[0] || entries[1] != blocks[1] {
		t.Fatalf("written opens %q and %q, want the first two blocks whole", entries[0], entries[1])
	}
	cut := entries[2]
	if cut == blocks[2] || !strings.HasPrefix(blocks[2], cut) {
		t.Fatalf("written cut %q, want a piece of the third block %q", cut, blocks[2])
	}
	// The bound less the blank line and the closing line at its largest counts (`the read-back
	// shows at most 2000 characters; 3208 characters of 4 blocks are not shown here, and the
	// document holds them`, 120 characters) leaves 1,878 characters; the two whole blocks and their
	// blank lines take 1,608 of them and the blank line before the cut 2, so the third block is cut
	// after 268, as a run of the head prints it.
	if printed := utf8.RuneCountInString(cut); printed != 268 {
		t.Fatalf("written cut the third block after %d characters, want 268: the cut falls where the bound leaves no more room", printed)
	}
	left := utf8.RuneCountInString(blocks[2]) - utf8.RuneCountInString(cut) + utf8.RuneCountInString(blocks[3])
	if want := docs.ReadBackCutLine(left, 2, 0); entries[3] != want {
		t.Fatalf("written ends %q, want %q", entries[3], want)
	}
}

// An edit whose blocks hold more than the bound stops there: it prints the blocks it has room for,
// cuts the one the bound falls in, and names the characters and the blocks it did not print.
func TestDocumentEditReadBackStopsAtItsBound(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Long edit", "Alpha.\n\nBravo.\n\nCharlie.\n\nDelta.\n")
	ops, blocks := longReadBackOps()
	edited := applyEdit(t, handler, issue.PrimaryArtifactID, map[string]any{"ops": ops})
	if edited.Applied != 4 {
		t.Fatalf("applied = %d, want 4", edited.Applied)
	}
	checkBoundedReadBack(t, edited.Written, blocks)
}

// A replace that grows one block past the read-back's bound writes the block whole; only the
// answer's echo of it stops at the bound. The line closing that echo says what the read-back
// leaves unshown and that the document holds it, and nothing in the answer says the document,
// the edit or the block was cut: an agent read `cut N characters in 1 blocks` as text its edit
// lost, and reverted a correct edit over it.
func TestDocumentEditReadBackOfAGrownBlockSaysWhatItDoesNotShow(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Grown block", "Alpha.\n\nBravo.\n")
	before := documentMarkdown(t, handler, issue.PrimaryArtifactID)
	grown := strings.TrimSpace(strings.Repeat("bravo ", 500))
	response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/edits", map[string]any{
		"ops": []map[string]any{{"op": "replace", "find": "Bravo.", "with": grown}},
	}, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("edit: status=%d body=%s", response.Code, response.Body.String())
	}
	answer := response.Body.String()
	written := decodeBody[editReadBack](t, response).Written

	if held := utf8.RuneCountInString(written); held > 2000 {
		t.Fatalf("written holds %d characters, want the 2,000-character bound", held)
	}
	shown, line, closed := strings.Cut(written, "\n\n")
	if !closed || shown == grown || !strings.HasPrefix(grown, shown) {
		t.Fatalf("written = %q, want the opening of the grown block and the line closing the read-back", written)
	}
	left := utf8.RuneCountInString(grown) - utf8.RuneCountInString(shown)
	if want := docs.ReadBackCutLine(left, 1, 0); line != want {
		t.Fatalf("written ends %q, want %q", line, want)
	}
	for _, says := range []string{"read-back", fmt.Sprintf("%d characters", left), "not shown", "the document holds them"} {
		if !strings.Contains(line, says) {
			t.Fatalf("written ends %q, want a line that says %q: what the read-back leaves unshown and that the document holds it", line, says)
		}
	}
	if cut := regexp.MustCompile(`(?i)\bcut\b`).FindString(answer); cut != "" {
		t.Fatalf("the answer says %q: %s; want no text saying the document, the edit or a block was cut", cut, answer)
	}

	if after, want := documentMarkdown(t, handler, issue.PrimaryArtifactID), strings.Replace(before, "Bravo.", grown, 1); after != want {
		t.Fatalf("the document reads %q after the edit, want every character the replace wrote: %q", after, want)
	}
}

// Past the bound, the line closing the read-back counts the markdown it leaves unshown, which the
// document holds, apart from the lines naming blocks the edit removed, which it does not: a
// replace that grew a block past the bound and two deletes after it ended `626 characters of 3
// blocks are not shown here, and the document holds them`, counting the two deleted paragraphs'
// lines as blocks the document held, so an agent could read its deletes as not done.
func TestDocumentEditReadBackPastItsBoundCountsTheRemovedBlocksApart(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Grown, then two deleted", "Alpha.\n\nBravo.\n\nCharlie.\n\nDelta.\n")
	grown := strings.TrimSpace(strings.Repeat("alpha ", 400))
	edited := applyEdit(t, handler, issue.PrimaryArtifactID, map[string]any{"ops": []map[string]any{
		{"op": "replace", "find": "Alpha.", "with": grown},
		{"op": "delete", "find": "Bravo."},
		{"op": "delete", "find": "Charlie."},
	}})
	if held := utf8.RuneCountInString(edited.Written); edited.Applied != 3 || held > 2000 {
		t.Fatalf("applied = %d, written holds %d characters; want 3 applied within the 2,000-character bound", edited.Applied, held)
	}
	shown, line, closed := strings.Cut(edited.Written, "\n\n")
	if !closed || shown == grown || !strings.HasPrefix(grown, shown) {
		t.Fatalf("written = %q, want the opening of the grown block and the line closing the read-back", edited.Written)
	}
	left := utf8.RuneCountInString(grown) - utf8.RuneCountInString(shown)
	want := fmt.Sprintf("the read-back shows at most 2000 characters; %d characters of 1 block are not shown here, and the document holds them; 2 lines naming blocks the edit removed, left empty or moved are not shown either", left)
	if line != want || line != docs.ReadBackCutLine(left, 1, 2) {
		t.Fatalf("written ends %q, want %q", line, want)
	}
	if after, wantDocument := documentMarkdown(t, handler, issue.PrimaryArtifactID), grown+"\n\nDelta.\n"; after != wantDocument {
		t.Fatalf("the document reads %q after the edit, want %q", after, wantDocument)
	}
}

// Past the bound, a line naming a block the edit removed is printed whole or not at all, since a
// part of it names no block. The grown block here leaves 5 characters of the read-back's room
// after it, fewer than the line naming the deleted paragraph after it holds: the read-back leaves
// that line out and counts it in its closing line, as it counts the block after it.
func TestDocumentEditReadBackLeavesOutTheNamedLineItsBoundFallsIn(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Grown, deleted, grown", "Alpha.\n\nBravo.\n\nCharlie.\n")
	blocks := listedBlocks(t, handler, issue.PrimaryArtifactID)
	if len(blocks) != 3 {
		t.Fatalf("blocks = %#v, want the three paragraphs", blocks)
	}
	charlie := strings.TrimSpace(strings.Repeat("charlie ", 40))
	// The room is the 2,000-character bound less a blank line and the closing line at the counts
	// the read-back starts from: two blocks, whose characters run to four digits, and one line.
	line := utf8.RuneCountInString(docs.ReadBackCutLine(1000, 2, 1))
	grown := strings.Repeat("a", 2000-2-line-2-5)
	if characters := utf8.RuneCountInString(grown) + utf8.RuneCountInString(charlie); characters < 1000 || characters > 9999 {
		t.Fatalf("the two blocks hold %d characters, want four digits of them, as the room is measured at", characters)
	}
	named := blocks[1].ID + " paragraph: removed"
	edited := applyEdit(t, handler, issue.PrimaryArtifactID, map[string]any{"ops": []map[string]any{
		{"op": "replace", "find": "Alpha.", "with": grown},
		{"op": "delete", "find": "Bravo."},
		{"op": "replace", "find": "Charlie.", "with": charlie},
	}})
	if want := grown + "\n\n" + docs.ReadBackCutLine(utf8.RuneCountInString(charlie), 1, 1); edited.Written != want {
		t.Fatalf("written = %q, want the grown block whole and the line closing the read-back, with no part of %q", edited.Written, named)
	}
}

// The same edit under a block precondition, which resolves and writes the batch in the other
// caller of the mutate closure, reads back the same field.
func TestDocumentEditReadBackUnderABlockPreconditionIsTheSame(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Guarded long edit", "Alpha.\n\nBravo.\n\nCharlie.\n\nDelta.\n")
	listed := listedBlocks(t, handler, issue.PrimaryArtifactID)
	if len(listed) != 4 {
		t.Fatalf("blocks = %#v, want the four paragraphs", listed)
	}
	guard := make([]map[string]string, 0, len(listed))
	for _, block := range listed {
		guard = append(guard, map[string]string{"id": block.ID, "token": block.Token})
	}
	ops, blocks := longReadBackOps()
	edited := applyEdit(t, handler, issue.PrimaryArtifactID, map[string]any{
		"ops":          ops,
		"precondition": map[string]any{"blocks": guard},
	})
	if edited.Applied != 4 {
		t.Fatalf("applied = %d, want 4", edited.Applied)
	}
	checkBoundedReadBack(t, edited.Written, blocks)
}

// The approved requirement holds the read-back's whole field to 2,000 characters, and a character
// of any script counts as one: one Unicode code point, the unit the line closing the read-back
// counts in. A Chinese character is three bytes of UTF-8, and one outside the Basic Multilingual
// Plane is four bytes and two UTF-16 units. So a paragraph of 2,000 such characters reads back
// whole, as one of 2,000 Latin letters does, and a paragraph of 2,001 is cut where its
// 2,000-character bound falls, never inside a character.
//
// Each count the read-back makes has a row that fails when that count is taken in bytes: the
// whole field's, the one that decides whether a block before the cut still fits whole (700
// Chinese characters are 2,100 bytes, so a byte count cuts that block and prints nothing of the
// Latin one after it), and the place of the cut. Two paragraphs of 1,000 Chinese characters hold
// 2,002 characters with the blank line between them, so that blank line alone takes the field
// past its bound.
//
// A cut row names how many characters of its last block the read-back prints, as a run of the
// head prints them: the bound less the blank line and the closing line at its largest counts, less
// the blocks printed whole before it and their blank lines. For one block of 2,001 characters
// that line (`the read-back shows at most 2000 characters; 2001 characters of 1 block are not
// shown here, and the document holds them`) is 119 characters, which leaves 1,879; for two blocks
// it says `blocks` and is 120, which leaves 1,878. A cut that stops short of that place fails.
func TestDocumentEditReadBackBoundIsCharactersNotBytes(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name   string
		blocks []string
		// printed is how many characters of its last block a cut read-back prints; 0 is a row
		// whose blocks read back whole.
		printed int
	}{
		{name: "control: 1000 Latin letters read back whole", blocks: []string{strings.Repeat("a", 1000)}},
		{name: "control: 2001 Latin letters are cut", blocks: []string{strings.Repeat("a", 2001)}, printed: 1879},
		{name: "1000 Chinese characters read back whole", blocks: []string{strings.Repeat("界", 1000)}},
		{name: "2000 Chinese characters read back whole", blocks: []string{strings.Repeat("界", 2000)}},
		{name: "2001 Chinese characters are cut", blocks: []string{strings.Repeat("界", 2001)}, printed: 1879},
		{name: "2000 characters outside the BMP read back whole", blocks: []string{strings.Repeat("𠀀", 2000)}},
		{name: "2001 characters outside the BMP are cut", blocks: []string{strings.Repeat("𠀀", 2001)}, printed: 1879},
		{
			name:    "700 Chinese characters read back whole before a Latin block is cut",
			blocks:  []string{strings.Repeat("界", 700), strings.Repeat("a", 1500)},
			printed: 1176,
		},
		{
			name:    "two paragraphs of 1000 Chinese characters are cut for their blank line",
			blocks:  []string{strings.Repeat("界", 1000), strings.Repeat("界", 1000)},
			printed: 876,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			handler := newTestHandler(t)
			issue := createInteractionIssue(t, handler, "TEST", row.name, "Intro.\n")
			markdown := strings.Join(row.blocks, "\n\n")
			written := applyEdit(t, handler, issue.PrimaryArtifactID, map[string]any{
				"ops": []map[string]any{{"op": "insert", "markdown": markdown, "after": "end"}},
			}).Written
			sent, held := utf8.RuneCountInString(markdown), utf8.RuneCountInString(written)
			t.Logf("sent %d blocks, %d characters with their blank lines (%d UTF-8 bytes), written holds %d characters (%d bytes)",
				len(row.blocks), sent, len(markdown), held, len(written))
			if held > 2000 {
				t.Fatalf("written holds %d characters, over the 2,000-character bound", held)
			}
			if row.printed == 0 {
				if written != markdown {
					t.Fatalf("%d characters, inside the 2,000-character bound, read back as %d characters: %.80q",
						sent, held, written)
				}
				return
			}
			// A cut read-back prints each block before the last whole, then the piece of the last
			// block the bound left room for, then the line naming the characters and the one
			// block it did not print.
			entries := strings.Split(written, "\n\n")
			last := len(row.blocks) - 1
			if len(entries) != len(row.blocks)+1 {
				t.Fatalf("written holds %d entries ending %.80q, want %d: each block before the last whole, a piece of the last and the line naming the rest",
					len(entries), entries[len(entries)-1], len(row.blocks)+1)
			}
			for index, block := range row.blocks[:last] {
				if entries[index] != block {
					t.Fatalf("written entry %d holds %d characters, want block %d whole (%d characters)",
						index, utf8.RuneCountInString(entries[index]), index, utf8.RuneCountInString(block))
				}
			}
			piece := entries[last]
			printed := utf8.RuneCountInString(piece)
			if !utf8.ValidString(piece) || !strings.HasPrefix(row.blocks[last], piece) {
				t.Fatalf("written cut %.80q, want a piece of the last block cut between two characters", piece)
			}
			if printed != row.printed {
				t.Fatalf("written cut the last block after %d characters, want %d: the cut falls where the bound leaves no more room",
					printed, row.printed)
			}
			if want := docs.ReadBackCutLine(utf8.RuneCountInString(row.blocks[last])-printed, 1, 0); entries[last+1] != want {
				t.Fatalf("written ends %q after %d characters, want %q", entries[last+1], printed, want)
			}
		})
	}
}

package pmdoc

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/bytelru"
)

// The display tree a response carries is ReadForDisplay's own tree as the wire encoding writes
// it, encoded once and kept by the text it was read from, so two readers of one comment are
// served the same bytes. The read mints no block id, so a second read of one text is the same
// bytes without a generator being held still for it.
func TestDisplayJSONIsTheDisplayReadsTreeAndIsKept(t *testing.T) {
	t.Parallel()
	const markdown = "A **bold** line nothing else in this package reads.\n"
	tree := DisplayJSON(markdown, DisplayLatest)
	want, err := json.Marshal(ReadForDisplay(markdown, DisplayLatest).toDisplayJSON())
	if err != nil {
		t.Fatalf("encode the display read: %v", err)
	}
	if !bytes.Equal(tree, want) {
		t.Errorf("DisplayJSON =\n\t%s\nwant ReadForDisplay's\n\t%s", tree, want)
	}
	if again := DisplayJSON(markdown, DisplayLatest); &again[0] != &tree[0] {
		t.Errorf("a second read of the same text built the tree again")
	}
	if DisplayJSON("", DisplayLatest) != nil {
		t.Errorf("an empty text was read as a tree")
	}
}

// The cache the display trees are kept in holds at most what it is given room for, and the least
// recently read entry is the one that leaves. The cache itself is shared (bytelru), which has its
// own tests; this one holds the trees to the bound DisplayCacheBytes promises, under the key this
// package builds. What each tree is charged against that bound, its array, its key and its entry
// (displayCacheEntrySize), is TestTheDisplayCacheHoldsNoMoreLiveHeapThanItsBound's.
func TestTheDisplayCacheHoldsItsBound(t *testing.T) {
	t.Parallel()
	const limit int64 = 64
	cache := bytelru.New[displayCacheKey, json.RawMessage](limit)
	first := displayCacheKey{sum: [32]byte{1}}
	second := displayCacheKey{sum: [32]byte{2}}
	third := displayCacheKey{sum: [32]byte{3}}
	cache.Put(first, make(json.RawMessage, 32))
	cache.Put(second, make(json.RawMessage, 32))
	if _, held := cache.Get(first); !held {
		t.Fatalf("the first tree left while the cache still had room")
	}
	// Reading the first put the second at the back, so the third evicts it.
	cache.Put(third, make(json.RawMessage, 32))
	if _, held := cache.Get(second); held {
		t.Errorf("the least recently read tree stayed")
	}
	if _, held := cache.Get(first); !held {
		t.Errorf("the most recently read tree left")
	}
	if cache.Held() > limit {
		t.Errorf("the cache holds %d bytes, over its %d bound", cache.Held(), limit)
	}
	cache.Put(displayCacheKey{sum: [32]byte{4}}, make(json.RawMessage, 65))
	if _, held := cache.Get(displayCacheKey{sum: [32]byte{4}}); held {
		t.Errorf("a tree larger than the whole cache was kept")
	}
}

// A search snippet's tree is the snippet read for display with the match marked: the sentinels
// are gone from the text and the words between them carry DisplayHighlightMark.
func TestDisplaySnippetJSONMarksWhatTheQueryMatched(t *testing.T) {
	t.Parallel()
	const start, stop = "\uE000", "\uE001"
	tree := DisplaySnippetJSON("Keep the "+start+"astrolabe"+stop+" here", start, stop, DisplayLatest)
	var root struct {
		Content []struct {
			Content []struct {
				Text  string `json:"text"`
				Marks []struct {
					Type string `json:"type"`
				} `json:"marks"`
			} `json:"content"`
		} `json:"content"`
	}
	if err := json.Unmarshal(tree, &root); err != nil {
		t.Fatalf("decode the snippet tree %s: %v", tree, err)
	}
	if len(root.Content) != 1 {
		t.Fatalf("the snippet read as %d blocks, want one paragraph: %s", len(root.Content), tree)
	}
	var text, highlighted strings.Builder
	for _, piece := range root.Content[0].Content {
		text.WriteString(piece.Text)
		for _, mark := range piece.Marks {
			if mark.Type == DisplayHighlightMark {
				highlighted.WriteString(piece.Text)
			}
		}
	}
	if text.String() != "Keep the astrolabe here" {
		t.Errorf("the snippet's text is %q, want it without the sentinels", text.String())
	}
	if highlighted.String() != "astrolabe" {
		t.Errorf("the snippet highlights %q, want the matched word", highlighted.String())
	}
}

// An empty sentinel is none: it cuts nothing, so a snippet read with one comes back with its text
// whole and the other sentinel taken out. An empty start opens no highlight, and an empty stop
// closes none.
func TestDisplaySnippetJSONReadsAnEmptySentinelAsNone(t *testing.T) {
	t.Parallel()
	const start, stop = "\uE000", "\uE001"
	for _, test := range []struct {
		name, markdown, start, stop string
		highlighted                 []string
	}{
		{name: "an empty start", markdown: "Keep the " + stop + "astrolabe here", stop: stop},
		{
			name:        "an empty stop",
			markdown:    "Keep the " + start + "astrolabe here",
			start:       start,
			highlighted: []string{"astrolabe here"},
		},
		{name: "both empty", markdown: "Keep the astrolabe here"},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree := DisplaySnippetJSON(test.markdown, test.start, test.stop, DisplayLatest)
			text, highlighted := readHTMLSnippet(t, tree)
			if text != "Keep the astrolabe here" {
				t.Errorf("the snippet %q reads %q, want its text without the sentinel: %s", test.markdown, text, tree)
			}
			if !slices.Equal(highlighted, test.highlighted) {
				t.Errorf("the snippet %q highlights %q, want %q: %s", test.markdown, highlighted, test.highlighted, tree)
			}
		})
	}
}

// A headline the window cut is balanced by SearchSnippet before DisplaySnippetJSON reads it, so
// the palette is shown no delimiter the parser would have paired across the cut. The headline is
// ts_headline's for this source (fragment_test.go, "a long body cut in the middle of prose").
func TestDisplaySnippetJSONReadsTheBalancedSnippet(t *testing.T) {
	t.Parallel()
	const start, stop = "\uE000", "\uE001"
	source := "Some words open the comment before the bold part. **one two three four five six seven eight nine " +
		"ten eleven twelve thirteen fourteen fifteen sixteen the new anchor build today** and then more words " +
		"after it for the rest of the week until friday comes around again"
	headline := "eight nine ten eleven twelve thirteen fourteen fifteen sixteen the new " + start + "anchor" + stop +
		" build today** and then more words after it for the rest"
	tree := DisplaySnippetJSON(SearchSnippet(headline, source, start, stop, DisplayLatest), start, stop, DisplayLatest)
	if bytes.Contains(tree, []byte("**")) {
		t.Errorf("the cut's unmatched delimiter reached the tree: %s", tree)
	}
	if bytes.Contains(tree, []byte("strong")) {
		t.Errorf("the cut's unmatched delimiter opened a mark: %s", tree)
	}
}

// snippetRun is one text node of a snippet tree's first paragraph: its text, the href of its link
// mark where it has one, and whether it carries DisplayHighlightMark.
type snippetRun struct {
	text        string
	href        string
	highlighted bool
}

// snippetRuns decodes a one-paragraph snippet tree into its runs.
func snippetRuns(t *testing.T, tree []byte) []snippetRun {
	t.Helper()
	var root struct {
		Content []struct {
			Content []struct {
				Text  string `json:"text"`
				Marks []struct {
					Type  string `json:"type"`
					Attrs struct {
						Href string `json:"href"`
					} `json:"attrs"`
				} `json:"marks"`
			} `json:"content"`
		} `json:"content"`
	}
	if err := json.Unmarshal(tree, &root); err != nil {
		t.Fatalf("decode the snippet tree %s: %v", tree, err)
	}
	if len(root.Content) != 1 {
		t.Fatalf("the snippet read as %d blocks, want one paragraph: %s", len(root.Content), tree)
	}
	var runs []snippetRun
	for _, piece := range root.Content[0].Content {
		run := snippetRun{text: piece.Text}
		for _, mark := range piece.Marks {
			switch mark.Type {
			case "link":
				run.href = mark.Attrs.Href
			case DisplayHighlightMark:
				run.highlighted = true
			}
		}
		runs = append(runs, run)
	}
	return runs
}

// A search that matched a link's address marks that address in the link's href as well as in its
// words: ts_headline reads `[dispatch://CORE-1](dispatch://CORE-1)`, which is how a document
// stores the autolink `<dispatch://CORE-1>`, as words like any other. The headlines below are
// PostgreSQL 18's own for these sources searched for CORE with headlineOptions (measured
// 2026-11-14). Only the words carry the highlight: the href is the address itself, so
// the browser still reads it as a reference, and the sentinels in it start and stop nothing, so
// the words after the link stay plain.
func TestASnippetMarksALinksWordsAndNeverItsAddress(t *testing.T) {
	t.Parallel()
	const start, stop = "\uE000", "\uE001"
	marked := start + "CORE" + stop
	for _, test := range []struct {
		name, source, headline, text, highlighted string
	}{
		{
			name:        "an autolink",
			source:      "See [dispatch://CORE-1](dispatch://CORE-1) since Monday.",
			headline:    marked + "-1](dispatch://" + marked + "-1) since Monday",
			text:        "See dispatch://CORE-1 since Monday.",
			highlighted: "CORE",
		},
		{
			name:     "a worded link",
			source:   "See [the design](dispatch://CORE-1) since Monday.",
			headline: "design](dispatch://" + marked + "-1) since Monday",
			text:     "See the design since Monday.",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			snippet := SearchSnippet(test.headline, test.source, start, stop, DisplayLatest)
			tree := DisplaySnippetJSON(snippet, start, stop, DisplayLatest)
			var text, highlighted strings.Builder
			linked := false
			for _, run := range snippetRuns(t, tree) {
				text.WriteString(run.text)
				if run.highlighted {
					highlighted.WriteString(run.text)
				}
				if run.href == "" {
					continue
				}
				linked = true
				if run.href != "dispatch://CORE-1" {
					t.Errorf("the link over %q points at %q, want dispatch://CORE-1", run.text, run.href)
				}
			}
			if !linked {
				t.Errorf("the snippet lost its link: %s", tree)
			}
			if text.String() != test.text {
				t.Errorf("the snippet reads %q, want %q", text.String(), test.text)
			}
			if highlighted.String() != test.highlighted {
				t.Errorf("the snippet highlights %q, want %q: %s", highlighted.String(), test.highlighted, tree)
			}
		})
	}
}

// No sentinel survives into a snippet's tree, wherever in the markdown the query matched: every
// attribute a reading fills from the text - an address, a caption, a title, a code block's
// language, a footnote's label - is shown the reader as something other than marked words, so the
// highlight is taken out of it rather than drawn. An html node's value, inline HTML's included, is
// cut around the marked word instead, since the web draws an html node as its text
// (TestASnippetMarksAMatchInsideHTML), and no sentinel reaches it either.
func TestNoSentinelReachesASnippetsAttributes(t *testing.T) {
	t.Parallel()
	const start, stop = "\uE000", "\uE001"
	marked := start + "CORE" + stop
	for _, markdown := range []string{
		"See [dispatch://" + marked + "-1](dispatch://" + marked + "-1 \"" + marked + "\") now.",
		"See <https://example.com/" + marked + "> now.",
		"See https://example.com/" + marked + " now.",
		"![shot " + marked + "](dispatch://" + marked + "-1/artifact/shot-png@v1 \"a " + marked + "\")",
		"```" + start + "go" + stop + "\nx := 1\n```\n",
		"A <span title=\"" + marked + "\">x</span> here",
		"A note[^" + marked + "].\n\n[^" + marked + "]: The " + marked + " note.\n",
	} {
		tree := DisplaySnippetJSON(markdown, start, stop, DisplayLatest)
		if bytes.Contains(tree, []byte(start)) || bytes.Contains(tree, []byte(stop)) {
			t.Errorf("a sentinel of %q reached the tree: %s", markdown, tree)
		}
	}
}

// A match inside HTML is marked in the snippet's tree as it is in the HTML snippet. The display
// read draws a block of HTML as an html node holding the HTML in its value, which the web draws
// as its text, so the walk cuts that value around the marked word. Each headline below is what
// PostgreSQL 18.7 answers for zqai in its body with headlineOptions, ts_headline writing each tag
// as a space, so a headline never holds a tag. For the <details> body the headline holds those
// spaces, and SearchSnippet sets the tags back. For `<p>Use the zqai rig</p>` the headline is the
// marked zqai alone: a short body whose headline stands in it as it is, which SearchSnippet
// answers whole with zqai marked and no tag to set back. Either way the snippet is the whole body,
// one block of HTML. The reader sees, html values and text together, the source without the
// sentinels, and the matched word alone marked.
func TestASnippetMarksAMatchInsideHTML(t *testing.T) {
	t.Parallel()
	const start, stop = "\uE000", "\uE001"
	const details = "<details>\n<summary>Notes</summary>\nThe <b>zqai</b> rig\n</details>"
	for _, test := range []struct{ name, snippet, text string }{
		{
			name:    "a block of HTML set back into its headline",
			snippet: SearchSnippet("Notes \nThe  "+start+"zqai"+stop, details, start, stop, DisplayLatest),
			text:    details,
		},
		{
			name:    "a short body whose headline stands in it as it is",
			snippet: SearchSnippet(start+"zqai"+stop, "<p>Use the zqai rig</p>", start, stop, DisplayLatest),
			text:    "<p>Use the zqai rig</p>",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree := DisplaySnippetJSON(test.snippet, start, stop, DisplayLatest)
			if bytes.Contains(tree, []byte(start)) || bytes.Contains(tree, []byte(stop)) {
				t.Errorf("a sentinel of %q reached the tree: %s", test.snippet, tree)
			}
			text, highlighted := readHTMLSnippet(t, tree)
			if text != test.text {
				t.Errorf("the snippet %q reads %q, want %q: %s", test.snippet, text, test.text, tree)
			}
			if want := []string{"zqai"}; !slices.Equal(highlighted, want) {
				t.Errorf("the snippet %q highlights %q, want %q: %s", test.snippet, highlighted, want, tree)
			}
		})
	}
}

// readHTMLSnippet is what a reader sees in a snippet tree: every text node's text and every html
// node's value in document order, and the text of each node carrying DisplayHighlightMark.
func readHTMLSnippet(t *testing.T, tree []byte) (string, []string) {
	t.Helper()
	type node struct {
		Type  string `json:"type"`
		Text  string `json:"text"`
		Attrs struct {
			Value string `json:"value"`
		} `json:"attrs"`
		Marks []struct {
			Type string `json:"type"`
		} `json:"marks"`
		Content []node `json:"content"`
	}
	var root node
	if err := json.Unmarshal(tree, &root); err != nil {
		t.Fatalf("decode the snippet tree %s: %v", tree, err)
	}
	var text strings.Builder
	var highlighted []string
	var walk func(node)
	walk = func(current node) {
		switch current.Type {
		case "html":
			text.WriteString(current.Attrs.Value)
		case "text":
			text.WriteString(current.Text)
		}
		for _, mark := range current.Marks {
			if mark.Type == DisplayHighlightMark {
				highlighted = append(highlighted, current.Text)
			}
		}
		for _, child := range current.Content {
			walk(child)
		}
	}
	walk(root)
	return text.String(), highlighted
}

// A search snippet read in DisplayBody drops HTML comments - whether the footer stands on its own
// block or inline, and whether or not highlight sentinels fell inside the comment - while keeping
// the matched words and their highlight. Read in DisplayLatest, the same snippet keeps its html
// node, as a document hit must.
func TestDisplaySnippetJSONBodyModeDropsHTMLComments(t *testing.T) {
	t.Parallel()
	const start, stop = "\uE000", "\uE001"
	const footer = `<!-- legion: {"session":"s1","phase":"retro"} -->`
	for _, tc := range []struct {
		name, snippet, wantText, wantHighlighted string
	}{
		{
			name:            "block footer",
			snippet:         "Keep the " + start + "astrolabe" + stop + " here\n\n" + footer,
			wantText:        "Keep the astrolabe here",
			wantHighlighted: "astrolabe",
		},
		{
			name:            "inline footer",
			snippet:         "Keep the " + start + "astrolabe" + stop + " " + footer + " here",
			wantText:        "Keep the astrolabe  here",
			wantHighlighted: "astrolabe",
		},
		{
			name:            "sentinels inside dropped comment",
			snippet:         "Keep the " + start + "astrolabe" + stop + " <!-- " + start + "legion" + stop + `: {"session":"s1","phase":"retro"} --> here`,
			wantText:        "Keep the astrolabe  here",
			wantHighlighted: "astrolabe",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bodyTree := DisplaySnippetJSON(tc.snippet, start, stop, DisplayBody)
			if bytes.Contains(bodyTree, []byte(`"type":"html"`)) {
				t.Errorf("DisplayBody snippet kept an html node: %s", bodyTree)
			}
			if bytes.Contains(bodyTree, []byte("legion:")) || bytes.Contains(bodyTree, []byte(start)) || bytes.Contains(bodyTree, []byte(stop)) {
				t.Errorf("DisplayBody snippet leaked footer or sentinel: %s", bodyTree)
			}
			var text, highlighted strings.Builder
			for _, run := range snippetRuns(t, bodyTree) {
				text.WriteString(run.text)
				if run.highlighted {
					highlighted.WriteString(run.text)
				}
			}
			if text.String() != tc.wantText || highlighted.String() != tc.wantHighlighted {
				t.Errorf("DisplayBody snippet text=%q highlighted=%q, want text=%q highlighted=%q: %s",
					text.String(), highlighted.String(), tc.wantText, tc.wantHighlighted, bodyTree)
			}

			latestTree := DisplaySnippetJSON(tc.snippet, start, stop, DisplayLatest)
			if !bytes.Contains(latestTree, []byte(`"type":"html"`)) {
				t.Errorf("DisplayLatest snippet dropped its html node: %s", latestTree)
			}
		})
	}
}

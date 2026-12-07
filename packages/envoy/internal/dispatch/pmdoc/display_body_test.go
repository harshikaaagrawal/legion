package pmdoc

import (
	"slices"
	"strings"
	"testing"
)

// legionFooterBody is formatted Markdown ending in the `<!-- legion: … -->` footer an agent's
// session appends to what it writes, as a block of its own.
const legionFooterBody = "**Bold** text\n\n<!-- legion: {\"session\":\"s1\",\"phase\":\"retro\"} -->"

// bodyHTMLValues is every `html` node's value in doc, in document order: the literal characters a
// body draws where its author wrote raw HTML (raw-html-import.test.ts's rawHtmlOf).
func bodyHTMLValues(doc *Node) []string {
	var values []string
	Walk(doc, func(node *Node) bool {
		if node.Type == "html" {
			value, _ := node.Attrs["value"].(string)
			values = append(values, value)
		}
		return true
	})
	return values
}

// bodyBlocks is each of doc's blocks as the text it reads, raw HTML included: what a reader sees
// (raw-html-import.test.ts's blocksOf, which this is held to row for row).
func bodyBlocks(doc *Node) []string {
	blocks := make([]string, 0, len(doc.Children))
	for _, block := range doc.Children {
		blocks = append(blocks, flatText(block)+strings.Join(bodyHTMLValues(block), ""))
	}
	return blocks
}

// askReplies are five agent replies to an ask, each formatted Markdown ending in the footer its
// session appends. They are raw-html-import.test.ts's own ASK_REPLIES, written there rather than
// copied from production.
var askReplies = []string{
	"Taking **option B**: the migration runs in one transaction, so a failed step leaves no half-written table.\n\n<!-- legion: {\"session\":\"01HQ8F3K2M4N5P6Q7R8S9T0V\",\"phase\":\"implementer\"} -->",
	"The deploy is held: `migrate --check` reports two pending revisions on staging.\n\n- `0042_add_session_index`\n- `0043_backfill_actor`\n\nI run them after the review.\n\n<!-- legion: {\"session\":\"01HQ8F3K2M4N5P6Q7R8S9T0W\",\"phase\":\"tester\"} -->",
	"## Review\n\nApproved. The retry budget now covers the 503 the load balancer returns during a rolling deploy.\n\n<!-- legion: {\"session\":\"01HQ8F3K2M4N5P6Q7R8S9T0X\",\"phase\":\"reviewer\"} -->",
	"Neither option, and here is why: the cache key leaves out the policy, so a body parsed one way is served to a caller that asked for the other. I add the policy to the key instead.\n\n<!-- legion: {\"session\":\"01HQ8F3K2M4N5P6Q7R8S9T0Y\",\"phase\":\"planner\"} -->",
	"Merged as `a1b2c3d`. The production check is `dispatch read --issue CORE-1` on the dashboard, which now shows the comment **formatted** rather than as its own source.\n\n<!-- legion: {\"session\":\"01HQ8F3K2M4N5P6Q7R8S9T0Z\",\"phase\":\"merger\"} -->",
}

// A body read for display draws an HTML comment as nothing and every other raw HTML as its own
// characters, block and inline alike, exactly as the browser draws a body it parses itself
// (remarkRawHtmlAsText): each row is a case of proof-editor's raw-html-import.test.ts, held to the
// blocks that test holds the browser's parse to, and each tree is one the schema takes. The comment
// shapes are the browser's own: `<!-->` and `<!--->` close at once, `--!>` closes as `-->` does,
// an opener never closed takes the rest of the value, and a comment dropped between `<!` and `--`
// leaves an opener that is read as one.
func TestDisplayBodyDrawsAnHTMLCommentAsNothingAndOtherRawHTMLAsText(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name, markdown string
		// blocks is what each of the tree's blocks reads (bodyBlocks); html, where set, is every
		// raw HTML value left, in order, and nil where none may be.
		blocks []string
		html   []string
	}{
		{"a block comment ending a body", legionFooterBody, []string{"Bold text"}, nil},
		{"a body that is nothing but a comment", "<!-- legion: {\"session\":\"s1\"} -->", []string{""}, nil},
		{"a block of other raw HTML", "**Bold** text\n\n<details>\n<summary>Logs</summary>\n</details>\n\nAfter **that**.",
			[]string{"Bold text", "<details>\n<summary>Logs</summary>\n</details>", "After that."},
			[]string{"<details>\n<summary>Logs</summary>\n</details>"}},
		{"a details block holding a comment keeps the rest of its value",
			"<details>\n<summary>Logs</summary>\n<!-- the log is attached -->\n</details>",
			[]string{"<details>\n<summary>Logs</summary>\n\n</details>"},
			[]string{"<details>\n<summary>Logs</summary>\n\n</details>"}},
		{"an inline comment, the words beside it kept", "**Bold** with an <!-- inline --> comment.",
			[]string{"Bold with an  comment."}, nil},
		{"an inline tag", "before <img src=x> after", []string{"before  after<img src=x>"}, []string{"<img src=x>"}},
		{"a body that is one raw-HTML line", "<img src=x onerror=alert(1)>",
			[]string{"<img src=x onerror=alert(1)>"}, []string{"<img src=x onerror=alert(1)>"}},
		{"an opener the body never closes", "<!-- a --><!-- b", []string{""}, nil},
		{"an opener a dropped comment forms at a seam", "<details>\n<!<!---->--\n</details>",
			[]string{"<details>"}, []string{"<details>"}},
		{"the seam's opener closed at once", "<details>\n<!<!---->-->x\n</details>",
			[]string{"<details>\nx\n</details>"}, []string{"<details>\nx\n</details>"}},
		{"a comment closed by --!>", "<!--a--!>b", []string{"b"}, []string{"b"}},
		{"a comment closed by its own opener's ->", "<!--->shown", []string{"shown"}, []string{"shown"}},
		{"a comment closed by its own opener's >", "<!-->shown", []string{"shown"}, []string{"shown"}},
		{"raw HTML trimmed as JavaScript trims it", "<div>kept</div>   ", []string{"<div>kept</div>"}, []string{"<div>kept</div>"}},
		{"a comment alone in a list item", "- one\n- <!-- c -->\n- three", []string{"onethree"}, nil},
		{"a comment alone in a quote", "> <!-- c -->\n\nAfter.", []string{"", "After."}, nil},
		{"an inline comment in a heading and in a table cell",
			"# Head <!-- c -->\n\n| a | b |\n| - | - |\n| <!-- c --> x | y |",
			[]string{"Head ", "ab xy"}, nil},
	} {
		t.Run(row.name, func(t *testing.T) {
			doc := ReadForDisplay(row.markdown, DisplayBody)
			if err := doc.Validate(); err != nil {
				t.Fatalf("the body reading of %q is outside the schema: %v", row.markdown, err)
			}
			if got := bodyBlocks(doc); !slices.Equal(got, row.blocks) {
				t.Errorf("the body reading of %q draws %q, want %q", row.markdown, got, row.blocks)
			}
			if got := bodyHTMLValues(doc); !slices.Equal(got, row.html) {
				t.Errorf("the body reading of %q holds the raw HTML %q, want %q", row.markdown, got, row.html)
			}
			for _, value := range bodyHTMLValues(doc) {
				if strings.Contains(value, htmlCommentOpener) {
					t.Errorf("the body reading of %q draws a comment opener in %q", row.markdown, value)
				}
			}
		})
	}
}

// The footer body keeps its formatting in the body reading, the strong mark on its first word,
// and the same text read as a document keeps the comment as the node it writes back byte for
// byte: DisplayLatest serves documents, which hold an HTML comment as their author wrote it.
func TestDisplayBodyKeepsTheMarksAndTheDocumentReadingKeepsTheComment(t *testing.T) {
	t.Parallel()
	body := ReadForDisplay(legionFooterBody, DisplayBody)
	if got := bodyHTMLValues(body); len(got) != 0 {
		t.Errorf("the body reading holds the raw HTML %q, want none", got)
	}
	first := body.Children[0].Children[0]
	if first.Type != "text" || first.Text != "Bold" || !slices.ContainsFunc(first.Marks, func(mark Mark) bool {
		return mark.Type == "strong"
	}) {
		t.Errorf("the body reading's first run is %+v, want the text Bold under a strong mark", first)
	}

	document := ReadForDisplay(legionFooterBody, DisplayLatest)
	if got, want := bodyHTMLValues(document), []string{"<!-- legion: {\"session\":\"s1\",\"phase\":\"retro\"} -->"}; !slices.Equal(got, want) {
		t.Errorf("the document reading holds the raw HTML %q, want the comment kept as %q", got, want)
	}
}

// Each ask reply reads, as a body, as formatted text with no comment and no footer word in it, and
// keeps its words (raw-html-import.test.ts's last row).
func TestDisplayBodyReadsEachAskReplyWithoutItsFooter(t *testing.T) {
	t.Parallel()
	for _, reply := range askReplies {
		doc := ReadForDisplay(reply, DisplayBody)
		if err := doc.Validate(); err != nil {
			t.Fatalf("the body reading of %.40q is outside the schema: %v", reply, err)
		}
		if got := bodyHTMLValues(doc); len(got) != 0 {
			t.Errorf("the body reading of %.40q holds the raw HTML %q, want none", reply, got)
		}
		text := flatText(doc)
		if strings.Contains(text, "legion:") || text == "" {
			t.Errorf("the body reading of %.40q reads %q, want its words and no footer", reply, text)
		}
	}
}

// A typed block is weighed against its content rule without the comment block the body reading
// drops, as the browser weighs it: remarkRawHtmlAsText runs before remarkDecideTypedBlocks. An ask
// holding its question, its options and then a comment block fits `paragraph+ bullet_list?` once
// the comment is gone, so the body reading keeps it typed - where a rewrite of the converted tree
// would come too late, the document reading having drawn the ask as its fence lines for the
// paragraph after its list.
func TestDisplayBodyKeepsATypedBlockOnlyACommentBlockBroke(t *testing.T) {
	t.Parallel()
	const markdown = ":::ask{#q1 urgency=\"low\" multiple=\"true\" state=\"open\"}\nWhich transport?\n\n* REST\n* gRPC\n\n<!-- legion: {\"session\":\"s1\"} -->\n:::"
	askOf := func(doc *Node) *Node {
		var ask *Node
		Walk(doc, func(node *Node) bool {
			if node.Type == "ask" {
				ask = node
			}
			return true
		})
		return ask
	}

	body := ReadForDisplay(markdown, DisplayBody)
	if err := body.Validate(); err != nil {
		t.Fatalf("the body reading is outside the schema: %v", err)
	}
	ask := askOf(body)
	if ask == nil {
		t.Fatalf("the body reading drew the ask as its fence lines: %q", bodyBlocks(body))
	}
	var types []string
	for _, child := range ask.Children {
		types = append(types, child.Type)
	}
	if want := []string{"paragraph", "bullet_list"}; !slices.Equal(types, want) {
		t.Errorf("the body reading's ask holds %q, want %q", types, want)
	}
	if got := bodyHTMLValues(body); len(got) != 0 {
		t.Errorf("the body reading holds the raw HTML %q, want none", got)
	}

	if document := ReadForDisplay(markdown, DisplayLatest); askOf(document) != nil {
		t.Errorf("the document reading kept the ask typed with a paragraph after its list; the control is gone")
	}
}

// withoutHTMLComments is the browser's withoutComments read for read (raw-html.ts): the rows are
// the shapes that scan tells apart, each with what the browser answers for it.
func TestDisplayBodyDropsCommentsAsTheBrowsersScanDoes(t *testing.T) {
	t.Parallel()
	for _, row := range []struct{ value, want string }{
		{"", ""},
		{"no comment at all", "no comment at all"},
		{"<!-- a -->", ""},
		{"a<!-- b -->c", "ac"},
		{"<!-->x", "x"},
		{"<!--->x", "x"},
		{"<!---->x", "x"},
		{"<!--a--!>b", "b"},
		{"<!-- a -- b -->c", "c"},
		{"<!-- a", ""},
		{"x<!-- a", "x"},
		{"a--><!-- b -->c", "a-->c"},
		{"<!<!---->--x", ""},
		{"<!<!---->-->x", "x"},
		{"<!-<!---->-->x", "x"},
		{"<<!---->!---->x", "x"},
		{"<!---><!--->x", "x"},
		{strings.Repeat("<!---->", 5) + "x", "x"},
	} {
		if got := withoutHTMLComments(row.value); got != row.want {
			t.Errorf("withoutHTMLComments(%q) = %q, want %q", row.value, got, row.want)
		}
	}
}

// The trim is JavaScript's String.prototype.trim (jsWhitespace), not Go's unicode.IsSpace: U+FEFF
// goes and U+0085 stays, and every space of the category Zs goes.
func TestDisplayBodyTrimsAsJavaScriptTrims(t *testing.T) {
	t.Parallel()
	for _, row := range []struct{ value, want string }{
		{"\uFEFF<b>\u0085", "<b>\u0085"},
		{"\u00A0\u3000<b>\u2028\u2029\v\f", "<b>"},
		{" \t\n<b> x </b>\r\n", "<b> x </b>"},
		{"\u200B<b>", "\u200B<b>"},
	} {
		if got := bodyRawHTML(row.value); got != row.want {
			t.Errorf("bodyRawHTML(%q) = %q, want %q", row.value, got, row.want)
		}
	}
}

// commentsAgainstEachOther is a body any commenter can write: HTML comments written against each
// other, `<!---->` repeated, at about size characters.
func commentsAgainstEachOther(size int) string {
	return strings.Repeat("<!---->", size/len("<!---->"))
}

// commentsAgainstEachOtherFull is the 280,000-character body raw-html-import.test.ts holds the
// browser's scan to.
const commentsAgainstEachOtherFull = 280_000

// A body of comments written against each other costs its length, not its length squared: any
// commenter can write one. The row counts the scan at two sizes growthStep apart: the statements
// it runs, the bytes it allocates and the bytes its searches for an opener or a closer reach
// (ScanWork). A scan that starts over for each comment, for either its opener or its closer,
// reads about growthStep² times as many bytes at the larger size and fails.
func TestDisplayBodyIsLinearInItsComments(t *testing.T) {
	runLinearRow(t)
}

// displayBodyCommentShapes is TestDisplayBodyIsLinearInItsComments's one leaf, which fails when
// anything of the body draws.
func displayBodyCommentShapes() []countedShape {
	leaf := linearShape("dropping comments written against each other", "withoutHTMLComments", "byte")
	// Five comments (35 bytes) are the smallest input with a nonzero allocation count.
	// The harness rejects four comments (28 bytes) because the counted build allocates nothing.
	const small = 36
	leaf.sizes = [2]int{small, small * growthStep}
	// Go 1.27.3 reading.
	leaf.reading = countedReading{past: 4.714285714285714, most: 5.527777777777778, scanMost: 0.9444444444444444, pastMost: 18.857142857142858, bytesPastMost: 3.8095238095238093, targetC: 0.5, bytesTargetC: 0.5}
	leaf.prepare = func(t *testing.T, size int) (int, int, func() countedResult) {
		body := commentsAgainstEachOther(size)
		return size, len(body), func() countedResult {
			shown := withoutHTMLComments(body)
			if shown != "" {
				t.Fatalf("%d characters of comments draw as %.40q, want nothing", len(body), shown)
			}
			return countedResult{text: shown}
		}
	}
	return []countedShape{leaf}
}

// The same body at its full size draws as nothing: the scan answers no text, and the body reading
// draws the one empty paragraph a document holding nothing is (displayDocument).
func TestDisplayBodyDrawsCommentsWrittenAgainstEachOtherAsNothing(t *testing.T) {
	t.Parallel()
	body := commentsAgainstEachOther(commentsAgainstEachOtherFull)
	if shown := withoutHTMLComments(body); shown != "" {
		t.Errorf("%d characters of comments draw as %.40q, want nothing", len(body), shown)
	}
	if doc := ReadForDisplay(body, DisplayBody); !slices.Equal(bodyBlocks(doc), []string{""}) {
		t.Errorf("the body reading of %d characters of comments draws %.40q, want one empty paragraph", len(body), bodyBlocks(doc))
	}
}

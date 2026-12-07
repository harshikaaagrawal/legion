package pmdoc

import (
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	extensionast "github.com/yuin/goldmark/extension/ast"
	"github.com/yuin/goldmark/parser"
	"github.com/yuin/goldmark/util"
)

// DisplayMode is which of a stored text's three readings for display ReadForDisplay makes: a
// document as it stands now, a past version of one, or the body of a comment, a message or a
// reply. The three read one text into different trees, so the mode is part of every key a tree
// is kept under (displayCacheKey, texttrees).
type DisplayMode int

const (
	// DisplayLatest is the reading of a document as it stands now: every attribute the schema
	// marks `server` takes its default (StripServerOwnedAttrs), since outside a document no
	// server wrote them, so a body's `:::ask{state="answered"}` reads as the open decision its
	// author wrote. The browser's read-only engine drops the same attributes
	// (dropServerAttributes, proof-editor's read-only-directives.ts).
	DisplayLatest DisplayMode = iota
	// DisplayVersion is the reading of a past version's text, and of the baseline a change mark
	// is drawn against: the attributes the server wrote into that text are kept, since an answer
	// a version recorded is part of what that version said.
	DisplayVersion
	// DisplayBody is the reading of a comment's, a message's (a broadcast is a message) or a
	// reply's body: DisplayLatest, and then every HTML comment in the tree's raw HTML is dropped,
	// as the browser drops it when it parses a body itself (remarkRawHtmlAsText, proof-editor's
	// raw-html.ts, the headless parser's `rawHtml: 'text'` policy). A body's author writes what
	// they like, and an agent's body ends in a `<!-- legion: … -->` footer GitHub draws as
	// nothing, so a reader of the tree the server sent must not be shown it either. A document
	// is never read in this mode: it keeps an HTML comment byte for byte and writes it back as it
	// was written, so DisplayLatest, which serves documents too, keeps the comment's node.
	DisplayBody
)

// ReadForDisplay reads markdown as the tree a reader is shown, and never refuses: a document the
// writer would not store is still a document somebody has to read. It is Parse with six
// differences, the first four of them the rules of the browser's read-only engine
// (remarkReadOnlyDirectives and remarkDecideTypedBlocks, proof-editor's read-only-directives.ts
// and typed-block-drawing.ts, and for a body remarkRawHtmlAsText, raw-html.ts), which this reading
// must agree with block for block:
//
//   - A typed block the block schema refuses, one whose content breaks its content rule, and a
//     container directive of a name the schema does not know are drawn in place as their literal
//     fence lines, the content between them read as the markdown it is (drawDisplayBlocks).
//   - A leaf directive (`::name`), a text directive (`:name{…}`), a Pandoc fenced div
//     (`::: name`) and a directive opener standing inside maxTypedNesting open directives are the
//     paragraph text the browser's tokenizer leaves them as: no parser of displayReader opens
//     them, and the nesting guard declines the opener rather than refusing the document.
//   - Under DisplayLatest and DisplayBody every server-owned attribute takes its schema default.
//   - Under DisplayBody raw HTML reads as the text a body shows for it (bodyRawHTML): every HTML
//     comment in it is dropped and what is left trimmed, and a node left with nothing goes. A
//     block of HTML left with nothing is dropped where the drawing meets it (drawDisplayHTML),
//     before the conversion and before the directive around it is decided, as the browser drops
//     the node before it wraps it in a paragraph and before it decides a typed block: the
//     container it stood in is then read exactly as one written without it. Raw HTML inside a
//     paragraph, a heading or a table cell is rewritten in the converted tree (readAsBody).
//   - A block Parse refuses reads as one paragraph of its literal text, and every other block
//     keeps its formatting.
//   - A block carries the id the markdown named for it and no other. A display tree is a thing
//     to draw, never a thing to edit: no ask row, anchor or margin card is keyed on an id this
//     read invented, because only a typed block's markdown writes an id (TypedBlockIDAttribute),
//     and a paragraph's never reaches the text. A minted id was therefore of no use to any
//     reader, cost about a tenth of a tree's bytes, and, being random, made the tree different
//     on every read - which defeats compression and leaves the kept encoding (DisplayJSON, keyed
//     by the SHA-256 of the text and the mode) holding a tree no second read would produce. The
//     browser mints what it needs itself: the editor surfaces stamp every block the server's
//     tree left unnamed as they load it (proof-editor's blockIdsPlugin, which answers the local
//     transaction setDocumentJSON dispatches), and the drawn surfaces that read `data-block-id`
//     (the margin's block offsets, the reading pane's section bar, a decision card's anchor and
//     a thread's) look blocks up by ids that stand in a stored document, which are exactly the
//     ids the markdown names.
//
// Which refusal can be answered for one block, and which only for the whole document:
//
//   - One block's. Every blockRefusal verdict (refusals.go), ErrBlockHTML among them, names the
//     block it walked to; every Validate verdict (node.go) names a node, which stands under one
//     of the document's blocks; browserListSpacing names a list; and ErrTablePadding and
//     ErrTableWidth name a table. Each of those is answered by reading the document's top-level
//     blocks one at a time (displayBlockByBlock): a block that still refuses reads as one
//     paragraph of its literal text, and the blocks around it are read as they stand.
//   - The whole document's. ErrTooManyElements (elements.go) is the weight of everything the
//     markdown makes, and the guard that carries it stops the parse part-way through, so no tree
//     reaches the blocks after it and no block can be named; a recovered panic (panic.go) leaves
//     no tree at all; and inline marks nested past maxInlineNesting leave a tree no walk may
//     enter. Each of those reads as one paragraph of literal text per part between blank lines
//     (literalDocument), which costs one pass over the markdown and no parse.
//
// The one refusal of Parse that stays a refusal of nothing here is markdown nested past
// maxNesting or maxTypedNesting: the guard declines the opener, which is then the paragraph text
// the browser's tokenizer reads it as, so there is no refusal left to answer.
//
// The text is read with line feeds alone (LineFeeds), as every write of caller text is, since a
// text stored before that was true of a message or a comment still holds the carriage returns it
// was sent with. CR LF and a lone carriage return each end a line for the browser's reader
// (micromark's rule, proof-editor's typed-block-drawing.ts), so a read that ended a line at the
// line feed alone showed a reader lines run together where that reader's browser draws them one
// under the other: goldmark leaves the stray carriage return on the line, which is enough for a
// directive opener to be refused, and leaves a lone carriage return inside a text node, which
// HTML draws as no break at all. Normalizing here, above every split, is what keeps the whole
// read - the parse, the fence lines it draws and the literal text it falls back to - seeing one
// line ending.
//
// Every U+0000 is read as U+FFFD (nulAsReplacement) before any parser sees a byte of the text,
// as CommonMark requires of a reader (§2.3 Insecure characters), as Parse does at the same seam
// and as both browser engines do in their own preprocessor. A reader was otherwise shown a tree
// whose text, and whose attribute values, carried a character every other reading of those bytes
// carries as the replacement, and which PostgreSQL's text and jsonb cannot hold at all.
//
// It is read here, above the parse, rather than written into each node the read makes, because
// the display read takes text from the source in more places than a text node - a fence's info
// string, a link's destination, an image's alt text and title, a directive's attribute value, a
// mark's attributes, the fence lines a drawn directive shows and the literal text a refused
// block falls back to - and because the parse itself must see what the browser's parse sees:
// U+0000 is neither punctuation nor a symbol and U+FFFD is both, so the replacement ends a
// directive's name where the raw character would have stood inside it (displayDirectiveName).
func ReadForDisplay(markdown string, mode DisplayMode) *Node {
	return displayModeSteps(readForDisplay(markdown, mode, unvisitedDisplay{}), mode)
}

// displayModeSteps is doc, a tree the display read drew in mode (readForDisplay), rewritten in
// place by the steps mode adds: every mode but DisplayVersion strips the server-owned attributes
// (StripServerOwnedAttrs), and DisplayBody reads raw HTML as a body shows it (readAsBody). It is
// the one copy of those steps: ReadForDisplay takes them, and so does the read of where a text
// draws code and what its tree marks (readDisplayPlaces), which counts the matches of the tree a
// reader is shown.
func displayModeSteps(doc *Node, mode DisplayMode) *Node {
	if mode != DisplayVersion {
		StripServerOwnedAttrs(doc)
	}
	if mode == DisplayBody {
		readAsBody(doc)
	}
	return doc
}

// readForDisplay is ReadForDisplay's read of markdown in mode, handing visit where what it draws
// stands in the text it reads (displayVisitor), up to the steps that rewrite the tree it draws for
// the mode (displayModeSteps), which its callers take. It is the display read's one driver: the
// read of where a text draws code (readDisplayPlaces) goes through it too, in the mode of the tree
// its reader is shown, so that read is of the trees ReadForDisplay draws.
func readForDisplay(markdown string, mode DisplayMode, visit displayVisitor) *Node {
	return displayDocument(nulAsReplacement(LineFeeds(markdown)), mode, visit)
}

// displayVisitor is handed, by the display read (displayDocument), where what it draws stands in
// the text it reads, which is the text as ReadForDisplay writes it (LineFeeds, nulAsReplacement).
type displayVisitor interface {
	// spans is where the body starts in the text, past the front matter, and the body's top-level
	// blocks, each a span of the body (displaySpans), handed before any tree is drawn.
	spans(body int, spans []textRange)
	// drawn is a tree displayChildren drew and took, root, read from body, which starts at offset
	// in the body: the whole body, or one of its spans read on its own (displayBlockByBlock).
	drawn(root ast.Node, body []byte, offset int)
	// literal is a read that left no tree, a panic or a refusal of the whole document, which shows
	// the text as nothing but its own characters (literalDocument).
	literal()
}

// unvisitedDisplay is the visitor of a display read whose places nothing reads.
type unvisitedDisplay struct{}

func (unvisitedDisplay) spans(int, []textRange)      {}
func (unvisitedDisplay) drawn(ast.Node, []byte, int) {}
func (unvisitedDisplay) literal()                    {}

// displayReader is blockReader with the two directive readings the browser's read-only engine
// has. Its typed-block parser opens every `:::name[label]{attributes}` container the browser's
// tokenizer opens (parseDisplayDirectiveOpen), whatever the schema knows of the name, so a
// directive it refuses is drawn in place rather than read as unrelated lines; and it registers no
// unsupported-directive parser, so a leaf directive, a text directive and a Pandoc fenced div are
// the paragraph text that engine reads them as.
var displayReader = markdownReader{display: true, md: goldmark.New(
	goldmark.WithParser(parser.NewParser(
		parser.WithBlockParsers(blockParsers()...),
		parser.WithInlineParsers(inlineParsers(editorRules)...),
		parser.WithParagraphTransformers(util.Prioritized(linkReferenceDefinitions{parser.LinkReferenceParagraphTransformer}, 100)),
	)),
	goldmark.WithExtensions(linkify{}, lazyAwareTable{}, taskList{}, footnotes{}),
	goldmark.WithParserOptions(
		parser.WithBlockParsers(
			util.Prioritized(elementBlockCounter{}, -1),
			util.Prioritized(frontmatterAttempt{nestingGuard{BlockParser: &typedDirectiveParser{display: true}}}, 950),
			util.Prioritized(lineRecordingParagraph{parser.NewParagraphParser()}, 999),
		),
		parser.WithInlineParsers(util.Prioritized(elementInlineCounter{}, -1)),
	),
)}

// displayDocument is markdown's display tree in mode, with the fallbacks that keep the read from
// refusing (ReadForDisplay), handing visit each step that places what it draws in markdown. A
// panic anywhere in it is logged and answered with the document's literal text, as recoverPanic
// answers one for a caller that may be refused.
func displayDocument(markdown string, mode DisplayMode, visit displayVisitor) (doc *Node) {
	defer func() {
		if recovered := recover(); recovered != nil {
			slog.Error("pmdoc: the display read panicked", "panic", recovered, "stack", string(debug.Stack()))
			doc = literalDocument(markdown)
			visit.literal()
		}
	}()
	source := []byte(markdown)
	front, rest, unclosedFrontmatter := parseFrontmatterBlock(source)
	body := source[rest:]
	root, context, err := displayRoot(body, unclosedFrontmatter, NewWriteBudget())
	if err != nil {
		visit.literal()
		return literalDocument(markdown)
	}
	spans := displaySpans(body, root)
	visit.spans(rest, spans)
	children, err := displayChildren(body, root, context, mode)
	if err == nil {
		visit.drawn(root, body, 0)
	} else {
		children = displayBlockByBlock(body, spans, mode, visit)
	}
	if front != nil {
		children = append([]*Node{front}, children...)
	}
	if len(children) == 0 {
		children = []*Node{{Type: "paragraph"}}
	}
	return &Node{Type: "doc", Children: children}
}

func displayRoot(body []byte, unclosedFrontmatter bool, budget *WriteBudget) (ast.Node, parser.Context, error) {
	root, count, context, err := displayReader.read(body, unclosedFrontmatter, budget, 0)
	if err != nil {
		return nil, nil, err
	}
	count.weigh(root, body)
	if refusal := count.refusal(body, 1); refusal != nil {
		return nil, nil, refusal
	}
	return root, context, nil
}

// displayChildren is the document blocks body's tree reads as in mode, or the refusal one of its
// blocks earns: the display read answers that by reading the blocks one at a time
// (displayBlockByBlock). The tables' padding and the list spacing are read before the drawing, so
// both see the blocks goldmark opened; the drawing then puts the directives the schema refuses
// back as their fence lines, and only the blocks left over are held to blockRefusal.
func displayChildren(body []byte, root ast.Node, context parser.Context, mode DisplayMode) ([]*Node, error) {
	if padding, _ := context.Get(tablePaddingErrorKey).(error); padding != nil {
		return nil, padding
	}
	if err := browserListSpacing(root, body); err != nil {
		return nil, err
	}
	drawDisplayBlocks(root, body, mode)
	if err := displayRefusals(root, body); err != nil {
		return nil, err
	}
	doc, err := parseBlock(root, body, footnoteLabels(root), 0)
	if err != nil {
		return nil, err
	}
	sortNodeMarks(doc)
	for _, child := range doc.Children {
		if !isBlockNodeType(child.Type) {
			return nil, errUnreadableForDisplay
		}
		if err := child.Validate(); err != nil {
			return nil, err
		}
	}
	return doc.Children, nil
}

// errUnreadableForDisplay is the display read's own verdict on a block it cannot hold at a
// document's level, which sends that block to be read on its own (displayBlockByBlock).
var errUnreadableForDisplay = fmt.Errorf("%w: the display read cannot hold this block at a document's level", ErrSchema)

// textRange is the bytes [start, stop) of a text: where one of a document's top-level blocks
// starts and stops in the body read (displaySpans), or a place of a text's display read
// (displayPlaces).
type textRange struct{ start, stop int }

// displaySpans is where each top-level block of root stands in body, every byte of body in
// exactly one span: a block starts where goldmark records it opening (sourceStart) and runs to
// where the next one starts, so the blank lines after a block are its own, and the first span
// opens at the body's first byte. It is read before the drawing, which replaces nodes, and a
// block goldmark records no position for is left to the span before it.
func displaySpans(body []byte, root ast.Node) []textRange {
	var spans []textRange
	for block := root.FirstChild(); block != nil; block = block.NextSibling() {
		start := sourceStart(block)
		if start < 0 || (len(spans) > 0 && start <= spans[len(spans)-1].start) {
			continue
		}
		if len(spans) > 0 {
			spans[len(spans)-1].stop = start
		}
		spans = append(spans, textRange{start: start, stop: len(body)})
	}
	if len(spans) == 0 {
		return []textRange{{start: 0, stop: len(body)}}
	}
	spans[0].start = 0
	return spans
}

// displayBlockByBlock is body read in mode one top-level block at a time, for a document one of
// whose blocks the whole read refused: each span is read on its own, and one that still refuses is
// the paragraph of its literal text that answers a refusal named for one block (ReadForDisplay).
// The spans share one budget, so the whole document still makes at most MaxDocumentElements
// elements and its tables at most one write's padding cells, as the whole read would have. visit
// is handed each span's tree that is drawn.
func displayBlockByBlock(body []byte, spans []textRange, mode DisplayMode, visit displayVisitor) []*Node {
	budget := NewWriteBudget()
	children := make([]*Node, 0, len(spans))
	for _, span := range spans {
		children = append(children, displaySpanNodes(body[span.start:span.stop], span.start, budget, mode, visit)...)
	}
	return children
}

// displaySpanNodes is one span's blocks read in mode, or the one paragraph of literal text a span
// the display read still refuses is shown as; the span starts at offset in the body, and visit is
// handed its tree where it is drawn. A span is read with no front matter: a `---` line opens front
// matter only where the document does, and the document's own front matter was read before the
// body (displayDocument).
func displaySpanNodes(part []byte, offset int, budget *WriteBudget, mode DisplayMode, visit displayVisitor) []*Node {
	if root, context, err := displayRoot(part, false, budget); err == nil {
		if children, err := displayChildren(part, root, context, mode); err == nil {
			visit.drawn(root, part, offset)
			return children
		}
	}
	text := strings.Trim(string(part), "\n")
	if strings.TrimLeft(text, " \t\n") == "" {
		return nil
	}
	return []*Node{{Type: "paragraph", Children: displayLiteral(text)}}
}

// literalDocument is markdown read as nothing but its own text: one paragraph of literal text per
// part between blank lines. It answers the refusals no block can be named for (ReadForDisplay)
// without parsing the markdown again, which is what a document past the element limit must not
// pay for.
func literalDocument(markdown string) *Node {
	doc := &Node{Type: "doc"}
	for _, part := range displayParts(markdown) {
		doc.Children = append(doc.Children, &Node{Type: "paragraph", Children: displayLiteral(part)})
	}
	if len(doc.Children) == 0 {
		doc.Children = []*Node{{Type: "paragraph"}}
	}
	return doc
}

func displayParts(text string) []string {
	var parts []string
	for rest := text; rest != ""; {
		line, tail, _ := strings.Cut(rest, "\n")
		rest = tail
		if strings.Trim(line, " \t\r") == "" {
			continue
		}
		part := strings.Builder{}
		part.WriteString(line)
		for rest != "" {
			line, tail, _ = strings.Cut(rest, "\n")
			if strings.Trim(line, " \t\r") == "" {
				break
			}
			rest = tail
			part.WriteByte('\n')
			part.WriteString(line)
		}
		parts = append(parts, part.String())
	}
	return parts
}

// displayLiteral is text as one paragraph's inline content: each of its lines a text node, with a
// hard break between them, so the paragraph shows the markdown exactly as it is written. The text
// reaches it with line feeds alone (ReadForDisplay), so a line ends here where it ends for the
// browser's reader.
//
// The room is counted line by line rather than reckoned as twice their number, which is a
// multiplication a reader of the allocation cannot see a bound on: the count is exact, and a sum
// of a text's lines and its line breaks can no more overflow than the text itself can.
func displayLiteral(text string) []*Node {
	lines := strings.Split(text, "\n")
	room := len(lines) - 1
	for _, line := range lines {
		if line != "" {
			room++
		}
	}
	children := make([]*Node, 0, room)
	for index, line := range lines {
		if index > 0 {
			children = append(children, &Node{Type: "hardbreak", Attrs: Attrs{"isInline": false}})
		}
		if line != "" {
			children = append(children, &Node{Type: "text", Text: line})
		}
	}
	return children
}

var kindDisplayText = ast.NewNodeKind("DisplayText")

// displayText is a block the display read shows as the markdown it is written as: one paragraph
// of literal text, which conversion makes of it (parseBlock). It carries that text rather than a
// span of the source, since the block it stands for may be written across lines a container
// prefixes.
type displayText struct {
	ast.BaseBlock
	text string
}

func (n *displayText) Dump(source []byte, level int) {
	ast.DumpHelper(n, source, level, nil, nil)
}

func (n *displayText) Kind() ast.NodeKind {
	return kindDisplayText
}

var kindDisplayHTML = ast.NewNodeKind("DisplayHTML")

// displayHTML is a block of HTML the display read shows as the browser's engine draws it: one
// paragraph holding the block's own characters as the schema's inline `html` node, which
// conversion makes of it (parseBlock). The Proof schema has no block of HTML and gains none, so
// the browser wraps the block in a paragraph of its own (remarkHtmlBlockParagraphs,
// proof-editor's html-blocks.ts) and this reads it the same way: one `html` node per block,
// however many lines it spans, so a reader of a comment and a reader of the editor are shown
// one body.
type displayHTML struct {
	ast.BaseBlock
	value string
}

func (n *displayHTML) Dump(source []byte, level int) {
	ast.DumpHelper(n, source, level, nil, nil)
}

func (n *displayHTML) Kind() ast.NodeKind {
	return kindDisplayHTML
}

// displayFillAttr marks a typed block the display read keeps typed whose content Milkdown's
// NodeType.createAndFill would open with an empty paragraph, because the block's content rule
// wants one before what the markdown wrote (displayContentFit). Only the display read sets it;
// conversion reads it as the browser's parser reads the node it builds.
var displayFillAttr = []byte("pmdoc-display-fill-paragraph")

// drawDisplayBlocks rewrites the blocks of parent the display read does not convert as they
// stand, innermost first, as the browser's read-only engine decides them (decideTypedBlocks,
// proof-editor's typed-block-drawing.ts): a container directive the schema refuses, or whose
// content its content rule refuses, is drawn as its opening fence line, the blocks it held, and
// its closing fence where the markdown closes it; a directive the schema takes keeps the
// attribute values the conversion writes. A block of HTML, which the Proof schema carries inline
// only, is drawn as a paragraph holding that block as an inline `html` node (drawDisplayHTML),
// or, read in DisplayBody and left with nothing once its comments are gone, dropped; every other
// block conversion has no node for is shown as its own text. Each is decided after the blocks
// inside it, so a drawn block's lines are weighed against its parent's content rule in turn, and
// a directive's content rule against the blocks the body reading left it.
func drawDisplayBlocks(parent ast.Node, source []byte, mode DisplayMode) {
	for child := parent.FirstChild(); child != nil; {
		next := child.NextSibling()
		if entersDisplayBlocks(child) {
			drawDisplayBlocks(child, source, mode)
		}
		switch block := child.(type) {
		case *typedDirective:
			drawDisplayDirective(parent, block, source)
		case *ast.HTMLBlock:
			drawDisplayHTML(parent, block, source, mode)
		default:
			drawn := child.Kind() == kindDisplayText || child.Kind() == kindDisplayHTML
			if child.Type() == ast.TypeBlock && !convertedBlocks[child.Kind()] && !drawn {
				parent.ReplaceChild(parent, child, displayTextOf(child, source))
			}
		}
		child = next
	}
}

// entersDisplayBlocks reports whether the drawing walks into node: the blocks that hold blocks, a
// directive among them. A paragraph, a heading and a table cell hold inline content alone, and a
// table's rows hold cells, so no directive opens in any of them.
func entersDisplayBlocks(node ast.Node) bool {
	switch node.Kind() {
	case ast.KindBlockquote, ast.KindList, ast.KindListItem, kindTypedDirective, extensionast.KindFootnote:
		return true
	}
	return false
}

func drawDisplayDirective(parent ast.Node, directive *typedDirective, source []byte) {
	if values, known := displayTypedValues(directive); known {
		if fill, fits := displayContentFit(directive.Name, displayChildTypes(directive)); fits {
			directive.values = values
			if fill {
				directive.SetAttribute(displayFillAttr, true)
			}
			return
		}
	}
	opening := &displayText{text: displayOpeningLine(directive, source)}
	opening.SetPos(startOf(directive))
	parent.InsertBefore(parent, directive, opening)
	for child := directive.FirstChild(); child != nil; {
		next := child.NextSibling()
		directive.RemoveChild(directive, child)
		parent.InsertBefore(parent, directive, child)
		child = next
	}
	if closing := displayClosingFence(directive, source); closing != "" {
		fence := &displayText{text: closing}
		fence.SetPos(directive.closer)
		parent.InsertBefore(parent, directive, fence)
	}
	parent.RemoveChild(parent, directive)
}

// displayOpeningLine is the directive's opening fence line as it is written, from where the
// colons stand to the line's end, which is what the browser's drawing shows (drawDirective).
func displayOpeningLine(directive *typedDirective, source []byte) string {
	start := startOf(directive)
	stop := start
	for stop < len(source) && source[stop] != '\n' && source[stop] != '\r' {
		stop++
	}
	return string(source[start:stop])
}

// displayClosingFence is the run of colons that closed the directive, which the browser's drawing
// shows as the whole closing line (drawDirective keeps the match's colon run alone), or "" for a
// directive the markdown never closes.
func displayClosingFence(directive *typedDirective, source []byte) string {
	if !directive.Closed || directive.closer < 0 || directive.closer > len(source) {
		return ""
	}
	stop := directive.closer
	for stop < len(source) && source[stop] != '\n' && source[stop] != '\r' {
		stop++
	}
	colons := fenceColons(string(source[directive.closer:stop]))
	if colons == 0 {
		return ""
	}
	return strings.Repeat(":", colons)
}

func displayTextOf(block ast.Node, source []byte) *displayText {
	node := &displayText{text: strings.TrimRight(segmentsText(block.Lines(), source), "\n")}
	node.SetPos(max(sourceStart(block), 0))
	return node
}

// displayHTMLOf is one block of HTML as the schema's inline `html` node carries it: the block's
// lines and the line that closes it, which goldmark records apart from them, with no line ending
// after the last.
//
// The up-to-three spaces a block of HTML may open with are block syntax and not content, and the
// browser drops them (drawHtmlBlocks, proof-editor's html-blocks.ts), so keeping them here would
// draw ` </script>` where the browser draws the tag alone. Only the first line's indentation
// goes; a later line's belongs to the block's text.
func displayHTMLOf(block *ast.HTMLBlock, source []byte) *displayHTML {
	value := segmentsText(block.Lines(), source)
	if block.HasClosure() {
		value += string(block.ClosureLine.Value(source))
	}
	node := &displayHTML{value: strings.TrimLeft(strings.TrimRight(value, "\n"), " \t")}
	node.SetPos(max(sourceStart(block), 0))
	return node
}

// drawDisplayHTML puts the paragraph a block of HTML is drawn as (displayHTMLOf) where block
// stands under parent. Read in DisplayBody, the paragraph holds what a body shows for the block
// (bodyRawHTML), and a block that shows nothing - one made of HTML comments, Legion's
// `<!-- legion: … -->` footer among them - is taken out of parent instead.
//
// It is taken out here, before the conversion, rather than from the converted tree, because that
// is where the browser takes it out: remarkRawHtmlAsText drops the block's node before
// remarkHtmlBlockParagraphs wraps it in a paragraph and before remarkDecideTypedBlocks weighs the
// directive around it (proof-editor's lib-headless.ts). The container it stood in is then read
// exactly as one written without it - a list item or a quote left empty holds the empty paragraph
// the conversion gives every empty container (emptyParagraphFirst), and a typed block is weighed
// against its content rule (drawDisplayDirective) without a paragraph the browser never sees. A
// converted tree could do neither: its paragraph of a block of HTML is the same paragraph[html]
// as one of inline raw HTML, and the directive it stood in is decided already.
func drawDisplayHTML(parent ast.Node, block *ast.HTMLBlock, source []byte, mode DisplayMode) {
	drawn := displayHTMLOf(block, source)
	if mode == DisplayBody {
		drawn.value = bodyRawHTML(drawn.value)
		if drawn.value == "" {
			parent.RemoveChild(parent, block)
			return
		}
	}
	parent.ReplaceChild(parent, block, drawn)
}

// displayTypedValues is the attribute values a typed block of this directive's name and
// attributes carries, and whether the schema takes it at all: the browser's typedBlockRefusal
// (proof-editor's block-schema.ts), which knows the name and reads every attribute the type
// declares. Unlike typedDirectiveRefusal it asks nothing of where the directive stands, since a
// reader is shown the block a browser draws, and that engine draws an unclosed directive as the
// typed block it opened. An attribute the markdown never carries is dropped, as there.
func displayTypedValues(directive *typedDirective) (Attrs, bool) {
	typ, known := typedBlock(directive.Name)
	if !known {
		return nil, false
	}
	if err := undeclaredAttributes(directive.Name, directive.Attrs, typ.Attributes); err != nil {
		return nil, false
	}
	values := defaultAttributes(typ)
	for name, raw := range directive.Attrs {
		if name == BlockIDAttr {
			values[name] = raw
			continue
		}
		definition := typ.Attributes.Get(name)
		if !definition.InMarkdown() {
			continue
		}
		value, err := parseTypedAttributeValue(name, definition, raw)
		if err != nil {
			return nil, false
		}
		values[name] = value
	}
	return values, true
}

func displayChildTypes(directive *typedDirective) []string {
	types := make([]string, 0, directive.ChildCount())
	for child := directive.FirstChild(); child != nil; child = child.NextSibling() {
		types = append(types, displayNodeType(child))
	}
	return types
}

func displayNodeType(block ast.Node) string {
	switch current := block.(type) {
	case *ast.Paragraph, *ast.TextBlock, *displayText, *displayHTML:
		return "paragraph"
	case *ast.Heading:
		return "heading"
	case *ast.Blockquote:
		return "blockquote"
	case *ast.List:
		if current.IsOrdered() {
			return "ordered_list"
		}
		return "bullet_list"
	case *ast.FencedCodeBlock, *ast.CodeBlock:
		return "code_block"
	case *ast.ThematicBreak:
		return "hr"
	case *typedDirective:
		return current.Name
	}
	switch block.Kind() {
	case extensionast.KindFootnote:
		return "footnote_definition"
	case extensionast.KindTable:
		return "table"
	}
	return ""
}

// displayContentFit reports whether Milkdown can build the typed block name around blocks of
// these types, and whether building it would open its content with an empty paragraph: the
// browser's fitsContentRule (proof-editor's typed-block-drawing.ts), which asks
// NodeType.createAndFill, a null there being the block drawn as its fence lines instead. That
// call fills what the rule wants before the content as well as after it, so an ask written with
// its list alone keeps the empty paragraph the rule wants ahead of it (emptyParagraphFirst reads
// displayFillAttr), while one written with a heading fits nowhere and is drawn. The blocks the
// type admits after its content (TypedContent) close it, so the rule reads what stands before
// them, and a block holding them alone is filled with a paragraph ahead of them.
func displayContentFit(name string, children []string) (fill, fits bool) {
	typ, known := typedBlock(name)
	if !known {
		return false, false
	}
	content := children
	for len(content) > 0 && AdmitsAfterContent(name, content[len(content)-1]) {
		content = content[:len(content)-1]
	}
	empty := len(content) == 0 && len(children) > 0
	switch typ.Content {
	case BlockContentBlocks:
		for _, child := range content {
			if !isBlockNodeType(child) {
				return false, false
			}
		}
		return empty, true
	case BlockContentParagraphs:
		for _, child := range content {
			if child != "paragraph" {
				return false, false
			}
		}
		return empty, true
	case BlockContentParagraphsOptionalBulletList:
		rest := content
		for len(rest) > 0 && rest[0] == "paragraph" {
			rest = rest[1:]
		}
		if len(rest) > 0 && rest[0] == "bullet_list" {
			rest = rest[1:]
		}
		if len(rest) > 0 {
			return false, false
		}
		return len(children) > 0 && children[0] != "paragraph", true
	}
	return false, false
}

// displayRefusals is refuseBlocks over the blocks the drawing left, in document order: a block
// this answers for is shown as its own text (ReadForDisplay). It differs from refuseBlocks in
// what it leaves out, which is what the display read has already decided: a paragraph holding a
// line that opens like a directive, which is the text the browser reads it as; a block shown as
// its own text; and a typed block the drawing kept, whose own blocks it still holds.
func displayRefusals(root ast.Node, source []byte) error {
	htmlFlow := htmlFlowLines(root)
	return ast.Walk(root, func(node ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		switch node.(type) {
		case *ast.Paragraph, *ast.TextBlock:
			return ast.WalkSkipChildren, nil
		case *displayText, *displayHTML:
			return ast.WalkSkipChildren, nil
		case *typedDirective:
			return ast.WalkContinue, nil
		}
		if err := blockRefusal(node, source, 1, htmlFlow); err != nil {
			return ast.WalkStop, err
		}
		switch node.(type) {
		case *ast.Heading, *extensionast.TableCell:
			return ast.WalkSkipChildren, nil
		}
		return ast.WalkContinue, nil
	})
}

// parseDisplayDirectiveOpen reads a container directive's opening line as the browser's tokenizer
// reads it (tokenizeDirectiveContainerStart, proof-editor's directive-container.ts): three or
// more colons, a name, an optional `[label]`, optional `{attributes}`, and nothing but spaces and
// tabs to the line's end. A label is the opening line's own text, which the drawing shows and the
// parse holds no block for, so it is read and dropped. Attributes that do not read, or a label
// that does not close, leave the line no directive, as they do there: that tokenizer puts the
// `{` or the `[` back and then finds the line does not end.
func parseDisplayDirectiveOpen(line string) (string, Attrs, bool) {
	colons := colonRun([]byte(line))
	if colons < 3 {
		return "", nil, false
	}
	name, rest, ok := displayDirectiveName(line[colons:])
	if !ok {
		return "", nil, false
	}
	if strings.HasPrefix(rest, "[") {
		if rest, ok = displayDirectiveLabel(rest); !ok {
			return "", nil, false
		}
	}
	attrs := Attrs{}
	if strings.HasPrefix(rest, "{") {
		inner, after, closed := displayDirectiveAttributes(rest)
		if !closed {
			return "", nil, false
		}
		parsed, err := parseDirectiveAttributes(inner)
		if err != nil {
			return "", nil, false
		}
		attrs, rest = parsed, after
	}
	if strings.Trim(rest, " \t") != "" {
		return "", nil, false
	}
	return name, attrs, true
}

// displayDirectiveName is the name at the start of rest as the browser's factoryName reads it
// (micromark-extension-directive's lib/factory-name.js, copied into proof-editor's
// directive-factories.ts): a run of characters that are neither Unicode punctuation nor
// whitespace, where `-` and `_` may stand inside it but neither may open or end it. It answers
// the name and what follows it.
func displayDirectiveName(rest string) (string, string, bool) {
	if rest == "" {
		return "", "", false
	}
	char, size := utf8.DecodeRuneInString(rest)
	if jsWhitespace(char) || directivePunctuation(char) {
		return "", "", false
	}
	end, last := size, char
	for end < len(rest) {
		next, width := utf8.DecodeRuneInString(rest[end:])
		if jsWhitespace(next) || directivePunctuation(next) && next != '-' && next != '_' {
			break
		}
		end, last = end+width, next
	}
	if last == '-' || last == '_' {
		return "", "", false
	}
	return rest[:end], rest[end:], true
}

// directivePunctuation reports whether char is what micromark reads as punctuation in a
// directive's name: Unicode punctuation or a Unicode symbol (micromark-util-character's
// unicodePunctuation, `\p{P}|\p{S}`).
func directivePunctuation(char rune) bool {
	return unicode.IsPunct(char) || unicode.IsSymbol(char)
}

// displayDirectiveLabel skips the `[label]` rest opens with as the browser's factoryLabel reads
// it with line endings disallowed: brackets balance up to maxDirectiveLabelBrackets deep, a
// backslash escapes `[`, `\` and `]`, and a label the line does not close is no label.
func displayDirectiveLabel(rest string) (string, bool) {
	balance := 0
	for index := 1; index < len(rest); index++ {
		switch rest[index] {
		case '[':
			if balance++; balance > maxDirectiveLabelBrackets {
				return "", false
			}
		case ']':
			if balance == 0 {
				return rest[index+1:], true
			}
			balance--
		case '\\':
			if index+1 < len(rest) && strings.IndexByte(`[\]`, rest[index+1]) >= 0 {
				index++
			}
		}
	}
	return "", false
}

// maxDirectiveLabelBrackets is how many brackets a directive's label may open inside one another
// before the browser's factoryLabel reads it as no label.
const maxDirectiveLabelBrackets = 32

// displayDirectiveAttributes is the text between the braces rest opens with and what follows the
// closing brace: the brace that closes them is the first one outside a quoted value, as the
// browser's factoryAttributes reads them.
func displayDirectiveAttributes(rest string) (inner, after string, closed bool) {
	quote := byte(0)
	for index := 1; index < len(rest); index++ {
		switch char := rest[index]; {
		case quote != 0:
			if char == quote {
				quote = 0
			}
		case char == '"' || char == '\'':
			quote = char
		case char == '}':
			return rest[1:index], rest[index+1:], true
		}
	}
	return "", "", false
}

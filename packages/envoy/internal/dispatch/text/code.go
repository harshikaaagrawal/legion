package text

import (
	"cmp"
	"slices"
	"strings"
)

// codeRange is a half-open byte range of a body, [start, end). block is true for a fenced or an
// indented code block and false for a code span, set by codeRanges as it places the range, so
// CodeRanges tells the two apart without working it out again.
type codeRange struct {
	start int
	end   int
	block bool
}

// container is one container open at the line being read - a block quote, a list item or a
// footnote definition - which is what the line carries before its own content. A block quote is
// held by its `>` marker; the other two by the column their own content starts at, which the
// lines under them carry as indentation and which is where code inside them opens from.
//
// listType is a list item's type, as CommonMark says two markers are of the same type: its
// bullet, or an ordered item's `.` or `)`. A later item of the same list repeats it. It is 0 for
// a block quote and a footnote definition. nest is how many blocks the renderer counts around
// the container's content, which a container opened inside it on a later line counts from
// (maxBlockNesting): a quote's own count, the count of the list an item belongs to, and, for a
// footnote definition, which the renderer does not count, the count of the container around it.
type container struct {
	quote    bool
	content  int
	listType byte
	nest     int
}

// tabWidth is the stop a tab advances the column to, as CommonMark measures indentation.
const tabWidth = 4

// maxBlockNesting is how many blocks a body may open one inside another before the renderer
// reads the next opener as the text it is: the browser editor's maxBlockNesting
// (packages/proof-editor/src/block-nesting.ts), which is pmdoc's maxNesting
// (packages/envoy/internal/dispatch/pmdoc/nesting.go). A refused opener's marker and the rest of
// its line are the content of the innermost container still open, so the four columns after
// such a marker are that content's own text and open no code block.
//
// It is counted as the renderer counts it. A list item that opens a list counts two, the list
// and the item; a later item of the list open at its depth counts nothing, standing where the
// first item did, and is never refused. A block quote counts one; a `>` that carries on a quote
// open above it is that quote's and opens nothing. A footnote definition counts nothing: pmdoc's
// server-side bound counts one, but the renderer reads definitions through
// micromark-extension-gfm-footnote, which its bound does not reach, and this reader follows what
// a reader of the text sees. A container opened after a footnote definition on the definition's
// own line counts from 0, since the renderer takes a container with no count of its own as 0
// there (blocksAround), and one opened inside the definition on a later line counts from the
// container around the definition. A typed block (`:::`) counts one for the renderer but is no
// container of this reader's, so a list or a quote inside typed blocks is counted one block less
// per typed block than the renderer counts it.
const maxBlockNesting = 100

type leafKind uint8

const (
	noLeaf leafKind = iota
	fencedLeaf
	indentedLeaf
)

// codeRanges is every code context of body, in order and never overlapping: a reference written
// inside one is read and indexed as every other reference is and names nobody, so no party is
// delivered to for it (Located.InCode). It is computed once per body, by the one walk every
// extraction goes through (extractSpans), and read with inCode.
//
// Every line is read through the containers open at it - a block quote's `>` with the one space
// after it, a list item's own content indentation, a footnote definition's four columns - so a
// block begins and ends where CommonMark begins and ends it inside the container holding it: a
// fence written inside a quote or an item is code, and the four spaces an ordinary nested bullet
// carries, like the four a footnote definition's content stands in, are that container's own
// text.
//
// The three contexts, and nothing else:
//
//   - A fenced code block. Its opening line carries, past the containers open at it, at most
//     three columns of indentation and then three or more backticks or tildes, a backtick
//     fence's info string holding no backtick of its own. It closes on the first line that holds
//     those same containers and carries at most three columns of indentation, a run of the same
//     character at least as long as the opener, and nothing after it but spaces and tabs; a
//     fence nothing closes runs to the end of the body, and one whose containers a later line
//     leaves ends with the line before that one. Both fence lines are part of the range, so an
//     address written in an info string is in code too.
//   - An indented code block: a line carrying four columns past where its containers' content
//     starts, where such a line may open one at all - the line before it is blank or there is
//     none, four columns under a paragraph being that paragraph's own text. It runs through the
//     indented lines that follow, blank lines between them included, and ends at the last of
//     them.
//   - A code span, as CommonMark reads one: a run of N backticks opens one and the next run of
//     exactly N closes it, the search ending where the paragraph does, which is every line
//     codeBlocks records a break at (its `ends` and `heading` assignments), so a run nothing
//     closes inside that paragraph is literal text. A backslash takes the backtick after it as
//     a literal character, which opens no span, while a run that closes one is read as
//     written, escaped or not, which is where CommonMark puts the escape too. Spans are read
//     in the text the blocks leave, so a backtick inside a fenced block opens nothing and no
//     span reaches across a block. Inline raw HTML and autolinks are read in the same pass,
//     whichever starts first hiding what it holds (htmlReader): a `<` outside a code span that
//     opens a tag, a comment, a processing instruction, a declaration, a CDATA section or an
//     autolink is read to that construct's end, and no backtick inside it opens a span, while
//     a run that opens a span before a `<` runs past it.
//
// The containers it reads are a block quote, nested in another or not; a list item of a `-`,
// `+`, `*` or numbered marker, whose content column is where the item's own text starts - a
// marker followed by five columns or more of spaces leaving the rest of them to indented code
// inside the item, and one that cannot interrupt a paragraph (an empty item, or a number other
// than 1) opening nothing where the paragraph is the open tip; and a footnote definition,
// whose content stands four columns in. A line carrying none of the containers it stands in
// while a paragraph is open is that paragraph's own text, a lazy continuation line, which
// opens nothing and leaves those containers open; any other line closes the containers it does
// not carry. A thematic break is read too, since a line of `-`, `_` or `*` would otherwise
// open a list item. A quote or a list opened past the renderer's bound on nesting opens
// nothing, its marker being the line's own text as the renderer reads it (maxBlockNesting,
// which says how blocks are counted), so a line of thousands of markers opens at most a hundred
// containers.
//
// What it deliberately does not read. Each entry names what it was measured against, writes what
// each reader answered beside it, and says in its own bullet what keeps the shape out. The table's
// rows, the block of HTML or link reference definition with a line under it, and the tab stops
// were measured against three parsers - goldmark 1.8.6 with the footnote, table and linkify
// extensions; the browser editor's own parse (`proof.parseMarkdown`, remark and Milkdown's
// commonmark preset); and pmdoc.Parse, this repository's Milkdown-matched goldmark - on a body
// holding one reference. The fence line inside a block of HTML was measured against the display
// read (pmdoc.ReadForDisplay with DisplayLatest), which draws what a reader is shown, on bodies
// holding no reference. What keeps the table's rows out is that the parsers disagree with one
// another and pmdoc refuses the body; what keeps the rest out is that reading them would cost both
// readers a parse they do not make. A shape every parser reads alike and this reader does not is
// a defect, and is fixed rather than listed here, unless reading it needs that parse: the blocks
// of HTML. A block of HTML opens at one of seven kinds of line and runs to that kind's own end, a
// comment's over blank lines to the line holding `-->`, and every line inside it is its text; no
// reader here keeps that state of the block a line stands in, so a shape that turns on it is
// listed, with the reader that answers for it where a wrong answer is drawn.
//
//   - A table's rows, with an indented line under them: this reader and goldmark read that line
//     as the paragraph's own text, the browser editor reads it as a code block, and pmdoc
//     refuses the body, naming this very disagreement. So the two parses available here answer
//     differently, and a party written there is delivered to while the dashboard's own editor
//     would draw it as code.
//   - A block of HTML or a link reference definition, with an indented line under it: this
//     reader, goldmark and the editor all read that line as prose, and pmdoc refuses the body
//     (block HTML and a link reference definition are outside Proof's schema). Nothing is
//     measurably wrong there today; it stays unread because the construct above it is.
//     Under an underline they part: a link reference definition, or an HTML block that closes
//     on its own line, with a `-` or `=` run under it, takes no setext underline in goldmark
//     or in remark, because the paragraph above the run is no paragraph of theirs; this reader
//     has no paragraph-level state to see that, so it ends the paragraph there and reads the
//     indented line under the underline as code - the underline's own line is not in the
//     range - muting a party both parsers draw as a link. Closing it needs that state rather
//     than a condition, and the shapes are exotic, so they are recorded here rather than fixed.
//   - A fence line inside a block of HTML. To CommonMark a line that opens a block of HTML - a
//     tag such as `<details>`, or a comment - starts a block that runs to its own end, a blank
//     line or the line holding `-->`, and no line inside it opens a code block; this reader
//     reads no block of HTML, so a fence line there opens one. Measured against the display read
//     (pmdoc.ReadForDisplay with DisplayLatest): "<details>\n```\nx\n```\n</details>" draws one
//     HTML node of the whole body and no code, where this reader answers a fenced code block from
//     the first fence line through the second, [10, 20); and "<!-- note\n```\n-->\n\nprose" draws
//     an HTML node of its first three lines and a paragraph `prose`, where this reader answers a
//     fenced code block that nothing closes, from the fence line to the end of the body, [10, 24),
//     `-->` and `prose` in it. So a reference written in those lines names nobody
//     (Located.InCode) where the display read draws no code at all. Every parser reads those lines
//     alike, and it stays unread because the block of HTML around it is; pmdoc.SearchSnippet, which
//     cuts a body at these ranges, holds its answer to the places the display read itself draws
//     code at instead.
//   - Tab stops a container's marker splits. A tab is measured to the next four-column stop, but
//     one straddling a container's own content column is taken whole by that container, so a tab
//     after a list marker is the item's indentation rather than indented code inside it. All
//     four readers answer alike on the body measured; the shapes where they part are unmeasured.
//   - A code span crossing a construct only a real parse resolves. The paragraph a table's rows
//     or a block of HTML ends carries on for this reader, so a run opened before one can be
//     closed by a run after it.
func codeRanges(body string) []codeRange {
	blocks, breaks, quoted := codeBlocks(body)
	html := newHTMLReader(body, quoted)
	if len(blocks) == 0 {
		return appendCodeSpans(nil, &html, 0, len(body), breaks)
	}
	ranges := make([]codeRange, 0, 2*len(blocks)+1)
	at := 0
	for _, block := range blocks {
		ranges = appendCodeSpans(ranges, &html, at, block.start, breaks)
		block.block = true
		ranges = append(ranges, block)
		at = block.end
	}
	return appendCodeSpans(ranges, &html, at, len(body), breaks)
}

// CodeRange is one code context of a body, the half-open byte range [Start, End) codeRanges
// reads (see there for what it reads and what it deliberately does not). Block is true for a
// fenced or an indented code block, which runs from the first byte of its opening line,
// containers' markers included, to the end of its last line, and false for a code span.
type CodeRange struct {
	Start int
	End   int
	Block bool
}

// CodeRanges is every code context of body, in order and never overlapping, each telling a block
// from a span: what a reader outside this package needs to cut a body without cutting into its
// code, which a search snippet does (pmdoc.SearchSnippet). It is codeRanges' own answer, each
// range's kind included, so a reference this package reads as written in code is in code for that
// reader too.
func CodeRanges(body string) []CodeRange {
	ranges := codeRanges(body)
	exported := make([]CodeRange, len(ranges))
	for index, candidate := range ranges {
		exported[index] = CodeRange{Start: candidate.start, End: candidate.end, Block: candidate.block}
	}
	return exported
}

// inCode reports whether the byte at offset is inside one of ranges, which codeRanges wrote in
// order: the reference whose first character it is was written in a code context.
func inCode(ranges []codeRange, offset int) bool {
	_, found := slices.BinarySearchFunc(ranges, offset, func(candidate codeRange, offset int) int {
		switch {
		case candidate.end <= offset:
			return -1
		case candidate.start > offset:
			return 1
		}
		return 0
	})
	return found
}

// codeBlocks is the fenced and indented code blocks of body, in order, each from the first byte
// of its opening line to the end of its last line, the offsets where a paragraph ends, in order
// too, and the lines that carry a paragraph on behind a block quote's marker: all three are read
// in the one walk of the body's lines. The walk holds the containers open at the line (stack),
// whether the line before it was a paragraph's - which is what an indented line needs not to be
// to open a block of its own - and the code block the line stands in, if any. A block's range
// runs from the start of its opening line, containers' markers included, since nothing of a line
// before the code is a reference. A break is the start of a line that ends the paragraph above
// it, which is where a code span's search for its closing run ends too (appendCodeSpans).
func codeBlocks(body string) (blocks []codeRange, breaks []int, quoted []quotedLine) {
	var stack []container
	paragraph := false
	leaf := noLeaf
	start, last := 0, 0
	var fenceChar byte
	fenceWidth := 0

	for at := 0; at < len(body); {
		end, next := lineBounds(body, at)
		matched, content, col := matchContainers(body, at, end, stack)
		indent, column := indentEnd(body, content, end, col)

		switch leaf {
		case fencedLeaf:
			if matched == len(stack) {
				if column-col <= 3 && closesFence(body, indent, end, fenceChar, fenceWidth) {
					blocks = append(blocks, codeRange{start: start, end: next})
					leaf = noLeaf
				}
				at = next
				continue
			}
			// The line left the containers the fence opened in, and no code block is carried on
			// by a line that leaves them: the block ends with the line before this one, which is
			// then read as any other.
			blocks = append(blocks, codeRange{start: start, end: at})
			leaf = noLeaf
		case indentedLeaf:
			if matched == len(stack) {
				if indent >= end {
					// A blank line holds the block open; the blanks trailing it are not its own,
					// so last stays where the last indented line ended.
					at = next
					continue
				}
				if column-col >= 4 {
					last, at = next, next
					continue
				}
			}
			blocks = append(blocks, codeRange{start: start, end: last})
			leaf = noLeaf
		}

		// The containers this line opens of its own, each inside the last: its content is what
		// is left after them. around is how many blocks the renderer counts around the next of
		// them (maxBlockNesting): at first the count of the innermost container the line
		// carried, then that of the last one it opened.
		depth := matched
		around := 0
		if matched > 0 {
			around = stack[matched-1].nest
		}
		thematic := false
		setext := false
		for indent < end && column-col <= 3 {
			if paragraph && depth == matched && matched == len(stack) &&
				isSetextUnderline(body, indent, end) {
				// A run of `=` or `-` under the paragraph it closes, read only where the line
				// carried every container that paragraph stands in and opened none of its own:
				// a line that left those containers is a lazy continuation of the paragraph,
				// which CommonMark never reads as an underline.
				setext = true
				break
			}
			if body[indent] == '>' {
				if around+1 > maxBlockNesting {
					break
				}
				around++
				stack = append(stack[:depth], container{quote: true, nest: around})
				depth++
				content, col = quoteContent(body, indent, end, column)
				paragraph = false
				indent, column = indentEnd(body, content, end, col)
				continue
			}
			if isThematicBreak(body, indent, end) {
				thematic = true
				break
			}
			if past, ok := footnoteDefinition(body, indent, end); ok {
				// A footnote definition is a container whose content stands four columns past
				// where its own container's content begins - not four past the marker, which a
				// definition indented one to three spaces would put too far right, reading its
				// note's lines as an indented code block. So the indented lines under it are
				// the note's own text: a party written there is named to every reader of the
				// record, and every parser measured reads those lines as prose.
				// The renderer counts no block for it, so a container opened inside it on a
				// later line counts from the one around it, and one opened after it on this line
				// counts from 0 (maxBlockNesting).
				note := container{content: col + 4}
				if depth > 0 {
					note.nest = stack[depth-1].nest
				}
				stack = append(stack[:depth], note)
				around = 0
				depth++
				content, col = past, column+(past-indent)
				paragraph = false
				indent, column = indentEnd(body, content, end, col)
				continue
			}
			// CommonMark holds an empty item's marker and an ordered one that does not count
			// from 1 back only where the paragraph is the open tip: a line that left a
			// container the paragraph stands in starts the next item instead, so item 2 of a
			// numbered list ends item 1's paragraph as a bullet does.
			itemContent, itemColumn, itemIndent, listType, ok := listMarker(
				body, indent, end, column, paragraph && matched == len(stack),
			)
			if !ok {
				break
			}
			// A later item of the list open at this depth, on a line that carried every
			// container around that list, goes on in it where its first item stood, and the
			// renderer never refuses it; any other item opens a list of its own, which past the
			// bound opens nothing and leaves its marker as the line's own text.
			nest := around + 2
			if depth == matched && depth < len(stack) && stack[depth].listType == listType {
				nest = stack[depth].nest
			} else if nest > maxBlockNesting {
				break
			}
			around = nest
			stack = append(stack[:depth], container{content: itemIndent, listType: listType, nest: nest})
			depth++
			content, col = itemContent, itemColumn
			paragraph = false
			indent, column = indentEnd(body, content, end, col)
		}

		ends := depth > matched
		heading := false
		prose := false
		switch {
		case setext:
			// The underline the loop above read: it ends the paragraph it closes, and the break
			// on the line under it leaves the heading's own text to itself, as an ATX heading's
			// does. An indented line under it therefore opens a code block, which is what every
			// parser measured reads there.
			ends, heading = true, true
		case indent >= end || thematic:
			ends = true
		case column-col >= 4 && !paragraph:
			leaf, start, last = indentedLeaf, at, next
		case column-col <= 3:
			char, width, ok := fenceOpener(body, indent, end)
			switch {
			case ok:
				leaf, start, fenceChar, fenceWidth = fencedLeaf, at, char, width
			case isATXHeading(body, indent, end):
				// An ATX heading is no paragraph's line and opens none: it ends the paragraph
				// above it, and a break on the line under it leaves the heading's own text to
				// itself, where a span of its own may stand.
				ends, heading = true, true
			default:
				prose = true
			}
		default:
			prose = true
		}
		if ends {
			breaks = append(breaks, at)
		}
		if heading {
			breaks = append(breaks, next)
		}
		if prose && paragraph && depth == matched && strings.IndexByte(body[at:content], '>') >= 0 {
			// A line carrying on the paragraph above it behind a quote's marker: the paragraph's
			// text resumes past the markers, which inline raw HTML crossing into this line skips.
			quoted = append(quoted, quotedLine{start: at, text: content})
		}
		// A line that carries none of the containers it stands in, opens nothing and continues
		// the paragraph above it is that paragraph's own text: the containers stay open for the
		// lines after it. Every other line closes the ones it does not carry.
		if !prose || !paragraph || depth > matched {
			stack = stack[:depth]
		}
		paragraph = prose
		at = next
	}

	switch leaf {
	case fencedLeaf:
		blocks = append(blocks, codeRange{start: start, end: len(body)})
	case indentedLeaf:
		blocks = append(blocks, codeRange{start: start, end: last})
	}
	return blocks, breaks, quoted
}

// matchContainers reads the line [at, end) through the containers of stack: how many of them, in
// order, hold the line, where the content of the innermost of those begins and the column there.
// A block quote holds a line carrying its `>` under four columns of indentation, the marker and
// one space or tab after it belonging to the quote; a list item holds a line indented to the
// item's content column, and a blank line, which no block quote holds.
func matchContainers(body string, at, end int, stack []container) (matched, content, col int) {
	content = at
	for matched < len(stack) {
		if stack[matched].quote {
			marker, column := indentEnd(body, content, end, col)
			if marker >= end || column-col > 3 || body[marker] != '>' {
				return
			}
			content, col = quoteContent(body, marker, end, column)
			matched++
			continue
		}
		if isBlank(body, content, end) {
			matched++
			continue
		}
		past, column := indentTo(body, content, end, col, stack[matched].content)
		if column < stack[matched].content {
			return
		}
		content, col = past, column
		matched++
	}
	return
}

func quoteContent(body string, marker, end, col int) (int, int) {
	past, column := marker+1, col+1
	if past < end {
		switch body[past] {
		case ' ':
			return past + 1, column + 1
		case '\t':
			return past + 1, column + tabWidth - column%tabWidth
		}
	}
	return past, column
}

// listMarker reads the list item marker standing at marker, the first character of a line's own
// content, in column col: a `-`, `+` or `*`, or one to nine digits and a `.` or `)`, followed by
// a space, a tab or the end of the line. It is where the item's content begins on this line, the
// column there, the column the item's content is indented to, which the lines under it carry to
// stay inside it, and the marker's type (container.listType). Five columns or more of spaces
// after the marker are indented code inside the item, so the item takes one of them and leaves
// the rest. A marker that cannot interrupt a paragraph opens nothing while one is open: an empty
// item's, and an ordered one that does not count from 1.
func listMarker(body string, marker, end, col int, paragraph bool) (content, column, indent int, listType byte, ok bool) {
	past := marker
	switch body[marker] {
	case '-', '+', '*':
		past++
	default:
		digits := past
		for past < end && body[past] >= '0' && body[past] <= '9' {
			past++
		}
		if past == digits || past-digits > 9 || past >= end || (body[past] != '.' && body[past] != ')') {
			return 0, 0, 0, 0, false
		}
		if paragraph && (past-digits != 1 || body[digits] != '1') {
			return 0, 0, 0, 0, false
		}
		past++
	}
	listType = body[past-1]
	width := col + past - marker
	spaces, spacesColumn := indentEnd(body, past, end, width)
	if spaces >= end {
		if paragraph {
			return 0, 0, 0, 0, false
		}
		return past, width, width + 1, listType, true
	}
	if spaces == past {
		return 0, 0, 0, 0, false
	}
	if spacesColumn-width > 4 && body[past] == ' ' {
		return past + 1, width + 1, width + 1, listType, true
	}
	return spaces, spacesColumn, spacesColumn, listType, true
}

// isThematicBreak reports whether the content of a line at from is a thematic break: three or
// more of `-`, `_` or `*`, all the same one, and nothing else but spaces and tabs. It opens no
// list item and no paragraph, so an indented line right under one opens a code block, as
// CommonMark opens one there.
func isThematicBreak(body string, from, end int) bool {
	char := body[from]
	if char != '-' && char != '_' && char != '*' {
		return false
	}
	count := 0
	for at := from; at < end; at++ {
		switch body[at] {
		case char:
			count++
		case ' ', '\t':
		default:
			return false
		}
	}
	return count >= 3
}

// isATXHeading reports whether the content of a line at from, past its containers and its own
// indentation, is an ATX heading: one to six `#` and then a space, a tab or the end of the line.
// It is no paragraph's line and opens none, so it ends the paragraph above it and an indented
// line right under it opens a code block, as CommonMark opens one there.
func isATXHeading(body string, from, end int) bool {
	at := from
	for at < end && body[at] == '#' {
		at++
	}
	if at == from || at-from > 6 {
		return false
	}
	return at >= end || body[at] == ' ' || body[at] == '\t'
}

// isSetextUnderline answers whether the line beginning at from, past its indentation, is a run
// of `=` or a run of `-` and nothing else but trailing spaces and tabs. Such a line is the
// underline of the paragraph it closes, and a run of one or two `-` is one as much as the three
// that would otherwise be a thematic break.
//
// Being an underline is not this line's own property: its caller reads it only where a
// paragraph is open, where the line carried every container that paragraph stands in, and where
// it opened none of its own, since a line that left those containers is a lazy continuation of
// the paragraph and never an underline (CommonMark, example 93).
func isSetextUnderline(body string, from, end int) bool {
	if from >= end || (body[from] != '=' && body[from] != '-') {
		return false
	}
	at := from
	for at < end && body[at] == body[from] {
		at++
	}
	return isBlank(body, at, end)
}

func footnoteDefinition(body string, from, end int) (int, bool) {
	if from+1 >= end || body[from] != '[' || body[from+1] != '^' {
		return from, false
	}
	at := from + 2
	for at < end && body[at] != ']' {
		char := body[at]
		if char == '[' || char == ' ' || char == '\t' {
			return from, false
		}
		at++
	}
	if at >= end || at == from+2 || at+1 >= end || body[at+1] != ':' {
		return from, false
	}
	at += 2
	if at < end && (body[at] == ' ' || body[at] == '\t') {
		at++
	}
	return at, true
}

func indentEnd(body string, at, end, col int) (int, int) {
	for at < end {
		switch body[at] {
		case ' ':
			col++
		case '\t':
			col += tabWidth - col%tabWidth
		default:
			return at, col
		}
		at++
	}
	return at, col
}

func indentTo(body string, at, end, col, want int) (int, int) {
	for at < end && col < want {
		switch body[at] {
		case ' ':
			col++
		case '\t':
			col += tabWidth - col%tabWidth
		default:
			return at, col
		}
		at++
	}
	return at, col
}

// appendCodeSpans appends the code spans of body[from:to] to spans, in order, each read inside
// the paragraph that holds it: the search for a span's closing run ends where that paragraph
// ends, at the first of breaks past where the search began, which codeBlocks writes one of for
// every line that ends a paragraph, so an unmatched backtick mutes nothing written past its own
// paragraph. The dashboard's appendCodeSpans reads the same rule
// (`packages/dispatch/web/src/features/refs/code-ranges.ts`).
func appendCodeSpans(spans []codeRange, html *htmlReader, from, to int, breaks []int) []codeRange {
	// A break on from itself cuts nothing, the paragraph starting there.
	index, _ := slices.BinarySearch(breaks, from+1)
	start := from
	for ; index < len(breaks) && breaks[index] < to; index++ {
		spans = appendParagraphSpans(spans, html, start, breaks[index])
		start = breaks[index]
	}
	return appendParagraphSpans(spans, html, start, to)
}

// appendParagraphSpans appends the code spans of [from, to), a stretch of the body no paragraph
// break cuts: the run of backticks at a span's start is closed by the next run of exactly that
// length, a longer run being no closer, and a run with no closer is literal text that the next
// character is read on from. A backslash takes the character after it, so an escaped backtick
// opens no span; a run that closes one is read as written, as CommonMark reads a closer. A `<`
// that opens inline raw HTML or an autolink inside the stretch is read to that construct's end
// (htmlReader.constructEnd), so a backtick inside it opens nothing; one that opens neither is a
// character of the text. Whichever of a span and such a construct starts first hides the other.
func appendParagraphSpans(spans []codeRange, html *htmlReader, from, to int) []codeRange {
	body := html.body
	for at := from; at < to; {
		switch body[at] {
		case '\\':
			at += 2
			continue
		case '<':
			if end := html.constructEnd(at, to); end > at {
				at = end
			} else {
				at++
			}
			continue
		case '`':
		default:
			at++
			continue
		}
		opener := backtickRunEnd(body, at, to)
		width := opener - at
		closer := nextBacktickRun(body, opener, to, width)
		if closer < 0 {
			at = opener
			continue
		}
		spans = append(spans, codeRange{start: at, end: closer + width})
		at = closer + width
	}
	return spans
}

// backtickRunEnd is the end of the run of backticks starting at offset, within [offset, to).
func backtickRunEnd(text string, offset, to int) int {
	for offset < to && text[offset] == '`' {
		offset++
	}
	return offset
}

// nextBacktickRun is where the first run of exactly width backticks at or after from starts,
// within [from, to), or -1 when there is none: a run of any other length closes no span of that
// width, so the search carries on past it.
func nextBacktickRun(text string, from, to, width int) int {
	for at := from; at < to; {
		found := strings.IndexByte(text[at:to], '`')
		if found < 0 {
			return -1
		}
		start := at + found
		at = backtickRunEnd(text, start, to)
		if at-start == width {
			return start
		}
	}
	return -1
}

// quotedLine is a line that carries a paragraph on behind a block quote's marker: where it
// starts, and where the paragraph's text resumes on it, past the markers of the containers it
// carries (codeBlocks). A `>` between the two is a marker, no character of the paragraph, which
// is how inline raw HTML that crosses into the line reads it (htmlReader.tagSpaceEnd,
// htmlReader.isQuoteMarker).
type quotedLine struct {
	start int
	text  int
}

// The closers inline raw HTML of a kind ends at, each construct at the first of its own past its
// opener: a comment at `-->`, a processing instruction at `?>`, a CDATA section at `]]>` and a
// declaration at `>`.
const (
	commentCloser = iota
	instructionCloser
	cdataCloser
	declarationCloser
	closerKinds
)

var htmlClosers = [closerKinds]string{"-->", "?>", "]]>", ">"}

// htmlReader reads the inline raw HTML and the autolinks of a body's paragraphs, as CommonMark
// 0.31 defines them (sections 6.5 and 6.6), for the code span reader (appendParagraphSpans):
// where the construct a `<` opens ends, so that no backtick inside it opens a span. The kinds:
//
//   - An autolink: `<`, a scheme of 2 to 32 characters (an ASCII letter, then letters, digits,
//     `+`, `.` or `-`), a `:` and anything but an ASCII control character, a space, `<` or `>`;
//     or an email address - one or more of CommonMark's address characters, a `@` and labels of
//     1 to 63 letters, digits or `-` neither starting nor ending in `-`, joined by `.` - then
//     `>`. It is asked first: a `<` that opens one opens no raw HTML.
//   - An open tag: `<`, a name (an ASCII letter, then letters, digits or `-`), attributes each
//     set off by space - a name (a letter, `_` or `:`, then letters, digits, `_`, `.`, `:` or
//     `-`) and, optionally, `=` and a value: one quoted by `"` or `'` holding anything but its
//     quote, or an unquoted one holding no space, tab, line ending, `"`, `'`, `=`, `<`, `>` or
//     backtick - then optional space, an optional `/` and `>`.
//   - A closing tag: `</`, a name, optional space and `>`.
//   - A comment: `<!--` to the first `-->` past `<!`, so `<!-->` and `<!--->` are whole ones; a
//     processing instruction, `<?` to the first `?>` past it; a declaration, `<!` and an ASCII
//     letter to the first `>`; a CDATA section, `<![CDATA[` to the first `]]>` past it.
//
// Space in a tag is spaces, tabs and line endings. A construct may cross lines of its paragraph,
// and one that does not end inside that paragraph is none, its `<` being text. A paragraph's
// later line inside a block quote carries the quote's `>` before its text (quotedLine), which
// is no character of the construct: a tag's space goes on past it, and a declaration does not
// end at it. No closer of more than one character can end at such a marker, since only spaces
// and other markers stand before it on its line, and each of those closers has a `-`, `?` or `]`
// before its `>`.
//
// Measured against goldmark as the display read runs it (pmdoc.ReadForDisplay), micromark 4.0.2
// and the browser editor's parse (`proof.parseMarkdown`): all three read each kind above as
// written here, a tag or a declaration crossing a quoted line included. The shapes measured where
// they part from CommonMark, and from one another, are these, and this reader reads CommonMark's:
// goldmark reads `<?>` as a whole processing instruction and takes a scheme of 33 characters;
// micromark ends an unquoted value at a `/` (so `<a href=x/y>` is text to it) and reads no `!` in
// an email address.
//
// Each closer is searched for at most once over any byte: a search answers every later one from
// an offset no further than what it found, and one that found none answers every later one, so
// a body of many `<!--` that no `-->` closes is read in linear time. The offsets the reader is
// asked about only grow, since the code span reader reads the body once from its start. A tag
// reads past a `<` only inside a quoted value, which ends at the next quote of its kind.
type htmlReader struct {
	body   string
	quoted []quotedLine
	// searches is each closer's last search (htmlReader.closer).
	searches [closerKinds]closerSearch
}

// closerSearch is where a search for a closer started, -1 before the first, and the offset of
// the first closer it found at or after there, -1 where the body holds none from there on.
type closerSearch struct {
	from  int
	found int
}

// newHTMLReader is a reader of body's inline raw HTML that has searched for no closer yet.
func newHTMLReader(body string, quoted []quotedLine) htmlReader {
	reader := htmlReader{body: body, quoted: quoted}
	for kind := range reader.searches {
		reader.searches[kind].from = -1
	}
	return reader
}

// constructEnd is where the autolink or the inline raw HTML the `<` at at opens ends, inside the
// paragraph that ends at to: the offset past its last byte, or -1 where the `<` opens neither.
func (r *htmlReader) constructEnd(at, to int) int {
	if end := autolinkEnd(r.body, at, to); end >= 0 {
		return end
	}
	body := r.body
	if at+2 >= to {
		return -1
	}
	switch next := body[at+1]; {
	case isASCIILetter(next):
		return r.openTagEnd(at+2, to)
	case next == '/':
		if isASCIILetter(body[at+2]) {
			return r.closingTagEnd(at+3, to)
		}
	case next == '?':
		return r.closerEnd(instructionCloser, at+2, to)
	case next == '!':
		switch rest := body[at+2 : to]; {
		case strings.HasPrefix(rest, "--"):
			// Searched from the opener's own dashes, which close `<!-->` and `<!--->`.
			return r.closerEnd(commentCloser, at+2, to)
		case strings.HasPrefix(rest, "[CDATA["):
			return r.closerEnd(cdataCloser, at+len("<![CDATA["), to)
		case isASCIILetter(rest[0]):
			return r.closerEnd(declarationCloser, at+3, to)
		}
	}
	return -1
}

// openTagEnd is where the open tag whose name's second byte stands at at ends, within [at, to),
// or -1 where no open tag ends there.
func (r *htmlReader) openTagEnd(at, to int) int {
	body := r.body
	for at < to && (isASCIIAlphanumeric(body[at]) || body[at] == '-') {
		at++
	}
	for {
		space := r.tagSpaceEnd(at, to)
		if space >= to {
			return -1
		}
		switch char := body[space]; {
		case char == '>':
			return space + 1
		case char == '/':
			if space+1 < to && body[space+1] == '>' {
				return space + 2
			}
			return -1
		case space == at || !isASCIILetter(char) && char != '_' && char != ':':
			// An attribute is set off by space from the name or the attribute before it.
			return -1
		}
		at = space + 1
		for at < to && (isASCIIAlphanumeric(body[at]) || strings.IndexByte("_.:-", body[at]) >= 0) {
			at++
		}
		equals := r.tagSpaceEnd(at, to)
		if equals >= to || body[equals] != '=' {
			// No value: what follows the name is read as the next attribute or the tag's end.
			continue
		}
		value := r.tagSpaceEnd(equals+1, to)
		if value >= to {
			return -1
		}
		switch quote := body[value]; quote {
		case '"', '\'':
			closing := strings.IndexByte(body[value+1:to], quote)
			if closing < 0 {
				return -1
			}
			at = value + 1 + closing + 1
		default:
			at = value
			for at < to && strings.IndexByte(" \t\n\r\"'=<>`", body[at]) < 0 {
				at++
			}
			if at == value {
				return -1
			}
		}
	}
}

// closingTagEnd is where the closing tag whose name's second byte stands at at ends, within
// [at, to), or -1 where no closing tag ends there.
func (r *htmlReader) closingTagEnd(at, to int) int {
	body := r.body
	for at < to && (isASCIIAlphanumeric(body[at]) || body[at] == '-') {
		at++
	}
	at = r.tagSpaceEnd(at, to)
	if at < to && body[at] == '>' {
		return at + 1
	}
	return -1
}

// tagSpaceEnd is past the spaces, tabs and line endings starting at at, within [at, to): the
// space a tag sets its name, its attributes and its `>` apart with. Past a line feed it goes on
// from where the paragraph's text resumes on the next line, so a quote's marker there is no
// character of the tag.
func (r *htmlReader) tagSpaceEnd(at, to int) int {
	for at < to {
		switch r.body[at] {
		case ' ', '\t', '\r':
			at++
		case '\n':
			at = r.lineText(at + 1)
		default:
			return at
		}
	}
	return at
}

// closerEnd is where a construct ending at the first closer of kind at or after from ends, the
// offset past that closer, or -1 where no such closer ends before to, the paragraph's end.
func (r *htmlReader) closerEnd(kind, from, to int) int {
	found := r.closer(kind, from)
	if found < 0 || found+len(htmlClosers[kind]) > to {
		return -1
	}
	return found + len(htmlClosers[kind])
}

// closer is where the first closer of kind at or after from starts in the body, -1 where there
// is none, a declaration's `>` being no quote's marker (isQuoteMarker). The last search for
// kind answers it where it started no later than from and found nothing before from: its
// answer is this one's too.
func (r *htmlReader) closer(kind, from int) int {
	search := &r.searches[kind]
	if search.from >= 0 && search.from <= from && (search.found < 0 || from <= search.found) {
		return search.found
	}
	found := -1
	for at := from; ; {
		index := strings.Index(r.body[at:], htmlClosers[kind])
		if index < 0 {
			break
		}
		if kind != declarationCloser || !r.isQuoteMarker(at+index) {
			found = at + index
			break
		}
		at += index + 1
	}
	search.from, search.found = from, found
	return found
}

// lineText is where the paragraph's text resumes on the line starting at start: past the
// containers' markers on a quoted line, at start on any other.
func (r *htmlReader) lineText(start int) int {
	index, found := slices.BinarySearchFunc(r.quoted, start, compareLineStart)
	if found {
		return r.quoted[index].text
	}
	return start
}

// isQuoteMarker reports whether the byte at offset stands before the text of a quoted line,
// among the containers' markers it carries.
func (r *htmlReader) isQuoteMarker(offset int) bool {
	index, found := slices.BinarySearchFunc(r.quoted, offset, compareLineStart)
	if !found {
		index--
	}
	return index >= 0 && offset < r.quoted[index].text
}

// compareLineStart orders a quoted line against an offset by where the line starts.
func compareLineStart(line quotedLine, offset int) int {
	return cmp.Compare(line.start, offset)
}

// autolinkEnd is where the autolink the `<` at at opens ends, within [at, to): past the `>`
// after a URI or an email address (htmlReader), or -1 where none ends there. Neither holds a
// space, a control character, `<` or `>`, so the read stops at the first of those.
func autolinkEnd(body string, at, to int) int {
	end := at + 1
	for end < to && body[end] > ' ' && body[end] != '<' && body[end] != '>' && body[end] != 0x7f {
		end++
	}
	if end >= to || body[end] != '>' {
		return -1
	}
	if address := body[at+1 : end]; isURIAutolink(address) || isEmailAutolink(address) {
		return end + 1
	}
	return -1
}

// isURIAutolink reports whether address, which holds no space, control character, `<` or `>`,
// is an autolink's URI: a scheme of 2 to 32 characters, an ASCII letter and then letters,
// digits, `+`, `.` or `-`, and a `:`.
func isURIAutolink(address string) bool {
	colon := strings.IndexByte(address, ':')
	if colon < 2 || colon > 32 || !isASCIILetter(address[0]) {
		return false
	}
	for index := 1; index < colon; index++ {
		if char := address[index]; !isASCIIAlphanumeric(char) && char != '+' && char != '.' && char != '-' {
			return false
		}
	}
	return true
}

// isEmailAutolink reports whether address is an autolink's email address: one or more ASCII
// letters, digits or ".!#$%&'*+/=?^_`{|}~-", a `@`, and labels joined by `.`, each 1 to 63
// letters, digits or `-` and neither starting nor ending in `-`.
func isEmailAutolink(address string) bool {
	at := strings.IndexByte(address, '@')
	if at < 1 {
		return false
	}
	for index := range at {
		if char := address[index]; !isASCIIAlphanumeric(char) && strings.IndexByte(".!#$%&'*+/=?^_`{|}~-", char) < 0 {
			return false
		}
	}
	for label := at + 1; ; {
		end := label
		for end < len(address) && (isASCIIAlphanumeric(address[end]) || address[end] == '-') {
			end++
		}
		if end == label || end-label > 63 || address[label] == '-' || address[end-1] == '-' {
			return false
		}
		if end == len(address) {
			return true
		}
		if address[end] != '.' {
			return false
		}
		label = end + 1
	}
}

func isASCIILetter(char byte) bool {
	return char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z'
}

func isASCIIAlphanumeric(char byte) bool {
	return isASCIILetter(char) || isDigitByte(char)
}

// lineBounds is where the line starting at offset ends, before its line ending, and where the
// next line starts (the end of the body when this is its last line). A lone `\r` is the line's
// own character.
func lineBounds(body string, offset int) (end, next int) {
	found := strings.IndexByte(body[offset:], '\n')
	if found < 0 {
		return len(body), len(body)
	}
	end = offset + found
	if end > offset && body[end-1] == '\r' {
		return end - 1, end + 1
	}
	return end, end + 1
}

func isBlank(body string, at, end int) bool {
	for ; at < end; at++ {
		if body[at] != ' ' && body[at] != '\t' {
			return false
		}
	}
	return true
}

// fenceOpener reads the opening fence of a line's content at at, past its containers and its own
// indentation, which its caller has read as under four columns: the fence's character and the
// length of its run. A backtick fence whose info string holds a backtick is no fence at all, the
// backtick being a code span's.
func fenceOpener(body string, at, end int) (char byte, width int, ok bool) {
	char = body[at]
	if char != '`' && char != '~' {
		return 0, 0, false
	}
	past := at
	for past < end && body[past] == char {
		past++
	}
	width = past - at
	if width < 3 || (char == '`' && strings.IndexByte(body[past:end], '`') >= 0) {
		return 0, 0, false
	}
	return char, width, true
}

func closesFence(body string, at, end int, char byte, width int) bool {
	past := at
	for past < end && body[past] == char {
		past++
	}
	return past-at >= width && isBlank(body, past, end)
}

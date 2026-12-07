package pmdoc

import (
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/sjawhar/envoy/internal/dispatch/text"
)

// notSpaceOrParen is the browser's `[^()\s]`, the characters a link destination the cut left
// open may hold: Go's own `\s` is the five ASCII blanks alone, so the Unicode separators
// JavaScript's `\s` holds stand beside it.
const notSpaceOrParen = `[^()\s\v\p{Zs}\x{2028}\x{2029}\x{feff}]`

var (
	cutOpenLinkDestination = regexp.MustCompile(`\[([^\[\]]*)\]\(` + notSpaceOrParen + `*$`)
	cutOpenLinkText        = regexp.MustCompile(`\[([^\[\]]*)$`)
	cutClosedLinkTail      = regexp.MustCompile(`^([^\[\]]*)\]\(` + notSpaceOrParen + `*\)`)
)

// A fragment cut out of a Markdown body: one the server cut before anybody read it, which today
// is a search hit's ts_headline snippet (the 24 words around the match), widened back to the
// source's own constructs (SearchSnippet). A cut can still land inside a mark, and the half it
// leaves renders as its characters. The balancer below drops the delimiters that CommonMark would
// have paired had the cut not happened, save where a removal would take a byte of a tag that is no
// cut link's destination or join two runs of backticks (balanceCutMarkdown), and nothing else: a
// run the parser would read as literal text anyway (`Use ** for bold`, `2 * 3`, `snake_case`) is
// the author's and stays, and nothing inside a code span or a tag (cutSpans) is ever a delimiter
// or a link's syntax. A search snippet has three fallbacks (SearchSnippet): where the balanced cut
// marks fewer matches than the cut, it is the cut as it stands; where it would draw code at a place
// its source draws none, or its tree would mark fewer of the headline's matches than the whole
// hit's, it is the run of the source's top-level blocks that holds the cut, and the whole source
// where that run would too; and a headline found nowhere in its source is read alone, as it stands
// where its balanced text marks fewer matches, draws code where it draws none or its tree marks
// fewer matches.
//
// This began as the port of the browser's own balancer, which the palette ran on a snippet
// before the server read one. That reading is gone from the browser with the rest of its
// markdown parsing (the server sends the snippet's tree now), so this is the one balancer left
// and the shapes it must hold are the ones fragment_test.go pins. The browser's markdownHead
// was never ported, since nothing on the server cuts a body's head.

// SearchSnippetWords is how many words ts_headline's window holds (headlineOptions in
// internal/dispatch/api/search.go: MaxWords=24). A source of no more words than that is one the
// window held whole, so its snippet is the whole source; and a headline SearchSnippet cannot find
// in its source is read as a cut only when it is that wide.
const SearchSnippetWords = 24

// searchSnippetLink is an inline link `[text](dest)` written on one line, its text holding no
// bracket: the link balanceCutMarkdown's three patterns mend when a cut lands inside one, so a
// snippet widened past every such link leaves the balancer no link of that shape to mend.
var searchSnippetLink = regexp.MustCompile(`\[[^\[\]\n]*\]\(` + notSpaceOrParen + `*\)`)

// SearchSnippet is the Markdown to read for a search hit: headline, the text ts_headline answered
// with the start and stop sentinels around what the query matched, set back into source, the
// text ts_headline read, and widened to the constructs of source it cut into. start and stop are
// each one character of the private-use area U+E000 to U+F8FF, and source holds neither: the
// search passes the row's pair where it is free (searchSentinelLateralSQL in
// internal/dispatch/api/search.go), and no source where it is not (scanSearchRows there), so no
// character of source is read as a match. The sentinels stay in the answer for the display read
// and the HTML snippet to mark. mode is the mode the hit's snippet is read for display in
// (DisplaySnippetJSON), the mode of the text it was cut from (texttrees.ModeOfKind), and so the
// mode SearchSnippet reads where an answer and its source draw code in: the check reads the tree
// the reader is shown.
//
// The source is read because the headline alone does not say what its words are. ts_headline
// chooses a window of words and drops the punctuation it does not count as words, so the cut
// lands inside a construct, and the cut text reads as something the stored text never wrote
// (measured on PostgreSQL 18 with headlineOptions). "Run `CORE-1` locally", searched
// for CORE-1, comes back as "CORE-1` locally": the opening backtick is lost, so code reads as
// prose and the key as a reference. "See [the gyroscope](dispatch://CORE-1) now", searched for
// CORE-1 too, comes back as "gyroscope](dispatch://CORE-1", a link's broken tail. "Ask
// dispatch://person/alice first", searched for first, comes back as "person/alice first", an
// address without its scheme. And "The release is blocked on CORE-99 until it lands" comes back
// without its first word, so a headline is rarely the whole body even when the body is short.
//
// So the headline is found in the source, and the range [from, to) it stands at is widened until
// nothing moves: to whitespace-delimited token edges, and over every code span, every inline link
// and every tag the text-search parser reads (headlineTags) it starts or ends strictly inside.
// ts_headline writes a tag as a space and starts and ends its window at a word, so
// `<a href="https://x.example/a">zqai</a>` with short words before it, searched for zqai, comes
// back from zqai on, and the token zqai stands in starts inside the tag: the cut takes the tag
// whole and shows it as written, never from its `href=` on. A source of no more than
// SearchSnippetWords words is the whole source, since ts_headline's window held it all and what
// it left out is the edge words it trims. A headline that starts inside what text.CodeRanges reads
// as a fenced or indented code block is answered as the whole lines it stands on
// (snippetLineStart, snippetLineEnd). Where they start below the block's first line and the
// source's display read opens a fenced block on that line (displayPlaces.opensFenceOn), the line
// is put in front of them, so they read as that block's code where they need none of the
// containers the cut leaves out; an indented block's first line is code of its own, whatever it
// holds, and is never put in front. The balancer never runs there, since it would take characters
// out of code. Any other cut is balanced (balanceCutMarkdown).
//
// The cut widened as above never starts or ends inside a tag. The whole lines of a code block are
// not widened, and neither is the run of top-level blocks an answer falls back to (below), so
// either can start or end inside a tag the text-search parser reads: in an indented block,
// `    x <a\n    href="y"> zqai`, searched for zqai, is answered as its second line, which starts
// inside the tag `<a\n    href="y">`. Neither takes a byte out, so the part of a tag either holds
// stands as the source writes it.
//
// Balancing never takes a match out. Where the balanced cut holds fewer start sentinels or fewer
// stop sentinels than the cut (marksFewer), the answer is the cut as it stands, decided with no
// read. The text-search parser reads a word after a `#` or a backtick as a word of its own, so
// ts_headline can mark a word inside a link's destination and end its headline there: "see
// [docs](a.md#zqai", searched for zqai, comes back with zqai marked at its end, and the mend of
// that cut link to its words would drop the destination, and the match with it
// (TestASearchSnippetKeepsAMatchACutLinksDestinationHolds). The sentinels are counted, not read.
//
// An answer draws code only where its source draws code, byte for byte. The answer is read as a
// reader is shown it, its sentinels in, by the display read's own driver in mode, the mode the
// hit's snippet is read in, which says where it draws code (readDisplayPlaces): the bytes the
// text of a code span or a code block is written from, and no byte the read leaves out
// of that text, as the backslash of a table cell's `\|` or the indentation a list item's lines
// open with; and apart from them, each fenced block's opening line, which draws a code block but
// none of whose text, its info string among it, the read draws as code. Each byte it draws as code
// is mapped to the byte of the source it is (sourcePiece): the balancer reports the bytes it
// keeps, the fence line put in front of a code block's lines is that block's opening line, and a
// sentinel is no byte of the source and maps to none. The source is read as the whole hit would
// be shown, with the headline and its sentinels set back in it, and what that read draws is mapped
// to the source's own bytes the same way, so that a construct a sentinel breaks, as one before a
// URL's scheme keeps it from being a link, reads alike in the answer and the source: every answer
// that marks the match reads it so, and no fallback could draw it otherwise. Where a byte of code
// text the answer draws maps to one the source's read draws no code text at, or a byte the answer
// leaves out of the middle of a code text maps to one that read draws as code (skipsCode), as a
// table cell's `\|` does where the source holds the table in a fenced block, or a fence line it
// opens maps to one where that read draws neither code text nor a fence line
// (displayPlaces.drawsOutside), or the bytes of one code range map to the source with bytes
// between them taken out, or two bytes of one code text on either side of bytes the answer's read
// leaves out of it map to the source with bytes between them that the source's read does not
// leave out of a code text, so that the answer joins what the source draws apart
// (drawsCodeOutside), or the balancer took out a byte the source's read draws as code (takenFrom),
// so that a code text of the answer is shorter than the source's, the answer is the run of the
// source's top-level blocks that holds the cut, from the start of the block holding its first byte
// to the end of the block holding its last, with the headline set back in it and nothing taken out
// (displayPlaces.run). The run is read once to confirm that it draws code only where the source
// does, and where it does not, the answer is the whole source.
//
// An answer's tree marks as many of the headline's matches as the whole hit's tree marks. The
// display read that says where a text draws code counts the matches of the tree a reader is shown
// too, after the mode's steps, with the walk that marks them for DisplaySnippetJSON
// (highlightSnippet): the start sentinels it cuts a text node or an html node's value at. Where
// the answer's tree marks fewer than the whole hit's, the answer falls back as for drawn code: the
// run, which must draw code only where the source does and mark as many matches as the whole hit,
// else the whole source. A cut can lose a mark so because it reads alone what the source reads in
// its line: in a body the line `To <!--zqai <b>bold</b>`, searched for zqai, comes back from zqai
// on, and the cut, widened to `<!--zqai`, opens a block of HTML of which a body shows nothing,
// where the source's line is a paragraph whose `<!--` closes nothing and is text. The tree marks
// no attribute, so a match inside one, such as a fenced block's info string, a link's address or
// an image's alt text, is one the whole hit's tree marks none of, and so, in a body, is a match
// inside an HTML comment, since a body draws no comment: such a match asks nothing of the answer.
//
// A numeric character reference that names a private-use character can make the snippet the
// whole source.
//
// The cut can draw code where the source draws none because it reads alone what the source reads
// in its line or its block: a code span after a comment that starts the line is the text of a
// block of HTML in the source and code in the cut; three backticks in the middle of a line are
// text there and open a fenced code block where the cut starts with them; a backtick inside a
// comment is none to the display read, which pairs the two after it otherwise than the cut does;
// a comment that starts a line runs its block of HTML over blank lines to the line that holds its
// `-->`, so a paragraph under it is that block's text in the source and a paragraph of its own in
// the cut; and a fence line inside a block of HTML opens a code block to text.CodeRanges and none
// to the display read (TestASearchSnippetDrawsNoCodeBlockAFenceInsideHTMLDoesNotOpen). A removal
// the balancer makes can too: "```a`" without its last backtick opens a fenced code block, and a
// removal inside what the display read draws as code, a line of a fenced block the cut ends in or
// a code span it pairs otherwise than cutSpans does, takes a byte out of that code.
//
// A hit is read three times at most, each read one display parse of a text no longer than the
// source with the headline set back: the source so, before the answer where a cut inside a code
// block starts below the block's first line, and else where the answer draws some code or its tree
// marks fewer matches than the headline holds start sentinels; the answer; and the run, where the
// answer draws code where the source draws none or marks fewer matches than the source. A source
// of no more than SearchSnippetWords words, a cut widened to the whole source and the whole source
// answered for a run that fails are read for nothing. A headline found nowhere in its source is
// read alone, whole when it is shorter than the window, and balanced when it is the window wide,
// with the same rule and the headline as its own source: where the balanced headline marks fewer
// matches, or draws code where the headline draws none, or its tree marks fewer matches than the
// headline's, the answer is the headline as it stands, so it is read twice at most.
//
// The headline is found by the text ts_headline writes for the source: the source's own, but for
// each tag its parser reads, which it writes as one space (placeTaggedHeadline), so
// "zqai <img src=x> kept", which comes back as "zqai   kept" for zqai, is set back with its tag.
// No headline holds a byte of a tag, so where the first place the source holds the headline's text
// takes a byte of one, as it does where a comment holds a copy of the words after it, that is no
// place ts_headline read it at, and the headline is found in the text ts_headline writes then too.
func SearchSnippet(headline, source, start, stop string, mode DisplayMode) string {
	return searchSnippet(headline, source, start, stop, func(markdown string) displayPlaces {
		return readDisplayPlaces(markdown, mode, start, stop)
	})
}

// searchSnippet is SearchSnippet with read for its display reads, which a test counts.
func searchSnippet(headline, source, start, stop string, read func(markdown string) displayPlaces) string {
	plain := strings.NewReplacer(start, "", stop, "").Replace(headline)
	// tags is every tag the text-search parser reads in source, read once and only where the source
	// holds a `<`, which opens every tag: for the place of the headline and the widening of its cut.
	var tags []headlineTag
	if strings.IndexByte(source, '<') >= 0 {
		tags = headlineTags(source)
	}
	at := -1
	if plain != "" {
		at = strings.Index(source, plain)
	}
	end := at + len(plain)
	if at >= 0 && slices.ContainsFunc(tags, func(tag headlineTag) bool { return takesTag(tag, at, end) }) {
		at = -1
	}
	if at < 0 {
		if placed, from, to, ok := placeTaggedHeadline(headline, plain, source, tags, start, stop); ok {
			headline, at, end = placed, from, to
		}
	}
	// marks is how many matches the headline marks, each a start sentinel: an answer that draws no
	// code and whose tree marks at least as many skips the whole-hit read.
	marks := 0
	if start != "" {
		marks = strings.Count(headline, start)
	}
	if at < 0 {
		// A fallback for a source ts_headline did not read verbatim: with nothing to set the
		// headline back into, it is read alone, whole when it is shorter than the window and
		// balanced as a cut when it is the window wide, but where the balanced headline marks
		// fewer matches, or draws code where the headline, its own source here, draws none, or its
		// tree marks fewer matches than the headline's.
		if countWords(headline) < SearchSnippetWords {
			return headline
		}
		balanced, kept := balanceCutMarkdown(headline)
		if balanced == headline || marksFewer(balanced, headline, start, stop) {
			return headline
		}
		if drawn := read(balanced); drawn.drawsCode() || drawn.marks < marks {
			if held := read(headline); drawn.marks < held.marks || held.drawsOutside(drawn, kept, takenFrom(kept, len(headline))) {
				return headline
			}
		}
		return balanced
	}
	if countWords(source) <= SearchSnippetWords {
		return source[:at] + headline + source[end:]
	}
	setBack := headlineSetBack{headline: headline, start: start, stop: stop, at: at, end: end}
	code := text.CodeRanges(source)
	// whole is the whole hit, the headline set back in source, and held where its display read
	// draws code, as places of source, and how many matches its tree marks. readWhole reads them
	// once: in the code-block branch where the cut starts below its block's first line, and else
	// where the answer draws some code or its tree marks fewer matches than the headline. whole is
	// empty until then and never after, since the headline is not.
	var whole string
	var held displayPlaces
	readWhole := func() {
		if whole == "" {
			whole = source[:at] + headline + source[end:]
			held = read(whole).in(setBack.pieces(nil, 0, 0, len(source)))
		}
	}
	// answer is the snippet the hit answers, unless it draws code where source draws none or its
	// tree marks fewer matches than the whole hit's; pieces maps it into source; taken is what the
	// balancer took out of source; and [from, to) is the range of source it is cut from.
	var answer string
	var pieces []sourcePiece
	var taken []textRange
	var from, to int
	if block, ok := codeBlockHolding(code, at); ok {
		from, to = snippetLineStart(source, at), snippetLineEnd(source, end)
		fence := ""
		if from > block.Start {
			// The block's first line is put in front where the source's display read opens a
			// fenced block on it, with its own line ending, a line feed, a CR LF or a lone carriage
			// return, as the source has them: an indented block's first line is code of its own,
			// whatever it holds, and a line text.CodeRanges reads as a fence opens none to the
			// display read inside a block of HTML.
			readWhole()
			if openerEnd := snippetLineEnd(source, block.Start); held.opensFenceOn(block.Start, openerEnd) {
				if strings.HasPrefix(source[openerEnd:], "\r\n") {
					openerEnd++
				}
				fence = source[block.Start : openerEnd+1]
				pieces = appendPiece(pieces, 0, len(fence), block.Start)
			}
		}
		answer, pieces = fence+source[from:at]+headline+source[end:to], setBack.pieces(pieces, len(fence), from, to)
	} else {
		from, to = widenSnippet(source, at, end, code, tags)
		snippet := source[from:at] + headline + source[end:to]
		if from == 0 && to == len(source) {
			return snippet
		}
		answer, pieces = snippet, setBack.pieces(nil, 0, from, to)
		if balanced, kept := balanceCutMarkdown(snippet); balanced != snippet && !marksFewer(balanced, snippet, start, stop) {
			answer, taken = balanced, sourceRanges(takenFrom(kept, len(snippet)), pieces)
			pieces = composedPieces(kept, pieces)
		}
	}
	// The three reads: the source, before the answer where the code-block branch reads it and
	// else where the answer draws some code or marks fewer matches than the headline; the answer;
	// and the run, where the answer draws code where the source draws none or marks fewer matches
	// than the source.
	drawn := read(answer)
	if !drawn.drawsCode() && drawn.marks >= marks {
		return answer
	}
	readWhole()
	if drawn.marks >= held.marks && !held.drawsOutside(drawn, pieces, taken) {
		return answer
	}
	if from, to = held.run(source, from, to); from > 0 || to < len(source) {
		run := source[from:at] + headline + source[end:to]
		if ran := read(run); ran.marks >= held.marks && !held.drawsOutside(ran, setBack.pieces(nil, 0, from, to), nil) {
			return run
		}
	}
	return whole
}

// headlineSetBack is a headline set back into its source in place of source[at:end]: the headline
// is source[at:end] with the sentinels start and stop in it.
type headlineSetBack struct {
	headline, start, stop string
	at, end               int
}

// pieces maps text, which is source[from:at], the headline and source[end:to] in that order from
// its byte offset on, into source, after pieces.
func (setBack headlineSetBack) pieces(pieces []sourcePiece, offset, from, to int) []sourcePiece {
	pieces = appendPiece(pieces, offset, offset+setBack.at-from, from)
	pieces = appendUnmarkedPieces(pieces, offset+setBack.at-from, setBack.headline, setBack.at, setBack.start, setBack.stop)
	offset += setBack.at - from + len(setBack.headline)
	return appendPiece(pieces, offset, offset+to-setBack.end, setBack.end)
}

// widenSnippet widens [from, to) within source until nothing moves: to the edges of the
// whitespace-delimited tokens it cuts, and over every code span (a range of code that is no
// block), every inline link (searchSnippetLink) and every tag of tags, the tags the text-search
// parser reads in source (headlineTags), that holds from or to strictly inside it. A span, a link
// or a tag may hold whitespace of its own, and the token past its edge may start another, so the
// steps repeat until one pass moves neither edge. So the range it answers never starts or ends
// inside a tag of tags: in `<a href="x">zqai`, the token zqai stands in starts at `href=`, inside
// the tag, and the range takes the tag whole.
func widenSnippet(source string, from, to int, code []text.CodeRange, tags []headlineTag) (int, int) {
	links := searchSnippetLink.FindAllStringIndex(source, -1)
	for {
		moved := false
		for from > 0 && !snippetSpace(source[from-1]) {
			from--
			moved = true
		}
		for to < len(source) && !snippetSpace(source[to]) {
			to++
			moved = true
		}
		widen := func(start, end int) {
			if start < from && from < end {
				from, moved = start, true
			}
			if start < to && to < end {
				to, moved = end, true
			}
		}
		for _, span := range code {
			if !span.Block {
				widen(span.Start, span.End)
			}
		}
		for _, link := range links {
			widen(link[0], link[1])
		}
		for _, tag := range tags {
			widen(tag.start, tag.end)
		}
		if !moved {
			return from, to
		}
	}
}

// snippetSpace reports whether a byte of the source separates two tokens. Every byte of a
// multi-byte character is above ASCII, so the token edges widenSnippet moves to never split one.
func snippetSpace(char byte) bool {
	switch char {
	case ' ', '\t', '\n', '\v', '\f', '\r':
		return true
	}
	return false
}

func codeBlockHolding(code []text.CodeRange, offset int) (text.CodeRange, bool) {
	for _, candidate := range code {
		if candidate.Start > offset {
			break
		}
		if candidate.Block && offset < candidate.End {
			return candidate, true
		}
	}
	return text.CodeRange{}, false
}

// snippetLineStart is where the line holding offset starts, after the line ending before it, or
// the start of source, a line ending where snippetLineEnd reads one.
func snippetLineStart(source string, offset int) int {
	return strings.LastIndexAny(source[:offset], "\r\n") + 1
}

// snippetLineEnd is where the line holding offset ends, before its line ending, or the end of
// source. A line ends where LineFeeds ends one, at a CR LF, a line feed or a lone carriage return.
func snippetLineEnd(source string, offset int) int {
	if next := strings.IndexAny(source[offset:], "\r\n"); next >= 0 {
		return offset + next
	}
	return len(source)
}

// countWords is how many whitespace-separated words text holds, which is what the browser's
// `snippet.split(/\s+/u).filter(word => word !== "")` counts.
func countWords(text string) int {
	words, inWord := 0, false
	for _, char := range text {
		if literalEnd(char) {
			inWord = false
			continue
		}
		if !inWord {
			words++
			inWord = true
		}
	}
	return words
}

// balanceCutMarkdown is fragment with every delimiter the cut left unmatched removed. Runs are
// paired as the parser would pair them (a closer with the nearest earlier opener of the same
// character, the run lengths consumed in order); whatever run, or part of a run, is left over on
// either side could only have been matched across the cut, so it goes. A link cut inside its text
// or URL at either edge keeps its words (mendCutLink), and a run of backticks that opens a code
// span the cut took the closer of goes. The code spans and the tags of the text (cutSpans) are
// spans the balancer does not read: no run it drops and no backtick it removes stands inside one,
// no link it mends starts, ends or has its syntax inside one, and each span comes back byte for
// byte but one that a mended link holds whole in its destination.
//
// The balancer only takes bytes out, and each removal it makes - a leftover, a link's syntax and
// destination, a run of backticks - keeps two rules. It takes no byte of a tag the text-search
// parser reads in the text (headlineTags), whatever code span the tag starts in, but for a tag a
// mended link's destination holds whole, which is that destination: the pairing reads a code span
// first (cutSpans), so a tag whose `<` stands inside one is no span to it, but ts_headline wrote
// that tag as a space all the same and SearchSnippet set it back as the source has it. And it is
// made only where the byte kept before it and the byte kept after it are not both backticks. Two
// runs of backticks set side by side are one run, which closes neither code span they stood
// between and pairs as neither did, so no removal joins two. Removals that stand side by side are
// one removal to that rule.
//
// It answers the balanced text and the bytes of fragment it keeps, as pieces of the balanced text
// (sourcePiece), in order and covering it: each removal is a range of the text it is made in, and
// the pieces follow every one, so SearchSnippet maps each byte the balanced text draws as code
// to the byte of the cut it is, which no alignment after the fact could tell for a byte that
// stands more than once.
//
// balanceCutMarkdown knows no sentinels, and a removal can take a match out with them: the mend
// of a link whose destination the cut left open drops the destination, and with it a match it
// holds ("see [docs](a.md#zqai" comes back as "see docs"). SearchSnippet, which is given the
// sentinels, answers the cut as it stands where the balanced text marks fewer matches
// (marksFewer), for a cut set back in its source and for a headline read alone.
func balanceCutMarkdown(fragment string) (string, []sourcePiece) {
	kept := appendPiece(nil, 0, len(fragment), 0)
	text := fragment
	for _, link := range [...]*regexp.Regexp{cutOpenLinkDestination, cutOpenLinkText, cutClosedLinkTail} {
		var mended [2]cutRemoval
		text, mended = mendCutLink(text, link)
		kept = takenOut(kept, mended[:])
	}

	spans := cutSpans(text)
	runs := cutDelimiterRuns(text, spans)
	// Remaining unmatched length per run, consumed as pairs are made.
	remaining := make([]int, len(runs))
	for index := range runs {
		remaining[index] = runs[index].end - runs[index].start
	}
	openers := make([]int, 0, len(runs))
	for index := range runs {
		run := runs[index]
		if run.canClose {
			for o := len(openers) - 1; o >= 0 && remaining[index] > 0; o-- {
				opener := runs[openers[o]]
				if opener.char != run.char || remaining[openers[o]] == 0 {
					continue
				}
				// GFM pairs a tilde run only with a closer of its own length (`~~a~` is plain
				// text); CommonMark's emphasis pairs one or two characters of a `*` or `_` run
				// at a time.
				take := 0
				if run.char == '~' {
					if remaining[openers[o]] == remaining[index] {
						take = remaining[index]
					}
				} else {
					take = min(remaining[openers[o]], remaining[index], 2)
				}
				if take == 0 {
					continue
				}
				remaining[openers[o]] -= take
				remaining[index] -= take
				if remaining[openers[o]] == 0 {
					openers = append(openers[:o], openers[o+1:]...)
				}
			}
		}
		if run.canOpen && remaining[index] > 0 {
			openers = append(openers, index)
		}
	}
	removals := cutLeftovers(runs, remaining)

	// A backtick run with no closer is a code span the cut opened when the span it opened would
	// run to the fragment's end: the cut took its closer. The text after it is the code the cut
	// left - a path, an identifier - with no space-separated prose in it (`\`dispatch-deploy.y`).
	// A lone tick followed by ordinary words (`press the \` key then`) is the author's, as
	// CommonMark reads it. This reads the text with the leftovers still in it, whose spans are the
	// ones above: no leftover is a backtick or stands inside a span.
	//
	// Where a backslash escapes the run's first backtick, that backtick stays, and the byte before
	// start is a backtick (a run is every backtick side by side). A backslash escapes nothing
	// inside a code span, so the backtick left could close an earlier run that had no closer and
	// read the text between as code: the rest of the run goes only where the text without it reads
	// the same spans (spansKept).
	start, stop, code := lastBacktickRun(text, spans)
	if start >= 0 && !code && !proseFollows(text[stop:]) &&
		(start == 0 || text[start-1] != '`' || spansKept(text, spans, start, stop)) {
		// The run stands outside the spans and no leftover is a backtick, so it overlaps none.
		at := len(removals)
		for at > 0 && removals[at-1].start > start {
			at--
		}
		removals = slices.Insert(removals, at, cutRemoval{start: start, stop: stop})
	}
	balanced, taken := withoutRemovals(text, outsideTags(text, removals))
	return balanced, takenOut(kept, taken)
}

// marksFewer reports whether balanced, cut as balanceCutMarkdown balances it, marks fewer matches
// than cut: it holds fewer start sentinels, or fewer stop sentinels. An empty sentinel is none.
func marksFewer(balanced, cut, start, stop string) bool {
	if balanced == cut {
		return false
	}
	for _, sentinel := range [...]string{start, stop} {
		if sentinel != "" && strings.Count(balanced, sentinel) < strings.Count(cut, sentinel) {
			return true
		}
	}
	return false
}

// takenOut is pieces, which map a text into another (sourcePiece), mapping the text without
// removals instead: removals are ranges of the text, in its order and disjoint, an empty one
// taking nothing out.
func takenOut(pieces []sourcePiece, removals []cutRemoval) []sourcePiece {
	if !slices.ContainsFunc(removals, func(removal cutRemoval) bool { return removal.start < removal.stop }) {
		return pieces
	}
	kept := make([]sourcePiece, 0, len(pieces)+len(removals))
	// written is how many bytes of the text are kept before the piece being read.
	written, next := 0, 0
	for _, piece := range pieces {
		for from := piece.from; from < piece.to; {
			for next < len(removals) && removals[next].stop <= from {
				next++
			}
			to := piece.to
			if next < len(removals) && removals[next].start < to {
				to = max(removals[next].start, from)
			}
			kept = appendPiece(kept, written, written+to-from, piece.at+from-piece.from)
			written += to - from
			if to == piece.to {
				break
			}
			from = min(removals[next].stop, piece.to)
		}
	}
	return kept
}

// mendCutLink is text with the cut link that link, one of the three patterns, matches mended to
// its words, the pattern's first group. Each pattern is anchored at an edge of text, so it
// matches once at most. The mend drops the match outside its first group: the link's syntax, which
// is the `[` that opens the match, the `](` after the first group and the `)` that closes a closed
// link's tail, and the destination between. It is no mend, and text comes back as it is, where it
// would break one of balanceCutMarkdown's two rules: where a byte it drops is a byte of a tag the
// text-search parser reads (headlineTags) that the destination does not hold whole, or where it
// would join two runs of backticks. Nor is it one where a span of text (cutSpans) holds a byte of
// that syntax, which is then the span's, or crosses an edge of the match: starts before the match
// and ends inside it, or starts inside it and ends past it. Nor is it one where a `[` or `]` of
// that syntax stands after an odd run of backslashes (escapedByBackslashes): CommonMark reads an
// escaped bracket as text, not as a link's syntax, so "alpha \[ and beta" is no cut link, and
// taking its `[` out would leave the backslash to read as text. A span or a tag the match holds
// whole with none of that syntax is fine: one the words hold stays with them, and one the
// destination holds is the destination's, as `<a.md>` right after `](` is a link's destination
// to CommonMark, and goes with the rest. It answers the text and the two ranges of text it takes
// out, [the match's start, the words') and [the words' end, the match's end), which are empty
// where it is no mend.
func mendCutLink(text string, link *regexp.Regexp) (string, [2]cutRemoval) {
	var unmended [2]cutRemoval
	match := link.FindStringSubmatchIndex(text)
	if match == nil {
		return text, unmended
	}
	start, words, wordsEnd, end := match[0], match[2], match[3], match[1]
	// The mend takes out [start, words) and [wordsEnd, end), one removal where the words are empty.
	if words == wordsEnd {
		if joinsBackticks(text, start, end) {
			return text, unmended
		}
	} else if joinsBackticks(text, start, words) || joinsBackticks(text, wordsEnd, end) {
		return text, unmended
	}
	// The offsets of the link syntax the mend drops, -1 where the pattern has none, and the
	// destination [destination, destinationEnd) between, empty where it has none.
	syntax := [...]int{-1, -1, -1, -1}
	destination, destinationEnd := end, end
	if words > start {
		syntax[0] = start // the `[`
	}
	if wordsEnd < end {
		syntax[1], syntax[2] = wordsEnd, wordsEnd+1 // the `](`
		destination = wordsEnd + 2
		// No destination holds a `)`, so a match ending in one is a closed link's tail.
		if text[end-1] == ')' {
			syntax[3] = end - 1
			destinationEnd = end - 1
		}
	}
	// The brackets, syntax[0] and syntax[1], are no link's syntax where a backslash escapes one.
	for _, at := range syntax[:2] {
		if at >= 0 && escapedByBackslashes(text, at) {
			return text, unmended
		}
	}
	for _, tag := range headlineTags(text) {
		if (takesTag(tag, start, words) || takesTag(tag, wordsEnd, end)) &&
			(tag.start < destination || tag.end > destinationEnd) {
			return text, unmended
		}
	}
	for _, span := range cutSpans(text) {
		if span.end <= start || span.start >= end {
			continue
		}
		if span.start < start || span.end > end {
			return text, unmended
		}
		for _, at := range syntax {
			if span.start <= at && at < span.end {
				return text, unmended
			}
		}
	}
	return text[:start] + text[words:wordsEnd] + text[end:], [2]cutRemoval{{start, words}, {wordsEnd, end}}
}

// cutRemoval is a range [start, stop) of a fragment the balancer takes out.
type cutRemoval struct {
	start, stop int
}

// takesTag reports whether taking [start, stop) out of a text takes a byte of tag.
func takesTag(tag headlineTag, start, stop int) bool {
	return start < stop && tag.start < stop && start < tag.end
}

// outsideTags is removals, which are in text order and disjoint, without each one that takes a byte
// of a tag the text-search parser reads in text (headlineTags), which are in text order too.
func outsideTags(text string, removals []cutRemoval) []cutRemoval {
	if len(removals) == 0 {
		return removals
	}
	tags := headlineTags(text)
	kept := removals[:0]
	// tag is the first tag that ends past the start of the removal the walk is at.
	tag := 0
	for _, removal := range removals {
		for tag < len(tags) && tags[tag].end <= removal.start {
			tag++
		}
		if tag == len(tags) || !takesTag(tags[tag], removal.start, removal.stop) {
			kept = append(kept, removal)
		}
	}
	return kept
}

// cutLeftovers is the characters of every run the pairing left over, in text order. The unmatched
// characters go from the side nearer the cut: an opener keeps its tail, a closer its head. The
// runs are in text order and their leftovers never overlap.
func cutLeftovers(runs []cutDelimiterRun, remaining []int) []cutRemoval {
	var leftovers []cutRemoval
	for index, run := range runs {
		if remaining[index] == 0 {
			continue
		}
		start, stop := run.end-remaining[index], run.end
		if run.canOpen && !run.canClose {
			start, stop = run.start, run.start+remaining[index]
		}
		leftovers = append(leftovers, cutRemoval{start: start, stop: stop})
	}
	return leftovers
}

// withoutRemovals is text without removals, which are in text order and disjoint, under the
// balancer's rule (balanceCutMarkdown), and the ranges of text it took out, in order. Removals
// side by side are one to the rule; where the bytes kept before and after such a group are both
// backticks, the removals at its end stay, from the last back, until taking out the rest joins no
// backticks: of two leftovers side by side between two code spans the first goes and the second
// stays. So a leftover stays only where the backticks on both sides of it stay. One pass writes
// what is kept, and the ranges taken out are written over removals, each group's at or before
// its first.
func withoutRemovals(text string, removals []cutRemoval) (string, []cutRemoval) {
	var kept strings.Builder
	taken := removals[:0]
	written := 0
	for first := 0; first < len(removals); {
		// last is the last removal of the group side by side that starts at first.
		last := first
		for last+1 < len(removals) && removals[last+1].start == removals[last].stop {
			last++
		}
		next := last + 1
		start, stop := removals[first].start, removals[last].stop
		for start < stop && joinsBackticks(text, start, stop) {
			stop = removals[last].start
			last--
		}
		first = next
		if start == stop {
			continue
		}
		if kept.Len() == 0 {
			kept.Grow(len(text))
		}
		kept.WriteString(text[written:start])
		written = stop
		taken = append(taken, cutRemoval{start: start, stop: stop})
	}
	if len(taken) == 0 {
		return text, nil
	}
	kept.WriteString(text[written:])
	return kept.String(), taken
}

// joinsBackticks reports whether taking [start, stop) out of text sets two backticks side by side:
// the byte before it and the byte after it are both backticks.
func joinsBackticks(text string, start, stop int) bool {
	return start > 0 && stop < len(text) && text[start-1] == '`' && text[stop] == '`'
}

// spansKept reports whether text without [start, stop), a range outside every span of text, reads
// the spans of text (cutSpans), each span past the range moved back by its length.
func spansKept(text string, spans []cutSpan, start, stop int) bool {
	kept := cutSpans(text[:start] + text[stop:])
	if len(kept) != len(spans) {
		return false
	}
	for index, span := range spans {
		if span.start >= stop {
			span.start -= stop - start
			span.end -= stop - start
		}
		if kept[index] != span {
			return false
		}
	}
	return true
}

// cutDelimiterRun is one run of `*`, `_` or `~` the parser could pair: where it stands in the text,
// and whether CommonMark's flanking rules let it open or close emphasis.
type cutDelimiterRun struct {
	char       byte
	start, end int
	canOpen    bool
	canClose   bool
}

// cutDelimiterRuns is the runs of `*`, `_` and `~` outside the spans of text (cutSpans), each with
// whether CommonMark's flanking rules let it open or close emphasis (the left- and right-flanking
// rules, with `_`'s word-internal restriction). A run whose first character a backslash escapes
// (escapedByBackslashes) reads as a run of backticks does (cutSpans): that character is literal
// text, the run is the rest of it, and a run of one escaped character is none. The flanking rules
// read the run as it stands after the escaped character, which is then the character before it. A
// run that can do neither is literal text and is never a candidate.
func cutDelimiterRuns(text string, spans []cutSpan) []cutDelimiterRun {
	var runs []cutDelimiterRun
	// next is the first span the scan has not stepped over. A span starts with a backtick or a
	// `<`, which no delimiter run holds, so the scan reaches each span at its first byte.
	next := 0
	for index := 0; index < len(text); {
		if next < len(spans) && index == spans[next].start {
			index = spans[next].end
			next++
			continue
		}
		char := text[index]
		if char != '*' && char != '_' && char != '~' {
			index++
			continue
		}
		start, end := index, index
		for end < len(text) && text[end] == char {
			end++
		}
		index = end
		if escapedByBackslashes(text, start) {
			start++
		}
		if start == end {
			continue
		}
		// GFM ends the strikethrough sequence at a third marker, so `~~~` is literal text rather
		// than a delimiter of any length.
		if char == '~' && end-start > 2 {
			continue
		}
		before, after := classifyBefore(text, start), classifyAt(text, end)
		leftFlanking := after != fragmentSpace &&
			(after != fragmentPunctuation || before == fragmentSpace || before == fragmentPunctuation)
		rightFlanking := before != fragmentSpace &&
			(before != fragmentPunctuation || after == fragmentSpace || after == fragmentPunctuation)
		canOpen, canClose := leftFlanking, rightFlanking
		if char == '_' {
			canOpen = leftFlanking && (!rightFlanking || before == fragmentPunctuation)
			canClose = rightFlanking && (!leftFlanking || after == fragmentPunctuation)
		}
		if canOpen || canClose {
			runs = append(runs, cutDelimiterRun{char: char, start: start, end: end, canOpen: canOpen, canClose: canClose})
		}
	}
	return runs
}

// cutSpan is a span of a cut fragment the balancer does not read (cutSpans): a code span, or a tag
// where tag is set.
type cutSpan struct {
	start, end int
	tag        bool
}

// cutSpans is the spans of text the balancer does not read, its code spans and its tags, in text
// order and disjoint, read in one scan from the left with the precedence CommonMark gives code
// spans and HTML tags (0.31, section 6.1): the one that starts first hides what it holds.
//
// A code span is read as CommonMark reads one: a run of backticks opens a code span that runs to
// the next run of its own length, past any `<`, and a run with no such closer is literal text.
// Outside a code span a backtick after an odd number of backslashes is escaped, and literal: a run
// that starts with one opens with the backticks after it alone, and a run of one opens none
// (cutBacktickRuns). Inside a code span a backslash is literal and escapes nothing, so a closer
// after one closes the span all the same.
//
// A tag is read with PostgreSQL's text-search grammar (headlineTagReader), not CommonMark's:
// ts_headline wrote each tag its parser reads as a space, or left it out where it is too long
// (headlineTagMaxBytes), and SearchSnippet set it back as the source has it, so no byte of one is a
// delimiter, a link's syntax or a backtick. A `<` outside a code span opens the tag the parser
// reads there, if it reads one, so `<!-->` runs to the next `-->`, where CommonMark 0.31 ends that
// comment at its own `>`. A tag the parser reads from a `<` inside a code span is none here, and
// what it holds past the span is text the balancer reads: in "`<!--` a <b> `-->` c" the parser
// reads one tag from the first code span's `<!--` to the second's `-->`, and this reads the two
// code spans and the tag <b> between them.
func cutSpans(text string) []cutSpan {
	ticks := cutBacktickRuns(text)
	tags := newHeadlineTagReader(text)
	var spans []cutSpan
	// tick is the first run of ticks the scan has not passed.
	tick := 0
	for at := 0; ; {
		next := strings.IndexAny(text[at:], "`<")
		if next < 0 {
			return spans
		}
		at += next
		if text[at] == '<' {
			end := tags.tagEnd(at)
			if end < 0 {
				// The `<` opens no tag and is text; the next `<` may open one.
				at++
				continue
			}
			spans = append(spans, cutSpan{start: at, end: end, tag: true})
			at = end
			continue
		}
		// The scan steps over every run it meets whole, and a tag ends with `>`, so the backtick
		// it reaches starts a run.
		for ticks[tick].start < at {
			tick++
		}
		run := ticks[tick]
		if run.closer < 0 {
			at = run.stop
			continue
		}
		at = ticks[run.closer].stop
		spans = append(spans, cutSpan{start: run.open, end: at})
	}
}

// cutBacktickRun is one run of backticks in a cut fragment: where it starts and stops; open, where
// the backticks that open a code span start, one past start when a backslash escapes the first
// (escapedByBackslashes); and closer, the index of the next run as long as those opening
// backticks, which closes the code span they open, or -1 when none follows or they are none.
type cutBacktickRun struct {
	start, open, stop, closer int
}

// cutBacktickRuns is every run of backticks in text, in order, each with its closer, read as
// cutSpans reads them. A walk back over the runs, which keeps the nearest later run of each
// length, finds each run's closer in one step.
func cutBacktickRuns(text string) []cutBacktickRun {
	var runs []cutBacktickRun
	for at := 0; ; {
		next := strings.IndexByte(text[at:], '`')
		if next < 0 {
			break
		}
		start := at + next
		at = start + 1
		for at < len(text) && text[at] == '`' {
			at++
		}
		open := start
		if escapedByBackslashes(text, start) {
			open++
		}
		runs = append(runs, cutBacktickRun{start: start, open: open, stop: at, closer: -1})
	}
	if len(runs) == 0 {
		return nil
	}
	// later is the index of the nearest run of each length past the one the walk is at.
	later := make(map[int]int)
	for index := len(runs) - 1; index >= 0; index-- {
		run := &runs[index]
		if closer, ok := later[run.stop-run.open]; ok {
			run.closer = closer
		}
		later[run.stop-run.start] = index
	}
	return runs
}

// indexFrom is where needle next stands in text at or after from, or -1 when it does not.
func indexFrom(text, needle string, from int) int {
	if from >= len(text) {
		return -1
	}
	at := strings.Index(text[from:], needle)
	if at < 0 {
		return -1
	}
	return from + at
}

// lastBacktickRun is where the opening backticks of the last run of backticks in text outside the
// tags of spans start and stop, or -1 when text holds none or that run opens none, and whether a
// code span of spans holds it: the browser's /`+(?!.*`)/su, which matches the final run whole,
// with every backtick inside a tag read as none and an escaped first backtick read as text, as
// cutSpans reads it. It walks back through text and spans together, so it reads each once.
func lastBacktickRun(text string, spans []cutSpan) (start, stop int, code bool) {
	// held is the last span that starts before the backtick at stop-1.
	held := len(spans) - 1
	stop = len(text)
	for {
		stop = strings.LastIndexByte(text[:stop], '`') + 1
		if stop == 0 {
			return -1, 0, false
		}
		for held >= 0 && spans[held].start >= stop {
			held--
		}
		if held < 0 || spans[held].end < stop {
			break
		}
		if !spans[held].tag {
			code = true
			break
		}
		stop = spans[held].start
	}
	start = stop - 1
	for start > 0 && text[start-1] == '`' {
		start--
	}
	// The backslashes read as cutSpans reads them.
	if !code && escapedByBackslashes(text, start) {
		start++
	}
	if start == stop {
		return -1, 0, false
	}
	return start, stop, code
}

// proseFollows reports whether text holds space-separated prose: the browser's /\s\S+\s\S/u, a
// whitespace, a word, a whitespace and the start of another word. Code the cut left - a path, an
// identifier - holds none.
func proseFollows(text string) bool {
	for index, char := range text {
		if !literalEnd(char) {
			continue
		}
		rest := text[index+utf8.RuneLen(char):]
		word := 0
		for word < len(rest) {
			next, size := utf8.DecodeRuneInString(rest[word:])
			if literalEnd(next) {
				break
			}
			word += size
		}
		if word == 0 || word >= len(rest) {
			continue
		}
		_, size := utf8.DecodeRuneInString(rest[word:])
		if tail := rest[word+size:]; tail != "" {
			if next, _ := utf8.DecodeRuneInString(tail); !literalEnd(next) {
				return true
			}
		}
	}
	return false
}

// fragmentGroup is the group micromark's classifyCharacter puts a character in: whitespace,
// punctuation, or neither, which is what the flanking rules read.
type fragmentGroup int

const (
	fragmentWord fragmentGroup = iota
	fragmentSpace
	fragmentPunctuation
)

// classifyBefore is the group of the code point ending at index, or whitespace at the fragment's
// start, which is what the tokenizer classifies there. The code point is taken whole, so an
// astral character is the character CommonMark reads rather than a trailing surrogate of it: a
// `**` after an emoji follows punctuation (every emoji is `\p{S}`), which decides whether that
// run can open emphasis.
func classifyBefore(text string, index int) fragmentGroup {
	if index <= 0 {
		return fragmentSpace
	}
	char, _ := utf8.DecodeLastRuneInString(text[:index])
	return classifyFragmentCharacter(char)
}

// classifyAt is the group of the code point standing at index, or whitespace at the fragment's
// end, where the tokenizer classifies the absent character.
func classifyAt(text string, index int) fragmentGroup {
	if index >= len(text) {
		return fragmentSpace
	}
	char, _ := utf8.DecodeRuneInString(text[index:])
	return classifyFragmentCharacter(char)
}

// classifyFragmentCharacter is micromark's classifyCharacter (micromark-util-classify-character):
// whitespace first, then punctuation, which it reads as `\p{P}|\p{S}` exactly as the directive
// name reader does (directivePunctuation).
func classifyFragmentCharacter(char rune) fragmentGroup {
	switch {
	case literalEnd(char):
		return fragmentSpace
	case directivePunctuation(char):
		return fragmentPunctuation
	default:
		return fragmentWord
	}
}

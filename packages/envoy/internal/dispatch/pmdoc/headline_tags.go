package pmdoc

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ts_headline does not write every character of the window it cuts. PostgreSQL's default
// text-search parser (src/backend/tsearch/wparser_def.c, PostgreSQL 18) reads anything shaped like
// an HTML or XML tag as one tag token, and generateHeadline (ts_parse.c) writes each tag token as a
// single space; a tag that hlparsetext leaves out (headlineTagMaxBytes) leaves nothing at all. So
// "zqai <img src=x> kept", searched for zqai, comes back as "zqai   kept" (measured on
// PostgreSQL 18.7 with headlineOptions), which is no substring of its source, and SearchSnippet
// finds such a headline in the source as ts_headline writes it instead (placeTaggedHeadline).
//
// Everything else ts_headline writes as the source has it, but for any other token it leaves out
// (the view, which holds that token, does not hold a headline across one at that place): a URL or
// a hyphenated word is skipped as a whole, but its parts cover the same text.
// Every `<` the parser meets outside a tag starts a tag of its own, since the base state
// (TPS_Base) tries a tag first at a `<`, the blank state (TPS_InSpace) stops at one, and no other
// token reads one; a `<` that opens no tag is blank text, written as it stands. So a scan from the
// left that tries a tag at each `<` and steps past each tag it reads finds the tags the parser
// reads, and nothing else is a tag.
//
// Outside ASCII the parser asks the database's ctype what a character is, and this port reads a
// character as the ctype of Dispatch's own database does. infra/gcp/dispatch_cloud.go declares
// the `dispatch` database with sql.NewDatabase and no charset or collation, and Cloud SQL gives
// such a database character set UTF8 and collation en_US.UTF8 ("Create and manage databases",
// https://cloud.google.com/sql/docs/postgres/create-manage-databases), a glibc locale. Under it a
// non-ASCII character of glibc's alpha class, Unicode's Alphabetic and its digits, continues a
// tag's name, one of glibc's space class (glibcSpace) stands in a tag where whitespace does, and
// any other stands in a tag only inside a quoted value or a comment. The pod's test server's
// ctype is C, which reads every non-ASCII character as a letter and none as a space, and a glibc
// whose Unicode is older than Go's does not know the newest letters (glibc 2.41 reads none of the
// eight letters Unicode 17 added to the BMP, such as U+A7CE, as a letter). Where a server's ctype
// reads a character otherwise, it writes a space the view does not hold or text where the view
// holds a space, so a headline across that place stands nowhere in the view and SearchSnippet
// reads it alone, its fallback for a headline it cannot place: a disagreement only ever costs the
// tags' placement, never puts other text in the snippet.

// headlineTagMaxBytes is MAXSTRLEN, 2,047 bytes. ts_headline leaves out a token longer than 2,047
// bytes on PostgreSQL 18.7 and one of 2,047 bytes or more on 18.6 (hlparsetext in ts_parse.c,
// `lenlemm > MAXSTRLEN` at REL_18_7 and `lenlemm >= MAXSTRLEN` at REL_18_6), so a tag of exactly
// 2,047 bytes is a space on 18.7 and left out on 18.6 (measured on 18.7: a comment of 2,047 bytes
// between two words leaves three spaces between them, one of 2,048 bytes two). A shorter tag is a
// space and a longer one is left out on both. headlineTags reads a tag as 18.7 writes it, and
// placeTaggedHeadline reads both.
const headlineTagMaxBytes = 2047

// headlineTag is one tag the default parser reads in a source: the bytes [start, end) it takes in
// the source, and view, where it stands in the source as ts_headline writes it (headlineView). A
// kept tag is written as one space at view; a tag that is not kept was left out there and takes
// no byte of the view.
type headlineTag struct {
	start, end, view int
	kept             bool
}

// atBound reports whether the tag is exactly headlineTagMaxBytes long: a space on PostgreSQL 18.7
// and left out on 18.6.
func (tag headlineTag) atBound() bool {
	return tag.end-tag.start == headlineTagMaxBytes
}

// viewEnd is where the view goes on past the tag: one past its space when it is kept, and where it
// stands when it was dropped.
func (tag headlineTag) viewEnd() int {
	if tag.kept {
		return tag.view + 1
	}
	return tag.view
}

// placeTaggedHeadline sets headline back into a source whose tags ts_headline wrote as spaces:
// plain, the headline without its sentinels, is found in source as ts_headline writes it
// (headlineView), tags being every tag the parser reads in source (headlineTags), and the answer
// is the range [at, end) of source it stands at, with placed, the source's own text of that range
// holding each sentinel where headline holds it. Where plain stands nowhere in that view and a tag
// is exactly headlineTagMaxBytes long, plain is looked for again in the view with each such tag
// left out, as PostgreSQL 18.6 writes it. ok is false when source holds no tag or no view holds
// plain, and then SearchSnippet reads the headline alone, its fallback. The views are built only
// here, and SearchSnippet asks for them only where the plain search of the source found no place
// for the headline or found one that takes a byte of a tag, so a headline whose first place in its
// source is clear of every tag costs no view.
//
// A sentinel stands between two bytes of the view, and a dropped tag can stand there too. A start
// sentinel marks what follows it, so it goes before the source of the view's next byte, past the
// dropped tag; a stop sentinel marks what precedes it, so it goes after the source of the view's
// byte before it, ahead of the dropped tag. The range is read the same way, from the source of
// its first byte to the end of its last, and no sentinel goes before an earlier one or past end.
func placeTaggedHeadline(headline, plain, source string, tags []headlineTag, start, stop string) (placed string, at, end int, ok bool) {
	if plain == "" || len(tags) == 0 {
		return "", 0, 0, false
	}
	found := strings.Index(headlineView(source, tags), plain)
	if found < 0 && slices.ContainsFunc(tags, headlineTag.atBound) {
		tags = viewTags(slices.Clone(tags), headlineTagMaxBytes-1)
		found = strings.Index(headlineView(source, tags), plain)
	}
	if found < 0 {
		return "", 0, 0, false
	}
	at, end = headlineSourceOffset(tags, found, true), headlineSourceOffset(tags, found+len(plain), false)
	var rebuilt strings.Builder
	rebuilt.Grow(end - at + len(headline) - len(plain))
	written, read := at, found
	for index := 0; index < len(headline); {
		sentinel, late := "", false
		switch {
		case start != "" && strings.HasPrefix(headline[index:], start):
			sentinel, late = start, true
		case stop != "" && strings.HasPrefix(headline[index:], stop):
			sentinel = stop
		default:
			// Every byte of headline but its sentinels is plain's, which the view holds at read.
			read++
			index++
			continue
		}
		offset := min(max(headlineSourceOffset(tags, read, late), written), end)
		rebuilt.WriteString(source[written:offset])
		rebuilt.WriteString(sentinel)
		written = offset
		index += len(sentinel)
	}
	rebuilt.WriteString(source[written:end])
	return rebuilt.String(), at, end, true
}

// headlineTags is every tag the default parser reads in source as this port reads a tag (the ctype
// note above), in order (headlineTagReader's tagEnd at each `<` outside a tag), each with where it
// stands in the view as PostgreSQL 18.7 writes it.
func headlineTags(source string) []headlineTag {
	var tags []headlineTag
	reader := newHeadlineTagReader(source)
	at := 0
	for {
		next := strings.IndexByte(source[at:], '<')
		if next < 0 {
			return viewTags(tags, headlineTagMaxBytes)
		}
		at += next
		end := reader.tagEnd(at)
		if end < 0 {
			// The `<` opens no tag and is blank text; the next `<` may open one.
			at++
			continue
		}
		tags = append(tags, headlineTag{start: at, end: end})
		at = end
	}
}

// viewTags sets each of tags, which are in text order, kept where it is keptMax bytes or shorter
// (keptMax being the longest tag the server writes a space for), and where it stands in the view by
// what the tags before it took out of the view, and answers tags.
func viewTags(tags []headlineTag, keptMax int) []headlineTag {
	// taken is how many more bytes the source holds than the view, up to the tag.
	taken := 0
	for index := range tags {
		tag := &tags[index]
		tag.kept = tag.end-tag.start <= keptMax
		tag.view = tag.start - taken
		taken = tag.end - tag.viewEnd()
	}
	return tags
}

// headlineView is source as ts_headline writes it: each kept tag one space, each dropped tag
// nothing, and every other byte as it stands.
func headlineView(source string, tags []headlineTag) string {
	var view strings.Builder
	view.Grow(len(source))
	from := 0
	for _, tag := range tags {
		view.WriteString(source[from:tag.start])
		if tag.kept {
			view.WriteByte(' ')
		}
		from = tag.end
	}
	view.WriteString(source[from:])
	return view.String()
}

// headlineSourceOffset is the offset of source that offset at of its view stands for. Between
// tags the two differ by what the tags before took out of the view; at a kept tag's space it is
// the tag's start, and one past the space the tag's end. Where a dropped tag stands, the one view
// offset stands for both of the tag's edges, and late takes its end over its start.
func headlineSourceOffset(tags []headlineTag, at int, late bool) int {
	taken := 0
	for _, tag := range tags {
		if at < tag.view || at == tag.view && (tag.kept || !late) {
			break
		}
		taken = tag.end - tag.viewEnd()
	}
	return at + taken
}

// headlineTagReader reads the tags the default parser reads in source, one `<` at a time
// (tagEnd), for a scan from the left that steps past each tag it reads. A comment runs to the
// first `-->` past its `<!--`, and once no `-->` follows an offset none follows a later one, so the
// reader keeps the offset it first found none from and never searches past it again: however
// many `<!--` the source holds that no `-->` closes, the search for comments' ends reads each byte
// of the source once at most.
type headlineTagReader struct {
	source string
	// uncommented is an offset from which on the source holds no `-->`: the source's end until a
	// search for a comment's end finds none.
	uncommented int
}

// newHeadlineTagReader is a reader of the tags in source that has searched nothing yet.
func newHeadlineTagReader(source string) headlineTagReader {
	return headlineTagReader{source: source, uncommented: len(source)}
}

// tagEnd is where the tag the default parser reads at source[at], a `<`, ends: the
// offset past its last byte, or -1 when the parser reads no tag there and the `<` is blank text.
// It is TPS_InTagFirst and the states that state pushes. Each of them pops at the end of the
// text, so a tag the text ends inside is no tag, with one exception: a text that ends right after
// a character a backslash escapes in a quoted value (`<a t="\x`). TPS_InTagBackSleshed merges
// back to TPS_InTagEscapeK or TPS_InTagEscapeKK with its place in their tests kept, so their next
// test starts past their end-of-text test and their default A_NEXT matches at the end of the
// text: TParserGet answers false, and the parser reads no token at all from that `<` on
// (measured: ts_debug('english', E'a b <a t="\\x') reads only `a`, ` `, `b` and ` `). The port
// answers no tag there too, and the snippet does not change for it, since the headline ends
// before that `<`.
func (reader *headlineTagReader) tagEnd(at int) int {
	source := reader.source
	next := at + 1
	if next >= len(source) {
		return -1
	}
	switch char := source[next]; {
	case char == '/':
		// TPS_InTagCloseFirst: a closing tag's name starts with an ASCII letter.
		if next+1 < len(source) && isASCIILetter(source[next+1]) {
			return headlineTagName(source, next+2)
		}
	case char == '!':
		// TPS_InCommentFirst: `<!--` opens a comment and `<!D` or `<!d` a declaration, read as a
		// tag's attributes.
		switch {
		case strings.HasPrefix(source[next+1:], "--"):
			// TPS_InCommentLast, then TPS_InComment, TPS_InCloseCommentFirst and
			// TPS_InCloseCommentLast: the comment ends at TPS_InCommentEnd, the first `-->`
			// past its `<!--`. The dashes of the opener are no part of a closer, so `<!-->` and
			// `<!--->` do not close the comment they open.
			if closer := reader.commentCloser(next + 3); closer >= 0 {
				return closer + len("-->")
			}
		case next+1 < len(source) && (source[next+1] == 'D' || source[next+1] == 'd'):
			return headlineTagBody(source, next+2)
		}
	case char == '?':
		// TPS_InXMLBegin: `<?x` opens a processing instruction, read as a tag's attributes.
		if next+1 < len(source) && source[next+1] == 'x' {
			return headlineTagBody(source, next+2)
		}
	case isASCIILetter(char) || char == ':' || char == '_':
		return headlineTagName(source, next+1)
	}
	return -1
}

// commentCloser is where the first `-->` at or after from starts, or -1 when none does. A search
// that finds none moves uncommented back to from, and a search from uncommented or past it reads
// nothing.
func (reader *headlineTagReader) commentCloser(from int) int {
	if from >= reader.uncommented {
		return -1
	}
	closer := indexFrom(reader.source, "-->", from)
	if closer < 0 {
		reader.uncommented = from
	}
	return closer
}

// headlineTagName is where a tag ends read from offset inside its name (TPS_InTagName). The name
// runs on over letters, digits and the punctuation TPS_InTagName takes; `>` ends the tag, `/`
// ends it only right before its `>` (TPS_InTagBeginEnd: `<br/>`), and whitespace starts its
// attributes (TPS_InTag). Anything else is no tag. Above ASCII a letter or digit is a character
// of glibc's alpha class, Unicode's Alphabetic (unicode.Letter, unicode.Other_Alphabetic and
// unicode.Nl) and its digits (unicode.Digit), and whitespace is one of glibc's space class
// (glibcSpace), as the ctype note at the top of this file says.
func headlineTagName(source string, offset int) int {
	for offset < len(source) {
		char := source[offset]
		switch {
		case char == '/':
			if offset+1 < len(source) && source[offset+1] == '>' {
				return offset + 2
			}
			return -1
		case char == '>':
			return offset + 1
		case snippetSpace(char):
			return headlineTagBody(source, offset+1)
		case isASCIIAlphaNumeric(char) || strings.IndexByte(":_.-", char) >= 0:
			offset++
		case char >= utf8.RuneSelf:
			wide, size := utf8.DecodeRuneInString(source[offset:])
			switch {
			case glibcSpace(wide):
				return headlineTagBody(source, offset+size)
			case !unicode.In(wide, unicode.Letter, unicode.Digit, unicode.Other_Alphabetic, unicode.Nl):
				return -1
			}
			offset += size
		default:
			return -1
		}
	}
	return -1
}

// headlineTagBody is where a tag ends read from offset inside its attributes (TPS_InTag), which
// is also where `<!D` and `<?x` go on. Attributes run on over ASCII letters and digits, the
// punctuation TPS_InTag takes, whitespace (C's isspace, which snippetSpace is, and above ASCII
// glibc's space class, glibcSpace), and quoted values; `>` ends the tag, and anything else, any
// other non-ASCII character among them, is no tag.
func headlineTagBody(source string, offset int) int {
	for offset < len(source) {
		char := source[offset]
		switch {
		case char == '>':
			return offset + 1
		case char == '\'' || char == '"':
			if offset = headlineTagQuoted(source, offset+1, char); offset < 0 {
				return -1
			}
		case isASCIIAlphaNumeric(char) || snippetSpace(char) || strings.IndexByte("=-_#/:.&?%~", char) >= 0:
			offset++
		case char >= utf8.RuneSelf:
			wide, size := utf8.DecodeRuneInString(source[offset:])
			if !glibcSpace(wide) {
				return -1
			}
			offset += size
		default:
			return -1
		}
	}
	return -1
}

// glibcSpace reports whether char, a character above ASCII, is one of glibc's space class, which
// the parser reads as whitespace under en_US.UTF8 (the ctype note at the top of this file).
// Inside ASCII whitespace is C's isspace, which snippetSpace is.
func glibcSpace(char rune) bool {
	switch char {
	case '\u1680', '\u2000', '\u2001', '\u2002', '\u2003', '\u2004', '\u2005', '\u2006', '\u2008',
		'\u2009', '\u200a', '\u2028', '\u2029', '\u205f', '\u3000':
		return true
	}
	return false
}

// headlineTagQuoted is where a quoted value ends, past its closing quote, read from offset just
// past its opening one (TPS_InTagEscapeK for `'`, TPS_InTagEscapeKK for `"`), or -1 when the text
// ends first. Any character but the quote stands in the value, and a backslash escapes the
// character after it (TPS_InTagBackSleshed), `>` and the quote among them. The parser merges back
// from that state with its place in the quote's tests kept, so it reads the character after an
// escaped one from the test after the backslash's own, and a backslash there escapes nothing:
// `<a t="\x\"y">` is no tag (measured with ts_debug on PostgreSQL 18.7), since its last-but-one
// quote closes the value and the last opens one the text never closes.
func headlineTagQuoted(source string, offset int, quote byte) int {
	escaped := false
	for offset < len(source) {
		char := source[offset]
		switch {
		case char == '\\' && !escaped:
			_, size := utf8.DecodeRuneInString(source[offset+1:])
			if size == 0 {
				return -1
			}
			offset += 1 + size
			escaped = true
			continue
		case char == quote:
			return offset + 1
		}
		escaped = false
		offset++
	}
	return -1
}

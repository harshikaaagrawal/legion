package pmdoc

import "strings"

// This file is the one step DisplayBody adds to DisplayLatest: raw HTML read as the text a body
// shows for it. It is the browser's own rule ported line for line - remarkRawHtmlAsText,
// proof-editor's raw-html.ts, the headless parser's `rawHtml: 'text'` policy, which the dashboard
// asks for whenever it parses a comment, a message or a reply itself - because a body the server
// reads for the dashboard must read as the body the dashboard reads for itself:
//
//   - an HTML comment draws as nothing, as GitHub draws it, so the `<!-- legion: … -->` footer an
//     agent appends to what it writes is not read back to a person;
//   - any other raw HTML draws as the literal text its author typed, trimmed, never as HTML.
//
// A document is never read this way. It keeps an HTML comment byte for byte and writes it back as
// it was written, and DisplayLatest, which serves documents, keeps the comment's node.

// htmlCommentOpener is the opener of an HTML comment, the one raw HTML that draws as nothing.
const htmlCommentOpener = "<!--"

// htmlCommentDashes is the two characters both of a comment's closers open with, which
// htmlCommentEnd scans for. `-->` is the closer CommonMark knows; `--!>` is one more that HTML's
// tokenizer takes, in its comment end bang state - the "incorrectly-closed-comment" parse error it
// recovers from - after which a browser shows what follows as text. A block of raw HTML reaches
// here as one value, `<!--a--!>b` on a line of its own included, so it is read as the browser
// reads it, which is what a body is drawn for.
const htmlCommentDashes = "--"

// bodyRawHTML is what a body shows for the raw HTML value: the value with every HTML comment in it
// gone (withoutHTMLComments), then trimmed of the whitespace around it as JavaScript's
// String.prototype.trim trims it, which is what the browser does to it (`.trim()`). An empty
// answer is raw HTML that shows nothing, whose node the caller drops.
//
// The trim is the browser's for every value, one with no comment in it too: a block of HTML whose
// last line ends in spaces draws without them in a body.
func bodyRawHTML(value string) string {
	return strings.TrimFunc(withoutHTMLComments(value), jsWhitespace)
}

// withoutHTMLComments is value with the HTML comments in it gone: the browser's withoutComments
// (raw-html.ts), read for read.
//
// What the scan reads to decide is what it has kept, not what it has read, because dropping a
// comment joins the text on either side of it and the join can spell an opener that stood in
// neither half: drop the `<!---->` of `<!<!---->--` and `<!` meets `--`. A pass over the value -
// one strings.ReplaceAll, or any number of them, since what is left holds no `-->` for a second
// pass to match - writes that opener out as text, where remark and a browser read a comment
// starting. For the same reason an opener the value never closes takes the rest of the value
// rather than drawing as the characters its author typed, which is how both read it too.
//
// The scan is linear in the value's length, as the browser's is: any body's author can write
// comments against each other, `"<!---->".repeat(m)`, and such a body must cost its length. What
// is kept is one buffer of bytes, appended to and cut from its end: the seam a dropped comment
// leaves is three characters wide, and the end of that buffer is where those three are read back
// (htmlCommentOpenerKept), at a constant cost however many comments were dropped before them.
// Every closer is searched for in the value from where its opener ends (htmlCommentEnd), so each
// comment's characters are read once. ScanWork counts the bytes every search for an opener or a
// closer reaches (indexHTMLComment), which coverage cannot see.
//
// Indexes are bytes where the browser's are UTF-16 code units. Every character the scan compares
// is ASCII, and no byte of a multi-byte UTF-8 sequence is, so the two find the same characters.
func withoutHTMLComments(value string) string {
	if indexHTMLComment(value, htmlCommentOpener) < 0 {
		return value
	}
	kept := make([]byte, 0, len(value))
	// at is where the reading stands in value, every byte before it either kept or dropped.
	at := 0
	for {
		taken := htmlCommentOpenerKept(kept, value[at:])
		if taken == 0 {
			opener := indexHTMLComment(value[at:], htmlCommentOpener)
			if opener < 0 {
				break
			}
			kept = append(kept, value[at:at+opener]...)
			at += opener
		}
		kept = kept[:len(kept)-taken]
		closed := htmlCommentEnd(value, at+len(htmlCommentOpener)-taken)
		if closed < 0 {
			return string(kept)
		}
		at = closed
	}
	kept = append(kept, value[at:]...)
	return string(kept)
}

// htmlCommentOpenerKept is how many of an opener's characters stand at the end of kept already
// where rest, the value not read yet, carries on with the opener's others: 1, 2 or 3 at the seam
// a dropped comment left, else 0. A whole one is impossible, each being dropped as it appears.
// The longest is asked first, as the browser asks (raw-html.ts's straddling).
func htmlCommentOpenerKept(kept []byte, rest string) int {
	for taken := len(htmlCommentOpener) - 1; taken > 0; taken-- {
		if len(kept) >= taken && string(kept[len(kept)-taken:]) == htmlCommentOpener[:taken] &&
			strings.HasPrefix(rest, htmlCommentOpener[taken:]) {
			return taken
		}
	}
	return 0
}

// htmlCommentEnd is where the comment whose opener ends at at ends in value - the index just past
// its closer - or -1 where the value never closes it: the browser's afterTheCloser (raw-html.ts).
//
// A comment closes against its own opener. HTML's tokenizer ends one at the `>` of `<!-->` and at
// the `->` of `<!--->` (its "abrupt closing of empty comment"), and CommonMark 0.31 says the same:
// "An HTML comment consists of `<!-->`, `<!--->`, or `<!--`, a string of characters not including
// the string `-->`, and `-->`". Otherwise the first `-->` or `--!>` closes it, both found by one
// scan over the `--` either closer opens with rather than one search per closer, which would read
// a value holding no `--!>` - almost every value - to its end once for each comment in it.
// ScanWork counts each search for `--` through the match or to the end of the value on a miss.
func htmlCommentEnd(value string, at int) int {
	if strings.HasPrefix(value[at:], ">") {
		return at + 1
	}
	if strings.HasPrefix(value[at:], "->") {
		return at + 2
	}
	for from := at; ; {
		found := indexHTMLComment(value[from:], htmlCommentDashes)
		if found < 0 {
			return -1
		}
		dashes := from + found
		switch after := value[dashes+len(htmlCommentDashes):]; {
		case strings.HasPrefix(after, ">"):
			return dashes + 3
		case strings.HasPrefix(after, "!>"):
			return dashes + 4
		}
		from = dashes + 1
	}
}

// indexHTMLComment counts what strings.Index reads when looking for a comment opener or closer.
func indexHTMLComment(value, needle string) int {
	found := strings.Index(value, needle)
	scanWork.Add(indexWork(len(value), found, len(needle)))
	return found
}

// readAsBody rewrites doc's raw HTML in place as a body shows it, the step DisplayBody adds to
// DisplayLatest (ReadForDisplay): every `html` node holds what a body shows for its value
// (bodyRawHTML), and one that shows nothing is dropped. A block of HTML that shows nothing was
// dropped already, where the drawing met it (drawDisplayHTML), so what this reaches is the raw
// HTML inside a paragraph, a heading or a table cell, and the value a kept block's paragraph
// holds, which reads the same again. It is the browser's rewrite (raw-html.ts) over the
// converted tree rather than over remark's.
//
// The text on either side of a dropped node is left as it was written: `with an <!-- c -->
// comment` reads `with an  comment`, two spaces, as it does in the browser. Two runs of text the
// node stood between are joined where their marks match (joinTexts), since ProseMirror joins them
// in the browser's tree too, when the parser adds the second (Milkdown's addText) and when the
// dashboard builds a node from the server's tree (Fragment.fromArray).
//
// A node none of whose children is dropped keeps the slice it had (a kept `html` child has its
// value rewritten in place): this runs over every node of every body read, and almost every body
// holds no raw HTML at all.
func readAsBody(node *Node) {
	var kept []*Node
	for index, child := range node.Children {
		if child.Type != "html" {
			readAsBody(child)
			if kept != nil {
				kept = append(kept, child)
			}
			continue
		}
		value, _ := child.Attrs["value"].(string)
		shown := bodyRawHTML(value)
		if shown == "" {
			if kept == nil {
				kept = append(make([]*Node, 0, len(node.Children)), node.Children[:index]...)
			}
			continue
		}
		if shown != value {
			child.Attrs["value"] = shown
		}
		if kept != nil {
			kept = append(kept, child)
		}
	}
	if kept != nil {
		node.Children = joinTexts(kept)
	}
}

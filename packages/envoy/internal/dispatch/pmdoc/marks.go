package pmdoc

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/yuin/goldmark/util"
)

// The mark vocabulary the reader and the writer share: which marks a text is written under, in
// what order, with what delimiters, and how two mark sets compare.

// markAttributeKey is the Y.Text attribute key a mark is stored under. A mark whose type excludes
// itself is stored under its type name, as y-prosemirror stores it. A record mark (anchorMarkTypes)
// does not exclude itself, so two of one type may share a character, and y-prosemirror stores such
// a mark under `<type>--<8 characters>` (sync-plugin.js marksToAttributes), one key per mark; the
// writer does the same, or a second record mark of the type would overwrite the first.
//
// The 8 characters are this package's own digest (the first 6 bytes of a SHA-256 over the type and
// the canonical attributes, in standard base64), not y-prosemirror's (lib0's encodeAny over
// mark.toJSON(), which carries every schema default). That is enough: both readers strip the suffix
// by its shape (yattrToMarkName here, hashedMarkNameRegex there) and compare marks by name and
// attributes, never by key, so a mark one side wrote and the other rewrote under a different key on
// an adjacent run reads as one mark across both.
func markAttributeKey(mark Mark) string {
	if !anchorMarkTypes[mark.Type] {
		return mark.Type
	}
	canonical, _ := json.Marshal(tokenMark{Type: mark.Type, Attrs: canonicalAttrs(mark.Attrs)})
	digest := sha256.Sum256(canonical)
	return mark.Type + "--" + base64.StdEncoding.EncodeToString(digest[:6])
}

func containsMark(marks []Mark, markType string) bool {
	for _, mark := range marks {
		if mark.Type == markType {
			return true
		}
	}
	return false
}

func withoutMark(marks []Mark, markType string) []Mark {
	out := marks[:0]
	for _, mark := range marks {
		if mark.Type != markType {
			out = append(out, mark)
		}
	}
	return out
}

func HasMark(node *Node, markType string) bool {
	for _, mark := range node.Marks {
		if mark.Type == markType {
			return true
		}
	}
	return false
}

// renderedMarkTypes are the marks canonical Markdown writes. Every other mark the schema allows
// (active.marks) is an anchor, invisible to the rendering, and renderedMarks, the one filter the
// rendering and StripAnchorMarks pass marks through, removes exactly the marks that are not here:
// what renders is one list, not two of opposite polarity that a new invisible mark could fall
// between.
var renderedMarkTypes = map[string]bool{
	"link": true, "strong": true, "emphasis": true, "strike_through": true, "inlineCode": true,
}

// anchorMarkTypes are the marks an ask or comment row anchors to: its quote is the text they
// cover (FindMark). They are exactly the marks whose schema declares an empty excludes (the fork's
// proofComment and proofSuggestion, packages/proof-editor's dispatchAsk), so two of one type may
// cover one character and each is stored under its own Y attribute key (markAttributeKey). The
// set moves with those schemas.
var anchorMarkTypes = map[string]bool{"proofComment": true, "proofSuggestion": true, "dispatchAsk": true}

// MarksCovering returns the marks text written over r takes from the text r held, from one walk
// of doc: each mark that every text run inside r carries.
//
// anchors is each anchor mark among them, every anchor r lies wholly inside. Text written over r
// belongs inside those anchors: a replacement spliced in without them ends each one's run where it
// lands, and FindMark then reads only the text before it.
//
// spans is each mark the rendering writes (renderedMarkTypes) among them - bold, italic,
// strikethrough, a link, code - every marked span r lies wholly inside. Text written over r belongs
// inside those spans too: a replacement spliced in without them splits each span where it lands,
// and a split span whose edge is a space is written with character references to keep its
// delimiters (`**Sami&#32;**&#97;nswered`).
//
// A range that runs past an anchor's or a span's edge has a run without its mark, so that anchor
// or span keeps only the text the write leaves alone. A document edit refuses a replace whose
// find runs past a span's edge (TextblockAt.CrossedSpan); an accepted suggestion's text still
// lands outside that span.
func MarksCovering(doc *Node, r Range) (anchors, spans []Mark) {
	var covering []Mark
	first := true
	walk(doc, func(node *Node, _ []int, pos, end int) bool {
		if pos >= r.To {
			return false
		}
		if node.Type != "text" || end <= r.From {
			return true
		}
		if first {
			first = false
			for _, mark := range node.Marks {
				if anchorMarkTypes[mark.Type] || renderedMarkTypes[mark.Type] {
					covering = append(covering, Mark{Type: mark.Type, Attrs: cloneAttrs(mark.Attrs)})
				}
			}
			return len(covering) > 0
		}
		kept := covering[:0]
		for _, mark := range covering {
			if containsSameMark(node.Marks, mark) {
				kept = append(kept, mark)
			}
		}
		covering = kept
		return len(covering) > 0
	})
	for _, mark := range covering {
		if anchorMarkTypes[mark.Type] {
			anchors = append(anchors, mark)
		} else {
			spans = append(spans, mark)
		}
	}
	return anchors, spans
}

// AddMarks adds marks to every text node under node, in place.
func AddMarks(node *Node, marks []Mark) {
	addMarks(node, marks, false)
}

// AddSpanMarks adds each of spans (MarksCovering) to every text node under node that carries no
// mark of its type, in place. A mark of that type the text carries is its own - `**answered**`
// written inside a bold span, a link of its own inside a link - and a span's mark of the type
// beside it would write it twice, or two links over one text.
func AddSpanMarks(node *Node, spans []Mark) {
	addMarks(node, spans, true)
}

// addMarks adds a copy of each of marks to every text node under node, in place, and keeps each
// node's marks in their order (sortMarks). skip passes over a mark of a type the node carries
// already, AddSpanMarks' rule.
func addMarks(node *Node, marks []Mark, skip bool) {
	if len(marks) == 0 {
		return
	}
	if node.Type == "text" {
		added := false
		for _, mark := range marks {
			if skip && containsMark(node.Marks, mark.Type) {
				continue
			}
			node.Marks = append(node.Marks, Mark{Type: mark.Type, Attrs: cloneAttrs(mark.Attrs)})
			added = true
		}
		if added {
			sortMarks(node.Marks)
		}
		return
	}
	for _, child := range node.Children {
		addMarks(child, marks, skip)
	}
}

// Span is a marked span of a textblock: the run of its children one bold, italic, strikethrough,
// link or code mark (renderedMarkTypes) covers, which canonical Markdown writes inside one pair of
// delimiters.
type Span struct {
	Mark Mark
	// Text is the span's whole text, as a read serves it (TextContent).
	Text string
	// Range is where the span's text stands in the document.
	Range Range
}

// Crossing is why a quote crosses a marked span of its textblock (TextblockAt.CrossedSpan), or
// CrossesNoSpan where it crosses none.
type Crossing uint8

const (
	// CrossesNoSpan is a quote that crosses no span.
	CrossesNoSpan Crossing = iota
	// CrossesEdge is a quote text is written over that covers text inside a span and text
	// outside it, and spells neither the span's own markup over all of the span's text it covers,
	// nor a whole link with another URL or title, nor another URL or title for a link the edit
	// removes whole. Only a quote text is written over, a replace's find, crosses a span so.
	CrossesEdge
	// LeavesEdgeOnSpace is a quote text is written over that spells a span's own markup over the
	// part of the span it covers, across its edge, where the part of the span it leaves would meet,
	// at a space, written text that does not join the span, which markdown cannot write that span's
	// delimiters beside (TextblockAt.KeptOnSpace). Only a replace's find crosses a span so.
	LeavesEdgeOnSpace
	// SplitsOnSpace is a quote text is written over that lies inside a bold or italic span and
	// spells the span's own markup over all of the text it covers, so the written text lands
	// outside the span and splits it, where a part of the span it leaves, before the quote or after
	// it, would meet, at a space, written text that does not join the span, which markdown cannot
	// write that span's delimiters beside (TextblockAt.KeptOnSpace). Only a replace's find crosses
	// a span so.
	SplitsOnSpace
	// SpellsAnotherLink is a quote that covers a link's whole text and text outside it, and spells
	// the link with another URL or title than the link has.
	SpellsAnotherLink
	// SpellsAnotherLinkAlone is a quote that covers a link's whole text and nothing outside it,
	// and spells the link with another URL or title than the link has.
	SpellsAnotherLinkAlone
	// RemovesAnotherLink is a quote over part of a link, whose edit removes more than the quote
	// matched and the whole link with it, that spells the link with another URL or title than the
	// link has: a delete whose list marker selected the item holding the link, which it removes
	// whole, or a replace whose with is blocks, which drops the whitespace beside the quote where
	// that is the rest of the link.
	RemovesAnotherLink
	// CutsLinkWrittenAsItsText is a quote whose edit removes or writes over part of a link written
	// as its own text - a bare URL, an autolink, a www link or an email address (writtenAsItsText)
	// - and not the whole link, whatever the quote spells: the rest of the link would keep the
	// address its text no longer shows, so the edit would leave a link that shows one address and
	// goes to another. A replace's find and a delete's cross a link so alike.
	CutsLinkWrittenAsItsText
)

// Written is the text a replace writes over a quote's match, as KeptOnSpace weighs it beside the
// parts of a bold or italic span the quote leaves: the marks the renderer writes its first and last
// characters under, in the order it writes them (TextblockAt.WrittenBy), and Empty where it writes
// no character, as a replace whose with is empty does; or, where Blocks says the text is blocks of
// their own, Removed, what that write removes from the textblock (BlocksOver). The zero value is
// text written inline whose first and last characters are written under no mark.
type Written struct {
	First, Last []Mark
	Empty       bool
	Blocks      bool
	Removed     Range
}

// BlocksOver is the text a write of blocks writes where it removes removed from the textblock: the
// match, and the whitespace beside it that the write drops where it drops any. The blocks stand
// outside the textblock, which the write splits at removed's edges, so no part of a span meets a
// written character: the part before ends at the end of the half the split leaves before the
// blocks, and the part after starts at the start of the half after them, and markdown can no more
// close or open a bold or italic span's delimiters beside a space there (KeptOnSpace).
func BlocksOver(removed Range) Written {
	return Written{Blocks: true, Removed: removed}
}

// WrittenBy is the text inline, the inline nodes a replace writes over a quote's match in the
// textblock, as KeptOnSpace weighs it (Written): the marks the renderer writes its first node and
// its last one under (TextblockAt.writtenMarks), and Empty where inline holds no node. A node that
// is not text, an image or a hard break, is written under no mark, so the delimiters of a span
// beside it close before it; and a link written as its own text, which the renderer writes as that
// text alone, opens no delimiter of its own.
func (at TextblockAt) WrittenBy(inline []*Node) Written {
	if len(inline) == 0 {
		return Written{Empty: true}
	}
	return Written{First: at.writtenMarks(inline[0]), Last: at.writtenMarks(inline[len(inline)-1])}
}

// writtenMarks is the marks the renderer writes node under in the textblock (writtenMarks), in the
// order it writes them: with the pipes of a table cell escaped as the renderer escapes them there,
// and a www link written bare, as its first spelling writes one after a space.
func (at TextblockAt) writtenMarks(node *Node) []Mark {
	cell := len(at.Ancestors) > 0 && (at.Ancestors[0].Type == "table_cell" || at.Ancestors[0].Type == "table_header")
	return writtenMarks(node, cell, true)
}

// joinsSpan reports whether a written character the renderer writes under written joins a part of
// mark's span beside it whose edge run the renderer writes under kept (TextblockAt.writtenMarks),
// so the renderer writes the two inside one run of mark's delimiters: written carries mark, and the
// marks the renderer writes outside mark (renderMarkRank) are the same over both. A mark outside
// mark that one of them carries and the other does not is opened or closed between them, and the
// renderer closes mark first, at the part's space, as it does beside a character without mark. It
// writes a link outside bold and italic, and bold outside italic, so `[**X**](…)` over `said` in
// `**Sami said bold**` is written `**Sami&#32;**[**X**](…)`, `***that***` over `this` in
// `*keep this text*` is written `*keep&#32;****that****&#32;text*`, and `**X**` over `said` in
// `[**Sami said bold**](…)` is written `[**Sami&#32;**](…)**X**`.
func joinsSpan(mark Mark, written, kept []Mark) bool {
	rank := renderMarkRank(mark.Type)
	return containsSameMark(written, mark) && carriesOutside(kept, written, rank) && carriesOutside(written, kept, rank)
}

// carriesOutside reports whether to carries each mark of from that the renderer writes outside a
// mark of rank (renderMarkRank).
func carriesOutside(to, from []Mark, rank int) bool {
	for _, mark := range from {
		if renderMarkRank(mark.Type) < rank && !containsSameMark(to, mark) {
			return false
		}
	}
	return true
}

// CrossedSpan is the first span of the textblock, in the order the spans end, that the quote
// matching r crosses, and why it crosses it (crossing); where the quote crosses none, the span is
// zero and crossing is CrossesNoSpan. removed is the range of the textblock the edit removes, which
// holds r: r itself where the edit removes what the quote matched, and more where it removes more,
// as a delete whose list marker selected an item removes all of that item's text, and a replace
// whose with is blocks drops the whitespace beside r (SpaceBeside). spelled is how the quote spells
// r (QuoteFinder.FindSpelling), and written the text written over r, as a replace writes its with
// over its find (Written), nil where the edit writes none, as a delete does.
//
// A link the edit removes whole must be spelled as it is wherever the quote spells it, since the
// edit would remove a link another writer may have changed since the quote was read, its URL and
// title with it, with no word of the change. So a quote that spells a link with another URL or
// title, over any of the link's text, crosses it where the edit removes the whole link: a quote
// over the link's whole text, alone (`[this](https://wrong.example/9)`) or with text outside it,
// however much of the link's text it spells so (`[one](https://b.example/2) two` over
// `[one two](https://a.example/1)`); one that spells a bare link as a link to another URL
// (`[https://a.example/1](https://b.example/2)`); and one over part of a link whose edit removes
// the rest of it too (`- [one](https://b.example/2)` over the item
// `- [one two](https://a.example/1) and more`, which its delete removes whole). An edit that
// removes only part of a link changes only the text the quote names, and the rest of the link keeps
// the document's URL and title, so whatever URL or title the quote spells that link with, it weighs
// it as one spelled with its own (`wrote [one](https://b.example/2)` over
// `wrote [one two](https://a.example/1)` is `wrote [one](https://a.example/1)` there). A quote that
// writes nothing over r, a delete's find, crosses a span only by spelling another link the delete
// removes whole, or by cutting a link written as its own text.
//
// A link written as its own text - a bare URL, an autolink, a www link or an email address - shows
// the address it goes to. An edit that removes or writes over part of one, and not all of it, would
// leave the rest of the link holding the address its text no longer shows (`2` over the `1` of
// `https://a.example/1` would write `[https://a.example/2](https://a.example/1)`), so a quote
// crosses such a link wherever the edit cuts it, whatever the quote spells
// (CutsLinkWrittenAsItsText).
//
// Text written over r lands outside every span whose edge r crosses, covering text inside the
// span and text outside it, so a link r covered goes with its URL, and a span it cut to end or
// start on a space is written with character references to keep its delimiters (`**Sami
// said&#32;**loud`). A range inside one span crosses no edge of it, and text written over it
// lands inside the span, which stays whole. Nor does a quote that spells the span's own markup
// over all of the span's text it covers, the whole span (`wrote [this](https://example.com/Sami)`)
// or the part of it the quote covers (`**old** now` in `**Sami said bold** now`,
// `wrote [one](https://a.example/1)` in `wrote [one two](https://a.example/1)`): it replaces that
// markup too, which is then the text written over it to keep or drop (WithoutQuotedMarkup), and
// the rest of the span keeps its mark, cut where the quote's text starts or ends (`**Sami said
// b**loud`, `that[ two](…)`) - unless that rest would meet, at a space, written text that does not
// join the span, which markdown cannot write the delimiters of a bold or italic span beside
// (KeptOnSpace): `**bold** now` in `**Sami said bold** now` leaves `Sami said `, and is
// LeavesEdgeOnSpace where the first character written over it does not join it. A quote inside the
// span that spells its markup so lands the written text outside the span too, splitting it where
// the quote starts and where it ends, so the same holds of the part before it and the part after
// it: `**said**` there leaves `Sami ` and ` bold`, and `**bold**` leaves `Sami said `, each
// SplitsOnSpace where the written character beside such a part does not join it. A written
// character under the span's own mark joins the part beside it where the marks the renderer writes
// outside that mark are the same over both, so the span carries on across that space into the
// written text and stays whole (`**said**` written as `**X**` leaves `**Sami X bold**`); one under
// a link the part does not carry, or bold over an italic span, closes the span there, and so does
// one without the link the part carries (joinsSpan). Blocks written over r join no part: they split
// the textblock where they remove r and the whitespace beside it, so a part is kept on a space only
// where it still ends or starts on one at that split (BlocksOver).
// A link written as its own text has no markup but that text, so a quote that covers the whole of
// it spells it, however the finder read the quote. The test is the span's own: a quote that spells
// one span's markup and covers a second span of the type whose markup it does not spell
// (`wrote [this](…) and that`, where `that` is a second link) crosses the second span's edge, and
// a quote matched as written spells no markup at all.
func (at TextblockAt) CrossedSpan(r, removed Range, spelled Spelling, written *Written) (span Span, crossing Crossing) {
	overwrites := written != nil
	type open struct {
		mark Mark
		// first is the index of the span's first child, and from its position.
		first, from int
	}
	// At most one span of each rendered mark type is open at a child, since none of those marks
	// overlaps another of its type.
	var openSpans [5]open
	opened := openSpans[:0]
	children := at.Node.Children
	pos := at.Content.From
	for index := 0; index <= len(children); index++ {
		var child *Node
		if index < len(children) {
			child = children[index]
		}
		kept := opened[:0]
		for _, o := range opened {
			if child != nil && containsSameMark(child.Marks, o.mark) {
				kept = append(kept, o)
				continue
			}
			// The span ends at pos.
			if o.from >= r.To || pos <= r.From {
				continue
			}
			inside := o.from <= r.From && r.To <= pos
			covers := r.From <= o.from && pos <= r.To
			removesWhole := removed.From <= o.from && pos <= removed.To
			spanRange := Range{From: o.from, To: pos}
			runs := children[o.first:index]
			if !removesWhole && writtenAsItsText(o.mark, runs) {
				return newSpan(o.mark, runs, spanRange), CutsLinkWrittenAsItsText
			}
			// own says the quote writes no unit of the span as a link with another URL or title
			// than the span, a link, has (Spelling.writes). anotherLink says it does, over a link
			// the edit removes whole, which it crosses whatever else holds; a link the edit removes
			// only part of keeps the document's URL and title over the rest, so the quote changes
			// only the text it names, as a quote spelling the link's own does.
			markup, own := spelled.writes(o.mark, o.from, pos)
			anotherLink := !own && removesWhole
			// A quote that spells no other link the edit removes crosses a span only where text is
			// written over r, and then no span r lies inside whose markup it does not spell over
			// all of the text it covers, since that text lands inside the span, nor one whose own
			// markup it spells so, unless a part of that span it leaves would meet the written text
			// where markdown cannot write the span's delimiters.
			leavesSpace := false
			if !anotherLink && (!overwrites || inside || markup) {
				if !overwrites || (inside && !markup) || at.KeptOnSpace(o.mark, spanRange, r, *written) == nil {
					continue
				}
				leavesSpace = true
			}
			if !anotherLink && covers && writtenAsItsText(o.mark, runs) {
				continue
			}
			found := newSpan(o.mark, runs, spanRange)
			switch {
			case leavesSpace && inside:
				return found, SplitsOnSpace
			case leavesSpace:
				return found, LeavesEdgeOnSpace
			case !anotherLink:
				return found, CrossesEdge
			case !covers:
				return found, RemovesAnotherLink
			case inside:
				return found, SpellsAnotherLinkAlone
			}
			return found, SpellsAnotherLink
		}
		opened = kept
		if child == nil || (pos >= r.To && len(opened) == 0) {
			break
		}
		// A span opening at or past r's end lies outside it.
		if pos < r.To {
			for _, mark := range child.Marks {
				if renderedMarkTypes[mark.Type] && !slices.ContainsFunc(opened, func(o open) bool { return sameMark(o.mark, mark) }) {
					opened = append(opened, open{mark: mark, first: index, from: pos})
				}
			}
		}
		pos += nodeSize(child)
	}
	return Span{}, CrossesNoSpan
}

// newSpan is the span mark covers over runs, which stand at r.
func newSpan(mark Mark, runs []*Node, r Range) Span {
	return Span{Mark: mark, Text: TextContent(&Node{Type: "paragraph", Children: runs}), Range: r}
}

// CutLinksWrittenAsItsText is each link of the textblock written as its own text
// (writtenAsItsText) that r reaches and that an edit removing removed, which holds r, does not
// remove whole, in document order, and nil where the edit cuts none. Such an edit leaves a link
// that shows one address and goes to another, inside the link or beside its rest, which keeps the
// address (CutsLinkWrittenAsItsText). The edit removes whole every link r covers whole, so these
// are at most two: the link r starts in and the one it ends in. CrossedSpan answers only the first
// span a quote crosses, which may be another, such as a bold span before the link or an italic
// span over it; a find that keeps the text the quote named holds each of these links whole.
func (at TextblockAt) CutLinksWrittenAsItsText(r, removed Range) []Span {
	var cut []Span
	at.eachLink(r, func(link Mark, runs []*Node, span Range) bool {
		if (span.From < removed.From || removed.To < span.To) && writtenAsItsText(link, runs) {
			cut = append(cut, newSpan(link, runs, span))
		}
		return true
	})
	return cut
}

// CutLinkWrittenAsItsText is the first link of the textblock written as its own text that r
// covers part of and not all of (CutLinksWrittenAsItsText), and false where r cuts none. Text
// written over such a part leaves a link that shows one address and goes to another: an accepted
// suggestion's is refused for it, as a document edit's find is (CutsLinkWrittenAsItsText).
func (at TextblockAt) CutLinkWrittenAsItsText(r Range) (cut Span, found bool) {
	links := at.CutLinksWrittenAsItsText(r, r)
	if len(links) == 0 {
		return Span{}, false
	}
	return links[0], true
}

// AnotherLink is the first link of the textblock, in document order, that the quote matching r
// spells with another URL or title than the link has, over any of the link's text (spelled), where
// an edit removing removed, which holds r, removes the link whole, and false where the quote
// spells no such link. CrossedSpan answers only the first span a quote crosses, which may be a link
// written as its own text that the quote cuts before or after this one
// (`[one](https://wrong.example/9) and https://b.example/docs` over
// `[one](https://a.example/x) and https://b.example/docs/1`): a find that keeps the text the quote
// named then writes this link as it is, since one that does not spell it would remove a link the
// quote took for another.
func (at TextblockAt) AnotherLink(r, removed Range, spelled Spelling) (link Span, found bool) {
	at.eachLink(r, func(mark Mark, runs []*Node, span Range) bool {
		if _, own := spelled.writes(mark, span.From, span.To); !own && removed.From <= span.From && span.To <= removed.To {
			link, found = newSpan(mark, runs, span), true
		}
		return !found
	})
	return link, found
}

// WithoutWholeLinkWrittenAsItsText is spans, each a span covering the whole of r in doc
// (MarksCovering), less a link written as its own text - a bare URL, an autolink, a www link or an
// email address (writtenAsItsText) - that r covers whole: every run of that link in each textblock
// r reaches lies inside r. Such a link has no markup but its text, so a range over all of that text
// takes its markup too, as a quote that spells a span's markup does (WithoutQuotedMarkup), and the
// text written over it decides the link: an address in it is a link of its own to that address,
// and words that are no address are written with no link. Carried over those words, the link would
// show them and go to the old address (`[the docs](https://a.example/docs/1)` for `the docs` over
// `https://a.example/docs/1`). A range over part of such a link is refused before anything is
// written over it (TextblockAt.CrossedSpan, TextblockAt.CutLinkWrittenAsItsText), and every other
// span stays in spans, a link written with markup of its own among them.
func WithoutWholeLinkWrittenAsItsText(doc *Node, spans []Mark, r Range) []Mark {
	index := slices.IndexFunc(spans, func(mark Mark) bool { return mark.Type == "link" })
	if index < 0 {
		return spans
	}
	link := spans[index]
	// whole says every run of the link r reaches so far is written as its own text and lies
	// inside r, and reached that r reaches one.
	whole, reached := true, false
	walk(doc, func(node *Node, _ []int, pos, end int) bool {
		if pos >= r.To {
			return false
		}
		if !isTextblock(node.Type) || end <= r.From {
			return true
		}
		at := TextblockAt{Node: node, Content: Range{From: pos + 1, To: end - 1}}
		at.eachLink(r, func(mark Mark, runs []*Node, span Range) bool {
			if sameMark(mark, link) {
				reached = true
				whole = r.From <= span.From && span.To <= r.To && writtenAsItsText(mark, runs)
			}
			return whole
		})
		return whole
	})
	if !reached || !whole {
		return spans
	}
	return slices.Delete(spans, index, index+1)
}

// eachLink calls visit with each link of the textblock that r reaches - its mark, the run of the
// textblock's children it covers and where that run stands - in document order, until visit
// returns false. A link mark covers one run of children, since no link overlaps another.
func (at TextblockAt) eachLink(r Range, visit func(link Mark, runs []*Node, span Range) bool) {
	children := at.Node.Children
	pos := at.Content.From
	for index := 0; index < len(children) && pos < r.To; {
		first, from := index, pos
		var link Mark
		for _, mark := range children[index].Marks {
			if mark.Type == "link" {
				link = mark
				break
			}
		}
		pos += nodeSize(children[index])
		index++
		if link.Type == "" {
			continue
		}
		for index < len(children) && containsSameMark(children[index].Marks, link) {
			pos += nodeSize(children[index])
			index++
		}
		if span := (Range{From: from, To: pos}); r.From < span.To && span.From < r.To && !visit(link, children[first:index], span) {
			return
		}
	}
}

// FindOver is the find a refusal names in place of a quote that matched quoted, inside r,
// spelling spelled over it: the text of the textblock that r covers as a find spells it to name
// that very text, each run cut at r's edges and written under its own marks (inlineRange), so the
// part of mark's span that r covers is written under mark, a link's own URL and title, and every
// span inside it with its markup: over `wrote one` in `I wrote [one **two**](https://a.example/1)`,
// with that link's mark, it is `wrote [one](https://a.example/1)`, and over `one two`
// `[one **two**](https://a.example/1)`. It is "" for strikethrough, whose markup no find spells.
// It leaves out the markup of each bold or italic span that holds all of r and whose markup
// spelled does not write over all of quoted. Text written over the quote lands inside such a span
// (MarksCovering, WithoutQuotedMarkup), and text written over that find lands there too, so the
// span stays whole; spelled, its markup would write that text outside the span and split it,
// whose parts may meet the written text at a space (KeptOnSpace). Over
// `https://a.example/docs/1 b` in `*a **https://a.example/docs/1** b*`, for `docs/1 b`, it is
// `**https://a.example/docs/1** b`, not `***https://a.example/docs/1** b*`. r must end between
// characters, as every range a matcher returns does (slice16).
func (at TextblockAt) FindOver(mark Mark, r, quoted Range, spelled Spelling) (string, error) {
	if markTypeMarkup(mark.Type) == 0 {
		return "", nil
	}
	runs, err := inlineRange(at.Node, at.Content.From-1, r.From, r.To)
	if err != nil {
		return "", err
	}
	for _, markType := range [...]string{"strong", "emphasis"} {
		if markup, _ := spelled.writes(Mark{Type: markType}, quoted.From, quoted.To); markup {
			continue
		}
		if slices.ContainsFunc(runs, func(run *Node) bool { return run.Type == "text" && !containsMark(run.Marks, markType) }) {
			continue
		}
		// inlineRange copies each run's marks, so the document keeps its own.
		for _, run := range runs {
			run.Marks = withoutMark(run.Marks, markType)
		}
	}
	return lineMarkdown(&Node{Type: "paragraph", Children: runs}), nil
}

// KeptOnSpace is each part of span, a bold or italic span mark covers, that written, the text
// written over r (Written), keeps and that would meet, at a space, a written character that does
// not join it (joinsSpan), and nil where none would or mark is neither bold nor italic: the part
// before r where r starts inside span, which meets the first character written where the part ends
// on a space, then the part after r where r ends inside span, which meets the last one where the
// part starts on one. That text lands outside the span where r crosses its edge, or where the quote
// over r spells the span's own markup (TextblockAt.CrossedSpan); r inside span then leaves a part
// on each side. Markdown cannot close the delimiter run of a bold or italic span after a space, nor
// open one before a space (markDelimiter), so the renderer writes such a part with character
// references (`**Sami said&#32;**loud`); a link's text and a code span's may start or end on a
// space, so no part of theirs is kept on one. Nor is a struck span's: no find spells its markup,
// so no find keeps the text of one it crosses, whatever that text ends on
// (TextblockAt.CrossedSpan). A written character that carries mark, where the marks written outside
// mark are the same over it and over the part's run beside it, joins the part, so the span carries
// on across that space into the written text, whole (`**Sami X bold**` for `X` written bold over
// `said` in `**Sami said bold**`, `**Sami *X* bold**` for `X` written bold and italic). Text written
// empty, a replace's whose with is empty, holds no character for a part to meet, so it takes
// nothing apart: the parts it leaves meet each other, or the text beside the span, as a delete's
// do. Blocks written over r meet no part, and split the textblock where they remove written.Removed
// (BlocksOver), so the parts are what that split leaves, at its edges: `**said**` written as blocks
// in `See **Sami said bold** now.` leaves `Sami` and `bold` where the split drops the spaces beside
// the find, and `Sami ` and ` bold` where it drops none.
func (at TextblockAt) KeptOnSpace(mark Mark, span, r Range, written Written) []string {
	if (mark.Type != "strong" && mark.Type != "emphasis") || written.Empty {
		return nil
	}
	if written.Blocks {
		r = written.Removed
	}
	var kept []string
	if span.From < r.From && r.From < span.To {
		if runs, err := inlineRange(at.Node, at.Content.From-1, span.From, r.From); err == nil && len(runs) > 0 {
			text := TextContent(&Node{Type: "paragraph", Children: runs})
			if edge, _ := utf8.DecodeLastRuneInString(text); unicode.IsSpace(edge) && !joinsSpan(mark, written.First, at.writtenMarks(runs[len(runs)-1])) {
				kept = append(kept, text)
			}
		}
	}
	if span.From < r.To && r.To < span.To {
		if runs, err := inlineRange(at.Node, at.Content.From-1, r.To, span.To); err == nil && len(runs) > 0 {
			text := TextContent(&Node{Type: "paragraph", Children: runs})
			if edge, _ := utf8.DecodeRuneInString(text); unicode.IsSpace(edge) && !joinsSpan(mark, written.Last, at.writtenMarks(runs[0])) {
				kept = append(kept, text)
			}
		}
	}
	return kept
}

// TextOver is the text of the textblock that r covers, as a read serves it (TextContent). r must
// end between characters, as every range a matcher returns does (slice16).
func (at TextblockAt) TextOver(r Range) (string, error) {
	runs, err := inlineRange(at.Node, at.Content.From-1, r.From, r.To)
	if err != nil {
		return "", err
	}
	return TextContent(&Node{Type: "paragraph", Children: runs}), nil
}

// SpaceBeside is r and the whole run of the characters of space beside each of its inner edges
// across adjacent text runs, measured in UTF-16 units as every position is: the trailing space
// before r where r starts after the textblock's text does, and the leading space after r where r
// ends before that text does. That is what a write that splits the textblock at r's edges and
// drops the whitespace the split leaves at them removes: a link whose text beyond r is that
// whitespace alone goes whole, and no adjacent space stays behind at the split edge.
func (at TextblockAt) SpaceBeside(r Range, space string) (Range, error) {
	beside := r
	if r.From > at.Content.From {
		before, err := inlineRange(at.Node, at.Content.From-1, at.Content.From, r.From)
		if err != nil {
			return Range{}, err
		}
		for index := len(before) - 1; index >= 0; index-- {
			run := before[index]
			if run.Type != "text" {
				break
			}
			trimmed := strings.TrimRight(run.Text, space)
			beside.From -= len16(run.Text[len(trimmed):])
			if trimmed != "" {
				break
			}
		}
	}
	if r.To < at.Content.To {
		after, err := inlineRange(at.Node, at.Content.From-1, r.To, at.Content.To)
		if err != nil {
			return Range{}, err
		}
		for _, run := range after {
			if run.Type != "text" {
				break
			}
			trimmed := strings.TrimLeft(run.Text, space)
			beside.To += len16(run.Text[:len(run.Text)-len(trimmed)])
			if trimmed != "" {
				break
			}
		}
	}
	return beside, nil
}

// writtenAsItsText reports whether a link mark over runs is written as its own text: the runs'
// text is an address, and the link goes there under no title, as the readers link that text on its
// own (autolinkText) - a bare URL or an autolink, a scheme and what follows it, which goes to its
// text; a www link, which goes to `http://` and its text; and an email address, which goes to its
// mailto: URL. Such a link has no markup but that text, which shows where it goes.
func writtenAsItsText(mark Mark, runs []*Node) bool {
	if mark.Type != "link" {
		return false
	}
	if title, _ := mark.Attrs["title"].(string); title != "" {
		return false
	}
	text := ""
	for _, run := range runs {
		if run.Type != "text" {
			return false
		}
		text += run.Text
	}
	if text == "" {
		return false
	}
	href, _ := mark.Attrs["href"].(string)
	if href == text {
		return util.FindURLIndex([]byte(text)) == len(text)
	}
	if address, ok := strings.CutPrefix(href, "http://"); ok && address == text {
		return len(text) > len("www.") && strings.EqualFold(text[:len("www.")], "www.")
	}
	if address, ok := strings.CutPrefix(href, "mailto:"); ok && address == text {
		// An email autolink's address, `<ada@example.com>`, or one the text links on its own.
		if util.FindEmailIndex([]byte(text)) == len(text) {
			return true
		}
		found := findEmails(nil, text, 0, len(text))
		return len(found) == 1 && found[0].start == 0 && found[0].end == len(text)
	}
	return false
}

// lineMarkdown is paragraph written at a line's start, where the finder reads a find, and "" where
// the renderer refuses it.
func lineMarkdown(paragraph *Node) string {
	markdown, err := Render(&Node{Type: "doc", Children: []*Node{paragraph}})
	if err != nil {
		return ""
	}
	return strings.TrimSuffix(markdown, "\n")
}

// writtenMarks is the marks a node's text is written under: its visible marks, less a bare URL's
// link, which the parser links again on its own, or an autolink's, which its angle brackets write
// (isAngleURLLink), and less a www link's where the spelling writes it bare (wwwBare,
// isBareWWWLink). A node that is not text is written under none.
func writtenMarks(node *Node, escapePipes, wwwBare bool) []Mark {
	if node.Type != "text" {
		return nil
	}
	marks := visibleMarks(node.Marks)
	if isBareURLLink(node, marks, escapePipes) || isAngleURLLink(node, marks, escapePipes) || wwwBare && isBareWWWLink(node, marks, escapePipes) {
		marks = withoutMark(marks, "link")
	}
	return marks
}

func adjacentDelimiter(marks []Mark) byte {
	if len(marks) == 0 {
		return 0
	}
	return markDelimiter(marks[len(marks)-1])
}

func markDelimiter(mark Mark) byte {
	switch mark.Type {
	case "strong", "emphasis":
		return '*'
	case "strike_through":
		return '~'
	}
	return 0
}

// visibleMarks is the rendered marks of marks in writing order: nil when there are none, else a
// fresh slice the caller may filter in place (withoutMark) without touching marks.
func visibleMarks(marks []Mark) []Mark {
	out, kept := renderedMarks(marks)
	if len(out) == 0 {
		return nil
	}
	if kept {
		out = slices.Clone(out)
	}
	sortMarks(out)
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if renderMarkRank(out[j].Type) < renderMarkRank(out[i].Type) {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

func sharedMarks(left, right []Mark) int {
	limit := len(left)
	if len(right) < limit {
		limit = len(right)
	}
	for i := range limit {
		if !sameMark(left[i], right[i]) {
			return i
		}
	}
	return limit
}

func sameMark(left, right Mark) bool {
	return left.Type == right.Type && attrsEqual(left.Attrs, right.Attrs)
}

func containsSameMark(marks []Mark, mark Mark) bool {
	for _, other := range marks {
		if sameMark(other, mark) {
			return true
		}
	}
	return false
}

func renderMarkRank(markType string) int {
	switch markType {
	case "link":
		return 0
	case "strong":
		return 1
	case "emphasis":
		return 2
	case "strike_through":
		return 3
	case "inlineCode":
		return 4
	default:
		return 5
	}
}

func openMark(mark Mark) string {
	switch mark.Type {
	case "link":
		return "["
	case "strong":
		return "**"
	case "emphasis":
		return "*"
	case "strike_through":
		return "~~"
	case "inlineCode":
		return "`"
	default:
		return ""
	}
}

func closeMark(mark Mark, escapePipes bool) string {
	if mark.Type == "link" {
		href, _ := mark.Attrs["href"].(string)
		title, _ := mark.Attrs["title"].(string)
		return "](" + escapeLinkDestination(href, escapePipes) + titleSuffix(title, escapePipes) + ")"
	}
	return openMark(mark)
}
func withoutSameMark(marks []Mark, mark Mark) []Mark {
	out := make([]Mark, 0, len(marks))
	for _, other := range marks {
		if !sameMark(other, mark) {
			out = append(out, other)
		}
	}
	return out
}

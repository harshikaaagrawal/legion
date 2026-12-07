package pmdoc

import (
	"bytes"
	"cmp"
	"slices"
	"strings"

	"github.com/yuin/goldmark/ast"
)

// displayPlaces is where the display read of a text draws code, where the text's top-level blocks
// stand, each a range of the text's own bytes as it was handed in, and how many matches its tree
// marks (readDisplayPlaces).
type displayPlaces struct {
	// code is the bytes the read draws as code text, in order, with ranges that touch merged: each
	// byte of the text that a code span's text or a code block's text is copied from, and none the
	// read leaves out of it (appendCodeSpan, appendCode).
	code []textRange
	// skipped is the bytes the read leaves out between two bytes of one code text it draws, in
	// order (skip), such as the containers' prefixes before its later lines (a block quote's `>`
	// markers, a list item's indentation, an indented code block's own four columns) and a table
	// cell's backslash before `|`.
	skipped []textRange
	// fences is each fenced code block's opening line, in order: no text of the read, but where a
	// fenced block opens it draws a code block, so that one holding no line still draws code there.
	fences []textRange
	// blocks is the text's top-level blocks, in order, every byte of the text in one of them:
	// the front matter, and each block of the body from where it opens to where the next one
	// opens (displaySpans).
	blocks []textRange
	// marks is how many matches the tree the reader is shown marks (highlightSnippet).
	marks int
}

// drawsCode reports whether the read draws any code: a code text, or a fenced block that may hold
// none.
func (places displayPlaces) drawsCode() bool {
	return len(places.code) > 0 || len(places.fences) > 0
}

// readDisplayPlaces is the places of markdown's display read in mode, read by ReadForDisplay's own
// driver (readForDisplay), which hands placesRead each tree it draws, and the matches the tree
// ReadForDisplay answers marks, start and stop being the sentinels each match opens and closes
// with: the drawn tree is finished with the mode's steps (displayModeSteps) and its matches are
// counted by the walk that marks them for DisplaySnippetJSON (highlightSnippet), which rewrites
// this tree, read for nothing else. A read that leaves no tree, markdown displayRoot refuses as a
// whole or a panic, is literal text: it draws no code and is one block, and its marks are the
// literal text's. Each offset of the read is mapped back to the byte of markdown it stands for
// (offsetsBack).
func readDisplayPlaces(markdown string, mode DisplayMode, start, stop string) displayPlaces {
	var read placesRead
	_, marks := highlightSnippet(displayModeSteps(readForDisplay(markdown, mode, &read), mode), start, stop, false)
	if read.noTree {
		return displayPlaces{blocks: []textRange{{0, len(markdown)}}, marks: marks}
	}
	back := offsetsBack(markdown)
	return displayPlaces{
		code:    mergedRanges(mappedBack(read.code, back)),
		skipped: mergedRanges(mappedBack(read.skipped, back)),
		fences:  mergedRanges(mappedBack(read.fences, back)),
		blocks:  mappedBack(read.blocks, back),
		marks:   marks,
	}
}

// placesRead is readDisplayPlaces's visitor of the display read (displayVisitor): the places of the
// text the read reads, at its offsets.
type placesRead struct {
	// body is where the body starts, past the front matter.
	body                          int
	code, skipped, fences, blocks []textRange
	// pieces is the pieces of the code text read last (sourcePiece), its array reused for the next.
	pieces []sourcePiece
	// noTree says the read left no tree, and the places are none.
	noTree bool
}

func (read *placesRead) spans(body int, spans []textRange) {
	read.body = body
	read.blocks = make([]textRange, 0, len(spans)+1)
	if body > 0 {
		read.blocks = append(read.blocks, textRange{0, body})
	}
	for _, span := range spans {
		read.blocks = append(read.blocks, textRange{body + span.start, body + span.stop})
	}
}

func (read *placesRead) drawn(root ast.Node, body []byte, offset int) {
	read.appendDisplayCode(root, body, read.body+offset)
}

func (read *placesRead) literal() {
	read.noTree = true
}

// appendDisplayCode adds where root, body's tree as displayChildren drew it, draws code, each range
// moved by shift: to code, the bytes the text of each code span is copied from (appendCodeSpan),
// but not of a span in an image's alt text, which the read draws as words, and the bytes the text
// of each code block is copied from (fencedCodeTextPieces, codeBlockTextPieces); to skipped, the
// bytes the read leaves out between them (appendCode); and to fences, each fenced block's opening
// line, its info string among it, which the read draws as no text.
func (read *placesRead) appendDisplayCode(root ast.Node, body []byte, shift int) {
	_ = ast.Walk(root, func(node ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		switch node := node.(type) {
		case *ast.CodeSpan:
			if !insideImage(node) {
				read.appendCodeSpan(node, body, shift)
			}
			return ast.WalkSkipChildren, nil
		case *ast.FencedCodeBlock:
			if start := node.Pos(); start >= 0 && start < len(body) {
				end := len(body)
				if feed := bytes.IndexByte(body[start:], '\n'); feed >= 0 {
					end = start + feed
				}
				read.fences = append(read.fences, textRange{shift + start, shift + end})
			}
			fencedCodeTextPieces(node, body, &read.pieces)
			read.appendCode(read.pieces, shift)
			return ast.WalkSkipChildren, nil
		case *ast.CodeBlock:
			codeBlockTextPieces(node.Lines(), body, &read.pieces)
			read.appendCode(read.pieces, shift)
			return ast.WalkSkipChildren, nil
		}
		return ast.WalkContinue, nil
	})
}

// appendCodeSpan adds to code the bytes of body span's text is copied from, each range moved by
// shift: a span on one line is its one text, which goldmark took a space off each end of where both
// held one; a span over lines, or one a table cell's escaped pipes split, is the pieces of the text
// multilineCodeSpanText writes (multilineCodeSpanTextPieces).
func (read *placesRead) appendCodeSpan(span *ast.CodeSpan, body []byte, shift int) {
	if _, multiline := multilineCodeSpanTextPieces(span, body, &read.pieces); multiline {
		read.appendCode(read.pieces, shift)
		return
	}
	if text, _ := span.FirstChild().(*ast.Text); text != nil && text == span.LastChild() && text.Segment.Start < text.Segment.Stop {
		read.code = append(read.code, textRange{shift + text.Segment.Start, shift + text.Segment.Stop})
	}
}

// appendCode adds to code the bytes of the source that pieces, the pieces of a code text, copy,
// each range moved by shift, and to skipped the bytes between them (skip).
func (read *placesRead) appendCode(pieces []sourcePiece, shift int) {
	opened := len(read.code)
	for _, piece := range pieces {
		read.code = append(read.code, textRange{shift + piece.at, shift + piece.at + piece.to - piece.from})
	}
	read.skip(opened)
}

// skip adds to skipped the bytes between each two ranges of code from opened on, the ranges of
// one code text.
func (read *placesRead) skip(opened int) {
	for index := opened + 1; index < len(read.code); index++ {
		if previous := read.code[index-1]; previous.stop < read.code[index].start {
			read.skipped = append(read.skipped, textRange{previous.stop, read.code[index].start})
		}
	}
}

// offsetsBack is, for markdown as ReadForDisplay writes it (LineFeeds, then nulAsReplacement), the
// byte of markdown each byte of the written text stands for, and the end of markdown after them;
// nil where every byte stands at its own offset. The line feed a CR LF is written as stands for the
// carriage return, so a range that holds it holds both bytes, and each of the three bytes of the
// U+FFFD a U+0000 is written as stands for the U+0000. A lone carriage return is written as one
// line feed, which stands at its own offset.
func offsetsBack(markdown string) []int {
	if !strings.Contains(markdown, "\r\n") && strings.IndexByte(markdown, 0) < 0 {
		return nil
	}
	back := make([]int, 0, len(markdown)+2*strings.Count(markdown, "\x00")+1)
	for at := 0; at < len(markdown); at++ {
		switch {
		case markdown[at] == '\r' && at+1 < len(markdown) && markdown[at+1] == '\n':
			back = append(back, at)
			at++
		case markdown[at] == 0:
			back = append(back, at, at, at)
		default:
			back = append(back, at)
		}
	}
	return append(back, len(markdown))
}

// mappedBack is ranges, ranges of a normalized text, in place as ranges of the text it was
// written from (offsetsBack), or ranges as they stand where back is nil.
func mappedBack(ranges []textRange, back []int) []textRange {
	if back == nil {
		return ranges
	}
	for index, each := range ranges {
		ranges[index] = textRange{back[each.start], back[each.stop]}
	}
	return ranges
}

// mergedRanges is ranges in order, each run of ranges that overlap or touch one range, written in
// place.
func mergedRanges(ranges []textRange) []textRange {
	slices.SortFunc(ranges, func(a, b textRange) int { return cmp.Compare(a.start, b.start) })
	merged := ranges[:0]
	for _, each := range ranges {
		if last := len(merged) - 1; last >= 0 && each.start <= merged[last].stop {
			merged[last].stop = max(merged[last].stop, each.stop)
			continue
		}
		merged = append(merged, each)
	}
	return merged
}

// sourcePiece says that a text's bytes [from, to) are another text's bytes from at on, byte for
// byte: a part of an answer that is a part of its source, or of a code text the part of the source
// it is copied from. A list of them maps a text into the other, in the text's order, and a byte of
// the text no piece holds, a sentinel of an answer or a column a code text writes as a space,
// stands nowhere in the other.
type sourcePiece struct{ from, to, at int }

// appendPiece is pieces with text's [from, to) standing at at in the other text, joined to the
// last piece where it carries that one on; an empty range adds nothing.
func appendPiece(pieces []sourcePiece, from, to, at int) []sourcePiece {
	if from >= to {
		return pieces
	}
	if last := len(pieces) - 1; last >= 0 && pieces[last].to == from && pieces[last].at+pieces[last].to-pieces[last].from == at {
		pieces[last].to = to
		return pieces
	}
	return append(pieces, sourcePiece{from, to, at})
}

// piecesWithin is pieces, the pieces of a text in order, as the pieces of its bytes [from, to),
// their offsets counted from from: each cut to that range, written in place.
func piecesWithin(pieces []sourcePiece, from, to int) []sourcePiece {
	within := pieces[:0]
	for _, piece := range pieces {
		if start, stop := max(piece.from, from), min(piece.to, to); start < stop {
			within = append(within, sourcePiece{start - from, stop - from, piece.at + start - piece.from})
		}
	}
	return within
}

// appendUnmarkedPieces is pieces with marked, which stands at from in a text, standing at at in
// the other: every byte of marked but the sentinels start and stop, which stand nowhere there, is
// the other's next byte. A sentinel is read where strings.NewReplacer(start, "", stop, "") takes
// one out, start before stop at the same byte, and an empty one is none.
func appendUnmarkedPieces(pieces []sourcePiece, from int, marked string, at int, start, stop string) []sourcePiece {
	run := 0
	for index := 0; index < len(marked); {
		sentinel := 0
		switch {
		case start != "" && strings.HasPrefix(marked[index:], start):
			sentinel = len(start)
		case stop != "" && strings.HasPrefix(marked[index:], stop):
			sentinel = len(stop)
		}
		if sentinel == 0 {
			index++
			continue
		}
		pieces = appendPiece(pieces, from+run, from+index, at)
		at += index - run
		index += sentinel
		run = index
	}
	return appendPiece(pieces, from+run, from+len(marked), at)
}

// composedPieces maps a text through outer into a second text and through inner on into a third:
// the parts of each piece of outer that a piece of inner holds. Both are in order, and outer's
// pieces stand in the second text in order too, as a text the balancer only took bytes out of does.
func composedPieces(outer, inner []sourcePiece) []sourcePiece {
	composed := make([]sourcePiece, 0, len(outer)+len(inner))
	first := 0
	for _, piece := range outer {
		start, stop := piece.at, piece.at+piece.to-piece.from
		for first < len(inner) && inner[first].to <= start {
			first++
		}
		for _, next := range inner[first:] {
			if next.from >= stop {
				break
			}
			from, to := max(start, next.from), min(stop, next.to)
			composed = appendPiece(composed, piece.from+from-start, piece.from+to-start, next.at+from-next.from)
		}
	}
	return composed
}

// drawsOutside reports whether drawn, the places of an answer that pieces map into the source held
// is the places of, draws code that is not the source's code byte for byte (drawsCodeOutside): its
// code text where held draws no code text, a code text it joins across bytes it leaves out of it
// where held has bytes between them that its read does not leave out of a code text, a byte it
// leaves out of the middle of a code text where held draws one (skipsCode), or a fenced block it
// opens where held draws neither code text nor a fence's opening line. taken is the ranges of the
// source the balancer took out (takenFrom).
func (held displayPlaces) drawsOutside(drawn displayPlaces, pieces []sourcePiece, taken []textRange) bool {
	if drawsCodeOutside(drawn.code, drawn.skipped, pieces, held.code, held.skipped, taken) ||
		skipsCode(drawn.skipped, pieces, held.code) {
		return true
	}
	return len(drawn.fences) > 0 &&
		drawsCodeOutside(drawn.fences, nil, pieces, mergedRanges(slices.Concat(held.code, held.fences)), nil, taken)
}

// skipsCode reports whether a byte of skipped, the bytes an answer's read leaves out between two
// bytes of one code text it draws, maps by pieces to a byte of held, where the source's read draws
// code text: the code text the answer draws there runs on past a byte that the source's holds,
// as a table cell's code span does past the backslash of `\|` that a fenced block holding the
// table draws. The three lists are in order, and pieces map skipped into the source in order, so
// the walk reads each once.
func skipsCode(skipped []textRange, pieces []sourcePiece, held []textRange) bool {
	first, holding := 0, 0
	for _, gap := range skipped {
		for first < len(pieces) && pieces[first].to <= gap.start {
			first++
		}
		for _, piece := range pieces[first:] {
			if piece.from >= gap.stop {
				break
			}
			from, to := max(gap.start, piece.from), min(gap.stop, piece.to)
			if from >= to {
				continue
			}
			start, stop := piece.at+from-piece.from, piece.at+to-piece.from
			for holding < len(held) && held[holding].stop <= start {
				holding++
			}
			if holding < len(held) && held[holding].start < stop {
				return true
			}
		}
	}
	return false
}

// drawsCodeOutside reports whether an answer, whose display read draws code at drawn, its own
// ranges in order, and leaves out of a code text the bytes of gaps, each between two ranges of one
// code text, draws code that is not the source's code byte for byte: a byte that pieces map to a
// byte of the source held does not hold, held being where the source's read draws that code; two
// bytes of one range of drawn that map to bytes of the source with others between them, which
// the answer took out of that code; two bytes of one code text on either side of a gap that map
// to bytes of the source with others between them than the bytes of one range of skipped, the
// bytes the source's read leaves out between two bytes of one code text, so that the answer joins
// across the gap what the source draws apart, or takes code out of it there; or a byte that maps
// into a range of held that taken, the ranges of the source the balancer took out (takenFrom),
// holds a byte of, so that the code the answer draws there is shorter than the source's. A byte of
// the answer that no piece maps, a sentinel, stands nowhere in the source and holds nothing to
// check, and the bytes of the source on either side of it stand side by side. Each of the six
// lists is in order, and the bytes pieces map drawn to stand in the source in order too, as an
// answer cut from it and only shortened does, so the walk reads each list once, side by side.
func drawsCodeOutside(drawn, gaps []textRange, pieces []sourcePiece, held, skipped, taken []textRange) bool {
	// first is the first piece that ends past the code read, gap the first gap that ends at or past
	// its start, holding the first range of held that ends past the byte read, skip the first range
	// of skipped that ends at or past it, and cut the first range of taken that ends past holding's
	// start.
	first, gap, holding, skip, cut := 0, 0, 0, 0, 0
	// next is the byte of the source the code text's next mapped byte must be, -1 before its first;
	// across says a gap stands between the code text's last mapped byte and its next, so the
	// source may hold a range of skipped between theirs.
	next, across := -1, false
	for _, code := range drawn {
		for gap < len(gaps) && gaps[gap].stop < code.start {
			gap++
		}
		if gap < len(gaps) && gaps[gap].stop == code.start {
			across = true
		} else {
			next, across = -1, false
		}
		for first < len(pieces) && pieces[first].to <= code.start {
			first++
		}
		for _, piece := range pieces[first:] {
			if piece.from >= code.stop {
				break
			}
			from, to := max(code.start, piece.from), min(code.stop, piece.to)
			if from >= to {
				continue
			}
			start, stop := piece.at+from-piece.from, piece.at+to-piece.from
			if next >= 0 && start != next {
				if !across || start < next {
					return true
				}
				for skip < len(skipped) && skipped[skip].stop < start {
					skip++
				}
				if skip == len(skipped) || skipped[skip].start > next {
					return true
				}
			}
			across = false
			for holding < len(held) && held[holding].stop <= start {
				holding++
			}
			if holding == len(held) || held[holding].start > start || held[holding].stop < stop {
				return true
			}
			for cut < len(taken) && taken[cut].stop <= held[holding].start {
				cut++
			}
			if cut < len(taken) && taken[cut].start < held[holding].stop {
				return true
			}
			next = stop
		}
	}
	return false
}

// opensFenceOn reports whether the read opens a fenced code block on the line [start, stop) of
// the text: whether one of fences, each from its fence on to the end of its line, starts on it.
func (places displayPlaces) opensFenceOn(start, stop int) bool {
	at, _ := slices.BinarySearchFunc(places.fences, start, func(fence textRange, start int) int {
		return cmp.Compare(fence.start, start)
	})
	return at < len(places.fences) && places.fences[at].start < stop
}

// in is places, the places of a text that pieces map into a source, as places of the source: each
// range of code, each range skipped, which drawsCodeOutside reads of a source's places, and each
// fence line as the bytes of the source it holds (sourceRanges), and each block from the byte of
// the source its first byte maps to. A byte no piece maps, a sentinel, is no byte of the source,
// so a range it alone holds is none and a block that opens at it opens at the source's next byte.
// The marks are the text's tree's, which no map moves.
func (places displayPlaces) in(pieces []sourcePiece) displayPlaces {
	// offset is the byte of the source the text's byte at offset maps to, or the next one it does.
	offset := func(offset int) int {
		at, _ := slices.BinarySearchFunc(pieces, offset, func(piece sourcePiece, offset int) int {
			if piece.to <= offset {
				return -1
			}
			return 1
		})
		if at == len(pieces) {
			if at == 0 {
				return 0
			}
			return pieces[at-1].at + pieces[at-1].to - pieces[at-1].from
		}
		return pieces[at].at + max(offset-pieces[at].from, 0)
	}
	blocks := make([]textRange, len(places.blocks))
	for index, block := range places.blocks {
		blocks[index] = textRange{offset(block.start), offset(block.stop)}
	}
	return displayPlaces{
		code:    sourceRanges(places.code, pieces),
		skipped: sourceRanges(places.skipped, pieces),
		fences:  sourceRanges(places.fences, pieces),
		blocks:  blocks,
		marks:   places.marks,
	}
}

// sourceRanges is ranges, ranges of a text in order, as the bytes of a source that pieces map them
// to, in order, with ranges that touch merged; a byte no piece maps holds none.
func sourceRanges(ranges []textRange, pieces []sourcePiece) []textRange {
	var mapped []textRange
	first := 0
	for _, each := range ranges {
		for first < len(pieces) && pieces[first].to <= each.start {
			first++
		}
		for _, piece := range pieces[first:] {
			if piece.from >= each.stop {
				break
			}
			if from, to := max(each.start, piece.from), min(each.stop, piece.to); from < to {
				mapped = append(mapped, textRange{piece.at + from - piece.from, piece.at + to - piece.from})
			}
		}
	}
	return mergedRanges(mapped)
}

// takenFrom is the ranges of a text of size bytes that kept, the pieces of a text balanced from it
// (balanceCutMarkdown), holds no byte of: what the balancer took out, in order.
func takenFrom(kept []sourcePiece, size int) []textRange {
	var taken []textRange
	at := 0
	for _, piece := range kept {
		if piece.at > at {
			taken = append(taken, textRange{at, piece.at})
		}
		at = piece.at + piece.to - piece.from
	}
	if at < size {
		taken = append(taken, textRange{at, size})
	}
	return taken
}

// run is the run of top-level blocks of source, the text places were read from, that holds
// [from, to): from the start of the line the block holding the range's first byte opens on
// (snippetLineStart) to the end of the last line, blank lines aside, of the block holding its last
// byte (snippetLineEnd). It always holds the range.
func (places displayPlaces) run(source string, from, to int) (int, int) {
	holding := func(offset int) textRange {
		at, _ := slices.BinarySearchFunc(places.blocks, offset, func(each textRange, offset int) int {
			if each.stop <= offset {
				return -1
			}
			return 1
		})
		if at == len(places.blocks) {
			return textRange{0, len(source)}
		}
		return places.blocks[at]
	}
	first, last := holding(from), holding(to-1)
	stop := snippetLineEnd(source, last.start+len(strings.TrimRight(source[last.start:last.stop], " \t\r\n")))
	return min(snippetLineStart(source, first.start), from), max(stop, to)
}

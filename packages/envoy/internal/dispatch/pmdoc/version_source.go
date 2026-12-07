package pmdoc

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/yuin/goldmark/ast"

	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// SourceBlock is one block of a stored document version as VersionSource lists it, read from the
// version's own bytes rather than from a rendering of them.
type SourceBlock struct {
	// Path is where the block stands in the version's whole parse: the zero-based index of each
	// block on the way down from the document, in decimal, joined by dots, so "2.0" is the first
	// block of the document's third. Inline nodes have no path, and every other block has one: a
	// typed block, a paragraph, a list and its items, a quote, a table, its rows and its cells, a
	// footnote definition, and the empty paragraph the parse reads where the browser editor's
	// schema needs one (an empty container, a list item opening with another block).
	Path string
	// Type is the block's node type.
	Type string
	// SavedID is the block id the version's markdown names for the block, as its opening line
	// writes it. Only a typed block's opening line names one, so it is "" for every other block
	// and for a typed block whose line names none. Two blocks naming one id both keep it here: no
	// id is repaired or minted.
	SavedID string
	// Typed is where a typed block stands in the version's bytes and what its opening line holds;
	// nil for every other block.
	Typed *TypedSource
}

// TypedSource is a typed block of a stored version as its bytes stand: From and To are byte
// offsets into the version's markdown exactly as it was stored, its line endings and its U+0000
// characters included. From is where the block's opening fence starts, past the indentation of
// its line and the markers of the containers that hold it; To is where its closing line ends,
// before that line's line ending. A typed block that no line of its own closes ends where the
// typed block holding it ends, since that block's closing line closes both; one that a list item,
// a quote or a footnote definition holds ends at the end of the last line it holds that carries
// more than spaces and tabs. Attributes is each attribute of the type's schema that the opening
// line holds, in the schema's order, with the value as the line writes it, its character
// references decoded and no quotes, and the kind the schema declares it under: an attribute whose
// schema entry has `markdown: false` is listed too, since the version holds it, although the parse
// leaves it off the tree. It is nil for a line holding none.
type TypedSource struct {
	From, To   int
	Attributes []model.BlockAttributeValue
}

// VersionSource lists every block of markdown, a stored document version, in document order, a
// block ahead of the blocks it holds: its path in the version's whole parse, its type, the id its
// markdown names, and for a typed block, at every depth the parser admits one, its byte range in
// markdown and the attributes its opening line holds (TypedSource). It is the source a reader of a
// version's own bytes takes, rather than a rendering of them, whose ranges index markdown that
// was never stored.
//
// The parse reads markdown as every reader of a document does: each CR LF and each lone carriage
// return ends a line (LineFeeds), and each U+0000 reads as U+FFFD (parseMarkdown). Each range is
// mapped back to the bytes markdown holds, so it cuts them, line endings and all. It reads with the
// document parser (storedVersionReader), refusing what that parser refuses except the opening
// line parseStoredDirectiveOpen reads. A version holding an element this build does not know is
// ErrUnknownElement, as a stored rendering read back is refused (ParseRenderingWithBlockIDs). The
// parse spends the read-back's budget, since a stored version is a reading of what a write stored.
// It mints no block id, so it reads the same listing from the same bytes every time.
func VersionSource(markdown string) ([]SourceBlock, error) {
	normalized := LineFeeds(markdown)
	var blocks []SourceBlock
	_, err := parseMarkdown(storedVersionReader, normalized, fromStart, true, "", readBackBudget(), func(doc *Node, root ast.Node, _ []byte, rest int) {
		blocks = sourceBlocks(doc, typedSpans(root), storedOffsets(markdown, normalized, rest))
	})
	if err != nil {
		return nil, err
	}
	return blocks, nil
}

// storedVersionReader is blockReader marked as the reader of a stored version's own bytes
// (markdownReader.stored, parseStoredDirectiveOpen). VersionSource alone reads with it.
var storedVersionReader = markdownReader{md: blockReader.md, stored: true}

// typedSpan is one typed block of a parse's goldmark tree: its name, the attributes its opening
// line holds, and its range in the source parsed (TypedSource).
type typedSpan struct {
	name     string
	attrs    Attrs
	from, to int
}

// typedSpans is every typed block of root, a parse's goldmark tree, in document order, a block
// ahead of the blocks it holds, which is the order the conversion writes them into the tree
// (parseBlock). enclosing, in the walk, is the end of the typed block whose children are walked,
// or -1 where their parent is no typed block.
func typedSpans(root ast.Node) []typedSpan {
	var spans []typedSpan
	var walk func(parent ast.Node, enclosing int)
	walk = func(parent ast.Node, enclosing int) {
		for child := parent.FirstChild(); child != nil; child = child.NextSibling() {
			directive, typed := child.(*typedDirective)
			if !typed {
				if first := child.FirstChild(); first != nil && first.Type() == ast.TypeBlock {
					walk(child, -1)
				}
				continue
			}
			span := typedSpan{name: directive.Name, attrs: directive.Attrs, from: directive.opener, to: directive.end}
			if !directive.Closed && enclosing >= 0 {
				span.to = enclosing
			}
			spans = append(spans, span)
			walk(directive, span.to)
		}
	}
	walk(root, -1)
	return spans
}

// storedOffsets maps an offset into source, the bytes a parse of normalized read past rest bytes
// of front matter (parseMarkdown), to the offset of the same byte in markdown, the bytes stored:
// past the front matter, back over each U+FFFD the parse read in place of a U+0000
// (nulReplacements), and back over each CR LF that normalized holds as one line feed (LineFeeds).
// A lone carriage return took one byte and gave one, and moves nothing.
func storedOffsets(markdown, normalized string, rest int) func(int) int {
	var nuls nulReplacements
	if strings.IndexByte(normalized, 0) >= 0 {
		nuls = replacementsIn(normalized)
	}
	var joined []int
	if len(markdown) != len(normalized) {
		joined = joinedLineEndings(markdown, len(markdown)-len(normalized))
	}
	return func(offset int) int {
		offset += rest
		nuls.inMarkdown(&offset)
		earlier, _ := slices.BinarySearch(joined, offset)
		return offset + earlier
	}
}

// joinedLineEndings is where LineFeeds(markdown) holds each line feed it wrote for a CR LF of
// markdown, in order, each an offset into the text LineFeeds writes: the CR LF at markdown's i,
// after k CR LFs, is the line feed at i-k. joins is how many there are: the bytes LineFeeds took
// out, one carriage return for each.
func joinedLineEndings(markdown string, joins int) []int {
	joined := make([]int, 0, joins)
	for index := 0; index+1 < len(markdown); index++ {
		if markdown[index] == '\r' && markdown[index+1] == '\n' {
			joined = append(joined, index-len(joined))
			index++
		}
	}
	return joined
}

// sourceBlocks is the listing of doc, the tree converted from the goldmark tree spans were read
// from: each block that is no inline node, in document order, with its path, and each typed one
// with the next of spans, its range mapped to the stored bytes by stored. The conversion makes one
// typed node of each typed block, in the goldmark tree's order, and adds no typed node of its own,
// so the two orders agree; a listing that finds otherwise is a fault of the parser's, which
// parseMarkdown answers as ErrPanic.
func sourceBlocks(doc *Node, spans []typedSpan, stored func(int) int) []SourceBlock {
	var blocks []SourceBlock
	next := 0
	var walk func(parent *Node, prefix []byte)
	walk = func(parent *Node, prefix []byte) {
		for index, child := range parent.Children {
			if isInlineNodeType(child.Type) {
				continue
			}
			path := strconv.AppendInt(prefix, int64(index), 10)
			block := SourceBlock{Path: string(path), Type: child.Type, SavedID: blockIDOf(child)}
			if IsTypedBlock(child.Type) {
				if next == len(spans) || spans[next].name != child.Type {
					panic(fmt.Sprintf("the listing of a version reached typed block %s, a %s, past what the goldmark tree holds", block.Path, child.Type))
				}
				span := spans[next]
				next++
				block.Typed = &TypedSource{From: stored(span.from), To: stored(span.to), Attributes: heldAttributes(span)}
			}
			blocks = append(blocks, block)
			walk(child, append(path, '.'))
		}
	}
	walk(doc, nil)
	if next != len(spans) {
		panic(fmt.Sprintf("the listing of a version holds %d typed blocks where the goldmark tree holds %d", next, len(spans)))
	}
	return blocks
}

// heldAttributes is each attribute of span's type that its opening line holds, in the schema's
// order (TypedSource.Attributes). The parse refused the line before this where it holds one the
// schema does not declare (typedDirectiveRefusal).
func heldAttributes(span typedSpan) []model.BlockAttributeValue {
	typ, _ := typedBlock(span.name)
	var held []model.BlockAttributeValue
	for _, attribute := range typ.Attributes {
		if value, ok := span.attrs[attribute.Name].(string); ok {
			held = append(held, model.BlockAttributeValue{Name: attribute.Name, Value: value, Kind: string(attribute.Kind)})
		}
	}
	return held
}

package pmdoc

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// sourceAttribute is one held attribute as VersionSource lists it.
func sourceAttribute(name, value string, kind BlockAttributeKind) model.BlockAttributeValue {
	return model.BlockAttributeValue{Name: name, Value: value, Kind: string(kind)}
}

// wantTypedSource is what a test expects of one typed block of a listing: its path, type and the
// id its markdown names, the exact bytes its range cuts from the markdown, and the attributes its
// opening line holds. from is -1 where the test finds the bytes in the markdown itself, which
// they stand in once.
type wantTypedSource struct {
	path, typ, savedID string
	from, to           int
	text               string
	attributes         []model.BlockAttributeValue
}

// typedSourcesOf is each typed block of blocks, in the listing's order.
func typedSourcesOf(blocks []SourceBlock) []SourceBlock {
	var typed []SourceBlock
	for _, block := range blocks {
		if block.Typed != nil {
			typed = append(typed, block)
		}
	}
	return typed
}

// checkTypedSources holds every typed block of blocks, the listing of markdown, to want, in
// document order: its path, type and saved id, its range, the bytes the range cuts from markdown,
// and its held attributes.
func checkTypedSources(t *testing.T, name, markdown string, blocks []SourceBlock, want []wantTypedSource) {
	t.Helper()
	for _, block := range blocks {
		if (block.Typed != nil) != IsTypedBlock(block.Type) {
			t.Errorf("%s: block %s, a %s, has typed source %v", name, block.Path, block.Type, block.Typed)
		}
	}
	typed := typedSourcesOf(blocks)
	if len(typed) != len(want) {
		t.Fatalf("%s: %d typed blocks listed, want %d: %+v", name, len(typed), len(want), typed)
	}
	for index, block := range typed {
		expected := want[index]
		from, to := expected.from, expected.to
		if from < 0 {
			if count := strings.Count(markdown, expected.text); count != 1 {
				t.Fatalf("%s: the expected bytes of block %s stand %d times in the markdown, want once: %q", name, expected.path, count, expected.text)
			}
			from = strings.Index(markdown, expected.text)
			to = from + len(expected.text)
		}
		if block.Path != expected.path || block.Type != expected.typ || block.SavedID != expected.savedID {
			t.Errorf("%s: typed block %d is %s %q saved as %q, want %s %q saved as %q", name, index, block.Path, block.Type, block.SavedID, expected.path, expected.typ, expected.savedID)
		}
		if block.Typed.From != from || block.Typed.To != to {
			t.Errorf("%s: block %s spans [%d,%d), want [%d,%d)", name, block.Path, block.Typed.From, block.Typed.To, from, to)
			continue
		}
		if cut := markdown[block.Typed.From:block.Typed.To]; cut != expected.text {
			t.Errorf("%s: block %s cuts %q, want %q", name, block.Path, cut, expected.text)
		}
		if !reflect.DeepEqual(block.Typed.Attributes, expected.attributes) {
			t.Errorf("%s: block %s holds attributes %+v, want %+v", name, block.Path, block.Typed.Attributes, expected.attributes)
		}
	}
}

// listedPaths is each block of blocks as its path and its type, in the listing's order.
func listedPaths(blocks []SourceBlock) []string {
	paths := make([]string, len(blocks))
	for index, block := range blocks {
		paths[index] = block.Path + " " + block.Type
	}
	return paths
}

// fencedBody is a typed block's body as the daemon's PlanDocument cuts it from the block's bytes:
// what stands after its opening line and before the line feed of its closing line.
func fencedBody(text string) string {
	_, rest, _ := strings.Cut(text, "\n")
	closing := strings.LastIndexByte(rest, '\n')
	if closing < 0 {
		return ""
	}
	return rest[:closing]
}

// checkBodies holds the body the daemon cuts from each of typed, the typed blocks of markdown's
// listing in order, to bodies: fencedBody of the bytes the block's range cuts from markdown, never
// of the expected bytes. A range that does not lie inside markdown fails t.
func checkBodies(t *testing.T, name, markdown string, typed []SourceBlock, bodies []string) {
	t.Helper()
	if len(typed) < len(bodies) {
		t.Fatalf("%s: the listing holds %d typed blocks, want at least %d to cut bodies from: %+v", name, len(typed), len(bodies), typed)
	}
	for index, body := range bodies {
		block := typed[index]
		if block.Typed.From < 0 || block.Typed.From > block.Typed.To || block.Typed.To > len(markdown) {
			t.Errorf("%s: block %s spans [%d,%d) of %d bytes", name, block.Path, block.Typed.From, block.Typed.To, len(markdown))
			continue
		}
		if got := fencedBody(markdown[block.Typed.From:block.Typed.To]); got != body {
			t.Errorf("%s: the daemon's cut of block %s is %q, want %q", name, block.Path, got, body)
		}
	}
}

// oldSpecMarkdown is a stored version's exact bytes: a requirement whose opening line names its
// id, then two whose bare opening lines name nothing at all.
const oldSpecMarkdown = ":::requirement{#r-one}\nCafé 🧪 echo echo.\n:::\n\n:::requirement\nSame words.\n:::\n\n:::requirement\nSame words.\n:::\n"

// The listing of a stored version reads every typed block at the byte range its saved markdown
// gives it, with the id and the attributes its opening line holds: fixture literals whose lengths,
// hashes and ranges are stated beside them, independently of this package. A version's bytes are
// never rendered again: the range cuts the bytes as they were stored, the saved comment spans of a
// legacy mark included, and the daemon's cut of a task's body leaves its multibyte text whole,
// without a line feed. A typed block whose stored opening line names no attributes at all
// (`:::requirement`) is listed as that block, holding none; the document parser refuses the line
// in a write.
func TestTypedSourceRangesCutOriginalBytes(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name, markdown string
		size           int
		sum            string
		listed         []string
		typed          []wantTypedSource
		bodies         []string
	}{
		{
			name:     "A1 history-old-spec-v1.md",
			markdown: oldSpecMarkdown,
			size:     113,
			sum:      "273b5e02e7b4f4112f4dc1d774fd9567eed57efbde48b6903d1185ce8a28716d",
			listed:   []string{"0 requirement", "0.0 paragraph", "1 requirement", "1.0 paragraph", "2 requirement", "2.0 paragraph"},
			typed: []wantTypedSource{
				{path: "0", typ: "requirement", savedID: "r-one", from: 0, to: 48, text: ":::requirement{#r-one}\nCafé 🧪 echo echo.\n:::"},
				{path: "1", typ: "requirement", from: 50, to: 80, text: ":::requirement\nSame words.\n:::"},
				{path: "2", typ: "requirement", from: 82, to: 112, text: ":::requirement\nSame words.\n:::"},
			},
		},
		{
			name:     "A2 history-plan-v1.md",
			markdown: ":::plan_task{#t1 steps=\"implementer reviewer\" owner=\"ops\" merges=\"true\"}\nCafé 🧪 ship.\n:::\n\n:::plan_task{#t2 parent=\"dispatch://HIST-2/artifact/plan-md#b-t1\" needs=\"dispatch://HIST-2/artifact/plan-md#b-t1\"}\nCheck.\n:::\n",
			size:     221,
			sum:      "b86e3a5e0b928000b29c3e7f7f863c9ff770343f5dd62e709c13bfd300ddbcf0",
			listed:   []string{"0 plan_task", "0.0 paragraph", "1 plan_task", "1.0 paragraph"},
			typed: []wantTypedSource{
				{
					path: "0", typ: "plan_task", savedID: "t1", from: 0, to: 93,
					text: ":::plan_task{#t1 steps=\"implementer reviewer\" owner=\"ops\" merges=\"true\"}\nCafé 🧪 ship.\n:::",
					attributes: []model.BlockAttributeValue{
						sourceAttribute("steps", "implementer reviewer", BlockAttributeString),
						sourceAttribute("owner", "ops", BlockAttributeString),
						sourceAttribute("merges", "true", BlockAttributeEnum),
					},
				},
				{
					path: "1", typ: "plan_task", savedID: "t2", from: 95, to: 220,
					text: ":::plan_task{#t2 parent=\"dispatch://HIST-2/artifact/plan-md#b-t1\" needs=\"dispatch://HIST-2/artifact/plan-md#b-t1\"}\nCheck.\n:::",
					// Schema order, not the order the line writes them in.
					attributes: []model.BlockAttributeValue{
						sourceAttribute("needs", "dispatch://HIST-2/artifact/plan-md#b-t1", BlockAttributeBlockList),
						sourceAttribute("parent", "dispatch://HIST-2/artifact/plan-md#b-t1", BlockAttributeBlockList),
					},
				},
			},
			bodies: []string{"Café 🧪 ship.", "Check."},
		},
		{
			name:     "A3 history-check-v1.md",
			markdown: ":::check{#c-one serves=\"dispatch://HIST-1/spec#b-r-one@v1\" surface=\"api\" run=\"printf ok\" when=\"before_merge\" negative_control=\"print bad\"}\nPass café.\n:::\n",
			size:     155,
			sum:      "c45befb429f0693c668a40abef2ee798a4ba7cf9fd6448830de9ba51571f98d6",
			listed:   []string{"0 check", "0.0 paragraph"},
			typed: []wantTypedSource{{
				path: "0", typ: "check", savedID: "c-one", from: 0, to: 154,
				text: ":::check{#c-one serves=\"dispatch://HIST-1/spec#b-r-one@v1\" surface=\"api\" run=\"printf ok\" when=\"before_merge\" negative_control=\"print bad\"}\nPass café.\n:::",
				attributes: []model.BlockAttributeValue{
					sourceAttribute("serves", "dispatch://HIST-1/spec#b-r-one@v1", BlockAttributeBlockList),
					sourceAttribute("surface", "api", BlockAttributeEnum),
					sourceAttribute("run", "printf ok", BlockAttributeString),
					sourceAttribute("when", "before_merge", BlockAttributeEnum),
					sourceAttribute("negative_control", "print bad", BlockAttributeString),
				},
			}},
			bodies: []string{"Pass café."},
		},
		{
			name:     "A4 history-decision-v1.md",
			markdown: ":::decision{#d-one uncertainty=\"high\" uncertainty_reason=\"Need evidence.\"}\nKeep café.\n:::\n",
			size:     91,
			sum:      "1736c7f475bd1ecc078b0eaa2571264b67b25fbe4b8188ca8efcbf7d9641aefa",
			listed:   []string{"0 decision", "0.0 paragraph"},
			typed: []wantTypedSource{{
				path: "0", typ: "decision", savedID: "d-one", from: 0, to: 90,
				text: ":::decision{#d-one uncertainty=\"high\" uncertainty_reason=\"Need evidence.\"}\nKeep café.\n:::",
				attributes: []model.BlockAttributeValue{
					sourceAttribute("uncertainty", "high", BlockAttributeEnum),
					sourceAttribute("uncertainty_reason", "Need evidence.", BlockAttributeString),
				},
			}},
		},
		{
			name:     "A5 history-marked-v1.md",
			markdown: ":::requirement{#r-mark}\necho <span data-proof=\"comment\" data-id=\"m-second\" data-by=\"user:alice\">echo</span> café.\n:::\n",
			size:     119,
			sum:      "f0cb390bb60d142565e0b215812a9ebe3b9e7e706f421a95bb778ddd549868ae",
			listed:   []string{"0 requirement", "0.0 paragraph"},
			typed: []wantTypedSource{{
				path: "0", typ: "requirement", savedID: "r-mark", from: 0, to: 118,
				text: ":::requirement{#r-mark}\necho <span data-proof=\"comment\" data-id=\"m-second\" data-by=\"user:alice\">echo</span> café.\n:::",
			}},
		},
		{
			name:     "A6 history-fragmented-v1.md",
			markdown: ":::requirement{#r-frag}\n<span data-proof=\"comment\" data-id=\"m-frag\" data-by=\"user:alice\">first</span> gap <span data-proof=\"comment\" data-id=\"m-frag\" data-by=\"user:alice\">last</span>.\n:::\n",
			size:     188,
			sum:      "2fbd5c21af38b7c672372b1e2686cc1c50bf649492fa75eda74958aaa78f5efc",
			listed:   []string{"0 requirement", "0.0 paragraph"},
			typed: []wantTypedSource{{
				path: "0", typ: "requirement", savedID: "r-frag", from: 0, to: 187,
				text: ":::requirement{#r-frag}\n<span data-proof=\"comment\" data-id=\"m-frag\" data-by=\"user:alice\">first</span> gap <span data-proof=\"comment\" data-id=\"m-frag\" data-by=\"user:alice\">last</span>.\n:::",
			}},
		},
		{
			name:     "A7 history-cross-block-v1.md",
			markdown: ":::requirement{#r-cross}\n<span data-proof=\"comment\" data-id=\"m-cross\" data-by=\"user:alice\">left</span>\n\n<span data-proof=\"comment\" data-id=\"m-cross\" data-by=\"user:alice\">right</span>.\n:::\n",
			size:     188,
			sum:      "4545d8063506c4a35b0dd5f68bd06e4fa050d28b5754f5968d75dadeb06fac73",
			listed:   []string{"0 requirement", "0.0 paragraph", "0.1 paragraph"},
			typed: []wantTypedSource{{
				path: "0", typ: "requirement", savedID: "r-cross", from: 0, to: 187,
				text: ":::requirement{#r-cross}\n<span data-proof=\"comment\" data-id=\"m-cross\" data-by=\"user:alice\">left</span>\n\n<span data-proof=\"comment\" data-id=\"m-cross\" data-by=\"user:alice\">right</span>.\n:::",
			}},
		},
		{
			name:     "A8 version 2",
			markdown: ":::requirement{#r-eight}\nEight <span data-proof=\"comment\" data-id=\"m-eight\" data-by=\"user:alice\">saved</span>.\n:::\n",
			size:     115,
			sum:      "60e90eb1e101013eeeac320d357c74c4a3b27f9ea25fef2537b9637566fc6790",
			listed:   []string{"0 requirement", "0.0 paragraph"},
			typed: []wantTypedSource{{
				path: "0", typ: "requirement", savedID: "r-eight", from: 0, to: 114,
				text: ":::requirement{#r-eight}\nEight <span data-proof=\"comment\" data-id=\"m-eight\" data-by=\"user:alice\">saved</span>.\n:::",
			}},
		},
		{
			name:     "A9 version 2",
			markdown: ":::plan_task{#t9}\nConverted task.\n:::\n",
			size:     38,
			sum:      "50b3f8668cd07573a35c8cd16f1a084c2b0850d3272623d5eb7d909bdb1fa96b",
			listed:   []string{"0 plan_task", "0.0 paragraph"},
			typed: []wantTypedSource{{
				path: "0", typ: "plan_task", savedID: "t9", from: 0, to: 37,
				text: ":::plan_task{#t9}\nConverted task.\n:::",
			}},
			bodies: []string{"Converted task."},
		},
	} {
		sum := sha256.Sum256([]byte(row.markdown))
		if len(row.markdown) != row.size || hex.EncodeToString(sum[:]) != row.sum {
			t.Fatalf("%s: the literal is %d bytes of sha256 %x, want %d bytes of %s", row.name, len(row.markdown), sum, row.size, row.sum)
		}
		blocks, err := VersionSource(row.markdown)
		if err != nil {
			t.Fatalf("%s: VersionSource: %v", row.name, err)
		}
		if got := listedPaths(blocks); !reflect.DeepEqual(got, row.listed) {
			t.Errorf("%s: listed %q, want %q", row.name, got, row.listed)
		}
		checkTypedSources(t, row.name, row.markdown, blocks, row.typed)
		// The daemon cuts a body from the range the listing gives, never from the expected bytes.
		checkBodies(t, row.name, row.markdown, typedSourcesOf(blocks), row.bodies)
		again, err := VersionSource(row.markdown)
		if err != nil || !reflect.DeepEqual(again, blocks) {
			t.Errorf("%s: a second listing is %+v (%v), want the first, %+v", row.name, again, err, blocks)
		}
	}
	if _, err := Parse(oldSpecMarkdown); !errors.Is(err, ErrSchema) || !strings.Contains(err.Error(), malformedDirectiveReason) {
		t.Errorf("Parse of a document holding `:::requirement` = %v, want the refusal of a malformed directive: only a stored version's listing reads the line", err)
	}
	if _, err := ParseForWrite(oldSpecMarkdown, nil); !errors.Is(err, ErrSchema) || !strings.Contains(err.Error(), malformedDirectiveReason) {
		t.Errorf("ParseForWrite of a document holding `:::requirement` = %v, want the refusal of a malformed directive", err)
	}
	// The listing's own reading is of a typed block the schema declares; any other bare name is
	// the malformed directive the document parser refuses.
	if _, err := VersionSource(":::unknown\nBody.\n:::\n"); !errors.Is(err, ErrSchema) || !strings.Contains(err.Error(), malformedDirectiveReason) {
		t.Errorf("the listing of a version holding `:::unknown` = %v, want the refusal of a malformed directive", err)
	}
}

// A version stored with CR LF line endings, with lone carriage returns, or holding U+0000, in its
// front matter too, is listed at the byte ranges of those bytes as stored: the parse reads each
// line ending as a line feed and U+0000 as U+FFFD, as every reader of a document does, and reads
// front matter apart from the blocks after it, and the listing maps each offset back, so a range
// cuts the stored bytes, line endings and all. Its offsets count bytes, never characters: two
// tasks after a multibyte paragraph, holding multibyte bodies and a multibyte attribute value,
// stand where their bytes do.
func TestSourceRangesKeepCRLFAndMultibyteBytes(t *testing.T) {
	t.Parallel()
	const markdown = "Préface 🧪 € 中.\n\n:::plan_task{#t1 owner=\"Zoë 🧪\" steps=\"implementer reviewer\"}\nCafé 🧪 ship.\n:::\n\n:::plan_task{#t2 needs=\"dispatch://HIST-2/artifact/plan-md#b-t1\"}\n中文 € é.\n:::\n"
	const first = ":::plan_task{#t1 owner=\"Zoë 🧪\" steps=\"implementer reviewer\"}\nCafé 🧪 ship.\n:::"
	const second = ":::plan_task{#t2 needs=\"dispatch://HIST-2/artifact/plan-md#b-t1\"}\n中文 € é.\n:::"
	firstAttributes := []model.BlockAttributeValue{
		sourceAttribute("steps", "implementer reviewer", BlockAttributeString),
		sourceAttribute("owner", "Zoë 🧪", BlockAttributeString),
	}
	secondAttributes := []model.BlockAttributeValue{
		sourceAttribute("needs", "dispatch://HIST-2/artifact/plan-md#b-t1", BlockAttributeBlockList),
	}
	listed := []string{"0 paragraph", "1 plan_task", "1.0 paragraph", "2 plan_task", "2.0 paragraph"}
	for _, row := range []struct {
		name, ending                   string
		firstAt, secondAt, secondUntil int
	}{
		// Offsets an independent count of the literal's UTF-8 bytes gives.
		{name: "line feeds", ending: "\n", firstAt: 24, secondAt: 111, secondUntil: 195},
		{name: "CR LF", ending: "\r\n", firstAt: 26, secondAt: 117, secondUntil: 203},
		{name: "lone carriage returns", ending: "\r", firstAt: 24, secondAt: 111, secondUntil: 195},
	} {
		stored := strings.ReplaceAll(markdown, "\n", row.ending)
		firstText, secondText := strings.ReplaceAll(first, "\n", row.ending), strings.ReplaceAll(second, "\n", row.ending)
		blocks, err := VersionSource(stored)
		if err != nil {
			t.Fatalf("%s: VersionSource: %v", row.name, err)
		}
		if got := listedPaths(blocks); !reflect.DeepEqual(got, listed) {
			t.Errorf("%s: listed %q, want %q", row.name, got, listed)
		}
		checkTypedSources(t, row.name, stored, blocks, []wantTypedSource{
			{path: "1", typ: "plan_task", savedID: "t1", from: row.firstAt, to: row.firstAt + len(firstText), text: firstText, attributes: firstAttributes},
			{path: "2", typ: "plan_task", savedID: "t2", from: row.secondAt, to: row.secondUntil, text: secondText, attributes: secondAttributes},
		})
		if characters := utf8.RuneCountInString(stored[:row.secondAt]); characters == row.secondAt {
			t.Errorf("%s: the second task stands %d characters in, as many as its bytes; the fixture shows no byte count", row.name, characters)
		}
	}
	lineFeeds, err := VersionSource(markdown)
	if err != nil {
		t.Fatalf("VersionSource: %v", err)
	}
	checkBodies(t, "line feeds", markdown, typedSourcesOf(lineFeeds), []string{"Café 🧪 ship.", "中文 € é."})

	const withNul = "a\x00b\r\n\r\n:::requirement{#r-nul}\r\nx\x00y\r\n:::\r\n"
	blocks, err := VersionSource(withNul)
	if err != nil {
		t.Fatalf("a version holding U+0000: %v", err)
	}
	checkTypedSources(t, "U+0000 and CR LF", withNul, blocks, []wantTypedSource{
		{path: "1", typ: "requirement", savedID: "r-nul", from: 7, to: 39, text: ":::requirement{#r-nul}\r\nx\x00y\r\n:::"},
	})

	// Front matter holding U+0000 and ending its lines with CR LF: the parse reads the blocks after
	// it from where it ends, and the listing counts the range from the version's first byte.
	const withFrontmatter = "---\r\ntitle: a\x00b\r\n---\r\n\r\n:::requirement{#r-front}\r\nx\x00y\r\n:::\r\n"
	blocks, err = VersionSource(withFrontmatter)
	if err != nil {
		t.Fatalf("a version opening with front matter: %v", err)
	}
	if got, want := listedPaths(blocks), []string{"0 frontmatter", "1 requirement", "1.0 paragraph"}; !reflect.DeepEqual(got, want) {
		t.Errorf("front matter, U+0000 and CR LF: listed %q, want %q", got, want)
	}
	checkTypedSources(t, "front matter, U+0000 and CR LF", withFrontmatter, blocks, []wantTypedSource{
		{path: "1", typ: "requirement", savedID: "r-front", from: 24, to: 58, text: ":::requirement{#r-front}\r\nx\x00y\r\n:::"},
	})
}

// A typed block at every level a document admits one - inside another typed block, a list item,
// a quote, a quote in a quote, a footnote definition - is listed at the range of its own bytes as
// the version stored them, whatever form its fences take: a longer fence, an indented opening
// line, an opening line after a tab that ends a quote's or a list item's marker, a closing line
// indented past its opener or with spaces after its colons, a fence line inside fenced code, an
// `id="…"` and attributes separated by two spaces and written out of the schema's order, and lines
// of a container's markers inside its range. A typed block no line of its own closes ends at the
// last line it holds, or, in a typed block, at the closing line that closes both. Every attribute
// its opening line holds is listed as the line writes it, in the schema's order, a server
// attribute and one whose schema entry has `markdown: false` (a decision's `decided_by` and
// `kept_by`) included, although the parse drops the latter from the tree. Each document is read
// with line feeds and again with CR LF, and the ranges cut the same bytes from both.
func TestNestedTypedSourceRangesDoNotNormalize(t *testing.T) {
	t.Parallel()
	corpus := func(name string) string {
		markdown, err := os.ReadFile("testdata/corpus/" + name)
		if err != nil {
			t.Fatalf("read the corpus document %s: %v", name, err)
		}
		return string(markdown)
	}
	callout := func(kind, title string) []model.BlockAttributeValue {
		return []model.BlockAttributeValue{
			sourceAttribute("kind", kind, BlockAttributeEnum),
			sourceAttribute("title", title, BlockAttributeString),
		}
	}
	for _, row := range []struct {
		name, markdown string
		listed         []string
		typed          []wantTypedSource
	}{
		{
			name:     "a decision holding a reading",
			markdown: "::::decision{kept_by=\"user:alice\"  id=\"d-one\" uncertainty=\"low\" decided_by=\"user:bob\"}\nWe ship on Friday.\n\n:::reading{#r1}\nThe agent reads it as Friday.\n:::  \n::::\n",
			listed:   []string{"0 decision", "0.0 paragraph", "0.1 reading", "0.1.0 paragraph"},
			typed: []wantTypedSource{
				{
					path: "0", typ: "decision", savedID: "d-one", from: -1,
					text: "::::decision{kept_by=\"user:alice\"  id=\"d-one\" uncertainty=\"low\" decided_by=\"user:bob\"}\nWe ship on Friday.\n\n:::reading{#r1}\nThe agent reads it as Friday.\n:::  \n::::",
					attributes: []model.BlockAttributeValue{
						sourceAttribute("uncertainty", "low", BlockAttributeEnum),
						sourceAttribute("decided_by", "user:bob", BlockAttributeActor),
						sourceAttribute("kept_by", "user:alice", BlockAttributeActor),
					},
				},
				{path: "0.1", typ: "reading", savedID: "r1", from: -1, text: ":::reading{#r1}\nThe agent reads it as Friday.\n:::  "},
			},
		},
		{
			name:     "a callout no line of its own closes, inside another",
			markdown: "::::callout{#outer kind=\"note\" title=\"Outer\"}\nBefore.\n\n:::callout{#inner kind=\"warning\" title=\"Inner\"}\nInside.\n::::\n",
			listed:   []string{"0 callout", "0.0 paragraph", "0.1 callout", "0.1.0 paragraph"},
			typed: []wantTypedSource{
				{
					path: "0", typ: "callout", savedID: "outer", from: -1, attributes: callout("note", "Outer"),
					text: "::::callout{#outer kind=\"note\" title=\"Outer\"}\nBefore.\n\n:::callout{#inner kind=\"warning\" title=\"Inner\"}\nInside.\n::::",
				},
				// The outer block's closing line closes both.
				{
					path: "0.1", typ: "callout", savedID: "inner", from: -1, attributes: callout("warning", "Inner"),
					text: ":::callout{#inner kind=\"warning\" title=\"Inner\"}\nInside.\n::::",
				},
			},
		},
		{
			name:     "callout-nested.md",
			markdown: corpus("callout-nested.md"),
			listed: []string{
				"0 callout", "0.0 paragraph", "0.1 callout", "0.1.0 paragraph", "1 callout", "1.0 code_block", "2 paragraph", "3 paragraph",
				"4 callout", "4.0 code_block", "5 paragraph", "6 callout", "6.0 callout", "6.0.0 paragraph",
			},
			typed: []wantTypedSource{
				{
					path: "0", typ: "callout", savedID: "callout-nested-1", from: -1, attributes: callout("note", "Outer"),
					text: "::::callout{#callout-nested-1 kind=\"note\" title=\"Outer\"}\nOuter text.\n\n:::callout{#callout-nested-2 kind=\"warning\" title=\"Inner\"}\nInner text.\n:::\n::::",
				},
				{
					path: "0.1", typ: "callout", savedID: "callout-nested-2", from: -1, attributes: callout("warning", "Inner"),
					text: ":::callout{#callout-nested-2 kind=\"warning\" title=\"Inner\"}\nInner text.\n:::",
				},
				{
					path: "1", typ: "callout", savedID: "callout-nested-3", from: -1, attributes: callout("note", "Code"),
					text: "::::callout{#callout-nested-3 kind=\"note\" title=\"Code\"}\n```text\na\n:::\nb\n```\n::::",
				},
				{
					path: "4", typ: "callout", savedID: "ind", from: -1, attributes: callout("note", "T"),
					text: "::::callout{#ind kind=\"note\" title=\"T\"}\n      b\n  ::::",
				},
				{
					path: "6", typ: "callout", savedID: "ino", from: -1, attributes: callout("note", "T"),
					text: "::::callout{#ino kind=\"note\" title=\"T\"}\n  :::callout{#inn kind=\"note\" title=\"T\"}\n  a\n     :::\n  ::::",
				},
				{
					path: "6.0", typ: "callout", savedID: "inn", from: -1, attributes: callout("note", "T"),
					text: ":::callout{#inn kind=\"note\" title=\"T\"}\n  a\n     :::",
				},
			},
		},
		{
			name:     "typed-block-opening-a-list-item-then-blank-lines.md",
			markdown: corpus("typed-block-opening-a-list-item-then-blank-lines.md"),
			listed: []string{
				"0 paragraph", "1 bullet_list", "1.0 list_item", "1.0.0 paragraph", "1.0.1 callout", "1.0.1.0 paragraph",
				"2 paragraph", "3 bullet_list", "3.0 list_item", "3.0.0 paragraph", "3.0.1 callout", "3.0.1.0 paragraph",
				"3.1 list_item", "3.1.0 paragraph", "4 paragraph", "5 ordered_list", "5.0 list_item", "5.0.0 paragraph",
				"5.0.1 callout", "5.0.1.0 bullet_list", "5.0.1.0.0 list_item", "5.0.1.0.0.0 paragraph", "5.1 list_item",
				"5.1.0 paragraph", "6 paragraph", "7 bullet_list", "7.0 list_item", "7.0.0 paragraph", "7.0.1 bullet_list",
				"7.0.1.0 list_item", "7.0.1.0.0 paragraph", "7.0.1.0.1 callout", "7.0.1.0.1.0 paragraph", "7.0.2 paragraph",
			},
			typed: []wantTypedSource{
				{path: "1.0.1", typ: "callout", savedID: "l1", from: -1, attributes: callout("note", "T"), text: ":::callout{#l1 kind=\"note\" title=\"T\"}\n  a\n  :::"},
				{path: "3.0.1", typ: "callout", savedID: "l2", from: -1, attributes: callout("note", "T"), text: ":::callout{#l2 kind=\"note\" title=\"T\"}\n  a\n  :::"},
				{path: "5.0.1", typ: "callout", savedID: "l3", from: -1, attributes: callout("note", "T"), text: ":::callout{#l3 kind=\"note\" title=\"T\"}\n   - a\n   :::"},
				{path: "7.0.1.0.1", typ: "callout", savedID: "l4", from: -1, attributes: callout("note", "T"), text: ":::callout{#l4 kind=\"note\" title=\"T\"}\n    a\n    :::"},
			},
		},
		{
			name:     "typed-block-in-a-quote-ending-in-blank-lines.md",
			markdown: corpus("typed-block-in-a-quote-ending-in-blank-lines.md"),
			listed: []string{
				"0 paragraph", "1 blockquote", "1.0 callout", "1.0.0 paragraph", "2 paragraph", "3 blockquote", "3.0 callout",
				"3.0.0 paragraph", "4 paragraph", "5 blockquote", "5.0 callout", "5.0.0 paragraph", "6 paragraph",
				"7 blockquote", "7.0 blockquote", "7.0.0 callout", "7.0.0.0 paragraph", "7.1 paragraph",
			},
			typed: []wantTypedSource{
				// No line closes it: it ends at the last line it holds, not at the quote's empty lines.
				{path: "1.0", typ: "callout", savedID: "q1", from: -1, attributes: callout("note", "T"), text: ":::callout{#q1 kind=\"note\" title=\"T\"}\n> a"},
				{path: "3.0", typ: "callout", savedID: "q2", from: -1, attributes: callout("note", "T"), text: ":::callout{#q2 kind=\"note\" title=\"T\"}\n> a\n> :::"},
				{path: "5.0", typ: "callout", savedID: "q3", from: -1, attributes: callout("note", "T"), text: ":::callout{#q3 kind=\"note\" title=\"T\"}\n> a\n>\n>\n> :::"},
				// Its quote ends at the outer quote's empty line, which it does not hold.
				{path: "7.0.0", typ: "callout", savedID: "q4", from: -1, attributes: callout("note", "T"), text: ":::callout{#q4 kind=\"note\" title=\"T\"}\n> > a"},
			},
		},
		{
			name:     "footnote-definition-ask-opening-with-a-list.md",
			markdown: corpus("footnote-definition-ask-opening-with-a-list.md"),
			listed: []string{
				"0 footnote_definition", "0.0 paragraph", "0.1 ask", "0.1.0 paragraph", "0.1.1 bullet_list", "0.1.1.0 list_item",
				"0.1.1.0.0 paragraph", "0.1.1.1 list_item", "0.1.1.1.0 paragraph", "1 paragraph",
			},
			typed: []wantTypedSource{{
				path: "0.1", typ: "ask", savedID: "ask-1", from: -1,
				text: ":::ask{#ask-1 urgency=\"med\" multiple=\"false\" state=\"open\"}\n    - REST: Matches the existing platform\n    - gRPC: Adds streaming\n    :::",
				attributes: []model.BlockAttributeValue{
					sourceAttribute("urgency", "med", BlockAttributeEnum),
					sourceAttribute("multiple", "false", BlockAttributeBool),
					sourceAttribute("state", "open", BlockAttributeEnum),
				},
			}},
		},
		{
			name:     "typed-block-with-a-server-attribute.md",
			markdown: corpus("typed-block-with-a-server-attribute.md"),
			listed:   []string{"0 ask", "0.0 paragraph", "0.1 bullet_list", "0.1.0 list_item", "0.1.0.0 paragraph"},
			typed: []wantTypedSource{{
				path: "0", typ: "ask", savedID: "q2", from: 0, to: 288,
				text: ":::ask{#q2 urgency=\"blocking\" multiple=\"false\" state=\"resolved\" answered_by=\"alice\" answered_at=\"2026-09-12T13:20:00Z\" selected=\"[&#x22;REST&#x22;]\" answer=\"Ship REST first.\" copied_from=\"q1\" copied_from_document=\"spec\"}\nWhich transport should we expose?\n\n* REST: matches the platform\n:::",
				attributes: []model.BlockAttributeValue{
					sourceAttribute("urgency", "blocking", BlockAttributeEnum),
					sourceAttribute("multiple", "false", BlockAttributeBool),
					sourceAttribute("state", "resolved", BlockAttributeEnum),
					sourceAttribute("answered_by", "alice", BlockAttributeActor),
					sourceAttribute("answered_at", "2026-09-12T13:20:00Z", BlockAttributeTimestamp),
					// The value the line holds, its character references decoded.
					sourceAttribute("selected", `["REST"]`, BlockAttributeStringList),
					sourceAttribute("answer", "Ship REST first.", BlockAttributeString),
					sourceAttribute("copied_from", "q1", BlockAttributeString),
					sourceAttribute("copied_from_document", "spec", BlockAttributeString),
				},
			}},
		},
		{
			name:     "item-unclosed-callout-paragraph-ending-in-a-blank-line.md",
			markdown: corpus("item-unclosed-callout-paragraph-ending-in-a-blank-line.md"),
			listed:   []string{"0 bullet_list", "0.0 list_item", "0.0.0 paragraph", "0.0.1 callout", "0.0.1.0 paragraph"},
			typed: []wantTypedSource{
				{path: "0.0.1", typ: "callout", savedID: "c1", from: -1, attributes: callout("note", "T"), text: ":::callout{#c1 kind=\"note\" title=\"T\"}\n  para"},
			},
		},
		{
			name:     "a callout after a tab that ends a quote's marker",
			markdown: ">\t:::callout{#qt kind=\"note\" title=\"T\"}\n> a\n> :::\n",
			listed:   []string{"0 blockquote", "0.0 callout", "0.0.0 paragraph"},
			typed: []wantTypedSource{
				// The quote takes one of the tab's three columns, and the parse reads the other two
				// as spaces before the fence: the range starts at the fence's own byte.
				{path: "0.0", typ: "callout", savedID: "qt", from: 2, to: 49, attributes: callout("note", "T"), text: ":::callout{#qt kind=\"note\" title=\"T\"}\n> a\n> :::"},
			},
		},
		{
			name:     "a callout after a tab that ends a list item's marker",
			markdown: "-\t:::callout{#lt kind=\"note\" title=\"T\"}\n    a\n    :::\n",
			listed:   []string{"0 bullet_list", "0.0 list_item", "0.0.0 paragraph", "0.0.1 callout", "0.0.1.0 paragraph"},
			typed: []wantTypedSource{
				{path: "0.0.1", typ: "callout", savedID: "lt", from: 2, to: 53, attributes: callout("note", "T"), text: ":::callout{#lt kind=\"note\" title=\"T\"}\n    a\n    :::"},
			},
		},
	} {
		for _, ending := range []string{"\n", "\r\n"} {
			name := row.name
			if ending == "\r\n" {
				name += " with CR LF"
			}
			stored := strings.ReplaceAll(row.markdown, "\n", ending)
			blocks, err := VersionSource(stored)
			if err != nil {
				t.Fatalf("%s: VersionSource: %v", name, err)
			}
			if got := listedPaths(blocks); !reflect.DeepEqual(got, row.listed) {
				t.Errorf("%s: listed %q, want %q", name, got, row.listed)
			}
			want := make([]wantTypedSource, len(row.typed))
			for index, typed := range row.typed {
				if ending != "\n" {
					// The same block's bytes with the other line ending, found where they stand.
					typed.text, typed.from = strings.ReplaceAll(typed.text, "\n", ending), -1
				}
				want[index] = typed
			}
			checkTypedSources(t, name, stored, blocks, want)
		}
	}
}

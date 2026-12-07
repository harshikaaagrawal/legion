package text

import (
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// A body that writes the same party inside code and outside it names it: the occurrence outside
// carries no mark, which is what keeps it a delivering party (api.commentPartiesOf).
func TestExtractMarksEachOccurrenceOnItsOwn(t *testing.T) {
	body := "Run `dispatch://role/reviewer` and ask dispatch://role/reviewer about it."
	located := ExtractAt(body, NewOrigins("https://dispatch.test"))
	if len(located) != 2 {
		t.Fatalf("read %#v, want both occurrences", located)
	}
	if !located[0].InCode || located[1].InCode {
		t.Errorf("read InCode=%t then %t, want true then false", located[0].InCode, located[1].InCode)
	}
}

// A bare key and a `#id` carry the mark as an address does, the one reading of the body's code
// contexts serving every reader of it.
func TestMentionsMarksBareCandidatesInCode(t *testing.T) {
	resolver := mapResolver{
		issues:    map[string]bool{"CORE-1": true},
		questions: map[string]Ref{"q2": {Kind: "ask", IssueKey: "CORE-1", ID: "a2"}},
	}
	located, err := Mentions("`CORE-1` and #q2 and\n\n    CORE-1\n", NewOrigins("https://dispatch.test"), resolver)
	if err != nil {
		t.Fatalf("Mentions() error: %v", err)
	}
	want := []bool{true, false, true}
	got := make([]bool, len(located))
	for index, item := range located {
		got[index] = item.InCode
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Mentions() read %#v with InCode %v, want %v", located, got, want)
	}
}

// Code ranges are read once per body, however many references stand in them, and they run in
// order so a reference's offset can be looked up in them.
func TestCodeRangesAreOrderedAndDisjoint(t *testing.T) {
	body := "`a` and `b`\n\n```\nfenced `x`\n```\n\n    indented `y`\n\nlast `z`"
	ranges := codeRanges(body)
	if len(ranges) != 5 {
		t.Fatalf("codeRanges(%q) = %#v, want five", body, ranges)
	}
	for index, candidate := range ranges {
		if candidate.start >= candidate.end {
			t.Errorf("range %d is empty: %#v", index, candidate)
		}
		if index > 0 && ranges[index-1].end > candidate.start {
			t.Errorf("range %d starts inside range %d: %#v", index, index-1, ranges)
		}
	}
	// The fenced block's own backticks open no span: the block took them.
	if got := body[ranges[2].start:ranges[2].end]; got != "```\nfenced `x`\n```\n" {
		t.Errorf("the fenced range is %q", got)
	}
	if got := body[ranges[3].start:ranges[3].end]; !strings.HasPrefix(got, "    indented") {
		t.Errorf("the indented range is %q", got)
	}
}

// CodeRanges answers the ranges codeRanges reads, each a block exactly where codeBlocks read one:
// the fenced and the indented block, and none of the three spans around them.
func TestCodeRangesTellABlockFromASpan(t *testing.T) {
	body := "`a` and `b`\n\n```\nfenced `x`\n```\n\n    indented `y`\n\nlast `z`"
	blocks, _, _ := codeBlocks(body)
	ranges := codeRanges(body)
	exported := CodeRanges(body)
	if len(exported) != len(ranges) || len(ranges) != 5 {
		t.Fatalf("CodeRanges(%q) = %#v, want the five codeRanges reads", body, exported)
	}
	for index, candidate := range ranges {
		block := slices.ContainsFunc(blocks, func(block codeRange) bool {
			return block.start == candidate.start && block.end == candidate.end
		})
		if want := (CodeRange{Start: candidate.start, End: candidate.end, Block: block}); exported[index] != want {
			t.Errorf("CodeRanges(%q)[%d] = %#v, want %#v", body, index, exported[index], want)
		}
	}
	if got := []bool{exported[0].Block, exported[1].Block, exported[2].Block, exported[3].Block, exported[4].Block}; !reflect.DeepEqual(got, []bool{false, false, true, true, false}) {
		t.Errorf("CodeRanges(%q) tells blocks %v, want the fenced and the indented block alone", body, got)
	}
}

// The Go reader's half of the shared code range table: in each body, whose inline raw HTML or
// autolinks decide where a code span opens, codeRanges reads the code its row lists, which is what
// pmdoc.ReadForDisplay and the browser editor's parse draw as code there. The table is generated
// from `DISPATCH_CODE_RANGES` in `@legion/contracts`, which
// `packages/contracts/src/dispatch-code-ranges.test.ts` holds this file to, and the dashboard's
// codeRanges walks the same rows (code-ranges.test.ts); the table's doc comment says what each
// group of rows shows.
func TestCodeRangesMatchTheSharedCodeTable(t *testing.T) {
	raw, err := os.ReadFile("testdata/dispatch-code-ranges.json")
	if err != nil {
		t.Fatalf("read table: %v", err)
	}
	var rows []struct {
		Name string   `json:"name"`
		Body string   `json:"body"`
		Code []string `json:"code"`
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("parse table: %v", err)
	}
	if len(rows) == 0 {
		t.Fatal("the shared code range table is empty")
	}
	for _, row := range rows {
		t.Run(row.Name, func(t *testing.T) {
			if got := codeTexts(row.Body); !reflect.DeepEqual(got, row.Code) {
				t.Errorf("codeRanges(%q) reads the code %q; want %q", row.Body, got, row.Code)
			}
		})
	}
}

// codeTexts is the text of each code range codeRanges reads in body, in order.
func codeTexts(body string) []string {
	var texts []string
	for _, code := range codeRanges(body) {
		texts = append(texts, body[code.start:code.end])
	}
	return texts
}

// A body near the 1 MiB request cap of openers that close nowhere inside their paragraph, each
// kind's closer standing past a blank line, is read in one pass: a search for a closer answers
// every later opener its answer covers, a declaration's passing every quote marker it skips. The
// bound is generous for a loaded machine; a reader that searched again from every opener takes
// minutes on these bodies.
func TestCodeRangesReadUnclosedInlineHTMLInLinearTime(t *testing.T) {
	const size = 1 << 20
	for _, test := range []struct{ name, unit, tail string }{
		{"comments", "<!-- ", "\n\n-->"},
		{"processing instructions", "<? ", "\n\n?>"},
		{"CDATA sections", "<![CDATA[ ", "\n\n]]>"},
		{"declarations", "<!a ", "\n\nb>"},
		{"declarations on quoted lines", "> <!a\n", "\nb>"},
		{"open tags", "<a b='", "\n\n'>"},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := strings.Repeat(test.unit, size/len(test.unit)) + test.tail
			start := time.Now()
			codeRanges(body)
			if elapsed := time.Since(start); elapsed > 3*time.Second {
				t.Errorf("codeRanges() took %s on a %d-byte body; want one pass", elapsed, len(body))
			}
		})
	}
}

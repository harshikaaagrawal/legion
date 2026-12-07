package pmdoc

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// checkWebFixture is the `--check` of pmdoc/gen, for the fixture Go writes rather than the ones
// the browser's engine writes: with it the test compares the committed file with what this
// build makes and fails where they differ, and without it the test writes the file. CI runs the
// check, so a reading of a corpus text that changed and a fixture nobody regenerated is a red
// check rather than a web test quietly asserting against a stale tree.
//
//	go test ./internal/dispatch/pmdoc/ -run TestWebDisplayFixture
//	go test ./internal/dispatch/pmdoc/ -run TestWebDisplayFixture -args --check
var checkWebFixture = flag.Bool("check", false, "fail when the committed web display fixture is stale instead of writing it")

// pmdocSourceDir is this package's own folder, found from this file's own path rather than from
// the process's working directory: a compiled test binary is run from wherever its caller
// stands, and gen/differential.sh runs it from the repository root, where a path relative to the
// process reaches nothing.
func pmdocSourceDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("this test binary carries no path for web_fixtures_test.go")
	}
	return filepath.Dir(file)
}

// webFixturePath is where the fixture lands: inside the web app, beside the tests that import
// it, so a unit test of a view reads a tree this package made rather than one the browser's own
// parser made of the same text. It is anchored to this package's folder (pmdocSourceDir), so the
// binary writes and reads the one file wherever it is run from.
func webFixturePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(pmdocSourceDir(t),
		"..", "..", "..", "..", "dispatch", "web", "src", "features", "refs", "__fixtures__",
		"display-trees.json",
	)
}

// webSnippetSentinels are U+E000 and U+E001, the first sentinel pair ts_headline writes around
// what a search matched (searchSentinelLateralSQL in internal/dispatch/api/search.go), which the
// search hands to DisplaySnippetJSON where the hit's text holds neither. A case whose markdown
// holds them gains a snippet tree with the highlight mark over those runs.
const (
	webSnippetStart = "\uE000"
	webSnippetStop  = "\uE001"
)

// webMarkedCore1 is CORE-1 as ts_headline marks it for the query CORE-1, word by word:
// `select ts_headline('english', 'Tracked as dispatch://CORE-1 since Monday.',
// websearch_to_tsquery('english', 'CORE-1'))` answers `Tracked as dispatch://<b>CORE</b><b>-1</b>
// since Monday.`, and the bare key `<b>CORE</b><b>-1</b>` (measured 2026-11-13). A
// fixture marking the address whole is a shape the search never sends.
const webMarkedCore1 = webSnippetStart + "CORE" + webSnippetStop + webSnippetStart + "-1" + webSnippetStop

// webFixtureCase is one stored text the web app's unit tests draw: its markdown, so a view can
// be handed the source its tree was read from, and the tree in each mode.
type webFixtureCase struct {
	Name     string          `json:"name"`
	Markdown string          `json:"markdown"`
	Latest   json.RawMessage `json:"latest"`
	Version  json.RawMessage `json:"version"`
	// Snippet is the tree of this text read as a search hit's snippet, with the words the
	// sentinels name carrying DisplayHighlightMark; absent for a case holding no sentinel.
	Snippet json.RawMessage `json:"snippet,omitempty"`
	// BodySnippet is the same reading in DisplayBody, the mode search reads a comment's or a
	// message's snippet in (texttrees.ModeOfKind); present for the texts of webFixtureBodies alone.
	BodySnippet json.RawMessage `json:"body_snippet,omitempty"`
}

// webFixtureText is one of the fixture's texts: the name a web test looks the tree up by, which
// is as much part of the fixture as the markdown under it, and that markdown.
type webFixtureText struct{ name, markdown string }

// webFixtureTexts is the corpus the web app's view tests draw. It is built when the test runs
// rather than when the package's variables are: one of its texts is read off disk
// (markedSurfacesFixture), and a read that failed there would have taken down every test of the
// binary, the differential's among them, rather than the one test that wants the file.
func webFixtureTexts(t *testing.T) []webFixtureText {
	t.Helper()
	return []webFixtureText{
		{"formatted-body", "# Deploy\n\nStop the **deploy** and run `make check` first.\n\n- one item\n- two\n"},
		{"one-paragraph", "Stop the deploy and report back.\n"},
		{"a-reference", "Tracked as dispatch://CORE-1 since Monday.\n"},
		{"a-link", "Read [the design](https://example.com/design) first.\n"},
		{"a-picture", "![shot.png](dispatch://CORE-1/artifact/shot-png@v1)\n"},
		{"a-mermaid-block", "Before.\n\n```mermaid\ngraph TD\n  A --> B\n```\n\nAfter.\n"},
		{"a-task-list", "- [x] done\n- [ ] open\n"},
		{
			"a-long-answer",
			"The deploy is held until the migration lands, and the migration is waiting on a " +
				"review nobody has started. I will pick the review up this afternoon and report " +
				"back once the migration is in and the deploy has run to the end.\n",
		},
		{
			"an-answered-decision",
			":::ask{#q2 urgency=\"blocking\" multiple=\"false\" state=\"resolved\" answered_by=\"alice\"" +
				" answered_at=\"2026-09-12T13:20:00Z\" selected=\"[&#x22;REST&#x22;]\"" +
				" answer=\"Ship REST first.\"}\nWhich transport should we expose?\n\n" +
				"* REST: matches the platform\n:::\n",
		},
		{
			"a-marked-snippet",
			"Stop the " + webSnippetStart + "deploy" + webSnippetStop + " and watch the " +
				webSnippetStart + "port" + webSnippetStop + " it listens on.\n",
		},
		{
			"a-marked-link",
			"Read [the " + webSnippetStart + "design" + webSnippetStop + "](https://example.com/d) first.\n",
		},
		// A search for CORE-1 as Postgres answers it: ts_headline marks the address's own words
		// one by one rather than the address whole (webMarkedCore1), so the reference stands in
		// three text nodes of the snippet's tree.
		{
			"a-marked-reference",
			"Tracked as dispatch://" + webMarkedCore1 + " since Monday.\n",
		},
		{
			"a-marked-key",
			"Tracked as " + webMarkedCore1 + " since Monday.\n",
		},
		{
			"a-marked-link-to-a-reference",
			"See [the " + webSnippetStart + "design" + webSnippetStop + "](dispatch://CORE-1).\n",
		},
		// A search for CORE over the link a document stores for the autolink
		// `<dispatch://CORE-1>`: ts_headline marks the key in the link's words and in its address
		// alike, `[dispatch://<b>CORE</b>-1](dispatch://<b>CORE</b>-1)` once SearchSnippet has
		// widened the cut back to the whole link (measured 2026-11-14), and the
		// snippet's tree keeps the mark on the words and the address as it was stored.
		{
			"a-marked-autolink-to-a-reference",
			"See [dispatch://" + webSnippetStart + "CORE" + webSnippetStop + "-1](dispatch://" +
				webSnippetStart + "CORE" + webSnippetStop + "-1) since Monday.\n",
		},
		{
			"marks-inside-formatting",
			"**" + webSnippetStart + "Bold" + webSnippetStop + "** " + webSnippetStart + "word" +
				webSnippetStop + ", see `" + webSnippetStart + "code" + webSnippetStop + "` here\n",
		},
		{
			"a-mark-on-one-word-alone",
			"Report the " + webSnippetStart + "port" + webSnippetStop +
				" number to the support team before we export\n",
		},
		{
			"a-marked-word-and-reference",
			"Report the " + webSnippetStart + "port" + webSnippetStop +
				" to support before we export dispatch://" + webMarkedCore1 + "\n",
		},
		{
			"a-headline-with-references",
			"Blocked on **dispatch://CORE-2/ask/a1**, see `dispatch://CORE-3`\n",
		},
		{"a-headline-of-emoji", "a" + strings.Repeat("😀", 60) + "\n"},
		{"a-tag-shaped-run", "Use Array<string> here\n"},
		{"a-two-block-title", "**Stop** the deploy\n\n1. one\n2. two\n"},
		// The one body every Markdown surface of the web app is tested with
		// (`markdown-surfaces.test.tsx`), as a search hit: the corpus document `markdown-surfaces-
		// fixture` itself, with two of its words matched, so a change of that document moves this
		// snippet with it rather than leaving the web test comparing two different texts.
		{"surfaces-fixture-marked", markedSurfacesFixture(t)},
		{
			"surfaces-picture-marked",
			"The broken " + webSnippetStart + "layout" + webSnippetStop +
				": ![shot.png](dispatch://CORE-1/artifact/shot-png@v1)",
		},
		{"ordered-from-3", "3. Keep the old page.\n4. Then drop it.\n"},
		{"a-document-with-a-footer", "Notes on the " + webSnippetStart + "relay" + webSnippetStop + "\n\n" + webLegionFooter},
	}
}

// webLegionFooter is the HTML comment an agent appends to every comment and message it writes.
const webLegionFooter = `<!-- legion: {"session":"s1","phase":"retro"} -->`

// webFixtureBodies is the comment and message texts the web app's reference picker draws as
// search hits. Each is read as its snippet in DisplayBody alone (BodySnippet), since no body's hit
// is read in DisplayLatest; each places an HTML comment, or a `<!--` in code, where the body
// reading tells the two apart.
var webFixtureBodies = []webFixtureText{
	{"body-a-comment-mid-line", webSnippetStart + "zq" + webSnippetStop + " one <!-- gone --> two"},
	{"body-an-unclosed-comment", webSnippetStart + "zq" + webSnippetStop + " unclosed <!-- gone to the end"},
	{"body-an-empty-comment", webSnippetStart + "zq" + webSnippetStop + " <!-->shown"},
	{"body-an-empty-comment-with-a-dash", webSnippetStart + "zq" + webSnippetStop + " <!--->shown"},
	{"body-a-comment-closed-by-a-bang", webSnippetStart + "zq" + webSnippetStop + " a <!--b--!>c"},
	{"body-a-comment-in-a-fence", webSnippetStart + "zq" + webSnippetStop + " fence\n\n```\n<!-- kept -->\n```"},
	{"body-a-comment-in-indented-code", webSnippetStart + "zq" + webSnippetStop + " <!-- a -->\n\n    <!-- indented kept -->"},
	{"body-a-comment-in-a-code-span", webSnippetStart + "zq" + webSnippetStop + " x <!-- a --> `<!-- span kept -->` y"},
	{"body-a-tag", webSnippetStart + "zq" + webSnippetStop + " <img src=x> kept"},
	{"body-comments-in-a-quote", "> " + webSnippetStart + "a" + webSnippetStop + " <!-- x --> b\n>     c <!-- y -->"},
	{"body-comments-in-a-list-item", "- a\n  - b <!-- c -->\n\n    " + webSnippetStart + "para" + webSnippetStop + " <!-- d --> e"},
	{"body-an-opener-before-a-code-block", webSnippetStart + "Use" + webSnippetStop + " <!-- to open a comment:\n\n```html\n<!-- note -->\n```"},
	{"body-an-opener-in-a-code-block", webSnippetStart + "zq" + webSnippetStop + " block\n\n```\n<!--\n```\n\nwords after"},
	{"body-an-opener-in-a-code-span", webOpenerInACodeSpan},
	{"body-an-opener-in-a-code-span-and-a-footer", webOpenerInACodeSpan + "\n\n" + webLegionFooter},
	{"body-a-tag-in-a-sentence", "Fix <Suspense> " + webSnippetStart + "fallback" + webSnippetStop},
	{"body-a-code-span-in-a-comment", webSnippetStart + "x" + webSnippetStop + " <!-- see `y` --> z"},
	{"body-a-backtick-in-a-comment", webSnippetStart + "x" + webSnippetStop + " <!-- a ` --> `b <!-- c` d"},
	{"body-a-comment-with-a-footer", "I saw the " + webSnippetStart + "relay" + webSnippetStop + " drop one\n\n" + webLegionFooter},
	{"body-a-message-with-a-footer", "The " + webSnippetStart + "relay" + webSnippetStop + " is back\n\n" + webLegionFooter},
}

// webOpenerInACodeSpan opens no HTML comment: both its `<!--` and its `-->` stand in code spans.
const webOpenerInACodeSpan = "Write `<!--` to open a " + webSnippetStart + "comment" + webSnippetStop + " and `-->` to close it"

// markedSurfacesFixture is the corpus document `markdown-surfaces-fixture` with the two words
// the web app's search row matches wrapped in the sentinels ts_headline writes, so the snippet
// the row draws and the document its expectations are built from are one text. A corpus that no
// longer holds that document or those words is a fixture nobody can write, and it fails the test
// that asked for it: it ran while the package's variables were built before, where the same miss
// panicked in init and took down every test of the binary.
//
// The corpus is read from this package's own folder (pmdocSourceDir) rather than through the
// process's working directory, so the binary finds it wherever it is run from.
func markedSurfacesFixture(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(pmdocSourceDir(t), "testdata", "fixtures.json"))
	if err != nil {
		t.Fatalf("read the display corpus: %v", err)
	}
	var documents []struct {
		Name     string `json:"name"`
		Markdown string `json:"markdown"`
	}
	if err := json.Unmarshal(raw, &documents); err != nil {
		t.Fatalf("decode the display corpus: %v", err)
	}
	for _, document := range documents {
		if document.Name != "markdown-surfaces-fixture" {
			continue
		}
		marked := strings.Replace(document.Markdown, "**Bold**",
			"**"+webSnippetStart+"Bold"+webSnippetStop+"**", 1)
		marked = strings.Replace(marked, "- second",
			"- "+webSnippetStart+"second"+webSnippetStop, 1)
		if marked == document.Markdown {
			t.Fatal("markdown-surfaces-fixture no longer holds the words the search row matches")
		}
		return marked
	}
	t.Fatal("the display corpus holds no markdown-surfaces-fixture")
	return ""
}

// TestWebDisplayFixture writes, or under --check verifies, the display trees the web app's unit
// tests draw. Every tree is this package's own reading of the markdown beside it, in both modes
// (ReadForDisplay), encoded as a response carries it (toDisplayJSON), and a snippet's is the
// reading a search hit gets, highlight marks and all (DisplaySnippetJSON), in DisplayBody for a
// body (webFixtureBodies), so a view's test draws exactly the bytes the server would have sent it.
//
// The display read mints no block id (ReadForDisplay), so this writes the same file on every
// run and --check answers a stale corpus rather than the clock. The readings go through
// ReadForDisplay itself rather than DisplayJSON only to keep the kept encoding out of it.
func TestWebDisplayFixture(t *testing.T) {
	t.Parallel()
	texts := webFixtureTexts(t)
	cases := make([]webFixtureCase, 0, len(texts))
	for _, text := range texts {
		built := webFixtureCase{
			Name:     text.name,
			Markdown: text.markdown,
			Latest:   webDisplayJSON(t, text.markdown, DisplayLatest),
			Version:  webDisplayJSON(t, text.markdown, DisplayVersion),
		}
		if strings.Contains(text.markdown, webSnippetStart) {
			built.Snippet = webSnippetJSON(t, text.markdown, DisplayLatest)
		}
		cases = append(cases, built)
	}
	for _, body := range webFixtureBodies {
		cases = append(cases, webFixtureCase{
			Name:        body.name,
			Markdown:    body.markdown,
			Latest:      webDisplayJSON(t, body.markdown, DisplayLatest),
			Version:     webDisplayJSON(t, body.markdown, DisplayVersion),
			BodySnippet: webSnippetJSON(t, body.markdown, DisplayBody),
		})
	}
	encoded, err := json.MarshalIndent(cases, "", "  ")
	if err != nil {
		t.Fatalf("encode web display fixture: %v", err)
	}
	encoded = append(encoded, '\n')
	path := webFixturePath(t)
	if *checkWebFixture {
		committed, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v (run `go test ./internal/dispatch/pmdoc/ -run TestWebDisplayFixture`)", path, err)
		}
		if string(committed) != string(encoded) {
			t.Fatalf("the committed web display fixture is stale: run `go test ./internal/dispatch/pmdoc/ -run TestWebDisplayFixture`")
		}
		t.Logf("web display fixture up to date (%d texts)", len(cases))
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("make the fixture's folder: %v", err)
	}
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	t.Logf("wrote %d texts to %s", len(cases), path)
}

// TestTheWebFixtureFindsItsFilesFromAnyDirectory runs the two reads of this file with the
// process standing somewhere else, which is how the compiled test binary is run: `go test` runs
// a binary in the package's own folder, and gen/differential.sh runs the one it builds from the
// repository root. Both paths are anchored to this source file (pmdocSourceDir), so neither
// depends on where the process stands; before that the corpus read ran while the package's
// variables were built and panicked in init, which failed every test of the binary rather than
// this one.
func TestTheWebFixtureFindsItsFilesFromAnyDirectory(t *testing.T) {
	t.Chdir(t.TempDir())
	if marked := markedSurfacesFixture(t); !strings.Contains(marked, webSnippetStart) {
		t.Errorf("the marked corpus document holds no sentinel: %q", marked)
	}
	if _, err := os.Stat(webFixturePath(t)); err != nil {
		t.Errorf("the web fixture is not where this build looks for it: %v", err)
	}
}

// webDisplayJSON is the display tree of markdown as a response carries it.
func webDisplayJSON(t *testing.T, markdown string, mode DisplayMode) json.RawMessage {
	t.Helper()
	encoded, err := json.Marshal(ReadForDisplay(markdown, mode).toDisplayJSON())
	if err != nil {
		t.Fatalf("encode the display tree of %q: %v", markdown, err)
	}
	return encoded
}

// webSnippetJSON is the server's reading in mode of a search hit's snippet when ts_headline
// answered the whole text, which is what each fixture text stands for: the snippet read out of its
// source (SearchSnippet, the source being the text without the sentinels), then the read and the
// highlight (DisplaySnippetJSON), all the server's own.
func webSnippetJSON(t *testing.T, markdown string, mode DisplayMode) json.RawMessage {
	t.Helper()
	source := strings.NewReplacer(webSnippetStart, "", webSnippetStop, "").Replace(markdown)
	snippet := SearchSnippet(markdown, source, webSnippetStart, webSnippetStop, mode)
	tree := DisplaySnippetJSON(snippet, webSnippetStart, webSnippetStop, mode)
	if tree == nil {
		t.Fatalf("the snippet of %q read into no tree", markdown)
	}
	return tree
}

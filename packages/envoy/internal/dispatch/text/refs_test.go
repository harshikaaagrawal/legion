package text

import (
	"cmp"
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestExtractRecognizesDispatchAndServerReferences(t *testing.T) {
	body := `dispatch://LEGION-1 dispatch://LEGION-1/spec dispatch://LEGION-1/artifact/design-md@v3 dispatch://LEGION-1/ask/ask-id dispatch://LEGION-1/comment/comment-id dispatch://LEGION-1/message/message-id https://dispatch.example/issues/LEGION-2 https://dispatch.example/issues/LEGION-2/spec https://dispatch.example/issues/LEGION-2/artifacts/design-md?v=3 https://dispatch.example/issues/LEGION-2/asks/ask-two https://dispatch.example/issues/LEGION-2/comments/comment-two https://dispatch.example/issues/LEGION-2/messages/message-two https://example.com/docs`
	got := Extract(body, NewOrigins("https://dispatch.example"))
	want := []Ref{
		{Kind: "issue", IssueKey: "LEGION-1", ID: "LEGION-1"},
		{Kind: "artifact", IssueKey: "LEGION-1", ID: "spec"},
		{Kind: "artifact", IssueKey: "LEGION-1", ID: "design-md"},
		{Kind: "ask", IssueKey: "LEGION-1", ID: "ask-id"},
		{Kind: "comment", IssueKey: "LEGION-1", ID: "comment-id"},
		{Kind: "message", IssueKey: "LEGION-1", ID: "message-id"},
		{Kind: "issue", IssueKey: "LEGION-2", ID: "LEGION-2"},
		{Kind: "artifact", IssueKey: "LEGION-2", ID: "spec"},
		{Kind: "artifact", IssueKey: "LEGION-2", ID: "design-md"},
		{Kind: "ask", IssueKey: "LEGION-2", ID: "ask-two"},
		{Kind: "comment", IssueKey: "LEGION-2", ID: "comment-two"},
		{Kind: "message", IssueKey: "LEGION-2", ID: "message-two"},
		{Kind: "url", ID: "https://example.com/docs"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Extract() = %#v; want %#v", got, want)
	}
}

func TestExtractPreservesUnrecognizedServerAndExternalURLs(t *testing.T) {
	got := Extract("https://dispatch.example/not-a-route https://other.example/issues/LEGION-1", NewOrigins("https://dispatch.example"))
	want := []Ref{
		{Kind: "url", ID: "https://dispatch.example/not-a-route"},
		{Kind: "url", ID: "https://other.example/issues/LEGION-1"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Extract() = %#v; want %#v", got, want)
	}
}

func TestExtractRejectsMalformedDispatchVersion(t *testing.T) {
	got := Extract("dispatch://LEGION-1/artifact/spec@vnot-a-number", NewOrigins("https://dispatch.example"))
	if len(got) != 0 {
		t.Fatalf("malformed dispatch version produced references %#v", got)
	}
}

func TestExtractTrimsMarkdownLinkDelimiter(t *testing.T) {
	got := Extract("[ask](https://dispatch.example/issues/LEGION-1/asks/abc)", NewOrigins("https://dispatch.example"))
	want := []Ref{{Kind: "ask", IssueKey: "LEGION-1", ID: "abc"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Extract() = %#v; want %#v", got, want)
	}
}

func TestExtractTrimsParenthesizedDispatchReference(t *testing.T) {
	got := Extract("(dispatch://LEGION-1/spec)", NewOrigins("https://dispatch.example"))
	want := []Ref{{Kind: "artifact", IssueKey: "LEGION-1", ID: "spec"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Extract() = %#v; want %#v", got, want)
	}
}

// Offsets are byte positions of the reference's first character, unmoved by the punctuation and
// closing delimiters the grammar trims, so a caller can map a mention to the block around it.
func TestExtractAtReportsByteOffsets(t *testing.T) {
	body := "# Café\n\nSee (dispatch://LEGION-1/spec). Then [ask](https://dispatch.example/issues/LEGION-1/asks/abc), and https://example.com/docs."
	got := ExtractAt(body, NewOrigins("https://dispatch.example"))
	want := []Located{
		{Ref: Ref{Kind: "artifact", IssueKey: "LEGION-1", ID: "spec"}, Offset: len("# Café\n\nSee (")},
		{Ref: Ref{Kind: "ask", IssueKey: "LEGION-1", ID: "abc"}, Offset: len("# Café\n\nSee (dispatch://LEGION-1/spec). Then [ask](")},
		{Ref: Ref{Kind: "url", ID: "https://example.com/docs"}, Offset: len("# Café\n\nSee (dispatch://LEGION-1/spec). Then [ask](https://dispatch.example/issues/LEGION-1/asks/abc), and ")},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ExtractAt() = %#v; want %#v", got, want)
	}
}

// ReferenceAt cuts the reference at a located offset as Extract cut it: without a `*`, `_` or `~`
// after it, on past a vertical tab and U+0085, which end no reference, and with a bracketed IPv6
// host. Where no reference starts, it is empty.
func TestReferenceAtCutsAReferenceAsExtractCutsIt(t *testing.T) {
	const server = "http://[::1]:8766"
	for _, test := range []struct{ body, want string }{
		{"See *dispatch://CORE-1*.", "dispatch://CORE-1"},
		{"See _dispatch://CORE-1_.", "dispatch://CORE-1"},
		{"See ~~dispatch://CORE-1~~.", "dispatch://CORE-1"},
		{"See https://example.org/a\vb here.", "https://example.org/a\vb"},
		{"See https://example.org/a\u0085b here.", "https://example.org/a\u0085b"},
		{"See http://[::1]:8766/issues/CORE-1.", "http://[::1]:8766/issues/CORE-1"},
	} {
		located := ExtractAt(test.body, NewOrigins(server))
		if len(located) != 1 {
			t.Fatalf("ExtractAt(%q) = %#v, want one reference", test.body, located)
		}
		if got := ReferenceAt(test.body, located[0].Offset); got != test.want {
			t.Errorf("ReferenceAt(%q, %d) = %q, want %q", test.body, located[0].Offset, got, test.want)
		}
	}
	if got := ReferenceAt("See CORE-1.", 0); got != "" {
		t.Errorf("ReferenceAt where no reference starts = %q, want none", got)
	}
}

// At each reference that ExtractAt finds in a body of the shared text table, ReferenceAt is the
// reference Extract read: a URL's own words, and for any other a text that ExtractAt reads as that
// one reference alone.
func TestReferenceAtIsWhatExtractReadsInTheSharedTextTable(t *testing.T) {
	raw, err := os.ReadFile("testdata/dispatch-text-references.json")
	if err != nil {
		t.Fatalf("read table: %v", err)
	}
	var rows []struct {
		Body   string `json:"body"`
		Origin string `json:"origin"`
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("parse table: %v", err)
	}
	references := 0
	for _, row := range rows {
		server := row.Origin
		if server == "" {
			server = "https://dispatch.test"
		}
		for _, located := range ExtractAt(row.Body, NewOrigins(server)) {
			references++
			reference := ReferenceAt(row.Body, located.Offset)
			if located.Kind == "url" {
				if reference != located.ID {
					t.Errorf("ReferenceAt(%q, %d) = %q, want the URL %q", row.Body, located.Offset, reference, located.ID)
				}
				continue
			}
			if again := ExtractAt(reference, NewOrigins(server)); len(again) != 1 || again[0] != (Located{Ref: located.Ref}) {
				t.Errorf("ReferenceAt(%q, %d) = %q, which reads as %#v, want %#v", row.Body, located.Offset, reference, again, located.Ref)
			}
		}
	}
	if references == 0 {
		t.Fatal("the shared text table holds no reference ExtractAt finds, so this read nothing")
	}
}

// A `dispatch://` address's span runs from its first byte to the end of the reference as
// spanReference leaves it, whether or not it names anything - a link's address to the link's own
// `)`, so an email typed straight after the link is outside it; a `dispatch://` inside a URL is
// part of that URL's span, never an address of its own, and a text holding no address has no span.
func TestDispatchSpansAreTheTrimmedAddresses(t *testing.T) {
	person := "dispatch://person/john.doe@example.com"
	rows := []struct {
		value string
		want  [][2]int
	}{
		{"", nil},
		{"See https://example.com/docs, CORE-1.", nil},
		{"Ask " + person + " now.", [][2]int{{4, 4 + len(person)}}},
		{"(dispatch://CORE-1/spec).", [][2]int{{1, 1 + len("dispatch://CORE-1/spec")}}},
		{"See dispatch://CORE-1, dispatch://nothing-here_*.", [][2]int{{4, 4 + len("dispatch://CORE-1")}, {23, 23 + len("dispatch://nothing-here")}}},
		{"https://a.test/" + person + " and dispatch://CORE-2|x", [][2]int{{len("https://a.test/" + person + " and "), len("https://a.test/" + person + " and dispatch://CORE-2")}}},
		{"[w](dispatch://CORE-1)me@example.com", [][2]int{{4, 4 + len("dispatch://CORE-1")}}},
	}
	for _, row := range rows {
		if got := DispatchSpans(row.value); !reflect.DeepEqual(got, row.want) {
			t.Errorf("DispatchSpans(%q) = %v, want %v", row.value, got, row.want)
		}
	}
}

func TestExtractTerminatesArtifactSlugsAtMarkdownPunctuation(t *testing.T) {
	body := "`dispatch://CORE-2/artifact/diagram-png`` See dispatch://CORE-2/artifact/design-md. " +
		`See dispatch://CORE-2/artifact/quoted-md".`
	want := []Ref{
		{Kind: "artifact", IssueKey: "CORE-2", ID: "diagram-png"},
		{Kind: "artifact", IssueKey: "CORE-2", ID: "design-md"},
		{Kind: "artifact", IssueKey: "CORE-2", ID: "quoted-md"},
	}
	if got := Extract(body, NewOrigins("https://dispatch.example")); !reflect.DeepEqual(got, want) {
		t.Fatalf("Extract() = %#v, want %#v", got, want)
	}
}

// The Go reader's half of the shared text table: each body cites the references its row lists, in
// order of first appearance, and nothing else, so the reference graph and the dashboard composer
// agree on what a text cites. The table is generated from `DISPATCH_TEXT_REFERENCES` in
// `@legion/contracts`, which `packages/contracts/src/dispatch-text-references.test.ts` holds this
// file to; the composer walks the same rows. A row's block reference is written canonically, so
// its fragment is the parsed block id as EncodeBlockID writes it and the parsed pin. The
// references its `inCode` column names, and no others, are read as written in a code context
// (inCodeRefs), which is the fact the delivering parties of a comment are dropped by.
func TestExtractMatchesTheSharedTextTable(t *testing.T) {
	raw, err := os.ReadFile("testdata/dispatch-text-references.json")
	if err != nil {
		t.Fatalf("read table: %v", err)
	}
	var rows []struct {
		Body    string   `json:"body"`
		Origin  string   `json:"origin"`
		Refs    []string `json:"refs"`
		InCode  []string `json:"inCode"`
		Grammar bool     `json:"grammar"`
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("parse table: %v", err)
	}
	if len(rows) == 0 {
		t.Fatal("the shared text table is empty")
	}

	for _, row := range rows {
		if row.Grammar {
			// Only text.Mentions, which reads a bare key, a `#id` and an id prefix, cites these.
			continue
		}
		t.Run(row.Body, func(t *testing.T) {
			server := row.Origin
			if server == "" {
				server = "https://dispatch.test"
			}
			want := []Ref{}
			for _, ref := range row.Refs {
				parsed := Extract(ref, NewOrigins(server))
				if len(parsed) != 1 || parsed[0].Kind == "url" {
					t.Fatalf("%s is not a reference: %#v", ref, parsed)
				}
				if parsed[0].Kind == "block" && !strings.HasSuffix(ref, blockFragment(parsed[0])) {
					t.Fatalf("%s parsed as %#v, whose fragment is %s", ref, parsed[0], blockFragment(parsed[0]))
				}
				want = append(want, parsed[0])
			}
			located := ExtractAt(row.Body, NewOrigins(server))
			got := []Ref{}
			for _, ref := range Refs(located) {
				if ref.Kind != "url" && !slices.Contains(got, ref) {
					got = append(got, ref)
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("Extract() cites %#v; want %#v", got, want)
			}
			if code, wantCode := inCodeRefs(located), tableRefs(t, row.InCode, server); !reflect.DeepEqual(code, wantCode) {
				t.Errorf("Extract() reads %#v in code; want %#v", code, wantCode)
			}
		})
	}
}

// blockFragment writes a parsed block reference's fragment canonically: `#b-`, the id as
// EncodeBlockID writes it, and `@v<N>` for a pinned one.
func blockFragment(ref Ref) string {
	fragment := "#b-" + EncodeBlockID(ref.Block)
	if ref.Pin != 0 {
		fragment += "@v" + strconv.Itoa(ref.Pin)
	}
	return fragment
}

// Mentions' half of the shared text table: every row, the grammar rows included, cites what its
// row lists, read with a resolver built from the row's `issues`, `questions` and `items` - the
// issue keys that exist, the question map of the row's document, and the items and blocks a short
// id can name. A row that writes no bare key, no `#id` and no short id cites what Extract cites,
// so the two readers agree on every row. A key and a `#id` carry the code fact as an address
// does, so the `inCode` column holds for this reader too.
func TestMentionsMatchesTheSharedTextTable(t *testing.T) {
	raw, err := os.ReadFile("testdata/dispatch-text-references.json")
	if err != nil {
		t.Fatalf("read table: %v", err)
	}
	var rows []struct {
		Body      string            `json:"body"`
		Origin    string            `json:"origin"`
		Refs      []string          `json:"refs"`
		InCode    []string          `json:"inCode"`
		Grammar   bool              `json:"grammar"`
		Issues    []string          `json:"issues"`
		Questions map[string]string `json:"questions"`
		Items     map[string]string `json:"items"`
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("parse table: %v", err)
	}
	if len(rows) == 0 {
		t.Fatal("the shared text table is empty")
	}

	for _, row := range rows {
		t.Run(row.Body, func(t *testing.T) {
			server := row.Origin
			if server == "" {
				server = "https://dispatch.test"
			}
			resolver := mapResolver{issues: map[string]bool{}, questions: map[string]Ref{}}
			for _, key := range row.Issues {
				resolver.issues[key] = true
			}
			for id, written := range row.Questions {
				ref, ok := ParseRef(written, NewOrigins(server))
				if !ok {
					t.Fatalf("question %s names %s, which is no reference", id, written)
				}
				resolver.questions[id] = ref
			}
			for id := range row.Items {
				resolver.items = append(resolver.items, id)
			}
			want := []Ref{}
			for _, ref := range row.Refs {
				parsed := Extract(ref, NewOrigins(server))
				if len(parsed) != 1 || parsed[0].Kind == "url" {
					t.Fatalf("%s is not a reference: %#v", ref, parsed)
				}
				want = append(want, parsed[0])
			}
			located, err := Mentions(row.Body, NewOrigins(server), resolver)
			if err != nil {
				t.Fatalf("Mentions() error: %v", err)
			}
			got := []Ref{}
			for _, ref := range Refs(located) {
				if ref.Kind != "url" && !slices.Contains(got, ref) {
					got = append(got, ref)
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("Mentions() cites %#v; want %#v", got, want)
			}
			if code, wantCode := inCodeRefs(located), tableRefs(t, row.InCode, server); !reflect.DeepEqual(code, wantCode) {
				t.Errorf("Mentions() reads %#v in code; want %#v", code, wantCode)
			}
		})
	}
}

// tableRefs is each reference a row of the shared table writes, parsed as Extract reads that
// address on its own.
func tableRefs(t *testing.T, written []string, server string) []Ref {
	t.Helper()
	refs := []Ref{}
	for _, ref := range written {
		parsed := Extract(ref, NewOrigins(server))
		if len(parsed) != 1 || parsed[0].Kind == "url" {
			t.Fatalf("%s is not a reference: %#v", ref, parsed)
		}
		refs = append(refs, parsed[0])
	}
	return refs
}

// inCodeRefs is the distinct references of located that a code context holds, in the order they
// are first read. A reference written both inside code and outside it is not one of them: the
// party set keeps a party named anywhere outside code (api.commentPartiesOf), so the row's
// column names only what nothing outside code names.
func inCodeRefs(located []Located) []Ref {
	refs := []Ref{}
	outside := []Ref{}
	for _, item := range located {
		if item.Kind == "url" {
			continue
		}
		if !item.InCode {
			outside = append(outside, item.Ref)
			continue
		}
		if !slices.Contains(refs, item.Ref) {
			refs = append(refs, item.Ref)
		}
	}
	return slices.DeleteFunc(refs, func(ref Ref) bool { return slices.Contains(outside, ref) })
}

// Every writer of a `#b-` fragment writes the block id one way, the way the contracts' table
// says; the table is generated from `DISPATCH_BLOCK_ID_ENCODINGS` in `@legion/contracts`, which
// `packages/contracts/src/dispatch-block-ref.test.ts` holds this file to.
func TestEncodeBlockIDMatchesTheSharedTable(t *testing.T) {
	raw, err := os.ReadFile("testdata/dispatch-block-id-encodings.json")
	if err != nil {
		t.Fatalf("read table: %v", err)
	}
	var rows []struct {
		ID      string `json:"id"`
		Encoded string `json:"encoded"`
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("parse table: %v", err)
	}
	if len(rows) == 0 {
		t.Fatal("the shared block id table is empty")
	}
	for _, row := range rows {
		if got := EncodeBlockID(row.ID); got != row.Encoded {
			t.Errorf("EncodeBlockID(%q) = %q; want %q", row.ID, got, row.Encoded)
		}
	}
}

// A block reference is written one way for each kind of document: an issue's primary document as
// `/spec`, any other document of an issue or a project as `artifact/<slug>` (a project document
// whose slug is spec too), the id as EncodeBlockID writes it, and a pin after the fragment. A
// document, an issue or an agent conversation's document has no block reference.
func TestFormatBlockRefWritesTheCanonicalReference(t *testing.T) {
	cases := []struct {
		ref  Ref
		want string
	}{
		{Ref{Kind: "block", IssueKey: "CORE-1", ID: "spec", Block: "x"}, "dispatch://CORE-1/spec#b-x"},
		{Ref{Kind: "block", IssueKey: "CORE-1", ID: "notes-md", Block: "x"}, "dispatch://CORE-1/artifact/notes-md#b-x"},
		{Ref{Kind: "block", Project: "CORE", ID: "handbook-md", Block: "x"}, "dispatch://CORE/artifact/handbook-md#b-x"},
		{Ref{Kind: "block", Project: "CORE", ID: "spec", Block: "x"}, "dispatch://CORE/artifact/spec#b-x"},
		{Ref{Kind: "block", IssueKey: "CORE-1", ID: "spec", Block: "décision:1"}, "dispatch://CORE-1/spec#b-d%C3%A9cision%3A1"},
		{Ref{Kind: "block", IssueKey: "CORE-1", ID: "spec", Block: "x", Pin: 2}, "dispatch://CORE-1/spec#b-x@v2"},
	}
	for _, tc := range cases {
		got, ok := FormatBlockRef(tc.ref)
		if !ok || got != tc.want {
			t.Errorf("FormatBlockRef(%#v) = %q, %t; want %q", tc.ref, got, ok, tc.want)
			continue
		}
		// What it writes is the one reference text reads back, and canonical.
		if read, ok := CanonicalBlockRef(got); !ok || read != tc.ref {
			t.Errorf("CanonicalBlockRef(%q) = %#v, %t; want %#v", got, read, ok, tc.ref)
		}
	}
	for _, ref := range []Ref{
		{Kind: "artifact", IssueKey: "CORE-1", ID: "spec"},
		{Kind: "issue", IssueKey: "CORE-1", ID: "CORE-1"},
		{Kind: "block", Session: "s1", ID: "notes-md", Block: "x"},
	} {
		if got, ok := FormatBlockRef(ref); ok {
			t.Errorf("FormatBlockRef(%#v) = %q; want no block reference", ref, got)
		}
	}
}

// A dashboard page's `#b-` fragment names the block the page lands on, read with any
// percent-encoding. A pin is written only as a `dispatch://` reference, so a raw `@` in a page's
// fragment names no block; an item in the query or a version page is what it names today. The
// dashboard writes a document block's fragment beside a `?comment=` or an `?ask=`, so the
// fragment there names no block of the item, on any version of the page: an ask's parts are
// named by the ask's own page and reference.
func TestExtractReadsADashboardPageBlockFragment(t *testing.T) {
	const server = "https://dispatch.test"
	cases := []struct {
		href string
		want Ref
	}{
		{"/issues/CORE-1/spec#b-it%40v2", Ref{Kind: "block", IssueKey: "CORE-1", ID: "spec", Block: "it@v2"}},
		{"/projects/CORE/documents/handbook-md#b-q%3a1", Ref{Kind: "block", Project: "CORE", ID: "handbook-md", Block: "q:1"}},
		{"/issues/CORE-1/spec#b-ship-it@v2", Ref{Kind: "artifact", IssueKey: "CORE-1", ID: "spec"}},
		{"/issues/CORE-1/spec#b-", Ref{Kind: "artifact", IssueKey: "CORE-1", ID: "spec"}},
		{"/issues/CORE-1/spec#b-%0A", Ref{Kind: "artifact", IssueKey: "CORE-1", ID: "spec"}},
		{"/issues/CORE-1/spec?v=2#b-ship-it", Ref{Kind: "artifact", IssueKey: "CORE-1", ID: "spec"}},
		{"/projects/CORE/documents/handbook-md?version=3#b-ship-it", Ref{Kind: "artifact", Project: "CORE", ID: "handbook-md"}},
		{"/issues/CORE-1/spec?comment=c1#b-ship-it", Ref{Kind: "comment", IssueKey: "CORE-1", ID: "c1"}},
		{"/issues/CORE-1/spec?v=2&comment=c1#b-ship-it", Ref{Kind: "comment", IssueKey: "CORE-1", ID: "c1"}},
		{"/projects/CORE/documents/handbook-md?comment=c1#b-b2", Ref{Kind: "comment", Project: "CORE", ID: "c1", Document: "handbook-md"}},
		{"/issues/CORE-1/spec?ask=a1#b-ship-it", Ref{Kind: "ask", IssueKey: "CORE-1", ID: "a1"}},
		{"/projects/CORE/documents/handbook-md?ask=a1#b-b2", Ref{Kind: "ask", Project: "CORE", ID: "a1", Document: "handbook-md"}},
		{"/issues/CORE-1/artifacts/notes-md?ask=a1#b-ship-it", Ref{Kind: "ask", IssueKey: "CORE-1", ID: "a1"}},
	}
	for _, tc := range cases {
		got := Extract(server+tc.href, NewOrigins(server))
		if len(got) != 1 || got[0] != tc.want {
			t.Errorf("Extract(%s) = %#v; want %#v", tc.href, got, tc.want)
		}
	}
}

// A block of an ask, a comment or an issue message is addressed under its item, by a
// `dispatch://` reference or the item's dashboard page, and its target id is `<item kind>/<item
// id>#<block id>`. An ask's part can be pinned to a revision of the ask's parts and a comment's
// block to a revision of its comment; a message records no revisions, so a pinned message block
// names nothing, nor does a block of a project document's message, which no reference addresses. A
// page's raw `@` is no pin: the page names the item. A project document's page names its ask or
// comment, never a block of it: the fragment beside a `?comment=` or an `?ask=` is the
// document's.
func TestExtractParsesItemBlockReferences(t *testing.T) {
	const server = "https://dispatch.test"
	const comment, message = "11111111-1111-4111-8111-111111111111", "33333333-3333-4333-8333-333333333333"
	const ask = "22222222-2222-4222-8222-222222222222"
	commentBlock := Ref{Kind: "block", Item: "comment", IssueKey: "CORE-1", ID: comment, Block: "b2"}
	pinned := commentBlock
	pinned.Pin = 1
	messageBlock := Ref{Kind: "block", Item: "message", IssueKey: "CORE-1", ID: message, Block: "b2"}
	projectBlock := Ref{Kind: "block", Item: "comment", Project: "CORE", ID: comment, Document: "handbook-md", Block: "b2"}
	projectPinned := projectBlock
	projectPinned.Pin = 3
	askBlock := Ref{Kind: "block", Item: "ask", IssueKey: "CORE-1", ID: ask, Block: "b3"}
	askPinned := askBlock
	askPinned.Pin = 2
	projectAsk := Ref{Kind: "block", Item: "ask", Project: "CORE", ID: ask, Document: "handbook-md", Block: "b3"}
	for _, test := range []struct {
		reference string
		want      []Ref
		target    string
	}{
		{"dispatch://CORE-1/comment/" + comment + "#b-b2", []Ref{commentBlock}, "comment/" + comment + "#b2"},
		{"dispatch://CORE-1/comment/" + comment + "#b-b2@v1", []Ref{pinned}, "comment/" + comment + "#b2"},
		{"dispatch://CORE-1/message/" + message + "#b-b2", []Ref{messageBlock}, "message/" + message + "#b2"},
		{"dispatch://CORE-1/message/" + message + "#b-b2@v1", []Ref{}, ""},
		{"dispatch://CORE/artifact/handbook-md/comment/" + comment + "#b-b2", []Ref{projectBlock}, "comment/" + comment + "#b2"},
		{"dispatch://CORE/artifact/handbook-md/comment/" + comment + "#b-b2@v3", []Ref{projectPinned}, "comment/" + comment + "#b2"},
		{"dispatch://CORE/artifact/handbook-md/message/" + message + "#b-b2", []Ref{}, ""},
		{"dispatch://CORE-1/ask/" + ask + "#b-b3", []Ref{askBlock}, "ask/" + ask + "#b3"},
		{"dispatch://CORE-1/ask/" + ask + "#b-b3@v2", []Ref{askPinned}, "ask/" + ask + "#b3"},
		{"dispatch://CORE/artifact/handbook-md/ask/" + ask + "#b-b3", []Ref{projectAsk}, "ask/" + ask + "#b3"},
		{"dispatch://CORE-1/comment/" + comment + "#b-", []Ref{}, ""},
		{"dispatch://CORE-1/comment/" + comment + "#c-b2", []Ref{}, ""},
		{server + "/issues/CORE-1/comments/" + comment + "#b-b2", []Ref{commentBlock}, "comment/" + comment + "#b2"},
		{server + "/issues/CORE-1/messages/" + message + "#b-b2", []Ref{messageBlock}, "message/" + message + "#b2"},
		{server + "/projects/CORE/documents/handbook-md?comment=" + comment + "#b-b2", []Ref{{Kind: "comment", Project: "CORE", ID: comment, Document: "handbook-md"}}, comment},
		{server + "/issues/CORE-1/comments/" + comment + "#b-b2@v1", []Ref{{Kind: "comment", IssueKey: "CORE-1", ID: comment}}, comment},
		{server + "/issues/CORE-1/asks/" + ask + "#b-b3", []Ref{askBlock}, "ask/" + ask + "#b3"},
		{server + "/issues/CORE-1/asks/" + ask + "#b-b3@v2", []Ref{{Kind: "ask", IssueKey: "CORE-1", ID: ask}}, ask},
		{server + "/projects/CORE/documents/handbook-md?ask=" + ask + "#b-b3", []Ref{{Kind: "ask", Project: "CORE", ID: ask, Document: "handbook-md"}}, ask},
	} {
		t.Run(test.reference, func(t *testing.T) {
			got := Extract("See "+test.reference+".", NewOrigins(server))
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("Extract() = %#v; want %#v", got, test.want)
			}
			if len(got) == 1 && TargetID(got[0]) != test.target {
				t.Fatalf("TargetID(%#v) = %q; want %q", got[0], TargetID(got[0]), test.target)
			}
		})
	}
}

// A comment block's id past MaxBlockIDBytes is cited by no text: the `dispatch://` text names
// nothing and the comment's page names the comment. A request (ParseRef) reads the block whatever
// the length of its id.
func TestAnItemBlockIDPastTheBoundIsCitedByNoText(t *testing.T) {
	const server = "https://dispatch.test"
	const comment = "11111111-1111-4111-8111-111111111111"
	long := strings.Repeat("a", MaxBlockIDBytes+1)
	block := Ref{Kind: "block", Item: "comment", IssueKey: "CORE-1", ID: comment, Block: long}
	reference := "dispatch://CORE-1/comment/" + comment + "#b-" + long
	page := server + "/issues/CORE-1/comments/" + comment + "#b-" + long
	if got := Extract(reference, NewOrigins(server)); len(got) != 0 {
		t.Errorf("the dispatch:// reference cites %#v; want nothing", got)
	}
	if got := Extract(page, NewOrigins(server)); !reflect.DeepEqual(got, []Ref{{Kind: "comment", IssueKey: "CORE-1", ID: comment}}) {
		t.Errorf("the comment's page cites %#v; want the comment", got)
	}
	for _, request := range []string{reference, page} {
		if got, ok := ParseRef(request, NewOrigins(server)); !ok || got != block {
			t.Errorf("ParseRef(%.60s…) = %#v, %t; want the block", request, got, ok)
		}
	}
}

// A block reference names a block in text only while its target id, `<owner>/<slug>#<block id>`
// as TargetID writes it, holds at most MaxTargetBytes, the id counted in its decoded bytes: one
// byte more and the `dispatch://` text is no reference, and a dashboard page whose fragment names
// that block is its document. The bound is the whole target's, for an issue's document and a
// project's alike. A request naming the block (ParseRef) reads it whatever its length.
func TestABlockReferenceIsBoundedByItsWholeTargetID(t *testing.T) {
	const server = "https://dispatch.test"
	const id, encoded = "é", "%C3%A9"
	for _, document := range []struct {
		owner, reference, page string
		ref                    Ref
	}{
		{"CORE-1", "dispatch://CORE-1/artifact/", server + "/issues/CORE-1/artifacts/", Ref{Kind: "artifact", IssueKey: "CORE-1"}},
		{"CORE", "dispatch://CORE/artifact/", server + "/projects/CORE/documents/", Ref{Kind: "artifact", Project: "CORE"}},
	} {
		atBound := strings.Repeat("a", MaxTargetBytes-len(document.owner+"/#"+id))
		for _, test := range []struct {
			name, slug string
			names      bool
		}{
			{"at the bound", atBound, true},
			{"one byte past it", atBound + "a", false},
		} {
			t.Run(document.owner+" "+test.name, func(t *testing.T) {
				doc := document.ref
				doc.ID = test.slug
				block := doc
				block.Kind, block.Block = "block", id
				want, page := []Ref{}, doc
				if test.names {
					want, page = []Ref{block}, block
				}
				if got := Extract(document.reference+test.slug+"#b-"+encoded, NewOrigins(server)); !reflect.DeepEqual(got, want) {
					t.Errorf("the dispatch:// reference cites %#v; want %#v", got, want)
				}
				if got := Extract(document.page+test.slug+"#b-"+encoded, NewOrigins(server)); !reflect.DeepEqual(got, []Ref{page}) {
					t.Errorf("the dashboard page cites %#v; want %#v", got, page)
				}
				for _, request := range []string{document.reference + test.slug + "#b-" + encoded, document.page + test.slug + "#b-" + encoded} {
					if got, ok := ParseRef(request, NewOrigins(server)); !ok || got != block {
						t.Errorf("ParseRef(%.60s…) = %#v, %t; want the block", request, got, ok)
					}
				}
			})
		}
	}
}

// A block id one byte past MaxBlockIDBytes, decoded, is cited by no text: the `dispatch://` text
// is no reference, and a dashboard page whose fragment names it is its document. A request naming
// the block (ParseRef) reads it whatever the length of its id, by the reference and by the page,
// pinned or not; the index keys no such block, so the read finds no node rather than failing. An
// id at the bound is cited.
func TestABlockIDPastTheBoundIsReadByARequestAndCitedByNoText(t *testing.T) {
	const server = "https://dispatch.test"
	document := Ref{Kind: "artifact", IssueKey: "CORE-1", ID: "spec"}
	// `é` is two bytes, written %C3%A9: the count is of the decoded id's bytes.
	atBound := strings.Repeat("é", MaxBlockIDBytes/2)
	for _, test := range []struct {
		name, id string
		cited    bool
	}{
		{"at the bound", atBound, true},
		{"one byte past it", atBound + "a", false},
		{"3200 bytes", strings.Repeat("a", 3200), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			block := document
			block.Kind, block.Block = "block", test.id
			pinned := block
			pinned.Pin = 2
			reference := "dispatch://CORE-1/spec#b-" + EncodeBlockID(test.id)
			page := server + "/issues/CORE-1/spec#b-" + EncodeBlockID(test.id)
			wantReference, wantPage := []Ref{}, []Ref{document}
			if test.cited {
				wantReference, wantPage = []Ref{block}, []Ref{block}
			}
			if got := Extract(reference, NewOrigins(server)); !reflect.DeepEqual(got, wantReference) {
				t.Errorf("the dispatch:// text cites %.200v; want %.200v", got, wantReference)
			}
			if got := Extract(page, NewOrigins(server)); !reflect.DeepEqual(got, wantPage) {
				t.Errorf("the dashboard page cites %.200v; want %.200v", got, wantPage)
			}
			for request, want := range map[string]Ref{reference: block, reference + "@v2": pinned, page: block} {
				if got, ok := ParseRef(request, NewOrigins(server)); !ok || got != want {
					t.Errorf("ParseRef(%.60s…) = %.200v, %t; want %.200v", request, got, ok, want)
				}
			}
		})
	}
}

// Every reference names its target in text only while the target id TargetID writes for it holds
// at most MaxTargetBytes: an issue's key, a document's `<owner>/<slug>` or
// `agent/<session id>/<slug>`, an item's id (counted decoded) and a component's `<project>/<id>`.
// One character more (a byte, or the two of a decoded `é`) and the `dispatch://` text is no
// reference and the dashboard page is only a URL, whatever part of it is long: the issue number,
// the slug, the session id or the item id, in the page's path or query. A request naming the
// target (ParseRef) reads it whatever its length.
func TestEveryReferenceIsBoundedByItsTargetID(t *testing.T) {
	const server = "https://dispatch.test"
	for _, test := range []struct {
		name string
		// The text before and after the long run in a `dispatch://` reference and on a dashboard
		// page (none when page is empty), and the run's character.
		reference, referenceTail, page, pageTail, char string
		// The target id's bytes besides the run.
		overhead int
		ref      func(run string) Ref
	}{
		{"an issue", "dispatch://CORE-1", "", server + "/issues/CORE-1", "", "0", len("CORE-1"),
			func(run string) Ref { return Ref{Kind: "issue", IssueKey: "CORE-1" + run, ID: "CORE-1" + run} }},
		{"an issue's document", "dispatch://CORE-1/artifact/", "", server + "/issues/CORE-1/artifacts/", "", "a", len("CORE-1/"),
			func(run string) Ref { return Ref{Kind: "artifact", IssueKey: "CORE-1", ID: run} }},
		{"a project's document", "dispatch://CORE/artifact/", "", server + "/projects/CORE/documents/", "", "a", len("CORE/"),
			func(run string) Ref { return Ref{Kind: "artifact", Project: "CORE", ID: run} }},
		{"an agent's upload", "dispatch://agent/", "/artifact/x", server + "/agents/", "/artifacts/x", "a", len("agent//x"),
			func(run string) Ref { return Ref{Kind: "artifact", Session: run, ID: "x"} }},
		{"an issue's comment", "dispatch://CORE-1/comment/", "", server + "/issues/CORE-1/comments/", "", "a", 0,
			func(run string) Ref { return Ref{Kind: "comment", IssueKey: "CORE-1", ID: run} }},
		{"an issue's message", "dispatch://CORE-1/message/", "", server + "/issues/CORE-1/messages/", "", "a", 0,
			func(run string) Ref { return Ref{Kind: "message", IssueKey: "CORE-1", ID: run} }},
		{"an ask on an issue's spec", "dispatch://CORE-1/ask/", "", server + "/issues/CORE-1/spec?ask=", "", "a", 0,
			func(run string) Ref { return Ref{Kind: "ask", IssueKey: "CORE-1", ID: run} }},
		{"a comment on a project's document", "dispatch://CORE/artifact/plan-md/comment/", "", server + "/projects/CORE/documents/plan-md?comment=", "", "a", 0,
			func(run string) Ref { return Ref{Kind: "comment", Project: "CORE", ID: run, Document: "plan-md"} }},
		{"an item id counted decoded", "dispatch://CORE-1/comment/", "", server + "/issues/CORE-1/comments/", "", "%C3%A9", 0,
			func(run string) Ref {
				return Ref{Kind: "comment", IssueKey: "CORE-1", ID: strings.ReplaceAll(run, "%C3%A9", "é")}
			}},
		{"a component", "dispatch://CORE/component/", "", "", "", "a", len("CORE/"),
			func(run string) Ref { return Ref{Kind: "component", Project: "CORE", ID: run} }},
	} {
		decoded, _ := decodeItemID(test.char)
		decodedChar := len(decoded)
		atBound := strings.Repeat(test.char, (MaxTargetBytes-test.overhead)/decodedChar)
		if (MaxTargetBytes-test.overhead)%decodedChar != 0 {
			t.Fatalf("%s: a run of %q cannot fill the bound exactly", test.name, test.char)
		}
		past := atBound + test.char
		t.Run(test.name, func(t *testing.T) {
			if got, want := Extract(test.reference+atBound+test.referenceTail, NewOrigins(server)), []Ref{test.ref(atBound)}; !reflect.DeepEqual(got, want) {
				t.Errorf("the dispatch:// reference at the bound cites %.200v; want %.200v", got, want)
			}
			if got := Extract(test.reference+past+test.referenceTail, NewOrigins(server)); len(got) != 0 {
				t.Errorf("the dispatch:// reference one byte past the bound cites %.200v; want nothing", got)
			}
			if got, ok := ParseRef(test.reference+past+test.referenceTail, NewOrigins(server)); !ok || got != test.ref(past) {
				t.Errorf("ParseRef of the dispatch:// reference one byte past the bound = %.200v, %t; want %.200v", got, ok, test.ref(past))
			}
			if test.page == "" {
				return
			}
			if got, want := Extract(test.page+atBound+test.pageTail, NewOrigins(server)), []Ref{test.ref(atBound)}; !reflect.DeepEqual(got, want) {
				t.Errorf("the dashboard page at the bound cites %.200v; want %.200v", got, want)
			}
			page := test.page + past + test.pageTail
			if got, want := Extract(page, NewOrigins(server)), []Ref{{Kind: "url", ID: page}}; !reflect.DeepEqual(got, want) {
				t.Errorf("the dashboard page one byte past the bound cites %.200v; want only its URL", got)
			}
			if got, ok := ParseRef(page, NewOrigins(server)); !ok || got != test.ref(past) {
				t.Errorf("ParseRef of the dashboard page one byte past the bound = %.200v, %t; want %.200v", got, ok, test.ref(past))
			}
		})
	}
}

// A body near the 1 MiB request cap that trails a reference with a run of closing parentheses,
// alone or between the emphasis delimiters the trim also drops, or with a run of square brackets
// after a dashboard URL, still cites that reference, in one pass over the run: the trim reads the
// body's bytes no more than three times over (trimWork), where a trim that recounts the
// parentheses for every character it drops reads them once for each. It reads the reference it
// trims more than once over too, its two parenthesis counts beside its walk back: a trim whose
// counts went uncounted - strings.Count called in its loop for every byte it drops, which the upper
// bound alone would pass - reads its walk back alone, about once over. The reference is the whole
// body where the run continues it, and the dashboard URL alone where a square bracket ends it
// (referenceEnd).
func TestExtractTrimsALongClosingRunInLinearTime(t *testing.T) {
	const server = "https://dispatch.example"
	const size = 1 << 20
	issue := []Ref{{Kind: "issue", IssueKey: "CORE-1", ID: "CORE-1"}}
	for _, test := range []struct {
		name      string
		body      string
		reference string
	}{
		{"parentheses", "dispatch://CORE-1" + strings.Repeat(")", size), ""},
		{"parentheses and underscores", "dispatch://CORE-1" + strings.Repeat(")_", size/2), ""},
		{"parentheses and asterisks after a dashboard URL", server + "/issues/CORE-1" + strings.Repeat(")*", size/2), ""},
		{"square brackets after a dashboard URL", server + "/issues/CORE-1" + strings.Repeat("]", size), server + "/issues/CORE-1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			trimmed := cmp.Or(test.reference, test.body)
			before := trimWork()
			got := Extract(test.body, NewOrigins(server))
			read := trimWork() - before
			if read > 3*uint64(len(test.body)) {
				t.Errorf("Extract() trimmed %d bytes of a %d-byte body; want one pass: two parenthesis counts and one walk back",
					read, len(test.body))
			}
			if least := 3 * uint64(len(trimmed)) / 2; read < least {
				t.Errorf("Extract() trimmed %d bytes of the %d-byte reference; want at least %d, its two parenthesis counts beside its walk back: a count the trim made is not counted",
					read, len(trimmed), least)
			}
			if !reflect.DeepEqual(got, issue) {
				t.Errorf("Extract() = %#v; want %#v", got, issue)
			}
		})
	}
}

func TestInvalidArtifactReferencesDoNotProduceGraphEdges(t *testing.T) {
	body := "dispatch://CORE-1/artifact/design-notes/extra " +
		"https://dispatch.example/projects/CORE/documents/design%2Fnotes " +
		"https://dispatch.example/projects/CORE/documents/Design-notes"
	want := []Ref{
		{Kind: "url", ID: "https://dispatch.example/projects/CORE/documents/design%2Fnotes"},
		{Kind: "url", ID: "https://dispatch.example/projects/CORE/documents/Design-notes"},
	}
	if got := Extract(body, NewOrigins("https://dispatch.example")); !reflect.DeepEqual(got, want) {
		t.Fatalf("Extract() = %#v, want only non-graph URLs", got)
	}
}

func TestExtractParsesProjectDocumentReferences(t *testing.T) {
	body := `dispatch://CORE/artifact/design-notes dispatch://CORE/artifact/design-notes@v2 dispatch://CORE/artifact/design-notes/ask/a1 dispatch://CORE/artifact/design-notes/comment/c1 dispatch://CORE/artifact/design-notes@v2/ask/a3 dispatch://CORE dispatch://CORE/spec https://dispatch.example/projects/CORE/documents/design-notes?version=3 https://dispatch.example/projects/CORE/documents/design-notes?ask=a2`
	want := []Ref{
		{Kind: "artifact", Project: "CORE", ID: "design-notes"},
		{Kind: "artifact", Project: "CORE", ID: "design-notes"},
		{Kind: "ask", Project: "CORE", ID: "a1", Document: "design-notes"},
		{Kind: "comment", Project: "CORE", ID: "c1", Document: "design-notes"},
		{Kind: "ask", Project: "CORE", ID: "a3", Document: "design-notes"},
		{Kind: "artifact", Project: "CORE", ID: "design-notes"},
		{Kind: "ask", Project: "CORE", ID: "a2", Document: "design-notes"},
	}
	if got := Extract(body, NewOrigins("https://dispatch.example")); !reflect.DeepEqual(got, want) {
		t.Fatalf("Extract() = %#v; want %#v", got, want)
	}
}

// A component is addressed under its project: dispatch://<PROJECT>/component/<id>, the id in
// the architecture importer's slug charset. Anything else after component/ is not a reference.
func TestExtractParsesComponentReferences(t *testing.T) {
	body := "dispatch://CORE/component/dispatch-server dispatch://CORE/component/Web dispatch://CORE/component/web/extra dispatch://CORE/component/ (dispatch://CORE/component/web)."
	want := []Ref{
		{Kind: "component", Project: "CORE", ID: "dispatch-server"},
		{Kind: "component", Project: "CORE", ID: "web"},
	}
	if got := Extract(body, NewOrigins("https://dispatch.example")); !reflect.DeepEqual(got, want) {
		t.Fatalf("Extract() = %#v; want %#v", got, want)
	}
}

// An artifact an agent's conversation owns is addressed under the session id, as written, with an
// optional version, inside a picture's syntax as anywhere else; its dashboard page names the same
// artifact, and writing the reference back from what was parsed reads the same artifact again. An
// id holding a `/`, `?`, `#` or whitespace, or an empty one, names nothing. (The session on its
// own is the agent, a party, which the shared text table holds both readers to.)
func TestExtractParsesAgentArtifactReferences(t *testing.T) {
	const server = "https://dispatch.example"
	want := Ref{Kind: "artifact", Session: "01a1058e-f14f", ID: "shot-png"}
	for _, body := range []string{
		"dispatch://agent/01a1058e-f14f/artifact/shot-png",
		"dispatch://agent/01a1058e-f14f/artifact/shot-png@v3",
		"![shot.png](dispatch://agent/01a1058e-f14f/artifact/shot-png@v1)",
		server + "/agents/01a1058e-f14f/artifacts/shot-png",
		server + "/agents/01a1058e-f14f/artifacts/shot-png?v=3",
	} {
		got := Extract(body, NewOrigins(server))
		if len(got) != 1 || got[0] != want {
			t.Errorf("Extract(%q) = %#v; want %#v", body, got, want)
			continue
		}
		written := "dispatch://agent/" + got[0].Session + "/artifact/" + got[0].ID
		if again := Extract(written, NewOrigins(server)); len(again) != 1 || again[0] != want {
			t.Errorf("Extract(%q), written back from %q, = %#v; want %#v", written, body, again, want)
		}
	}
	for _, body := range []string{
		"dispatch://agent/a/b/artifact/shot-png",
		"dispatch://agent//artifact/shot-png",
		"dispatch://agent/a?b/artifact/shot-png",
		"dispatch://agent/a#b/artifact/shot-png",
		"dispatch://agent/abc/artifact/Shot-png",
		"dispatch://agent/abc/artifact/shot-png@v0",
		"dispatch://agent/abc/artifact/shot-png/comment/c1",
		"dispatch://agent",
		"dispatch://agent/",
		server + "/agents/a%2Fb/artifacts/shot-png",
		server + "/agents/a%20b/artifacts/shot-png",
		server + "/agents/abc/artifacts/shot-png?v=0",
		server + "/agents/abc/artifacts/shot-png?comment=c1",
	} {
		for _, ref := range Extract(body, NewOrigins(server)) {
			if ref.Kind != "url" {
				t.Errorf("Extract(%q) cites %#v; want nothing", body, ref)
			}
		}
	}
}

// A node the store addresses by its own id carries no issue key in its address (D7 of the
// plan): `dispatch://interaction/<uuid>`, `dispatch://lens/<uuid>`,
// `dispatch://risk/<uuid>` and `dispatch://constraint/<uuid>`, the uuid as the store writes it,
// `dispatch://lens_kind/<slug>`, and a finding of a lens, `dispatch://lens/<uuid>#b-<id>`, which no
// pin names. A request (ParseRef) and text (Extract) read each the same way, and each target id is
// the one the store keys the node by: the uuid or the slug, and a finding's `lens/<uuid>#<id>`.
// Anything else after the kind names nothing.
func TestParseRefReadsTheStoreAddresses(t *testing.T) {
	server := NewOrigins("https://dispatch.example")
	const lens = "7c1e0000-0000-4000-8000-000000000002"
	for _, test := range []struct {
		reference string
		want      Ref
		target    string
	}{
		{"dispatch://interaction/7c1e0000-0000-4000-8000-000000000001",
			Ref{Kind: "interaction", ID: "7c1e0000-0000-4000-8000-000000000001"}, "7c1e0000-0000-4000-8000-000000000001"},
		{"dispatch://lens/" + lens, Ref{Kind: "lens", ID: lens}, lens},
		{"dispatch://risk/7c1e0000-0000-4000-8000-000000000003",
			Ref{Kind: "risk", ID: "7c1e0000-0000-4000-8000-000000000003"}, "7c1e0000-0000-4000-8000-000000000003"},
		{"dispatch://constraint/7c1e0000-0000-4000-8000-000000000004",
			Ref{Kind: "constraint", ID: "7c1e0000-0000-4000-8000-000000000004"}, "7c1e0000-0000-4000-8000-000000000004"},
		{"dispatch://lens_kind/pre-mortem", Ref{Kind: "lens_kind", ID: "pre-mortem"}, "pre-mortem"},
		{"dispatch://lens/" + lens + "#b-f%C3%A9-1", Ref{Kind: "block", Item: "lens", ID: lens, Block: "fé-1"}, "lens/" + lens + "#fé-1"},
	} {
		t.Run(test.reference, func(t *testing.T) {
			got, ok := ParseRef(test.reference, server)
			if !ok || got != test.want {
				t.Fatalf("ParseRef(%q) = %#v, %t; want %#v", test.reference, got, ok, test.want)
			}
			if cited := Extract("See "+test.reference+".", server); len(cited) != 1 || cited[0] != test.want {
				t.Fatalf("Extract() of %q cites %#v; want %#v", test.reference, cited, test.want)
			}
			if target := TargetID(got); target != test.target {
				t.Fatalf("TargetID(%#v) = %q; want %q", got, target, test.target)
			}
		})
	}
	for _, reference := range []string{
		"dispatch://lens/" + lens + "#b-x@v1",
		"dispatch://lens/7C1E0000-0000-4000-8000-000000000002",
		"dispatch://lens/7c1e0000",
		"dispatch://lens/{" + lens + "}",
		"dispatch://risk/7c1e0000-0000-4000-8000-000000000003/x",
		"dispatch://risk/7c1e0000-0000-4000-8000-000000000003#b-x",
		"dispatch://interaction/",
		"dispatch://interaction",
		"dispatch://lens_kind/Pre-mortem",
		"dispatch://lens_kind/pre_mortem",
		"dispatch://lens_kind/pre-mortem#b-x",
		"dispatch://CORE-1/lens/" + lens,
		"dispatch://CORE/lens/" + lens,
	} {
		if got, ok := ParseRef(reference, server); ok {
			t.Errorf("ParseRef(%q) = %#v; want no reference", reference, got)
		}
		for _, ref := range Extract("See "+reference+".", server) {
			if ref.Kind != "url" {
				t.Errorf("Extract() of %q cites %#v; want nothing", reference, ref)
			}
		}
	}
}

// A party names a reader of the record rather than a record: the three kinds a reference names
// one by answer IsParty and no other kind does. It is what keeps the graph from keying a node
// for a party (refs.TargetOf) and what a comment reads its delivering parties by
// (api.commentPartiesOf), so a fourth party kind is one edit here.
func TestIsPartyNamesTheThreePartyKinds(t *testing.T) {
	const server = "https://dispatch.example"
	for reference, party := range map[string]bool{
		"dispatch://agent/01a1058e-f14f-7684-87eb-3dc885955551":                   true,
		"dispatch://role/reviewer":                                                true,
		"dispatch://person/alice@example.com":                                     true,
		"dispatch://CORE-1":                                                       false,
		"dispatch://CORE-1/spec":                                                  false,
		"dispatch://CORE/component/web":                                           false,
		"dispatch://agent/01a1058e-f14f-7684-87eb-3dc885955551/artifact/shot-png": false,
		"https://example.com/handbook":                                            false,
	} {
		found := Extract(reference, NewOrigins(server))
		if len(found) != 1 {
			t.Fatalf("%s is %d references, want one", reference, len(found))
		}
		if found[0].IsParty() != party {
			t.Errorf("%s is kind %q and IsParty is %v, want %v",
				reference, found[0].Kind, found[0].IsParty(), party)
		}
	}
}

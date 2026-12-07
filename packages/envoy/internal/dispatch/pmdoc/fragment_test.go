package pmdoc

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/text"
)

// The shapes below were the browser balancer's own, one Go test per shape its suite covered,
// when both readings of a cut snippet existed and had to agree. The browser's is gone with the
// rest of its markdown parsing, so these are now the whole record of what a cut snippet must
// come back as. They come from ts_headline with search.go's options (MaxWords=24, MinWords=12,
// MaxFragments=1) run on a real Postgres.

// balanced checks that balanceCutMarkdown balances fragment as want, and that the pieces it
// answers are the bytes of fragment it kept: in order in both texts, each the fragment's own
// bytes, and together the whole balanced text.
func balanced(t *testing.T, fragment, want string) {
	t.Helper()
	got, kept := balanceCutMarkdown(fragment)
	if got != want {
		t.Errorf("balanceCutMarkdown(%q) = %q, want %q", fragment, got, want)
	}
	written, read := 0, 0
	for _, piece := range kept {
		stop := piece.at + piece.to - piece.from
		if piece.from != written || piece.to > len(got) || piece.at < read || stop > len(fragment) ||
			got[piece.from:piece.to] != fragment[piece.at:stop] {
			t.Fatalf("balanceCutMarkdown(%q) = %q keeps the pieces %+v, which are not the bytes it kept", fragment, got, kept)
		}
		written, read = piece.to, stop
	}
	if written != len(got) {
		t.Errorf("balanceCutMarkdown(%q) = %q keeps the pieces %+v, which leave out its bytes from %d on", fragment, got, kept, written)
	}
}

// ts_headline on `… twenty **anchor** after the mark …` with a 24-word window starts the window
// after the opener and ends it after the closer, so only the `**` after `anchor` survives, and
// the balancer drops exactly that.
func TestASnippetCutAfterABoldSpanOpenedLosesOnlyTheDelimiterTheCutLeftOpen(t *testing.T) {
	t.Parallel()
	balanced(t, "twenty anchor** after the mark twentyone", "twenty anchor after the mark twentyone")
	balanced(t,
		"stop the deploy before the cut and report back** eleven",
		"stop the deploy before the cut and report back eleven",
	)
	// The same for single emphasis, which CommonMark also leaves literal when unmatched.
	balanced(t, "check this thing* before you report back", "check this thing before you report back")
	balanced(t, "Please check *this thing before you report", "Please check this thing before you report")
}

// A delimiter the author typed on purpose stays: one CommonMark would read as literal. `** ` is
// not at either edge of a word and cannot open emphasis, so it is text, not a cut.
func TestADelimiterCommonMarkReadsAsLiteralStays(t *testing.T) {
	t.Parallel()
	balanced(t, "Use ** for bold", "Use ** for bold")
	balanced(t, "press the ` key then", "press the ` key then")
	balanced(t, "2 * 3 is 6", "2 * 3 is 6")
	balanced(t, "snake_case and __init__", "snake_case and __init__")
}

// A tilde run pairs only with a closer its own length, as GFM's strikethrough does: remark-gfm
// reads `~~a~` as plain text, and leaving `~a~` would strike out text the author never struck.
func TestATildeRunPairsOnlyWithACloserItsOwnLength(t *testing.T) {
	t.Parallel()
	balanced(t, "keep ~~a~ here", "keep a here")
	// A run of three or more is literal text to GFM (the third marker ends the sequence), so the
	// `~~` closer is the only delimiter here, and the cut is what took its opener.
	balanced(t, "x ~~~a~~ y", "x ~~~a y")
	// Runs that do pair are the author's, at either length.
	balanced(t, "a ~~struck~~ and ~one~ here", "a ~~struck~~ and ~one~ here")
	// A cut that took the closer leaves the opener to drop, as it does for `**`.
	balanced(t, "report ~~struck text the cut", "report struck text the cut")
}

// Delimiters inside a code span are code, never counted.
func TestDelimitersInsideACodeSpanAreNeverCounted(t *testing.T) {
	t.Parallel()
	balanced(t, "`code with ** inside` and **bold**", "`code with ** inside` and **bold**")
	balanced(t, "call `f(**kwargs)` with", "call `f(**kwargs)` with")
	balanced(t, "``a ` tick`` stays", "``a ` tick`` stays")
}

// A snippet cut inside a link keeps the link's words.
func TestASnippetCutInsideALinkKeepsTheLinksWords(t *testing.T) {
	t.Parallel()
	balanced(t, "read it and [link", "read it and link")
	balanced(t, "read [the docs](https://example.com/do", "read the docs")
	balanced(t, "docs](https://example.com/docs) and then", "docs and then")
}

// A link mend keeps the balancer's one rule: no removal sets two backticks side by side, since the
// joined run would close neither code span it stood between. A mend that would take out a link's
// syntax between the closing backtick of one code span and the opening backtick of the next is no
// mend, and the text comes back as it is.
func TestACutLinkMendThatWouldJoinTwoRunsOfBackticksIsNoMend(t *testing.T) {
	t.Parallel()
	// A closed link's tail, `](y)`, between two code spans.
	balanced(t, "`x`](y)`z` w", "`x`](y)`z` w")
	// The `[` of a link whose destination the cut left open, between two code spans.
	balanced(t, "`a`[`b`](c", "`a`[`b`](c")
}

// A `[` or `]` after an odd number of backslashes is escaped, as CommonMark reads it: it is text,
// not a link's syntax, so it is no cut link, and the mend leaves it and the backslash before it.
// A mend that took it out would leave the backslash to read as text: "alpha \ and beta". Two
// backslashes are one escaped backslash, which escapes nothing, so the `[` after them is a cut
// link's, and the mend takes it out.
func TestACutLinkMendTakesNoBracketABackslashEscapes(t *testing.T) {
	t.Parallel()
	// The `[` of a link whose text the cut left open.
	balanced(t, "alpha \\[ and beta", "alpha \\[ and beta")
	// The `]` of a closed link's tail.
	balanced(t, "alpha \\](https://x.io) and beta", "alpha \\](https://x.io) and beta")
	balanced(t, "alpha \\\\[ and beta", "alpha \\\\ and beta")
}

// A fragment whose marks are balanced is left exactly as it is.
func TestABalancedFragmentIsLeftExactlyAsItIs(t *testing.T) {
	t.Parallel()
	whole := "**Bold** then `code` and [a link](https://example.com) and ~~old~~ __u__ *i* _j_"
	balanced(t, whole, whole)
	balanced(t, "", "")
}

// A fragment cut inside a code span drops the open backtick.
func TestAFragmentCutInsideACodeSpanDropsTheOpenBacktick(t *testing.T) {
	t.Parallel()
	balanced(t, "Before the cut `dispatch-deploy.y", "Before the cut dispatch-deploy.y")
}

// A leftover between two code spans stays where taking it out would join the closing backtick of
// the one and the opening backticks of the other into one run, which closes neither span. Two
// leftovers side by side are one removal to the rule, so of two between the spans the first goes
// and the second stays, which keeps the backticks apart.
func TestALeftoverStaysWhereTakingItOutWouldJoinTwoRunsOfBackticks(t *testing.T) {
	t.Parallel()
	balanced(t, "see `x`*``y`` z", "see `x`*``y`` z")
	balanced(t, "see `x`*_``y`` z", "see `x`_``y`` z")
}

// A leftover stays only to keep apart two runs of backticks that both stay. Where the run after it
// opens a code span the cut took the closer of, the balancer takes that run out too: the two
// removals stand side by side, are one removal to the rule, and join nothing, so the leftover goes
// with the run.
func TestALeftoverGoesWithTheRunOfBackticksTheCutOpened(t *testing.T) {
	t.Parallel()
	balanced(t, "see `x`**``y-z", "see `x`y-z")
	balanced(t, "see `x`*``y", "see `x`y")
	balanced(t, "`a`*`", "`a`")
	balanced(t, "see `x`*` y", "see `x` y")
}

// Outside a code span a backtick after an odd number of backslashes is escaped, as CommonMark reads
// it: it is literal, and a run that starts with one opens a code span with the backticks after it
// alone. Inside a code span a backslash is literal and escapes nothing.
func TestACutReadsABackslashBeforeABacktickAsCommonMarkDoes(t *testing.T) {
	t.Parallel()
	// The escaped backtick opens no code span, so the `**` is a leftover. The last backtick then
	// opens a span the cut took the closer of, and with no prose after it it goes too.
	balanced(t, "\\`a **b` c", "\\`a b c")
	balanced(t, "\\`a **b` c d", "\\`a b` c d")
	// Two backslashes are one escaped backslash, which escapes nothing.
	balanced(t, "\\\\`a **b` c", "\\\\`a **b` c")
	// A run that starts with an escaped backtick opens with the rest, which the next run of their
	// length closes, not the next run of the whole run's length.
	balanced(t, "\\``a **b` c", "\\``a **b` c")
	balanced(t, "\\```a`` **b``` c", "\\```a`` b c")
	// The backslash inside `a\` escapes nothing, so the code span ends at its backtick and the
	// `**` after it is a leftover.
	balanced(t, "`a\\` **b c", "`a\\` b c")
	// An escaped backtick at the fragment's end opens nothing, so it is no span the cut opened.
	balanced(t, "foo \\`bar", "foo \\`bar")
	// A run that starts with an escaped backtick and opens a span the cut took the closer of loses
	// the backticks after the escaped one, which stays.
	balanced(t, "x \\``dispatch-deploy.y", "x \\`dispatch-deploy.y")
	// Here the backtick left would close the lone backtick before it, since the backslash escapes
	// nothing inside a code span, and read the words between as code; so the run stays whole.
	balanced(t, "x ` tick then a\\`` end", "x ` tick then a\\`` end")
}

// A `*`, `_` or `~` after an odd number of backslashes is escaped, as a backtick is: it is literal
// text, and a run that starts with one is the rest of the run after it, which the flanking rules
// read with the escaped character before it. A run of one escaped character is none.
func TestACutReadsABackslashBeforeADelimiterAsCommonMarkDoes(t *testing.T) {
	t.Parallel()
	// The escaped `*` is no leftover, so the backslash still escapes it and not the backtick
	// after it: the code span stays a code span.
	balanced(t, "a\\*`b` c", "a\\*`b` c")
	// The escaped `*` stays, so the backslash after it still escapes the backtick, and no code
	// span opens there. The last backtick then opens a span the cut took the closer of, and with
	// no prose after it it goes, as it does where an escaped backtick comes first; with prose
	// after it the fragment comes back as it is.
	balanced(t, "x\\*\\`y` z", "x\\*\\`y z")
	balanced(t, "x\\*\\`y` z w", "x\\*\\`y` z w")
	// The run after the escaped `*` is one `*`, which opens the emphasis its closer closes.
	balanced(t, "\\**a* b", "\\**a* b")
	// The escaped `_` is no leftover either, so the code span after it stays a code span.
	balanced(t, "a\\_`b` c", "a\\_`b` c")
	// The run after the escaped `~` is `~~`, the rest of it, where `~~~` would be literal text: it
	// opens the strikethrough the `~~` after it closes.
	balanced(t, "\\~~~a~~ b", "\\~~~a~~ b")
	// Two backslashes are one escaped backslash, which escapes nothing, so the `*` is a leftover.
	balanced(t, "a\\\\*b c", "a\\\\b c")
}

// U+E000 and U+E001, the first sentinel pair ts_headline writes around what a search matched
// (searchSentinelLateralSQL in internal/dispatch/api/search.go), and CORE-1 as it marks a search
// for CORE-1: word by word (webMarkedCore1).
const (
	snippetStart = "\uE000"
	snippetStop  = "\uE001"
	snippetCore1 = snippetStart + "CORE" + snippetStop + snippetStart + "-1" + snippetStop
)

// short is 25 words of no more than three letters, at none of which ts_headline starts or ends its
// window (ShortWord, 3 by default), so a row's source can stand them around the match.
const short = " w1 w2 w3 w4 w5 w6 w7 w8 w9 w10 w11 w12 w13 w14 w15 w16 w17 w18 w19 w20 w21 w22 w23 w24 w25"

// snippetText is one text node of a snippet's display read: its text without the sentinels, the
// types of its marks, and the type of the node holding it.
type snippetText struct {
	text   string
	marks  []string
	parent string
}

// snippetTexts is every text node of markdown read for display, in document order.
func snippetTexts(markdown string) []snippetText {
	var texts []snippetText
	var walk func(node *Node)
	walk = func(node *Node) {
		for _, child := range node.Children {
			if child.Type != "text" {
				walk(child)
				continue
			}
			text := snippetText{
				text:   strings.NewReplacer(snippetStart, "", snippetStop, "").Replace(child.Text),
				parent: node.Type,
			}
			for _, mark := range child.Marks {
				text.marks = append(text.marks, mark.Type)
			}
			texts = append(texts, text)
		}
	}
	walk(ReadForDisplay(markdown, DisplayLatest))
	return texts
}

// snippetTextHolding is the text node of markdown's display read that holds word, and whether
// there is one.
func snippetTextHolding(markdown, word string) (snippetText, bool) {
	for _, text := range snippetTexts(markdown) {
		if strings.Contains(text.text, word) {
			return text, true
		}
	}
	return snippetText{}, false
}

// A search hit's snippet is the headline set back into the source ts_headline read and widened
// to the source's own constructs. Each headline below is exactly what ts_headline answered for
// its source with search.go's headlineOptions, measured on PostgreSQL 18.6; the
// check beside each is what the snippet must read as.
func TestASearchSnippetReadsAsTheSourceItQuotes(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, source, headline, want string
		check                        func(t *testing.T, snippet string)
	}{
		{
			// ts_headline drops `Run` and the opening backtick, so CORE-1 alone read as prose.
			name:     "a code span in a short body",
			source:   "Run `CORE-1` locally please",
			headline: snippetCore1 + "` locally please",
			want:     "Run `" + snippetCore1 + "` locally please",
			check:    inCodeSpan("CORE-1"),
		},
		{
			// The window starts inside the span; the balancer alone would drop its closing tick.
			name: "a code span the window starts inside",
			source: "Before you ship the change to the staging cluster for the platform team please run " +
				"`make check --verbose --race --count one two three four five six seven eight nine ten CORE-1 locally` on a clean tree",
			headline: "count one two three four five six seven eight nine ten " + snippetCore1 + " locally` on a clean tree",
			want: "`make check --verbose --race --count one two three four five six seven eight nine ten " +
				snippetCore1 + " locally` on a clean tree",
			check: inCodeSpan("CORE-1"),
		},
		{
			name:     "a worded link cut at its text in a short body",
			source:   "See [the gyroscope](dispatch://CORE-1) now",
			headline: snippetStart + "gyroscope" + snippetStop + "](dispatch://CORE",
			want:     "See [the " + snippetStart + "gyroscope" + snippetStop + "](dispatch://CORE-1) now",
			check:    inLink("the gyroscope"),
		},
		{
			name: "a worded link cut at its text in a long body",
			source: "We spent the whole morning going over the plan for next quarter with everyone. See [the old and " +
				"very much broken spare part of the ship gyroscope alignment rig](dispatch://CORE-1) now and then " +
				"report back to the platform team before the end of the week please.",
			headline: "very much broken spare part of the ship " + snippetStart + "gyroscope" + snippetStop +
				" alignment rig](dispatch://CORE-1) now and then report back to the platform team before",
			want: "[the old and very much broken spare part of the ship " + snippetStart + "gyroscope" + snippetStop +
				" alignment rig](dispatch://CORE-1) now and then report back to the platform team before",
			check: inLink("the old and very much broken spare part of the ship gyroscope alignment rig"),
		},
		{
			name:     "a bare address cut inside the address in a short body",
			source:   "Ask dispatch://person/alice first",
			headline: "person/alice " + snippetStart + "first" + snippetStop,
			want:     "Ask dispatch://person/alice " + snippetStart + "first" + snippetStop,
			check:    readsText("dispatch://person/alice"),
		},
		{
			name: "a bare address cut inside the address in a long body",
			source: "Ask dispatch://person/alice first and then the platform team about the deploy checklist the " +
				"release notes the migration plan and the rollback steps before the window closes tonight please thanks again everyone",
			headline: "person/alice " + snippetStart + "first" + snippetStop + " and then the platform team about the " +
				"deploy checklist the release notes the migration plan and the rollback steps before the window",
			want: "dispatch://person/alice " + snippetStart + "first" + snippetStop + " and then the platform team about the " +
				"deploy checklist the release notes the migration plan and the rollback steps before the window",
			check: readsText("dispatch://person/alice"),
		},
		{
			// A short body's headline less its first word reads as the whole body again.
			name:     "the first word dropped from a short body",
			source:   "The release is blocked on CORE-99 until it lands",
			headline: "release is blocked on " + snippetStart + "CORE" + snippetStop + snippetStart + "-99" + snippetStop + " until it lands",
			want: "The release is blocked on " + snippetStart + "CORE" + snippetStop + snippetStart + "-99" + snippetStop +
				" until it lands",
			check: readsText("The release is blocked on CORE-99 until it lands"),
		},
		{
			// The window starts on an indented line: the snippet keeps the lines' indentation.
			name: "an indented code block",
			source: "Run these on the build host when the deploy finishes.\n\n    step one alpha bravo charlie\n" +
				"    step two delta echo foxtrot\n    step three golf hotel india\n    run gyroscope calibrate now\n" +
				"    step four juliet kilo lima\n    step five mike november oscar\n\nThen report back.",
			headline: "step two delta echo foxtrot\n    step three golf hotel india\n    run " + snippetStart + "gyroscope" +
				snippetStop + " calibrate now\n    step four juliet kilo lima\n    step five mike november oscar",
			want: "    step two delta echo foxtrot\n    step three golf hotel india\n    run " + snippetStart + "gyroscope" +
				snippetStop + " calibrate now\n    step four juliet kilo lima\n    step five mike november oscar",
			check: inCodeBlock("gyroscope"),
		},
		{
			// The window starts past the fence: the snippet puts the fence line back in front.
			name: "a fenced code block",
			source: "Run these on the build host when the deploy finishes.\n\n```sh\nstep one alpha bravo charlie\n" +
				"step two delta echo foxtrot\nstep three golf hotel india\nrun gyroscope calibrate now\n" +
				"step four juliet kilo lima\nstep five mike november oscar\n```\n\nThen report back.",
			headline: "step two delta echo foxtrot\nstep three golf hotel india\nrun " + snippetStart + "gyroscope" +
				snippetStop + " calibrate now\nstep four juliet kilo lima\nstep five mike november oscar",
			want: "```sh\nstep two delta echo foxtrot\nstep three golf hotel india\nrun " + snippetStart + "gyroscope" +
				snippetStop + " calibrate now\nstep four juliet kilo lima\nstep five mike november oscar",
			check: inCodeBlock("gyroscope"),
		},
		{
			// A blank line ends the block of HTML that `<details>` opens, so the fence under it
			// opens a code block that the display read draws too, and the snippet is the code
			// block's lines with the fence in front: the check that an answer draws as code only
			// what its source does (TestASearchSnippetDrawsNoCodeBlockAFenceInsideHTMLDoesNotOpen)
			// passes it. The headline is what PostgreSQL 18.7 answered for zqai.
			name: "a fenced code block in a details block, after a blank line",
			source: "<details>\n\n```\none two three four five six seven eight nine ten eleven twelve thirteen " +
				"fourteen fifteen sixteen alpha zqai beta gamma seventeen eighteen nineteen twenty twentyone " +
				"twentytwo twentythree twentyfour twentyfive twentysix\n```\n\n</details>",
			headline: "seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen alpha " + snippetStart +
				"zqai" + snippetStop + " beta gamma seventeen eighteen nineteen twenty twentyone twentytwo " +
				"twentythree twentyfour twentyfive twentysix",
			want: "```\none two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen " +
				"sixteen alpha " + snippetStart + "zqai" + snippetStop + " beta gamma seventeen eighteen nineteen " +
				"twenty twentyone twentytwo twentythree twentyfour twentyfive twentysix",
			check: inCodeBlock("zqai"),
		},
		{
			// The window starts inside a bold run: the widened cut is still a cut, and the
			// balancer drops the closer whose opener it left out.
			name: "a long body cut in the middle of prose",
			source: "Some words open the comment before the bold part. **one two three four five six seven eight nine " +
				"ten eleven twelve thirteen fourteen fifteen sixteen the new anchor build today** and then more words " +
				"after it for the rest of the week until friday comes around again",
			headline: "eight nine ten eleven twelve thirteen fourteen fifteen sixteen the new " + snippetStart + "anchor" +
				snippetStop + " build today** and then more words after it for the rest",
			want: "eight nine ten eleven twelve thirteen fourteen fifteen sixteen the new " + snippetStart + "anchor" +
				snippetStop + " build today and then more words after it for the rest",
			check: readsNoBold,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest)
			if got != test.want {
				t.Fatalf("SearchSnippet(%q, %q) = %q, want %q", test.headline, test.source, got, test.want)
			}
			test.check(t, got)
		})
	}
}

// SearchSnippet reads a hit in the mode its text is shown in, as DisplaySnippetJSON does: a
// document's in DisplayLatest, and a body's, a comment's or a message's, in DisplayBody
// (texttrees.ModeOfKind). Each row holds the snippet of a document's hit and of a body's. In the
// first the headline starts in a quote's paragraph and ends in an indented code block after an
// HTML comment, which the headline holds as the space ts_headline writes for it. The document read
// of the source draws the block's lines as code, so a document's snippet is the cut, which draws
// them as code too. The body read of the source drops the comment (drawDisplayHTML) and draws
// those lines as a paragraph, while the body read of the cut draws them as code, so a body's
// snippet is the run of the source's top-level blocks that holds the cut, with the quote's `>` in
// it, which draws no code. In the second the match stands inside an HTML comment that nothing
// closes, where the text-search parser reads no tag (headlineTagReader), so ts_headline marks a
// word inside it; the headline is a window of the source's words with the match marked, and both
// modes answer it whole. The comment opens a block of HTML that runs to the body's end, of which a
// body shows nothing (bodyRawHTML), so the snippet's tree in DisplayBody reads the words before it,
// with no html node, no sentinel and nothing marked. The check beside each row is what a body's
// snippet must read as.
func TestASearchSnippetReadsAHitInTheModeItsTextIsShownIn(t *testing.T) {
	t.Parallel()
	marked := snippetStart + "zqai" + snippetStop
	var words strings.Builder
	for index := 1; index <= 25; index++ {
		fmt.Fprintf(&words, " w%d", index)
	}
	const twenty = " one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen " +
		"sixteen seventeen eighteen nineteen twenty"
	inComment := "Notes below.\n\n<!-- legion: " + marked + twenty
	for _, test := range []struct {
		name, source, headline string
		// document and body are the snippet of a document's hit and of a body's.
		document, body string
		check          func(*testing.T, string)
	}{
		{
			name:     "an indented code block after an HTML comment a body drops",
			source:   "Before" + words.String() + "\n\n> a\n<!-- comment -->\n    code1\n    last zqai" + words.String() + "\n\nAfter.",
			headline: "a\n \n    code1\n    last " + marked + words.String(),
			document: "a\n<!-- comment -->\n    code1\n    last " + marked + words.String(),
			body:     "> a\n<!-- comment -->\n    code1\n    last " + marked + words.String(),
			check:    readsAsABody("a"+"code1 last zqai"+words.String(), []string{"zqai"}),
		},
		{
			name:     "a match inside an HTML comment nothing closes",
			source:   "Notes below.\n\n<!-- legion: zqai" + twenty + " twentyone twentytwo",
			headline: inComment,
			document: inComment,
			body:     inComment,
			check:    readsAsABody("Notes below.", nil),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest); got != test.document {
				t.Errorf("SearchSnippet(%q, %q) of a document = %q, want %q", test.headline, test.source, got, test.document)
			}
			got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayBody)
			if got != test.body {
				t.Fatalf("SearchSnippet(%q, %q) of a body = %q, want %q", test.headline, test.source, got, test.body)
			}
			test.check(t, got)
		})
	}
}

// A snippet's tree marks each match the whole hit's tree marks, read in the hit's mode. For zqai
// in the body below, ts_headline answers zqai and bold, the tag between them a space, since its
// window starts and ends at no word of three letters or fewer (measured on PostgreSQL 18.7 with
// headlineOptions), and the cut widened to its tokens is `<!--zqai <b>bold</b>`. A line that opens
// with `<!--` opens a block of HTML, of which a body shows nothing, so the cut's tree in
// DisplayBody is one empty paragraph. The source's line opens with `To`: it is a paragraph, whose
// `<!--` that nothing closes is text, and the whole hit's tree marks zqai. So a body's snippet is
// the run of the source's top-level blocks that holds the cut, that paragraph. A document's tree
// keeps the block of HTML as an html node whose value marks the match, so a document's snippet is
// the cut.
func TestASearchSnippetsTreeMarksEachMatchItsHitsTreeMarks(t *testing.T) {
	t.Parallel()
	marked := snippetStart + "zqai" + snippetStop
	var words strings.Builder
	for index := 1; index <= 25; index++ {
		fmt.Fprintf(&words, " w%d", index)
	}
	source := "Before" + words.String() + "\n\nTo <!--zqai <b>bold</b>" + words.String() + " and more words here\n\nAfter."
	headline := marked + "  bold"
	if got, want := SearchSnippet(headline, source, snippetStart, snippetStop, DisplayLatest), "<!--"+marked+" <b>bold</b>"; got != want {
		t.Errorf("SearchSnippet(%q, %q) of a document = %q, want %q", headline, source, got, want)
	}
	got := SearchSnippet(headline, source, snippetStart, snippetStop, DisplayBody)
	tree := DisplaySnippetJSON(got, snippetStart, snippetStop, DisplayBody)
	if _, highlighted := readHTMLSnippet(t, tree); !slices.Equal(highlighted, []string{"zqai"}) {
		t.Errorf("SearchSnippet(%q, %q) of a body = %q, whose tree %s marks %q, want zqai", headline, source, got, tree, highlighted)
	}
	if want := "To <!--" + marked + " <b>bold</b>" + words.String() + " and more words here"; got != want {
		t.Errorf("SearchSnippet(%q, %q) of a body = %q, want %q", headline, source, got, want)
	}
}

// The run of blocks an answer falls back to marks each match the whole hit's tree marks too. A
// display read that refuses one of a text's blocks reads each top-level block on its own
// (displayBlockByBlock): below, the fenced block whose language holds a character reference,
// `&amp;`, which the browser editor's parser decodes. So the whole hit reads `![zqai][r]` without
// its definition, as text that marks zqai. The cut, from the definition `[r]: /p.png` on, reads an
// image whose alt text is zqai, which marks nothing, and so does the run of blocks that holds the
// cut, which holds no refused block and is read whole: the snippet is the whole source, whose tree
// marks zqai.
func TestASearchSnippetsRunMarksEachMatchItsHitsTreeMarks(t *testing.T) {
	t.Parallel()
	marked := snippetStart + "zqai" + snippetStop
	source := "Before" + short + "\n\n[r]: /p.png\n\n![zqai][r]" + short + "\n\n```&amp;\nx\n```"
	headline := "r]: /p.png\n\n![" + marked + "][r]" + short[:strings.Index(short, " w21")]
	got := SearchSnippet(headline, source, snippetStart, snippetStop, DisplayLatest)
	if want := strings.Replace(source, "![zqai]", "!["+marked+"]", 1); got != want {
		t.Errorf("SearchSnippet(%q, %q) = %q, want %q", headline, source, got, want)
	}
	tree := DisplaySnippetJSON(got, snippetStart, snippetStop, DisplayLatest)
	if _, highlighted := readHTMLSnippet(t, tree); !slices.Equal(highlighted, []string{"zqai"}) {
		t.Errorf("SearchSnippet(%q, %q) = %q, whose tree %s marks %q, want zqai", headline, source, got, tree, highlighted)
	}
}

// Two cuts whose answer is not the widened cut as it stands. In a body, the cut widened to its
// token is `<!--zqai--!><b>bold</b>x`: a body draws nothing of the comment `<!--zqai--!>`, so the
// cut's tree loses the match, and the snippet is the paragraph the cut stands in, whose tree
// marks zqai. In a document, the cut starts inside a link, at `cccc](x.md)zqai`: the link's text
// holds a bracket, so the widening takes no link whole (searchSnippetLink), and the balancer
// mends the link's tail to its words, taking the destination out.
func TestASearchSnippetOfABodyCommentIsItsParagraphAndALinksTailIsItsWords(t *testing.T) {
	t.Parallel()
	marked := snippetStart + "zqai" + snippetStop
	source := "Before" + short + "\n\nTo <!--zqai--!><b>bold</b>x" + short + " and more words here\n\nAfter."
	headline := marked + "--!> bold"
	got := SearchSnippet(headline, source, snippetStart, snippetStop, DisplayBody)
	if want := "To <!--" + marked + "--!><b>bold</b>x" + short + " and more words here"; got != want {
		t.Errorf("SearchSnippet(%q, %q) of a body = %q, want %q", headline, source, got, want)
	}
	tree := DisplaySnippetJSON(got, snippetStart, snippetStop, DisplayBody)
	if _, highlighted := readHTMLSnippet(t, tree); !slices.Equal(highlighted, []string{"zqai"}) {
		t.Errorf("SearchSnippet(%q, %q) of a body = %q, whose tree %s marks %q, want zqai alone",
			headline, source, got, tree, highlighted)
	}

	window := short[:strings.Index(short, " w24")]
	source = "Before" + short + "\n\nSee [aa [bb] cccc](x.md)zqai" + short + "\n\nAfter."
	headline = marked + window
	if got, want := SearchSnippet(headline, source, snippetStart, snippetStop, DisplayLatest), "cccc"+marked+window; got != want {
		t.Errorf("SearchSnippet(%q, %q) of a document = %q, want %q", headline, source, got, want)
	}
}

// A headline SearchSnippet cannot find in its source is read alone, as the snippet was read
// before the source was: whole when it is shorter than the window, balanced when it is the window
// wide. ts_headline returns a short body whole (measured: `Use ** for bold and anchor here` ->
// `bold and <<anchor>> here`, 4 words), so the author's `**` is theirs; a window of 24 words
// around the match with the mark's opener left outside it loses the closer. A source holding tags
// is no different when the headline stands nowhere in it as ts_headline writes it either.
func TestASearchSnippetNotInItsSourceIsReadAlone(t *testing.T) {
	t.Parallel()
	short := "bold and ** " + snippetStart + "anchor" + snippetStop + " here"
	window := strings.Repeat("word ", 21) + "anchor** after the"
	if words := len(strings.Split(window, " ")); words != 24 {
		t.Fatalf("the window holds %d words, want 24", words)
	}
	for _, elsewhere := range []string{
		"a source the headline was not cut from",
		"a <b>source</b> the headline was <img src=x> not cut from",
	} {
		if got := SearchSnippet(short, elsewhere, snippetStart, snippetStop, DisplayLatest); got != short {
			t.Errorf("a four-word headline was balanced against %q: %q", elsewhere, got)
		}
		if got, want := SearchSnippet(window, elsewhere, snippetStart, snippetStop, DisplayLatest), strings.Replace(window, "**", "", 1); got != want {
			t.Errorf("SearchSnippet(window) against %q = %q, want %q", elsewhere, got, want)
		}
	}
	if got := SearchSnippet("", "", snippetStart, snippetStop, DisplayLatest); got != "" {
		t.Errorf("no headline became the snippet %q", got)
	}
}

// A headline read alone keeps its matches as a cut set back in its source does
// (TestASearchSnippetKeepsAMatchACutLinksDestinationHolds): where the mend of a cut link would
// drop a destination that holds the match, the headline comes back as it stands. In the first the
// destination the cut left open ends the headline; in the second a closed link's tail starts it.
func TestASearchSnippetReadAloneKeepsAMatchACutLinksDestinationHolds(t *testing.T) {
	t.Parallel()
	words := strings.Repeat("word ", 22)
	for _, headline := range []string{
		words + "see [docs](a.md#" + snippetStart + "zqai" + snippetStop,
		"docs](a.md#" + snippetStart + "zqai" + snippetStop + ") and " + words,
	} {
		if got := SearchSnippet(headline, "a source the headline was not cut from", snippetStart, snippetStop, DisplayLatest); got != headline {
			t.Errorf("SearchSnippet(%q) read alone = %q, want it as it stands", headline, got)
		}
	}
}

// A headline read alone is the headline as it stands where its balanced text's tree, read in the
// hit's mode, marks fewer matches than the headline's. Balanced, `*<!--zqai <b>bold</b>` loses its
// leftover `*`, and its line, which then opens with `<!--`, is a block of HTML of which a body shows
// nothing, so a body's tree of it marks no match; the headline as it stands is a paragraph whose
// `<!--` closes nothing and is text, and a body's tree of it marks zqai.
func TestASearchSnippetReadAloneMarksEachMatchItsHeadlinesTreeMarks(t *testing.T) {
	t.Parallel()
	headline := "*<!--" + snippetStart + "zqai" + snippetStop + " <b>bold</b>" + short
	got := SearchSnippet(headline, "a source the headline was not cut from", snippetStart, snippetStop, DisplayBody)
	if got != headline {
		t.Errorf("SearchSnippet(%q) read alone in a body = %q, want it as it stands", headline, got)
	}
	tree := DisplaySnippetJSON(got, snippetStart, snippetStop, DisplayBody)
	if _, highlighted := readHTMLSnippet(t, tree); !slices.Equal(highlighted, []string{"zqai"}) {
		t.Errorf("SearchSnippet(%q) read alone in a body = %q, whose tree %s marks %q, want zqai", headline, got, tree, highlighted)
	}
}

// A cut reads alone what its source reads in its line or its block, so it can draw code at a place
// its source draws none, and the snippet is then the run of the source's top-level blocks that
// holds the cut, with the headline set back in it and nothing taken out. Each headline is a window
// of its source's words as ts_headline writes them, with the match marked.
//
// In the first the comment that starts the line makes the line a block of HTML, which the code
// span after it is text of, and the cut alone reads that span as code. In the second the three
// backticks stand in the middle of a line, where they are text, and the cut that starts with them
// opens a fenced code block. In the third the comment that opens a block of HTML stands two lines
// above the cut's paragraph, past a blank line, and the block runs to the line that holds `-->`,
// which is that paragraph: the run is that block, from the line that opens the comment. In the
// fourth nothing closes the comment that starts the source, and the run is the whole source. In the
// fifth the cut runs from a line that is a block of HTML into the paragraph after it, and the run
// is both.
func TestASearchSnippetThatWouldDrawCodeWhereItsSourceDrawsNoneIsTheRunOfBlocksThatHoldsTheCut(t *testing.T) {
	t.Parallel()
	const (
		window = "one two three four five six seven eight nine ten eleven twelve thirteen fourteen " +
			"fifteen sixteen seventeen eighteen nineteen twenty"
		rest = " and the rest of the line"
	)
	marked := func(word string) string { return snippetStart + word + snippetStop }
	between := func(lines string) string {
		return "The paragraph before it.\n\n" + lines + "\n\nThe paragraph after it."
	}
	for _, test := range []struct{ name, source, headline, want string }{
		{
			name:     "a code span in a line that is a block of HTML",
			source:   between("<!--x--> `y-z` " + window + rest),
			headline: "`" + marked("y") + "-z` " + window,
			want:     "<!--x--> `" + marked("y") + "-z` " + window + rest,
		},
		{
			name:     "three backticks in the middle of a line",
			source:   between("end ``` *CORE-1* ] " + window + rest),
			headline: "``` *" + snippetCore1 + "* ] " + window,
			want:     "end ``` *" + snippetCore1 + "* ] " + window + rest,
		},
		{
			name:     "a paragraph in a block of HTML that a comment opens above a blank line",
			source:   between("<!--\n\n`-->` `y-z` " + window + rest),
			headline: "`" + marked("y") + "-z` " + window,
			want:     "<!--\n\n`-->` `" + marked("y") + "-z` " + window + rest,
		},
		{
			name:     "a paragraph that ends a source a comment opens and nothing closes",
			source:   "<!-- a draft that nothing closes\n\n`y-z` " + window + rest,
			headline: "`" + marked("y") + "-z` " + window,
			want:     "<!-- a draft that nothing closes\n\n`" + marked("y") + "-z` " + window + rest,
		},
		{
			name:     "a cut from a line that is a block of HTML into the paragraph after it",
			source:   between("<!--x--> `y-z` one two three four five six\n\nseven eight nine ten eleven twelve" + rest),
			headline: "`" + marked("y") + "-z` one two three four five six\n\nseven eight nine ten eleven twelve",
			want:     "<!--x--> `" + marked("y") + "-z` one two three four five six\n\nseven eight nine ten eleven twelve" + rest,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest); got != test.want {
				t.Errorf("SearchSnippet(%q, %q) = %q, want %q", test.headline, test.source, got, test.want)
			}
		})
	}
}

// A removal the balancer makes can draw code where the cut draws none, through what the display
// read reads and the balancer does not, and the snippet is then the run of the source's top-level
// blocks that holds the cut, as it is for a cut that draws such code itself. In the first the cut
// ends in the line "```a`", whose last backtick opens a code span the cut took the closer of, and
// without it "```a" opens a fenced code block at its line's start. In the second the literal URL
// holds the backticks after it, so the source draws no code there, and the mend of the link's tail
// the cut starts with takes the URL out, which leaves the double backticks opening a code span.
func TestASearchSnippetWhoseBalancingWouldDrawCodeIsTheRunOfBlocksThatHoldsTheCut(t *testing.T) {
	t.Parallel()
	const window = "one two three four five six seven eight nine ten eleven twelve thirteen fourteen " +
		"fifteen sixteen seventeen eighteen nineteen twenty"
	between := func(lines string) string {
		return "The paragraph before it.\n\n" + lines + "\n\nThe paragraph after it."
	}
	marked := snippetStart + "one" + snippetStop + strings.TrimPrefix(window, "one")
	for _, test := range []struct{ name, source, headline, want string }{
		{
			name:     "a cut that ends in a fence its last backtick keeps from opening",
			source:   between("Some words before the cut " + window + "\n```a`"),
			headline: marked + "\n```a`",
			want:     "Some words before the cut " + marked + "\n```a`",
		},
		{
			name:     "a cut that starts in the tail of a link whose address holds backticks",
			source:   between("Some words before it see](https://x.io/p)``CORE-1`b `` " + window),
			headline: "see](https://x.io/p)``" + snippetCore1 + "`b `` " + window,
			want:     "Some words before it see](https://x.io/p)``" + snippetCore1 + "`b `` " + window,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest); got != test.want {
				t.Errorf("SearchSnippet(%q, %q) = %q, want %q", test.headline, test.source, got, test.want)
			}
		})
	}
}

// A search snippet draws as code only the bytes its source draws as code there, which are not
// every byte between a code span's backticks or every byte of a code block's lines: the display
// read leaves bytes out of a code text, and a fence's opening line draws no text. Where the cut
// alone draws such a byte as code, the snippet is the run of the source's top-level blocks that
// holds the cut. In the first the table's cell draws the code span `a|b`, without the backslash
// that escapes its pipe, which the cut alone draws. In the second the list item draws the code span
// `first\nsecond`, its second line without the item's indentation, which the cut alone draws. In
// the third the list item's fenced block draws `body`, and its opening line draws no code, where
// the cut alone, its line indented four columns, draws that line as an indented code block. In the
// fourth the source draws the table as the text of a fenced code block, backslash and all, which
// text.CodeRanges does not read under the block of HTML above it, and the cut alone draws the
// table's code span `a|b` without the backslash the source draws between its bytes. Each headline
// is a window of its source's words with the match marked.
func TestASearchSnippetDrawsAsCodeOnlyTheBytesItsSourceDrawsAsCode(t *testing.T) {
	t.Parallel()
	marked := snippetStart + "zqai" + snippetStop
	var words strings.Builder
	for index := 1; index <= 25; index++ {
		fmt.Fprintf(&words, " w%d", index)
	}
	for _, test := range []struct{ name, source, headline, want string }{
		{
			name:     "a code span in a table cell that escapes a pipe",
			source:   "Before" + words.String() + "\n\n| col |\n| --- |\n| `a\\|b` zqai" + words.String() + " |\n\nAfter.",
			headline: "`a\\|b` " + marked + words.String(),
			want:     "| col |\n| --- |\n| `a\\|b` " + marked + words.String() + " |",
		},
		{
			name:     "a code span over two lines of a list item",
			source:   "Before" + words.String() + "\n\n- `first\n  second` zqai" + words.String() + "\n\nAfter.",
			headline: "`first\n  second` " + marked + words.String(),
			want:     "- `first\n  second` " + marked + words.String(),
		},
		{
			name:     "the opening line of a fenced block in a list item",
			source:   "Before" + words.String() + "\n\n10. a\n\n    ```python zqai" + words.String() + "\n    body\n    ```\n\nAfter.",
			headline: "python " + marked + words.String(),
			want:     "10. a\n\n    ```python " + marked + words.String() + "\n    body\n    ```",
		},
		{
			name: "a table that a fenced block under a block of HTML holds",
			source: "<!-- a note\n\n```--> closes it\n\n```\n\n| col |\n| --- |\n| `a\\|b` zqai" + words.String() +
				" |\n\n```",
			headline: "| col |\n| --- |\n| `a\\|b` " + marked + words.String() + " |",
			want:     "```\n\n| col |\n| --- |\n| `a\\|b` " + marked + words.String() + " |\n\n```",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest); got != test.want {
				t.Errorf("SearchSnippet(%q, %q) = %q, want %q", test.headline, test.source, got, test.want)
			}
		})
	}
}

// The run of blocks a search snippet falls back to ends its lines where the display read ends
// them, at a CR LF, a line feed or a lone carriage return (LineFeeds). In the first the run ends
// before the CR LF that ends its block's line, and holds no carriage return. In the second the
// lines end in lone carriage returns, and the run is the block of HTML that holds the cut, from
// the line `<details>` to the line `</details>`, not the whole source. In both the code span is
// the text of a block of HTML in the source, and code in the cut alone.
func TestASearchSnippetsRunOfBlocksEndsItsLinesAsTheDisplayReadDoes(t *testing.T) {
	t.Parallel()
	marked := snippetStart + "zqai" + snippetStop
	var words strings.Builder
	for index := 1; index <= 25; index++ {
		fmt.Fprintf(&words, " w%d", index)
	}
	for _, test := range []struct{ name, source, headline, want string }{
		{
			name:     "CR LF line endings",
			source:   "Before.\r\n\r\n<!--x--> `y-z` zqai" + words.String() + " rest\r\n\r\nAfter.",
			headline: "`y-z` " + marked + words.String(),
			want:     "<!--x--> `y-z` " + marked + words.String() + " rest",
		},
		{
			name:     "lone carriage returns",
			source:   "Before" + words.String() + "\r\r<details>\r`y-z` zqai" + words.String() + "\r</details>\r\rAfter.",
			headline: "`y-z` " + marked + words.String(),
			want:     "<details>\r`y-z` " + marked + words.String() + "\r</details>",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest); got != test.want {
				t.Errorf("SearchSnippet(%q, %q) = %q, want %q", test.headline, test.source, got, test.want)
			}
		})
	}
}

// A search snippet cut from a code block ends its lines where the display read ends them, at a CR
// LF, a line feed or a lone carriage return (LineFeeds). In the first a lone carriage return ends
// the opening line of a fence indented two columns, and the snippet is that line, its carriage
// return and the line of the match: a line read on to the first line feed would hold `first` and
// leave out `middle`, a code text the source does not draw. In the second the lines end in CR LF,
// and the snippet ends before the CR LF that ends the line of the match. In the third, in a body of
// line feeds, a lone carriage return ends the line of a fenced block before the line of the match,
// and the snippet is the fence line and the line of the match: a line started after the last line
// feed would hold `first` too. Each headline is a window of its source's words with the match
// marked.
func TestASearchSnippetInACodeBlockEndsItsLinesAsTheDisplayReadDoes(t *testing.T) {
	t.Parallel()
	marked := snippetStart + "zqai" + snippetStop
	var words strings.Builder
	for index := 1; index <= 25; index++ {
		fmt.Fprintf(&words, " w%d", index)
	}
	for _, test := range []struct{ name, source, headline, want string }{
		{
			name:     "an indented fence a lone carriage return opens",
			source:   "Before" + words.String() + "\n\n  ```\rfirst\nmiddle\n  last zqai" + words.String() + "\n  ```\n\nAfter.",
			headline: "last " + marked + words.String(),
			want:     "  ```\r  last " + marked + words.String(),
		},
		{
			name:     "CR LF line endings",
			source:   "Before" + words.String() + "\r\n\r\n```\r\nfirst\r\nlast zqai" + words.String() + " rest\r\n```\r\n\r\nAfter.",
			headline: "last " + marked + words.String(),
			want:     "```\r\nlast " + marked + words.String() + " rest",
		},
		{
			name:     "a lone carriage return before the match's line in a body of line feeds",
			source:   "Before" + words.String() + "\n\n```\nfirst\rlast zqai" + words.String() + "\n```\n\nAfter.",
			headline: "last " + marked + words.String(),
			want:     "```\nlast " + marked + words.String(),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest); got != test.want {
				t.Errorf("SearchSnippet(%q, %q) = %q, want %q", test.headline, test.source, got, test.want)
			}
		})
	}
}

// A search snippet cut from below a code block's first line puts that line in front of the lines
// it cuts only where the source's display read opens a fenced block on it. In the first three the
// block is an indented one whose first line holds a fence, which is code of its own: at the top
// level, the lines ending in line feeds, and in a lone carriage return before the line of the
// match; and in a quote whose `>` and tab leave five columns before `~~~`, where the `~~~` after
// the block opens a fenced block of its own. Put in front, that line would be drawn with the line
// of the match and without `middle`, a code text the source does not draw. In the last three the
// fence opens a fenced block in a list item's continuation lines: indented two columns, which the
// cut alone reads as a fence too, so the snippet is the fence line and the line of the match; and
// indented four columns, under an ordered item and under a nested item, which the cut alone reads
// as an indented block, so the snippet is the run of blocks that holds the cut, the list, with the
// fence in front of the match. Each headline is a window of its source's words with the match
// marked, and each snippet draws no code text its source does not draw.
func TestASearchSnippetPutsInFrontOnlyAFenceLineTheDisplayReadOpens(t *testing.T) {
	t.Parallel()
	marked := snippetStart + "zqai" + snippetStop
	var words strings.Builder
	for index := 1; index <= 25; index++ {
		fmt.Fprintf(&words, " w%d", index)
	}
	around := func(block string) string { return "Before" + words.String() + "\n\n" + block + "\n\nAfter." }
	plain, headline := "last zqai"+words.String(), "last "+marked+words.String()
	for _, test := range []struct{ name, source, want string }{
		{
			name:   "an indented block whose first line holds a fence",
			source: around("    ```\n    middle\n    " + plain),
			want:   "    " + headline,
		},
		{
			name:   "an indented block whose first line holds a fence, a lone carriage return before the match's line",
			source: around("    ```\n    middle\r    " + plain),
			want:   "    " + headline,
		},
		{
			name:   "an indented block in a quote whose first line holds a fence",
			source: around(">\t   ~~~\n>\t      middle\r>\t      " + plain + "\n>\t~~~"),
			want:   ">\t      " + headline,
		},
		{
			name:   "a fenced block in a list item's continuation lines, indented two columns",
			source: around("- step\n\n  ```go\n  first\n  " + plain + "\n  ```"),
			want:   "  ```go\n  " + headline,
		},
		{
			name:   "a fenced block in an ordered list item's continuation lines, indented four columns",
			source: around("1. step\n\n    ```go\n    first\n    " + plain + "\n    ```"),
			want:   "1. step\n\n    ```go\n    first\n    " + headline + "\n    ```",
		},
		{
			name:   "a fenced block in a nested list item's continuation lines, indented four columns",
			source: around("- a\n  - b\n\n    ```go\n    first\n    " + plain + "\n    ```"),
			want:   "- a\n  - b\n\n    ```go\n    first\n    " + headline + "\n    ```",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, ok := codeBlockHolding(text.CodeRanges(test.source), strings.Index(test.source, plain)); !ok {
				t.Fatalf("text.CodeRanges reads the match of %q in no code block", test.source)
			}
			got := SearchSnippet(headline, test.source, snippetStart, snippetStop, DisplayLatest)
			if got != test.want {
				t.Errorf("SearchSnippet(%q, %q) = %q, want %q", headline, test.source, got, test.want)
			}
			held := codeTextsDrawn(test.source)
			for _, code := range codeTextsDrawn(got) {
				if !slices.ContainsFunc(held, func(source string) bool { return strings.Contains(source, code) }) {
					t.Errorf("SearchSnippet(%q, %q) = %q, which draws %q as code where its source draws only %q",
						headline, test.source, got, code, held)
				}
			}
		})
	}
}

// The check of an answer against its source (displayPlaces.drawsOutside) fails a code text the
// answer joins across bytes its read leaves out of it where the source draws code between them.
// Each answer below is the indented block's first line, which holds a fence, put with its line
// ending in front of the line of the match. The answer draws the two lines as one code text, and
// the source draws `middle` between them. Without that first line, the answer passes.
func TestACheckOfASnippetFailsACodeTextItJoinsAcrossCodeItsSourceDraws(t *testing.T) {
	t.Parallel()
	marked := snippetStart + "zqai" + snippetStop
	var words strings.Builder
	for index := 1; index <= 25; index++ {
		fmt.Fprintf(&words, " w%d", index)
	}
	around := func(block string) string { return "Before" + words.String() + "\n\n" + block + "\n\nAfter." }
	plain, headline := "last zqai"+words.String(), "last "+marked+words.String()
	for _, test := range []struct{ name, source, opener string }{
		{"lines ending in line feeds", around("    ```\n    middle\n    " + plain), "    ```\n"},
		{"a lone carriage return before the match's line", around("    ```\n    middle\r    " + plain), "    ```\n"},
		{"a quote", around(">\t   ~~~\n>\t      middle\r>\t      " + plain + "\n>\t~~~"), ">\t   ~~~\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			at := strings.Index(test.source, plain)
			end := at + len(plain)
			from, to := snippetLineStart(test.source, at), snippetLineEnd(test.source, end)
			setBack := headlineSetBack{headline: headline, start: snippetStart, stop: snippetStop, at: at, end: end}
			held := readDisplayPlaces(test.source[:at]+headline+test.source[end:], DisplayLatest, snippetStart, snippetStop).
				in(setBack.pieces(nil, 0, 0, len(test.source)))
			cut := test.source[from:at] + headline + test.source[end:to]
			joined := test.opener + cut
			pieces := setBack.pieces(appendPiece(nil, 0, len(test.opener), strings.Index(test.source, test.opener)), len(test.opener), from, to)
			if !held.drawsOutside(readDisplayPlaces(joined, DisplayLatest, snippetStart, snippetStop), pieces, nil) {
				t.Errorf("the check passes %q, which draws %q as code where its source %q draws %q",
					joined, codeTextsDrawn(joined), test.source, codeTextsDrawn(test.source))
			}
			if held.drawsOutside(readDisplayPlaces(cut, DisplayLatest, snippetStart, snippetStop), setBack.pieces(nil, 0, from, to), nil) {
				t.Errorf("the check fails %q, which draws %q as code where its source %q draws %q",
					cut, codeTextsDrawn(cut), test.source, codeTextsDrawn(test.source))
			}
		})
	}
}

// A search snippet draws code only at a place its source draws code: a code text the source
// draws elsewhere is no place of its own. In the first source the fence line stands inside a
// block of HTML, so the display read opens no fenced block on it and draws no code in those lines,
// while text.CodeRanges reads a fenced code block there and the code span after the block holds
// the same words; the snippet is the line of the match, which draws no code, not that line with
// the fence line in front of it, which would draw those words as code there. In the second
// the code span `y-z` is the text of a block of HTML where the cut stands and code in the
// paragraph after it; the snippet is the block of HTML. In the last two the cut draws a part of a
// code block of the source at the place that block holds it, which passes: in the third the cut
// ends inside a fenced code block that holds a blank line, and draws that block's first line as a
// block's whole text; in the fourth the cut's paragraph is a fenced code block's text to the
// display read, which opens the fence under a block of HTML that text.CodeRanges reads as one, and
// the cut draws the code span in it as code.
func TestASearchSnippetDrawsCodeOnlyWhereItsSourceDrawsCode(t *testing.T) {
	t.Parallel()
	const (
		window = "one two three four five six seven eight nine ten eleven twelve thirteen fourteen " +
			"fifteen sixteen seventeen eighteen nineteen twenty"
		rest = " and the rest of the line"
	)
	marked := func(word string) string { return snippetStart + word + snippetStop }
	between := func(lines string) string {
		return "The paragraph before it.\n\n" + lines + "\n\nThe paragraph after it."
	}
	var words strings.Builder
	for index := 1; index <= 25; index++ {
		fmt.Fprintf(&words, " w%d", index)
	}
	for _, test := range []struct{ name, source, headline, want string }{
		{
			name:     "a fence line in a details block, with the same words in a code span after it",
			source:   "<details>\n```\nzqai one\n```\n</details>\n\nprose `zqai one two`" + words.String(),
			headline: marked("zqai") + " one",
			want:     marked("zqai") + " one",
		},
		{
			name:     "a code span in a line that is a block of HTML, and the same code in a later paragraph",
			source:   between("<!--x--> `y-z` "+window+rest) + "\n\nLater we run `y-z` again.",
			headline: "`" + marked("y") + "-z` " + window,
			want:     "<!--x--> `" + marked("y") + "-z` " + window + rest,
		},
		{
			name:     "a cut that ends inside a fenced code block",
			source:   between("Run " + window + " on the host:\n```sh\nmake zqai\n\nmake check\n```"),
			headline: strings.TrimPrefix(window, "one ") + " on the host:\n```sh\nmake " + marked("zqai"),
			want:     strings.TrimPrefix(window, "one ") + " on the host:\n```sh\nmake " + marked("zqai"),
		},
		{
			name: "a paragraph in a fenced code block that opens above it and closes below it",
			source: between("<!-- a note\n\n```--> closes it\n\n```\n\n`y-z` " + window + rest +
				"\n\nmore of the code\n\n```"),
			headline: "`" + marked("y") + "-z` " + window,
			want:     "`" + marked("y") + "-z` " + window,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest); got != test.want {
				t.Errorf("SearchSnippet(%q, %q) = %q, want %q", test.headline, test.source, got, test.want)
			}
		})
	}
}

// A hit is read three times at most: the source where the answer draws some code or its tree
// marks fewer matches than the headline holds, or before the answer where a cut inside a code
// block starts below the block's first line; the answer; and the run where it draws code at a
// place the source draws none or marks fewer matches than the source. A headline read alone is
// read twice at most, balanced and as it stands. Each row is a hit, the mode it is read in and the
// reads it makes, the rows of the cost row among them at the window's size
// (searchSnippetCostRows).
func TestASearchSnippetReadsAHitThreeTimesAtMost(t *testing.T) {
	t.Parallel()
	const (
		window = "one two three four five six seven eight nine ten eleven twelve thirteen fourteen " +
			"fifteen sixteen seventeen eighteen nineteen twenty"
		rest = " and the rest of the line"
	)
	marked := func(word string) string { return snippetStart + word + snippetStop }
	code := "`" + marked("y") + "-z` " + window
	type hit struct {
		name, source, headline string
		mode                   DisplayMode
		reads                  int
	}
	hits := []hit{
		{"an answer that draws no code", "Some words " + window + rest, marked("one") + strings.TrimPrefix(window, "one"), DisplayLatest, 1},
		{"an answer whose code its source draws there", "Some words `y-z` " + window + rest, code, DisplayLatest, 2},
		{"an answer the run of its blocks stands for", "Before.\n\n<!--x--> `y-z` " + window + rest + "\n\nAfter.", code, DisplayLatest, 3},
		{"an answer whose run is the whole source", "<!--\n\n`y-z` " + window + rest, code, DisplayLatest, 2},
		{"a headline read alone whose balanced text draws code", "a source the headline was not cut from", "word word word " + window + "\n```a`", DisplayLatest, 2},
		{
			"a cut below the first line of a fenced block in a list item, whose run stands for it",
			"Some words " + window + rest + "\n\n1. step\n\n    ```go\n    first\n    last zqai " + window + "\n    ```",
			"last " + marked("zqai") + " " + window, DisplayLatest, 3,
		},
		{
			"a body's answer whose tree marks fewer matches than the hit's, whose run stands for it",
			"Before" + strings.Repeat(" w", 25) + "\n\nTo <!--zqai <b>bold</b>" + strings.Repeat(" w", 25) + rest + "\n\nAfter.",
			marked("zqai") + "  bold", DisplayBody, 3,
		},
	}
	for _, row := range searchSnippetCostRows() {
		headline, source := row.build(searchSnippetWindow)
		hits = append(hits, hit{row.name, source, headline, DisplayLatest, row.reads})
	}
	for _, test := range hits {
		t.Run(test.name, func(t *testing.T) {
			reads := 0
			got := searchSnippet(test.headline, test.source, snippetStart, snippetStop, func(markdown string) displayPlaces {
				reads++
				return readDisplayPlaces(markdown, test.mode, snippetStart, snippetStop)
			})
			if want := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, test.mode); got != want {
				t.Fatalf("searchSnippet answered %q where SearchSnippet answers %q", got, want)
			}
			if reads != test.reads {
				t.Errorf("SearchSnippet(%q, %q) read %d texts, want %d", test.headline, test.source, reads, test.reads)
			}
		})
	}
}

// A search snippet keeps the match marked where the cut ends inside a link's destination that
// nothing closes and that holds the match: the text-search parser reads `zqai` after `#` or a
// backtick as a word of its own, so ts_headline marks it there and ends its headline with it. A
// mend of that cut link to its words would drop the destination, and with it the matched word
// and its marks, so the hit would show no match at all; with a tag in the cut it would keep the
// tag and lose the match. Each headline is what PostgreSQL 18.7 answered for zqai with
// headlineOptions in a C.utf8 database.
func TestASearchSnippetKeepsAMatchACutLinksDestinationHolds(t *testing.T) {
	t.Parallel()
	const (
		words = "one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen " +
			"sixteen seventeen eighteen nineteen twenty twentyone twentytwo twentythree twentyfour twentyfive twentysix"
		window = "nineteen twenty twentyone twentytwo twentythree twentyfour twentyfive twentysix"
	)
	for _, test := range []struct{ name, source, headline, kept string }{
		{
			name:     "a destination with a fragment",
			source:   words + " see [docs](a.md#zqai",
			headline: window + " see [docs](a.md#" + snippetStart + "zqai" + snippetStop,
		},
		{
			name:     "a destination with a backtick",
			source:   words + " see [x](y`zqai",
			headline: window + " see [x](y`" + snippetStart + "zqai" + snippetStop,
		},
		{
			name:     "a tag beside the link",
			source:   words + " <b>see</b> [docs](a.md#zqai",
			headline: window + "  see  [docs](a.md#" + snippetStart + "zqai" + snippetStop,
			kept:     "<b>see</b>",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest)
			if !strings.Contains(got, snippetStart+"zqai"+snippetStop) {
				t.Errorf("SearchSnippet(%q, %q) = %q, which does not mark zqai", test.headline, test.source, got)
			}
			if !strings.Contains(got, test.kept) {
				t.Errorf("SearchSnippet(%q, %q) = %q, which lacks %q as written", test.headline, test.source, got, test.kept)
			}
		})
	}
}

// A search snippet draws as code only a text its source draws as code, in every branch of
// SearchSnippet, the one for a cut inside a code block included. CommonMark reads each source
// below with its fence line inside an HTML block, which runs to the next blank line (an HTML
// comment's block runs to its `-->`), so the fence opens no code block and the prose after it is
// a paragraph: the display read of the source draws no code but `b`. The snippet must not prepend
// that fence line to the lines it cuts, which would draw them as a code block. Each headline is
// what PostgreSQL 18.7 answered for zqai with headlineOptions.
func TestASearchSnippetDrawsNoCodeBlockAFenceInsideHTMLDoesNotOpen(t *testing.T) {
	t.Parallel()
	const (
		words = "one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen"
		more  = "seventeen eighteen nineteen twenty twentyone twentytwo twentythree twentyfour twentyfive twentysix"
		cut   = "eight nine ten eleven twelve thirteen fourteen fifteen sixteen alpha `b` " + snippetStart + "zqai" +
			snippetStop + " beta gamma " + more
	)
	for _, test := range []struct{ name, source, headline string }{
		{
			name:     "a fence line in an HTML comment's block",
			source:   "<!-- note\n```\n-->\n\n" + words + " alpha `b` zqai beta gamma " + more,
			headline: cut,
		},
		{
			name:     "a fence line in an HTML block that a blank line ends",
			source:   "<div>\n```\n\n" + words + " alpha `b` zqai beta gamma " + more,
			headline: cut,
		},
		{
			name:   "a fenced block in a details block with no blank line",
			source: "<details>\n```\n" + words + " alpha zqai beta gamma " + more + "\n```\n</details>",
			headline: "seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen alpha " + snippetStart +
				"zqai" + snippetStop + " beta gamma " + more,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest)
			if !strings.Contains(got, snippetStart+"zqai"+snippetStop) {
				t.Errorf("SearchSnippet(%q, %q) = %q, which does not mark zqai", test.headline, test.source, got)
			}
			held := codeTextsDrawn(test.source)
			for _, code := range codeTextsDrawn(got) {
				if !slices.ContainsFunc(held, func(source string) bool { return strings.Contains(source, code) }) {
					t.Errorf("SearchSnippet(%q, %q) = %q, which draws %q as code where its source draws only %q",
						test.headline, test.source, got, code, held)
				}
			}
		})
	}
}

// codeTextsDrawn is each text the display read of markdown draws as code, without the sentinels:
// each text of a code block, and each text an inline code mark marks.
func codeTextsDrawn(markdown string) []string {
	var codes []string
	for _, text := range snippetTexts(markdown) {
		if text.parent == "code_block" || slices.Contains(text.marks, "inlineCode") {
			codes = append(codes, text.text)
		}
	}
	return codes
}

// inCodeSpan checks that word reads as code text in an inline code mark, and is no link.
func inCodeSpan(word string) func(*testing.T, string) {
	return func(t *testing.T, snippet string) {
		t.Helper()
		text, ok := snippetTextHolding(snippet, word)
		if !ok {
			t.Fatalf("%q reads no text holding %q: %+v", snippet, word, snippetTexts(snippet))
		}
		if !slices.Contains(text.marks, "inlineCode") || slices.Contains(text.marks, "link") {
			t.Errorf("%q reads %q with the marks %v, want code and no link", snippet, word, text.marks)
		}
	}
}

// inLink checks that words read whole as the text of a link.
func inLink(words string) func(*testing.T, string) {
	return func(t *testing.T, snippet string) {
		t.Helper()
		var linked strings.Builder
		for _, text := range snippetTexts(snippet) {
			if slices.Contains(text.marks, "link") {
				linked.WriteString(text.text)
			}
		}
		if linked.String() != words {
			t.Errorf("%q reads the link text %q, want %q", snippet, linked.String(), words)
		}
	}
}

// readsText checks that the snippet's text, read for display, holds words whole.
func readsText(words string) func(*testing.T, string) {
	return func(t *testing.T, snippet string) {
		t.Helper()
		var read strings.Builder
		for _, text := range snippetTexts(snippet) {
			read.WriteString(text.text)
		}
		if !strings.Contains(read.String(), words) {
			t.Errorf("%q reads as %q, which does not hold %q", snippet, read.String(), words)
		}
	}
}

// inCodeBlock checks that word reads inside a code block.
func inCodeBlock(word string) func(*testing.T, string) {
	return func(t *testing.T, snippet string) {
		t.Helper()
		text, ok := snippetTextHolding(snippet, word)
		if !ok {
			t.Fatalf("%q reads no text holding %q: %+v", snippet, word, snippetTexts(snippet))
		}
		if text.parent != "code_block" {
			t.Errorf("%q reads %q in a %s, want a code block", snippet, word, text.parent)
		}
	}
}

// readsAsABody checks that the snippet's tree as a body hit's is read (DisplaySnippetJSON in
// DisplayBody) holds no sentinel and no html node, and reads text with highlighted marked
// (readHTMLSnippet).
func readsAsABody(text string, highlighted []string) func(*testing.T, string) {
	return func(t *testing.T, snippet string) {
		t.Helper()
		tree := DisplaySnippetJSON(snippet, snippetStart, snippetStop, DisplayBody)
		if tree == nil {
			t.Fatalf("%q read as a body's snippet into no tree", snippet)
		}
		if read := string(tree); strings.Contains(read, snippetStart) || strings.Contains(read, snippetStop) ||
			strings.Contains(read, `"type":"html"`) {
			t.Errorf("%q read as a body's snippet kept a sentinel or an html node: %s", snippet, tree)
		}
		if read, marked := readHTMLSnippet(t, tree); read != text || !slices.Equal(marked, highlighted) {
			t.Errorf("%q read as a body's snippet reads %q marking %q, want %q marking %q: %s",
				snippet, read, marked, text, highlighted, tree)
		}
	}
}

// readsNoBold checks that no text of the snippet is bold and none holds a `**` left over.
func readsNoBold(t *testing.T, snippet string) {
	t.Helper()
	for _, text := range snippetTexts(snippet) {
		if slices.Contains(text.marks, "strong") || strings.Contains(text.text, "**") {
			t.Errorf("%q reads %q with the marks %v, want no bold", snippet, text.text, text.marks)
		}
	}
}

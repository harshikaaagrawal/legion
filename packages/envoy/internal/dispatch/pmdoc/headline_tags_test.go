package pmdoc

import (
	"slices"
	"strings"
	"testing"
)

// A headline ts_headline wrote a tag of its source in is set back into the source with the tag
// in place: the parser read the tag as one tag token, and ts_headline wrote it as one space (or as
// nothing where it is too long, headlineTagMaxBytes), so a headline across a tag is no substring
// of its source. Each headline below is exactly what ts_headline answered for its source with
// search.go's headlineOptions, measured on PostgreSQL 18.7; the checks beside each are what the
// snippet must read as.
func TestASearchSnippetKeepsTheTextItsHeadlineReadAsATag(t *testing.T) {
	t.Parallel()
	longComment := "<!-- " + strings.Repeat("x", 2100) + " -->"
	bareComment := "<!--" + strings.Repeat("x", 2100) + "-->"
	// counted is the 23 words that follow zqai in the rows' windows, the last of which,
	// twentythree, is longer than three letters, so a window can end at it.
	const counted = " one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen " +
		"sixteen seventeen eighteen nineteen twenty twentyone twentytwo twentythree"
	for _, test := range []struct {
		name, source, headline, want string
		checks                       []func(t *testing.T, snippet string)
	}{
		{
			// The tag is a space in the headline, which read alone as "zqai   kept".
			name:     "a tag in a short body",
			source:   "zqai <img src=x> kept",
			headline: snippetStart + "zqai" + snippetStop + "   kept",
			want:     snippetStart + "zqai" + snippetStop + " <img src=x> kept",
			checks:   []func(*testing.T, string){readsText("zqai  kept"), readsHTML("<img src=x>")},
		},
		{
			// The parser reads everything from `<!--` to `-->` as one comment, code spans and
			// words alike, so the headline lost both spans' text and their inner backticks.
			name:     "a comment's markers in two code spans",
			source:   "Write `<!--` to open a comment and `-->` to close it",
			headline: "Write ` ` to " + snippetStart + "close" + snippetStop,
			want:     "Write `<!--` to open a comment and `-->` to " + snippetStart + "close" + snippetStop + " it",
			checks:   []func(*testing.T, string){inCodeSpan("<!--"), inCodeSpan("-->")},
		},
		{
			// The window starts past the opening backtick and `<b>`, inside the span.
			name:     "tags in a code span",
			source:   "Use `<b>bold</b>` for bold zqai text",
			headline: "bold ` for bold " + snippetStart + "zqai" + snippetStop + " text",
			want:     "Use `<b>bold</b>` for bold " + snippetStart + "zqai" + snippetStop + " text",
			checks:   []func(*testing.T, string){inCodeSpan("<b>bold</b>")},
		},
		{
			// The window starts inside a bold run and holds two tags: the widened cut keeps both,
			// and the balancer drops the closer whose opener the cut left out.
			name: "tags in a long body cut in the middle of prose",
			source: "Some words open the comment before the bold part. **one two three four five six seven eight " +
				"nine ten eleven twelve the new <b>gyroscope</b> rig today** and then the <img src=\"rig.png\" " +
				"alt=\"rig\"> deploy goes out for the rest of the week until friday comes around again",
			headline: "four five six seven eight nine ten eleven twelve the new  " + snippetStart + "gyroscope" +
				snippetStop + "  rig today** and then the   deploy goes out for the rest",
			want: "four five six seven eight nine ten eleven twelve the new <b>" + snippetStart + "gyroscope" +
				snippetStop + "</b> rig today and then the <img src=\"rig.png\" alt=\"rig\"> deploy goes out for the rest",
			checks: []func(*testing.T, string){readsNoBold, readsHTML("<b>", "</b>", `<img src="rig.png" alt="rig">`)},
		},
		{
			// The window starts past the fence and past the `<p>` its first line opens with; each
			// tag on the lines it holds is a space in the headline.
			name: "tags in a fenced code block",
			source: "We went over the whole plan for the next quarter with the platform team this morning and agreed " +
				"on most of it before lunch.\n\n```html\n<div class=\"steps\">\n<p>step one alpha bravo charlie</p>\n" +
				"<p>step two delta echo foxtrot</p>\n<p>step three golf hotel india</p>\n" +
				"<div class=\"x\">run gyroscope calibrate now</div>\n<p>step four juliet kilo lima</p>\n" +
				"<p>step five mike november oscar</p>\n</div>\n```\n\nThen report back to the platform team before " +
				"the end of the week please.",
			headline: "step two delta echo foxtrot \n step three golf hotel india \n run " + snippetStart + "gyroscope" +
				snippetStop + " calibrate now \n step four juliet kilo lima \n step five mike november oscar",
			want: "```html\n<p>step two delta echo foxtrot</p>\n<p>step three golf hotel india</p>\n<div class=\"x\">run " +
				snippetStart + "gyroscope" + snippetStop + " calibrate now</div>\n<p>step four juliet kilo lima</p>\n" +
				"<p>step five mike november oscar</p>",
			checks: []func(*testing.T, string){inCodeBlock("gyroscope"), inCodeBlock(`<div class="x">run`)},
		},
		{
			// A comment of 2,109 bytes is a token too long for ts_headline to write at all, so
			// only the spaces around it stand between the two words.
			name:     "a tag too long for ts_headline to write",
			source:   "zqai " + longComment + " kept now",
			headline: snippetStart + "zqai" + snippetStop + "  kept",
			want:     snippetStart + "zqai" + snippetStop + " " + longComment + " kept now",
			checks:   []func(*testing.T, string){readsText("zqai  kept now"), readsHTML(longComment)},
		},
		{
			// A comment too long for ts_headline to write stands right before the matched word:
			// the start mark goes past it, onto the word it marks.
			name:     "a dropped tag right before the matched word",
			source:   "alpha " + bareComment + "zqai kept now",
			headline: "alpha " + snippetStart + "zqai" + snippetStop + " kept",
			want:     "alpha " + bareComment + snippetStart + "zqai" + snippetStop + " kept now",
			checks:   []func(*testing.T, string){readsText("alpha zqai kept now"), readsHTML(bareComment)},
		},
		{
			// A comment too long for ts_headline to write stands right after the matched word:
			// the stop mark goes ahead of it, right after the word it marks.
			name:     "a dropped tag right after the matched word",
			source:   "alpha zqai" + bareComment + " kept now",
			headline: "alpha " + snippetStart + "zqai" + snippetStop + " kept",
			want:     "alpha " + snippetStart + "zqai" + snippetStop + bareComment + " kept now",
			checks:   []func(*testing.T, string){readsText("alpha zqai kept now"), readsHTML(bareComment)},
		},
		{
			// `< 3 then` opens no tag and is the source's text; `<b>` and `</b>` are tags.
			name:     "a `<` that opens no tag beside tags",
			source:   "if 2 < 3 then <b>zqai</b> kept now",
			headline: "then  " + snippetStart + "zqai" + snippetStop + "  kept",
			want:     "if 2 < 3 then <b>" + snippetStart + "zqai" + snippetStop + "</b> kept now",
			checks:   []func(*testing.T, string){readsText("if 2 < 3 then zqai kept now"), readsHTML("<b>", "</b>")},
		},
		{
			// The window cuts a long body inside its prose, so the snippet is balanced: the `_`
			// inside the comment is the tag's, which the balancer never reads as a delimiter.
			name: "a comment holding a delimiter in a long body cut",
			source: "one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen " +
				"alpha zqai <!-- see _config here --> kept beta gamma sixteen seventeen eighteen nineteen twenty " +
				"twentyone twentytwo twentythree twentyfour twentyfive twentysix twentyseven twentyeight " +
				"twentynine thirty",
			headline: "seven eight nine ten eleven twelve thirteen fourteen fifteen alpha " + snippetStart + "zqai" +
				snippetStop + "   kept beta gamma sixteen seventeen eighteen nineteen twenty twentyone twentytwo " +
				"twentythree twentyfour twentyfive",
			want: "seven eight nine ten eleven twelve thirteen fourteen fifteen alpha " + snippetStart + "zqai" +
				snippetStop + " <!-- see _config here --> kept beta gamma sixteen seventeen eighteen nineteen " +
				"twenty twentyone twentytwo twentythree twentyfour twentyfive",
			checks: []func(*testing.T, string){readsHTML("<!-- see _config here -->")},
		},
		{
			// The window cuts a long body inside its prose, so the snippet is balanced. The parser
			// reads one comment from the `<!--` inside the first code span to the `-->` inside the
			// second, but CommonMark reads the two code spans, each of which starts before its
			// `<`, and the prose between them, where the bold run's `**` closes.
			name: "a comment's markers in two code spans in a long body cut",
			source: "one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen " +
				"**Write `<!--` to open** a comment and `-->` to zqai close it, then go on sixteen seventeen " +
				"eighteen nineteen twenty twentyone twentytwo twentythree twentyfour twentyfive twentysix " +
				"twentyseven twentyeight twentynine thirty",
			headline: "seven eight nine ten eleven twelve thirteen fourteen fifteen **Write ` ` to " + snippetStart +
				"zqai" + snippetStop + " close it, then go on sixteen seventeen eighteen nineteen twenty " +
				"twentyone twentytwo",
			want: "seven eight nine ten eleven twelve thirteen fourteen fifteen **Write `<!--` to open** a comment " +
				"and `-->` to " + snippetStart + "zqai" + snippetStop + " close it, then go on sixteen seventeen " +
				"eighteen nineteen twenty twentyone twentytwo",
			checks: []func(*testing.T, string){inCodeSpan("<!--"), inCodeSpan("-->"), inBold("to open")},
		},
		{
			// The body holds no match for the query, so ts_headline writes its first words from
			// its first token, the comment, whose space starts the headline: the snippet starts
			// at the comment's start, not inside it.
			name: "a comment that starts a long body holding no match",
			source: "<!-- note --> one two three four five six seven eight nine ten eleven twelve thirteen " +
				"fourteen fifteen sixteen seventeen eighteen nineteen twenty twentyone twentytwo twentythree " +
				"twentyfour twentyfive twentysix twentyseven",
			headline: "  one two three four five six seven eight nine ten eleven twelve",
			want:     "<!-- note --> one two three four five six seven eight nine ten eleven twelve",
		},
		{
			// The window starts at the matched word, past the short words before it and the tag,
			// so the token the word stands in, `href="https://x.example/a">zqai</a>`, starts inside
			// the tag, which holds a space: the snippet holds the tag whole.
			name:     "a tag that holds a space right before the window's first word",
			source:   "Before" + short + ` <a href="https://x.example/a">zqai</a>` + counted + " twentyfour twentyfive",
			headline: snippetStart + "zqai" + snippetStop + " " + counted,
			want:     `<a href="https://x.example/a">` + snippetStart + "zqai" + snippetStop + "</a>" + counted,
			checks:   []func(*testing.T, string){readsText("zqai" + counted), readsHTML(`<a href="https://x.example/a">`, "</a>")},
		},
		{
			// The window ends at its last word, and the tag after it, which holds a space, is the
			// rest of that word's token up to the space: the snippet holds the tag whole.
			name:     "a tag that holds a space right after the window's last word",
			source:   "Before" + short + " zqai" + counted + `<a href="https://x.example/b">more</a> words after it here`,
			headline: snippetStart + "zqai" + snippetStop + counted,
			want:     snippetStart + "zqai" + snippetStop + counted + `<a href="https://x.example/b">more</a>`,
			checks:   []func(*testing.T, string){readsText("zqai" + counted + "more"), readsHTML(`<a href="https://x.example/b">`, "</a>")},
		},
		{
			// The window starts at the matched word, past the short words before it and the
			// comment, which holds a backtick. CommonMark reads the comment first, so the backtick
			// after it and the one before zqai are a code span, and the cut, widened over that
			// span to the edge of its token, would start inside the comment. It widens over the
			// whole comment to its `<!--` instead: the line it starts reads as a block of HTML,
			// which draws no code and whose value marks the match, and the balancer takes the `*`
			// out as a leftover.
			name:     "a comment that holds a backtick before the window's first word",
			source:   "Before" + short + "\n\nx <!-- `-->` `zqai*`" + counted + " twentyfour twentyfive",
			headline: snippetStart + "zqai" + snippetStop + "*`" + counted,
			want:     "<!-- `-->` `" + snippetStart + "zqai" + snippetStop + "`" + counted,
			checks:   []func(*testing.T, string){readsHTML("<!-- `-->` `" + snippetStart + "zqai" + snippetStop + "`" + counted), marksAsADocument("zqai")},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest)
			if got != test.want {
				t.Fatalf("SearchSnippet(%q, %q) = %q, want %q", test.headline, test.source, got, test.want)
			}
			for _, check := range test.checks {
				check(t, got)
			}
		})
	}
}

// A headline the source's tags do not place is read alone, exactly as one that was never cut from
// its source (TestASearchSnippetNotInItsSourceIsReadAlone holds a source with tags of its own).
// `zqai <a😀> kept`, searched for zqai, comes back as "zqai   kept" from the pod's test server
// (measured on PostgreSQL 18.7 with headlineOptions), whose C ctype reads 😀 as a letter and
// `<a😀>` as a tag; the port reads no tag there (headline_tags.go's ctype note), so the headline
// stands nowhere in the source as the port writes it.
func TestASearchSnippetTheTagsCannotPlaceIsReadAlone(t *testing.T) {
	t.Parallel()
	disagreed := snippetStart + "zqai" + snippetStop + "   kept"
	if got := SearchSnippet(disagreed, "zqai <a😀> kept", snippetStart, snippetStop, DisplayLatest); got != disagreed {
		t.Errorf("a headline the port's tags cannot place became %q, want it alone", got)
	}
}

// ts_headline writes each tag of its source as a space, so no headline holds a byte of a tag, and
// a place in the source that holds the headline's text and a byte of a tag is no place it read the
// headline at: the headline is set back where the text ts_headline writes holds it. In the first
// source the one word a window of it holds stands inside the tag `</a>` before it stands as a
// word; in the second a comment holds a copy of the words after it, and the window is the first 24
// of those words. Each headline is the window's words as the view writes them, with the match
// marked; set back at the first place the source holds their text, the snippet was a tag's bytes.
func TestASearchSnippetIsNoPlaceInsideATag(t *testing.T) {
	t.Parallel()
	prose := "zqai kept beta gamma delta epsilon one two three four five six seven eight nine ten " +
		"eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen"
	for _, test := range []struct{ source, headline, want string }{
		{
			source:   "</a> a" + strings.Repeat(" w", SearchSnippetWords),
			headline: snippetStart + "a" + snippetStop,
			want:     snippetStart + "a" + snippetStop,
		},
		{
			source:   "<!--" + prose + " nineteen twenty--> " + prose + " nineteen twenty",
			headline: snippetStart + strings.Replace(prose, "zqai", "zqai"+snippetStop, 1),
			want:     snippetStart + strings.Replace(prose, "zqai", "zqai"+snippetStop, 1),
		},
	} {
		if got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest); got != test.want {
			t.Errorf("SearchSnippet(%q, %q) = %q, want %q", test.headline, test.source, got, test.want)
		}
	}
}

// A tag is set back as the parser of Dispatch's own database reads it.
// infra/gcp/dispatch_cloud.go declares the `dispatch` database with no charset or collation, and
// Cloud SQL gives such a database character set UTF8 and collation en_US.UTF8 ("Create and
// manage databases", https://cloud.google.com/sql/docs/postgres/create-manage-databases), a
// glibc locale, under which the default parser reads each character of glibc's space class above
// ASCII (U+1680, U+2000 to U+2006, U+2008 to U+200A, U+2028, U+2029, U+205F and U+3000) as the
// space before a tag's attributes or between them, and each character of its alpha class
// (Unicode's Alphabetic: the letters, Other_Alphabetic such as U+05B0 and Nl such as U+2160) as
// part of a tag's name. Each source below is a tag ts_debug read under glibc's C.utf8 ctype, the
// pod's nearest to en_US.UTF8, and each headline is what ts_headline answered for it there with
// headlineOptions (PostgreSQL 18.7): the tag is a space, so the snippet must set it back.
func TestASearchSnippetKeepsATagTheDeploymentsCtypeReads(t *testing.T) {
	t.Parallel()
	headline := snippetStart + "zqai" + snippetStop + "   kept"
	for _, tag := range []string{
		"<a\u3000href=x>",
		"<a href=x\u2003title=y>",
		"<a\u05b0b>",
		"<a\u2160b>",
	} {
		source := "zqai " + tag + " kept"
		if got, want := SearchSnippet(headline, source, snippetStart, snippetStop, DisplayLatest), snippetStart+"zqai"+snippetStop+" "+tag+" kept"; got != want {
			t.Errorf("SearchSnippet(%q, %q) = %q, want %q", headline, source, got, want)
		}
	}
}

// The tags SearchSnippet reads in a source are the ones PostgreSQL's default text-search parser
// reads: each source below is one ts_debug('english', source) was asked about on PostgreSQL
// 18.7, and tags is every token it typed as a tag. Every other `<` it read as blank text.
func TestASnippetReadsAsATagWhatTheTextSearchParserReadsAsOne(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		source string
		tags   []string
	}{
		{source: "a <img src=x> b", tags: []string{"<img src=x>"}},
		{source: "a <a title='x > y'> b", tags: []string{"<a title='x > y'>"}},
		{source: `a <a t="a\"b"> b`, tags: []string{`<a t="a\"b">`}},
		{source: `a <a t='it\'s'> b`, tags: []string{`<a t='it\'s'>`}},
		{source: "a <br/> b", tags: []string{"<br/>"}},
		{source: "a <br /> b", tags: []string{"<br />"}},
		{source: "a </a/> b", tags: []string{"</a/>"}},
		{source: "a </a b> b", tags: []string{"</a b>"}},
		{source: "a <a b> b", tags: []string{"<a b>"}},
		{source: "a <a b=c d> b", tags: []string{"<a b=c d>"}},
		{source: "a <a b=~%&?#> b", tags: []string{"<a b=~%&?#>"}},
		{source: "a <a\thref=x> b", tags: []string{"<a\thref=x>"}},
		{source: "a <a.b-c:d_e> b", tags: []string{"<a.b-c:d_e>"}},
		{source: "a <:x> b", tags: []string{"<:x>"}},
		{source: "a <_y> b", tags: []string{"<_y>"}},
		{source: "a <!DOCTYPE html> b", tags: []string{"<!DOCTYPE html>"}},
		{source: "a <!doctype html> b", tags: []string{"<!doctype html>"}},
		{source: `a <?xml v="1"?> b`, tags: []string{`<?xml v="1"?>`}},
		{source: "a <!-- c --> b", tags: []string{"<!-- c -->"}},
		{source: "a <!-- c ---> b", tags: []string{"<!-- c --->"}},
		{source: "a <!----> b", tags: []string{"<!---->"}},
		// The dashes of `<!--` close nothing, so the comment runs on to the next `-->`.
		{source: "a <!--->z --> b", tags: []string{"<!--->z -->"}},
		{source: "a <!-->z --> b", tags: []string{"<!-->z -->"}},
		{source: "a <!--->z b"},
		// A backslash right after an escaped character escapes nothing.
		{source: `a <a t="\x\y\"y"> b`, tags: []string{`<a t="\x\y\"y">`}},
		{source: `a <a t="\x\"y"> b`},
		// A `<` that opens no tag is text, and the next `<` may open one.
		{source: "a <a <b> c", tags: []string{"<b>"}},
		{source: "a <a/b> b"},
		{source: "a <a/ > b"},
		{source: "a </3> b"},
		{source: "a <3b> b"},
		{source: "a <b c=@> b"},
		{source: "a <a&b> b"},
		{source: "a <? x> b"},
		{source: "a <?y> b"},
		{source: "a <!e> b"},
		// A tag the text ends inside is no tag.
		{source: "a <b"},
		{source: `a <a href="x"`},
		{source: "a <!-- c"},
		{source: `a <a t="x\`},
		// The parser reads no token at all from a `<` whose quoted value the text ends right
		// after an escaped character in: ts_debug reads only `a`, ` `, `b` and ` ` here.
		{source: `a b <a t="\x`},
		// Outside ASCII: a letter continues a name but starts none, one of glibc's spaces stands
		// where whitespace does, and an attribute holds any other character only in quotes.
		{source: "a <aé> b", tags: []string{"<aé>"}},
		{source: `a <a t="é"> b`, tags: []string{`<a t="é">`}},
		{source: "a <é> b"},
		{source: "a <a t=é> b"},
	} {
		var read []string
		for _, tag := range headlineTags(test.source) {
			read = append(read, test.source[tag.start:tag.end])
		}
		if !slices.Equal(read, test.tags) {
			t.Errorf("%q reads the tags %q, want %q", test.source, read, test.tags)
		}
	}
	// headlineTags reads a tag as PostgreSQL 18.7 writes it: one of 2,047 bytes as a space
	// (measured: three spaces between zqai and kept), one of 2,048 as nothing (two).
	for _, test := range []struct {
		bytes int
		kept  bool
	}{{bytes: 2047, kept: true}, {bytes: 2048, kept: false}} {
		comment := "<!-- " + strings.Repeat("x", test.bytes-len("<!--  -->")) + " -->"
		tags := headlineTags("zqai " + comment + " kept now")
		if len(tags) != 1 || tags[0].end-tags[0].start != test.bytes || tags[0].kept != test.kept {
			t.Errorf("a comment of %d bytes reads as the tags %+v, want one kept=%v", test.bytes, tags, test.kept)
		}
	}
}

// A tag of exactly 2,047 bytes is a space on PostgreSQL 18.7 and left out on 18.6
// (headlineTagMaxBytes), and SearchSnippet sets the tag back from either headline, with the tag
// before the match and after it. Each 18.7 headline is what ts_headline answered with
// headlineOptions on the pod's PostgreSQL 18.7; the 18.6 headline after the match is what it
// answered on CI's 18.6, and the one before it is the 18.7 headline with the tag's space left out.
func TestASearchSnippetSetsBackATagOfTheParsersBoundFromEitherServersHeadline(t *testing.T) {
	t.Parallel()
	comment := "<!--" + strings.Repeat("x", headlineTagMaxBytes-len("<!---->")) + "-->"
	match := snippetStart + "zqai" + snippetStop
	for _, test := range []struct {
		name, source, headline, want string
	}{
		{"after the match, as 18.7 writes it", "zqai " + comment + " kept", match + "   kept", match + " " + comment + " kept"},
		{"after the match, as 18.6 writes it", "zqai " + comment + " kept", match + "  kept", match + " " + comment + " kept"},
		{"before the match, as 18.7 writes it", "kept " + comment + " zqai", "kept   " + match, "kept " + comment + " " + match},
		{"before the match, as 18.6 writes it", "kept " + comment + " zqai", "kept  " + match, "kept " + comment + " " + match},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := SearchSnippet(test.headline, test.source, snippetStart, snippetStop, DisplayLatest); got != test.want {
				short := func(text string) string { return strings.Replace(text, comment, "<2,047-byte comment>", 1) }
				t.Errorf("SearchSnippet(%q, %q) = %q, want %q", test.headline, short(test.source), short(got), short(test.want))
			}
		})
	}
}

// The balancer reads a tag the text-search parser reads as the source's own text in a cut:
// ts_headline wrote it as a space and SearchSnippet set it back as the source has it, so no byte
// of it is a delimiter, a link's syntax or a backtick, and each tag below comes back as it stands.
func TestATagInACutFragmentIsLeftByteForByte(t *testing.T) {
	t.Parallel()
	for _, fragment := range []string{
		// A run of `_`, `*` or `~` inside a comment or a quoted value.
		"fifteen alpha zqai <!-- see _config here --> kept beta",
		"fifteen alpha zqai <!-- **note: keep --> kept beta",
		`fifteen alpha zqai <img alt="*star" src=x> kept beta`,
		`fifteen alpha zqai <a title="~~old" href=x> kept beta`,
		// A link's opening bracket, an open link's tail and a closed link's tail inside a tag.
		"fifteen alpha zqai <!-- [draft --> kept beta",
		`fifteen alpha zqai <a title="[x](y">`,
		`<a title="x](y)" href=z> kept beta gamma`,
		// A backtick inside a tag: at the fragment's end it is no span the cut opened, and before a
		// code span it opens no span of its own.
		"fifteen alpha zqai <!-- a ` -->",
		"<img alt=\"`\" src=x> and `code` here",
	} {
		balanced(t, fragment, fragment)
	}
	// A delimiter the cut left outside a tag still goes.
	balanced(t, `report back** <img alt="*star" src=x> eleven`, `report back <img alt="*star" src=x> eleven`)
	// So does the backtick of a code span the cut opened past a tag: the leftover before the tag
	// moved the tag back, and the balancer reads the tags again before it looks for the backtick.
	balanced(t, "report back** <!-- x -->`dispatch-deploy.y", "report back <!-- x -->dispatch-deploy.y")
}

// The balancer gives a code span and a tag the precedence CommonMark gives code spans and HTML
// tags (0.31, section 6.1): the one that starts first hides what it holds. It reads the tag with
// the text-search parser's grammar, which reads one comment from the `<!--` inside the first code
// span below to the `-->` inside the second; but that code span starts first, so the balancer
// reads, as CommonMark does, the two code spans and the prose between them, whose `**` pair, and
// drops neither. In the second text the parser reads one comment from the first code span's `<!--`
// to the second's `-->` too, and the balancer reads the two code spans and the tag <b> between
// them (cutSpans).
func TestACutReadsACodeSpanThatStartsBeforeATagAsCode(t *testing.T) {
	t.Parallel()
	whole := "Write `<!--` to open a **comment and `-->` to close it** now"
	balanced(t, whole, whole)

	text := "`<!--` a <b> `-->` c"
	if tags := headlineTags(text); len(tags) != 1 || tags[0].start != 1 || tags[0].end != 17 {
		t.Errorf("headlineTags(%q) = %+v, want the one comment [1, 17)", text, tags)
	}
	want := []cutSpan{{start: 0, end: 6}, {start: 9, end: 12, tag: true}, {start: 13, end: 18}}
	if got := cutSpans(text); !slices.Equal(got, want) {
		t.Errorf("cutSpans(%q) = %+v, want %+v", text, got, want)
	}
}

// No removal the balancer makes takes a byte of a tag the text-search parser reads in the cut,
// whatever code span the tag starts in. The pairing reads a code span first, so a tag whose `<`
// stands inside one is no span to it (TestACutReadsACodeSpanThatStartsBeforeATagAsCode), and what
// the tag holds past the code span is text it reads; but ts_headline wrote the whole tag as a space
// and SearchSnippet set it back as the source has it. In each fragment below the parser reads one
// comment from the `<!--` inside the first code span to the `-->` at the end, and it holds what
// the balancer would take out: a leftover, a run of backticks that opens a code span the cut took
// the closer of, and a link's `[`.
func TestNoRemovalTakesAByteOfATagThatStartsInACodeSpan(t *testing.T) {
	t.Parallel()
	// The `~~` after c pairs with nothing and is the comment's, so it stays; the `***` before y is
	// no tag's and goes.
	balanced(t, "`<!--` c~~ --> ***y", "`<!--` c~~ --> y")
	// The last backtick has no closer and no prose after it.
	balanced(t, "`<!--` a `b -->", "`<!--` a `b -->")
	// The `[` opens a link whose text the cut left open.
	balanced(t, "`<!--` read [the docs -->", "`<!--` read [the docs -->")
}

// CommonMark reads `<a.md>` right after `](` as the link's destination in pointy brackets, so a
// link the cut left keeps its words when its destination is a tag the parser reads: the mend drops
// the destination with the rest of the link's syntax. A link whose syntax stands inside a tag is
// the tag's text, and no link to mend (TestATagInACutFragmentIsLeftByteForByte).
func TestACutLinkWhoseDestinationIsATagKeepsItsWords(t *testing.T) {
	t.Parallel()
	balanced(t, "line](<a.md>) zqai eleven twelve", "line zqai eleven twelve")
	balanced(t, "read [the docs](<a.md>", "read the docs")
}

// A link's syntax inside a code span is code: CommonMark reads a code span before a link that
// starts inside it (0.31, section 6.1), so the cut's link mend leaves the span, and each tag it
// holds, byte for byte. Each fragment below holds no link outside its code span, so it is balanced
// as it stands. The first two hold a comment the text-search parser reads inside the span, which
// ts_headline wrote as a space and SearchSnippet set back, so a mend there would change a tag's
// text; the last three hold the same link shapes in a span that holds no tag.
func TestACutLinkMendLeavesACodeSpanByteForByte(t *testing.T) {
	t.Parallel()
	for _, fragment := range []string{
		// An open link's text inside the span: a `[` with no `]` after it.
		"fifteen alpha zqai `x <!-- [draft --> y` kept beta",
		// A closed link's tail inside the span: `](b)`, at the fragment's start.
		"`<!-- a](b) -->` alpha zqai kept beta",
		"fifteen alpha zqai `arr[0` kept beta",
		"`a](b)` alpha zqai kept beta",
		// An open link's destination inside the span, at the fragment's end.
		"alpha zqai kept `[x](y`",
	} {
		balanced(t, fragment, fragment)
	}
	// The first shape through SearchSnippet: PostgreSQL 18.7 answers this headline for zqai with
	// headlineOptions, the comment a space, and the snippet must hold the comment as the body does.
	source := "one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen " +
		"alpha zqai `x <!-- [draft --> y` kept beta gamma sixteen seventeen eighteen nineteen twenty " +
		"twentyone twentytwo twentythree twentyfour twentyfive"
	headline := "seven eight nine ten eleven twelve thirteen fourteen fifteen alpha " + snippetStart + "zqai" +
		snippetStop + " `x   y` kept beta gamma sixteen seventeen eighteen nineteen twenty twentyone " +
		"twentytwo twentythree"
	want := "seven eight nine ten eleven twelve thirteen fourteen fifteen alpha " + snippetStart + "zqai" +
		snippetStop + " `x <!-- [draft --> y` kept beta gamma sixteen seventeen eighteen nineteen twenty " +
		"twentyone twentytwo twentythree"
	if got := SearchSnippet(headline, source, snippetStart, snippetStop, DisplayLatest); got != want {
		t.Errorf("SearchSnippet(%q, %q) = %q, want %q", headline, source, got, want)
	}
}

// readsHTML checks that the snippet's display read holds tags, in order, as its HTML nodes, which
// is how it keeps a tag of the source outside code.
func readsHTML(tags ...string) func(*testing.T, string) {
	return func(t *testing.T, snippet string) {
		t.Helper()
		var read []string
		for _, node := range collect(ReadForDisplay(snippet, DisplayLatest), func(node *Node) bool { return node.Type == "html" }) {
			value, _ := node.Attrs["value"].(string)
			read = append(read, value)
		}
		if !slices.Equal(read, tags) {
			t.Errorf("%q reads the HTML %q, want %q", snippet, read, tags)
		}
	}
}

// marksAsADocument checks that the snippet's tree as a document hit's is read (DisplaySnippetJSON
// in DisplayLatest) marks words, in order (readHTMLSnippet).
func marksAsADocument(words ...string) func(*testing.T, string) {
	return func(t *testing.T, snippet string) {
		t.Helper()
		tree := DisplaySnippetJSON(snippet, snippetStart, snippetStop, DisplayLatest)
		if _, marked := readHTMLSnippet(t, tree); !slices.Equal(marked, words) {
			t.Errorf("%q reads as %s, which marks %q, want %q", snippet, tree, marked, words)
		}
	}
}

// inBold checks that word reads in a bold run.
func inBold(word string) func(*testing.T, string) {
	return func(t *testing.T, snippet string) {
		t.Helper()
		text, ok := snippetTextHolding(snippet, word)
		if !ok {
			t.Fatalf("%q reads no text holding %q: %+v", snippet, word, snippetTexts(snippet))
		}
		if !slices.Contains(text.marks, "strong") {
			t.Errorf("%q reads %q with the marks %v, want bold", snippet, word, text.marks)
		}
	}
}

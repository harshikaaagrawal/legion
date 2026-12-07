package api

import (
	"context"
	"html"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode/utf16"

	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// headlineMark is a word a test's headline marks, between markStart and markEnd.
var headlineMark = regexp.MustCompile(markStart + "([^" + markStart + markEnd + "]*)" + markEnd)

// snippetOfHeadline is snippetSharing of title with the words headline marks: a headline as
// ts_headline wrote it under HighlightAll, which names the words a statement shares.
func snippetOfHeadline(t *testing.T, database *store.Store, title, headline string) string {
	t.Helper()
	var words []string
	for _, match := range headlineMark.FindAllStringSubmatch(headline, -1) {
		words = append(words, match[1])
	}
	return snippetSharing(t, database.Pool, title, words...)
}

// snippetSharing is a candidate's snippet for title, read on q as the near-copy statements read a
// title (duplicateTitleWordsSQL), with the shared lexemes those of words.
func snippetSharing(t *testing.T, q queryer, title string, words ...string) string {
	t.Helper()
	var tokens []string
	var marked []bool
	if err := q.QueryRow(context.Background(), `select words.tokens, words.marked
  from (select $1::text as title,
               array(select l.lexeme from unnest(to_tsvector('english', array_to_string($2::text[], ' '))) l) as shared_lex) c
`+duplicateTitleWordsSQL, title, words).Scan(&tokens, &marked); err != nil {
		t.Fatalf("read the title %q: %v", title, err)
	}
	return candidateSnippet(title, tokens, marked)
}

// The default parser reads a compound, a hyphenated word or an address, and then its parts again,
// so a candidate's snippet writes the compound once and what follows it as the title does. Two
// equal tokens side by side are no compound and its parts.
func TestACandidatesSnippetMarksACompoundWhereAWordInsideItIsShared(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	for _, row := range []struct {
		name, title string
		shared      []string
		want        string
	}{
		{"a hyphenated title", "Fix the near-copy check for sign-in", []string{"copy", "sign"},
			"Fix the <mark>near-copy</mark> check for <mark>sign-in</mark>"},
		{"a title that holds a URL", "Notes at https://x.example/a/b drift", []string{"x.example"},
			"Notes at https://<mark>x.example/a/b</mark> drift"},
		{"a dash after a compound", "Gyroscope near-copy- drift", []string{"copy"}, "Gyroscope <mark>near-copy</mark>- drift"},
		{"a compound no word of which is shared", "Fix the near-copy check", []string{"check"}, "Fix the near-copy <mark>check</mark>"},
		{"two equal tags side by side", "<b><b>x drift", []string{"x", "drift"}, "&lt;b&gt;&lt;b&gt;<mark>x</mark> <mark>drift</mark>"},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := snippetSharing(t, database.Pool, row.title, row.shared...); got != row.want {
				t.Errorf("the snippet of %q, sharing %q, = %q, want %q", row.title, row.shared, got, row.want)
			}
		})
	}
}

// A candidate's title is read in the parser's order whatever plan the database takes, a plan with
// no hash join included.
func TestACandidatesSnippetKeepsTheParsersOrderWithNoHashJoin(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "set local enable_hashjoin = off"); err != nil {
		t.Fatalf("turn hash joins off: %v", err)
	}
	const title = "Fix the near-copy check for sign-in"
	if got, want := snippetSharing(t, tx, title, "copy", "sign"), "Fix the <mark>near-copy</mark> check for <mark>sign-in</mark>"; got != want {
		t.Errorf("with no hash join, the snippet of %q = %q, want %q", title, got, want)
	}
}

// Where a title's tokens do not write it byte for byte, a candidate's snippet is the escaped
// title with no mark.
func TestACandidatesSnippetIsItsTitleUnmarkedWhereItsTokensDoNotWriteIt(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name, title string
		tokens      []string
		marked      []bool
	}{
		{"a token the title does not hold", "Gyroscope <b>drift", []string{"Gyroscope", " ", "<b>", "drfit"}, []bool{true, false, false, true}},
		{"tokens that stop short of its end", "Gyroscope <b>drift", []string{"Gyroscope", " ", "<b>"}, []bool{true, false, false}},
		{"a token past its end", "Gyroscope <b>", []string{"Gyroscope", " ", "<b>", " drift"}, []bool{true, false, false, true}},
		{"a mark for each token but one", "Gyroscope <b>", []string{"Gyroscope", " ", "<b>"}, []bool{true, false}},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got, want := candidateSnippet(row.title, row.tokens, row.marked), html.EscapeString(row.title); got != want {
				t.Errorf("candidateSnippet(%q, %q) = %q, want %q", row.title, row.tokens, got, want)
			}
		})
	}
}

// Every generated near-copy title is written byte for byte by its tokens, and with each of its
// lexemes shared, a mark holds a word: neither a space nor a byte of a tag.
func TestEveryGeneratedNearCopyTitleIsWrittenByItsTokens(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	titles := generatedNearCopyTitles(6924, 2000)
	rows, err := database.Pool.Query(context.Background(), `select words.tokens, words.marked
  from unnest($1::text[]) with ordinality as g(title, n)
  cross join lateral (select g.title, title_lexemes(g.title) as shared_lex) c
`+duplicateTitleWordsSQL+`
 order by g.n`, titles)
	if err != nil {
		t.Fatalf("read the titles: %v", err)
	}
	defer rows.Close()
	short := func(text string) string {
		if len(text) > 160 {
			return text[:100] + "…" + text[len(text)-40:]
		}
		return text
	}
	index, marks := 0, 0
	for ; rows.Next(); index++ {
		var tokens []string
		var marked []bool
		if err := rows.Scan(&tokens, &marked); err != nil {
			t.Fatalf("read title %d: %v", index, err)
		}
		title := titles[index]
		words, ok := titleWords(title, tokens, marked)
		if !ok {
			t.Errorf("the tokens of title %d, %q, do not write it", index, short(title))
			continue
		}
		for _, word := range words {
			if !word.marked {
				continue
			}
			marks++
			if strings.ContainsAny(word.text, " <>") {
				t.Errorf("title %d, %q, marks %q", index, short(title), short(word.text))
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the titles: %v", err)
	}
	if index != len(titles) || marks == 0 {
		t.Fatalf("read %d of %d titles, with %d marks", index, len(titles), marks)
	}
}

// generatedNearCopyTitles are count titles built from seed: fixed titles first, then a few words
// with short tags, Markdown punctuation, compounds the parser also reads in parts, stored
// private-use characters, a character of every sentinel pair, and a tag or a word over 2,047
// bytes, each put in at a random place, and a title over 1,000 UTF-16 units cut to 900
// characters. The compounds and the punctuation include runs of more than sixteen
// underscore-joined segments.
func generatedNearCopyTitles(seed uint64, count int) []string {
	words := strings.Fields("astrolabe calibration drifts reseat mount gyroscope sensor reading chart night run " +
		"planet orbit lens mirror focus 語学 語")
	shortTags := []string{"<img src=x>", "<b>", "</b>", "<i>x</i>", "<br/>", `<a href="h">`, "<!-- c -->", "<x-y a=1>",
		"Vec<String>", "a<b", "<", ">"}
	compounds := []string{"co-op-x", "near-copy", "e2e-run", "https://x.example/a/b", "x.example/a", "a@b.example",
		"v1.2.3", "/usr/bin/env", "3.14", "-12", "foo_bar", "x-y-z:w", "sign-in-", "x.example/" + strings.Repeat("a_", 20) + "b"}
	punctuation := []string{"*", "**", "_", "__", "`", "``", "2*3", "a_b_c", "[x]", "[x](y)", `\*`, "~~", "#", "!", "&",
		"&amp;", strings.Repeat("seg_", 20) + "seg"}
	stored := []string{"\uE000", "\uE001", "\uE002", "\uE000\uE001"}
	every := "\uE000\uE003\uE004\uE007\uE008\uE00B\uE00C\uE00F"
	longTag := `<img alt="` + strings.Repeat("語", 690) + `">`
	longWord := strings.Repeat("語", 700)
	titles := []string{
		"Astrolabe <b>calibration</b> drifts " + `<img alt="` + strings.Repeat("語", 694) + `">` + " after a reseat",
		strings.Join(slices.Concat([]string{"astrolabe", "calibration", "Vec<String>"}, words[3:15], []string{"2*3"}, words[:13]), " "),
		strings.Join(slices.Concat([]string{"astrolabe", "calibration", "VecString"}, words[3:15], []string{"23"}, words[:13]), " "),
		"Notes " + longWord + " 語学 drift",
		"Notes " + longWord + " drift 語学",
		"Notes " + longWord + " 語 drift",
		longWord + " 語学 drift",
		"Notes " + longWord + " 語学",
		"Notes " + longWord + "  語学 drift",
		"Notes " + longWord + " 語学 語 drift",
		"語学 " + longWord + " 語学 drift",
		"Notes <b>x</b> " + longWord + " 語学 \uE000 drift",
		"Notes " + strings.Repeat("한", 700) + " 한국 drift",
		"Notes " + strings.Repeat("語学", 350) + " 語学 drift",
		"Notes " + longWord + "。語学 drift",
		"drift 語学 <img alt=\"" + strings.Repeat("語語 ", 300) + "\">",
		"Notes 語学 " + strings.Repeat("語", 699) + "学 drift",
		"Notes https://x.example/" + longWord + " 語学 drift",
		"Notes " + longWord + " <b>語学</b> drift",
		"Astrolabe drifts " + longTag + " <b>x</b> after reseat",
		"Astrolabe drifts " + longTag + " <!-- c --> after reseat",
		"Astrolabe drifts " + longTag + " <i>after</i> reseat",
		"Astrolabe drifts " + longTag + " <img src=x> reseat",
		"Astrolabe drifts " + longTag + "<b>x</b> reseat",
		"Astrolabe drifts " + longTag + " after reseat",
		"Near-copy check of co-op-x at https://x.example/a/b for a@b.example v1.2.3",
		"Gyroscope e2e-run drift",
		"Fix the near-copy check for sign-in",
		"Gyroscope " + strings.Repeat("seg_", 40) + "seg drift",
	}
	random := rand.New(rand.NewPCG(seed, seed))
	sample := func(from []string, size int) []string {
		picked := slices.Clone(from)
		random.Shuffle(len(picked), func(i, j int) { picked[i], picked[j] = picked[j], picked[i] })
		return picked[:size]
	}
	for len(titles) < count {
		tokens := sample(words, 2+random.IntN(4))
		for range []int{0, 0, 20, 26}[random.IntN(4)] {
			tokens = append(tokens, words[random.IntN(len(words))])
		}
		extras := slices.Concat(sample(shortTags, random.IntN(4)), sample(punctuation, random.IntN(4)), sample(compounds, random.IntN(3)))
		if random.Float64() < 0.4 {
			extras = append(extras, stored[random.IntN(len(stored))])
		}
		if random.Float64() < 0.05 {
			extras = append(extras, every)
		}
		switch {
		case random.Float64() < 0.25:
			extras = append(extras, longTag)
		case random.Float64() < 0.25:
			extras = append(extras, longWord+[]string{" 語学", " 語", "  語学", " 語学 語"}[random.IntN(4)])
		case random.Float64() < 0.1:
			extras = append(extras, longWord)
		}
		for _, extra := range extras {
			tokens = slices.Insert(tokens, random.IntN(len(tokens)+1), extra)
		}
		title := strings.Join(tokens, " ")
		if random.Float64() < 0.2 {
			title = strings.Replace(title, " ", "", 1)
		}
		if len(utf16.Encode([]rune(title))) > 1000 {
			title = string([]rune(title)[:900])
		}
		titles = append(titles, title)
	}
	return titles
}

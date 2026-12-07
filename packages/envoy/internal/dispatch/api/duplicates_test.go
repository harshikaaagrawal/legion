package api

import (
	"context"
	"errors"
	"fmt"
	"html"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The near-copy gate's tests. Every fixture scores at an extreme - an exact copy of an open
// issue's title and spec holds every picked term, a text sharing nothing holds none - so each
// case holds for any pair of bars with 0 < duplicateNudgeScore < duplicateRefuseScore < 1, and
// the replay that sets those two numbers cannot break them.
//
// A case reads the gate's verdict, so its server runs the gate under a bound the case owns
// (newDuplicateTestHandler), never production's duplicateGateTimeout: a read that outruns that
// bound goes in unchecked, as it must in production, and a case run under it would measure the
// machine. The server's clock is held, so the gate's own context never ends on its own, and the
// bound the case passes is also the read's statement_timeout, which no slowed read reaches.
// TestCreateIssueGoesInUncheckedWhenTheGateRunsPastItsBound proves the bound itself, on a fake
// clock it moves.

func createIssueRequest(t *testing.T, handler http.Handler, body map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	return dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", body, "alice")
}

func createIssueOnTheSide(t *testing.T, handler http.Handler, body map[string]any) <-chan *httptest.ResponseRecorder {
	t.Helper()
	return startJSONRequest(t, t.Context(), handler, http.MethodPost, "/api/v1/issues", body)
}

func createDuplicateTestProject(t *testing.T, handler http.Handler, key string) {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": key, "name": key + " project",
	}, "alice")
	if response.Code != http.StatusCreated {
		t.Fatalf("create project %q: status=%d body=%s", key, response.Code, response.Body.String())
	}
}

func requireCreatedIssue(t *testing.T, response *httptest.ResponseRecorder) model.Issue {
	t.Helper()
	if response.Code != http.StatusCreated {
		t.Fatalf("create issue: status=%d body=%s", response.Code, response.Body.String())
	}
	return decodeBody[model.Issue](t, response)
}

// duplicateRefusal is the 409 body the gate answers, read as a client reads it.
type duplicateRefusal struct {
	Error      string                     `json:"error"`
	Code       string                     `json:"code"`
	Candidates []model.DuplicateCandidate `json:"candidates"`
}

func requireDuplicateRefusal(t *testing.T, response *httptest.ResponseRecorder) duplicateRefusal {
	t.Helper()
	if response.Code != http.StatusConflict {
		t.Fatalf("near copy: status=%d body=%s", response.Code, response.Body.String())
	}
	body := decodeBody[duplicateRefusal](t, response)
	if body.Code != "POSSIBLE_DUPLICATE" {
		t.Fatalf("refusal code = %q, want POSSIBLE_DUPLICATE", body.Code)
	}
	return body
}

// nearCopyVerdictBound is the near-copy gate's bound on a server whose case reads the gate's
// verdict: the moment the shared wait gives up (testwait.GiveUpAt), read now, and under -timeout 0
// a span past the run, not production's duplicateGateTimeout. Under production's bound a read on
// a loaded machine ran out of it and the create went in unchecked, so a case wanting a refusal
// failed on the machine's speed, and a case wanting a create passed whatever the gate would have
// said. The gate also hands the bound to Postgres as the read's statement_timeout, which no clock
// of the test reaches, so the case passes it rather than only holding the server's clock.
func nearCopyVerdictBound(t *testing.T) time.Duration {
	t.Helper()
	return sharedWaitBound(t)
}

// nearCopyVerdictOptions is the server of a case that reads the gate's verdict: its clock held, so
// no bound on it ends a read or a check on its own; its gate under nearCopyVerdictBound; and a settle
// past the run, so a document settles only when the case starts it (settleDocumentNow).
func nearCopyVerdictOptions(t *testing.T) testServerOptions {
	t.Helper()
	return testServerOptions{
		clock: clocktest.Held(), settle: pastTheRun, duplicateBound: nearCopyVerdictBound(t),
	}
}

// newDuplicateTestHandler is the server a near-copy case drives: its gate runs under
// nearCopyVerdictBound on a clock the case holds, and its documents settle only when a case
// starts it, so no settlement competes with the case's own writes.
func newDuplicateTestHandler(t *testing.T) (http.Handler, *store.Store) {
	t.Helper()
	handler, database, _ := newTestServer(t, nearCopyVerdictOptions(t))
	return handler, database
}

// requireAnsweredCreate is requireCreatedIssue for a create whose 201 is the gate's verdict: the
// gate answered, and refused nothing. A create whose gate did not answer goes in all the same
// and says so in near_copy_check, so a 201 alone would pass a case the gate never judged.
func requireAnsweredCreate(t *testing.T, response *httptest.ResponseRecorder) model.Issue {
	t.Helper()
	issue := requireCreatedIssue(t, response)
	if check := createdSuggestions(t, response).NearCopyCheck; check != "" {
		t.Fatalf("create %s went in unchecked: near_copy_check=%q", issue.Key, check)
	}
	return issue
}

// createdSuggestions is a create's advice.suggestions, as a client reads them.
func createdSuggestions(t *testing.T, response *httptest.ResponseRecorder) model.Suggestions {
	t.Helper()
	return decodeBody[struct {
		Advice struct {
			Suggestions model.Suggestions `json:"suggestions"`
		} `json:"advice"`
	}](t, response).Advice.Suggestions
}

// The texts below are built from words that appear in one fixture and not the other, so a pair
// either shares its whole vocabulary or none of it.
const (
	duplicateSpecAstrolabe = "The astrolabe's calibration drifts whenever the gnomon is reseated, " +
		"so every altitude reading taken after a reseat is wrong by a constant offset. " +
		"Record the offset at each reseat and subtract it from the altitude the dial reports."
	duplicateSpecHarvest = "Orchard pickers cannot log a crate until the weighbridge answers, " +
		"and the weighbridge answers only while the loading dock has power. " +
		"Buffer each crate locally and reconcile the weights when the dock comes back."
)

func TestCreateIssueDuplicateRefusesANearCopyOfAnOpenIssue(t *testing.T) {
	t.Parallel()
	handler, _ := newDuplicateTestHandler(t)
	createDuplicateTestProject(t, handler, "TEST")

	first := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	}))
	second := createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	})
	body := requireDuplicateRefusal(t, second)
	if len(body.Candidates) != 1 {
		t.Fatalf("candidate count = %d, want 1: %#v", len(body.Candidates), body.Candidates)
	}
	candidate := body.Candidates[0]
	if candidate.Key != first.Key || candidate.Title != "Astrolabe calibration drifts after a reseat" ||
		candidate.Status != "triage" || candidate.SharedTerms == 0 ||
		candidate.Href != "/issues/"+first.Key {
		t.Fatalf("candidate = %#v", candidate)
	}
	if !strings.Contains(candidate.Snippet, "<mark>astrolabe</mark>") &&
		!strings.Contains(candidate.Snippet, "<mark>Astrolabe</mark>") {
		t.Fatalf("candidate snippet marks no shared word: %q", candidate.Snippet)
	}
	if body.Error != "possible duplicate of "+first.Key+": "+first.Title {
		t.Fatalf("refusal error = %q", body.Error)
	}

	// Nothing was written, so the next create takes the next number.
	next := requireAnsweredCreate(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Orchard pickers cannot log a crate", "spec": duplicateSpecHarvest,
	}))
	if next.Key != "TEST-2" {
		t.Fatalf("issue created after the refusal = %q, want TEST-2", next.Key)
	}
}

// A candidate's snippet is its title as written, with a word marked where its lexemes, or the
// lexemes of one of its parts, are among the terms the check matched against that candidate
// (candidateSnippet): a tag the title holds stands in it, one over 2,047 bytes included, and a
// U+E000 the title holds is text, never a sentinel. Each of the gate's statements is read: the
// score (duplicateScoreQuery) for a title and spec it can score, and the equality
// (duplicateEqualLexemesQuery) for a title of two words with no spec. A title is never cut, so a
// long title keeps its `*`, and a compound the parser also reads in parts writes its text once.
func TestADuplicateCandidatesSnippetIsItsTitleAsWrittenWithTheSharedWordsMarked(t *testing.T) {
	t.Parallel()
	handler, _ := newDuplicateTestHandler(t)
	longTag := `<img alt="` + strings.Repeat("語", 690) + `">`
	long := "Change the return type of the astrolabe reader from Vec<String> to a slice so that callers " +
		"can compute 2*3 offsets without copying every row of the table twice"
	segments := make([]string, 20)
	for index := range segments {
		segments[index] = fmt.Sprintf("seg%d", index+1)
	}
	everyPair := "\uE000\uE003\uE004\uE007\uE008\uE00B\uE00C\uE00F"
	markedWord := regexp.MustCompile(`<mark>([^<]*)</mark>`)
	for _, row := range []struct {
		name, project, title, spec string
		holds                      string // a marked word the snippet holds, beside the others
	}{
		{"a tag, scored", "DUPA", "Astrolabe calibration drifts <img src=x> after a reseat", duplicateSpecAstrolabe, ""},
		{"a tag over 2,047 bytes, scored", "DUPE", "Astrolabe calibration drifts " + longTag + " after a reseat", duplicateSpecAstrolabe, ""},
		{"a short tag beside a tag over 2,047 bytes, scored", "DUPG", "Astrolabe <b>calibration</b> drifts " + longTag + " after a reseat", duplicateSpecAstrolabe, ""},
		{"a stored U+E000, scored", "DUPB", "Astrolabe calibration \uE000 drifts after a reseat", duplicateSpecAstrolabe, ""},
		{"29 words that hold Vec<String> and 2*3, scored", "DUPH", long, duplicateSpecAstrolabe, ""},
		{"29 words that hold 2*3 and no tag, scored", "DUPI", strings.Replace(long, "Vec<String>", "a vector", 1), duplicateSpecAstrolabe, ""},
		{"a tag, equal lexemes", "DUPC", "Gyroscope <img src=x> drift", "", ""},
		{"a tag over 2,047 bytes, equal lexemes", "DUPF", "Gyroscope " + longTag + " drift", "", ""},
		{"a stored U+E000, equal lexemes", "DUPD", "Gyroscope \uE000 drift", "", ""},
		{"twenty underscore-joined segments", "DUPJ", "Gyroscope " + strings.Join(segments, "_") + " drift", "", ""},
		{"a character of every sentinel pair", "DUPK", "Gyroscope " + everyPair + " <b>x</b> drift", "", ""},
		{"a hyphenated title, scored", "DUPL", "Fix the near-copy check of the astrolabe calibration for sign-in", duplicateSpecAstrolabe,
			"<mark>near-copy</mark>"},
		{"a title that holds a URL, scored", "DUPM", "Astrolabe calibration drifts at https://x.example/a/b after a reseat", duplicateSpecAstrolabe,
			"https://<mark>x.example/a/b</mark>"},
	} {
		t.Run(row.name, func(t *testing.T) {
			createDuplicateTestProject(t, handler, row.project)
			issue := map[string]any{"project": row.project, "title": row.title}
			if row.spec != "" {
				issue["spec"] = row.spec
			}
			first := requireCreatedIssue(t, createIssueRequest(t, handler, issue))
			refusal := requireDuplicateRefusal(t, createIssueRequest(t, handler, issue))
			if len(refusal.Candidates) != 1 || refusal.Candidates[0].Key != first.Key {
				t.Fatalf("candidates = %#v, want %s alone", refusal.Candidates, first.Key)
			}
			snippet := refusal.Candidates[0].Snippet
			if got, want := strings.NewReplacer("<mark>", "", "</mark>", "").Replace(snippet), html.EscapeString(row.title); got != want {
				t.Errorf("snippet %q reads %q without its marks, want the title as written, %q", snippet, got, want)
			}
			marks := strings.Count(snippet, "<mark>")
			if marks == 0 || marks != strings.Count(snippet, "</mark>") {
				t.Errorf("snippet %q holds %d <mark> and %d </mark>, want as many of each and at least one",
					snippet, marks, strings.Count(snippet, "</mark>"))
			}
			if !strings.Contains(snippet, row.holds) {
				t.Errorf("snippet %q holds no %q", snippet, row.holds)
			}
			for _, match := range markedWord.FindAllStringSubmatch(snippet, -1) {
				if word := match[1]; word == "" || strings.ContainsAny(word, " &;") {
					t.Errorf("snippet %q marks %q, which is no word of the title", snippet, word)
				}
			}
		})
	}
}

// A candidate's snippet marks a word at its own place in the title where its lexemes, or the
// lexemes of one of its parts, are among the terms the check matched against that candidate. Each
// row's headline marks those words (snippetOfHeadline). The first row marks a plain word; each
// other row's title holds a tag over 2,047 bytes beside the marked words, which ts_headline leaves
// out, a run of more than sixteen underscore-joined segments, which search_text breaks with a
// space after the sixteenth underscore, or a U+E000, a sentinel's character.
func TestATitlesSnippetMarksEachWordItsHeadlineMarksAtItsOwnPlace(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	long := `<img alt="` + strings.Repeat("語", 690) + `">`
	escaped := html.EscapeString(long)
	underscored := "a_b_c_d_e_f_g_h_i_j_k_l_m_n_o_p_"
	m := func(word string) string { return markStart + word + markEnd }
	for _, row := range []struct{ name, title, headline, want string }{
		{"a word marked", "Gyroscope drift", m("Gyroscope") + " drift", "<mark>Gyroscope</mark> drift"},
		{"a token left out between two marked words", "drifts " + long + " reseat", m("drifts") + "  " + m("reseat"),
			"<mark>drifts</mark> " + escaped + " <mark>reseat</mark>"},
		{"a token left out right after a marked word", "drifts" + long + " after", m("drifts") + " after",
			"<mark>drifts</mark>" + escaped + " after"},
		{"a token left out right before a marked word", "drifts " + long + "reseat", "drifts " + m("reseat"),
			"drifts " + escaped + "<mark>reseat</mark>"},
		{"a token left out at the end", "drift " + long, m("drift") + " ", "<mark>drift</mark> " + escaped},
		{"search_text's space", underscored + "q drift", underscored + " q " + m("drift"), underscored + "q <mark>drift</mark>"},
		{"a stored U+E000", "Gyroscope " + markStart + " drift", m("Gyroscope") + " " + markStart + " drift",
			"<mark>Gyroscope</mark> " + markStart + " drift"},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := snippetOfHeadline(t, database, row.title, row.headline); got != row.want {
				t.Errorf("the snippet of %q, sharing what %q marks, = %q, want %q", row.title, row.headline, got, row.want)
			}
		})
	}
}

// A candidate's snippet marks a word at its own place after a word over 2,047 bytes that starts
// with its letters. The default parser reads a run of CJK letters as one word, so a title of 700
// such letters holds a word of 2,100 bytes, and a title of 1,000 characters can hold it. Each
// row's headline is as ts_headline wrote the row's own title, searched for its marked word, the
// long word left out: "Notes " + 語×700 + " 語学 drift", searched for 語学, as "Notes  " + start +
// "語学" + stop + " drift" (measured on the pod's PostgreSQL 18).
func TestATitlesSnippetMarksAWordAfterALeftOutWordThatStartsAsItDoes(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	word := strings.Repeat("語", 700)
	m := func(text string) string { return markStart + text + markEnd }
	for _, row := range []struct{ name, title, headline, want string }{
		{"the marked word starts as the left-out word does", "Notes " + word + " 語学 drift",
			"Notes  " + m("語学") + " drift", "Notes " + word + " <mark>語学</mark> drift"},
		{"the marked word is the left-out word's letter", "Notes " + word + " 語 drift",
			"Notes  " + m("語") + " drift", "Notes " + word + " <mark>語</mark> drift"},
		{"the marked word starts otherwise", "Notes " + word + " drift 語学",
			"Notes  " + m("drift") + " 語学", "Notes " + word + " <mark>drift</mark> 語学"},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := snippetOfHeadline(t, database, row.title, row.headline); got != row.want {
				t.Errorf("the snippet of %q…, sharing what %q marks, = %q…, want %q…", row.title[:12], row.headline,
					strings.Replace(got, word, "<語×700>", 1), strings.Replace(row.want, word, "<語×700>", 1))
			}
		})
	}
}

// A candidate's snippet keeps every mark of a title where a tag over 2,047 bytes is followed by
// another tag. Under HighlightAll ts_headline writes "Astrolabe drifts " + a tag over 2,047 bytes
// + " <b>x</b> after reseat" with the long tag left out and the short one kept as written, so the
// headline reads "drifts" then two spaces then "<b>" (measured on the pod's PostgreSQL 18).
func TestATitlesSnippetKeepsItsMarksWhereALeftOutTagStandsBeforeAnotherTag(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	long := `<img alt="` + strings.Repeat("語", 690) + `">`
	m := func(text string) string { return markStart + text + markEnd }
	head := m("Astrolabe") + " " + m("drifts") + "  "
	want := "<mark>Astrolabe</mark> <mark>drifts</mark> " + html.EscapeString(long) + " "
	for _, row := range []struct{ name, after, headline, want string }{
		{"a bold pair after it", " <b>x</b> after reseat", head + "<b>" + m("x") + "</b> after " + m("reseat"),
			want + "&lt;b&gt;<mark>x</mark>&lt;/b&gt; after <mark>reseat</mark>"},
		{"a tag of the same name after it", " <img src=x> reseat", head + "<img src=x> " + m("reseat"),
			want + "&lt;img src=x&gt; <mark>reseat</mark>"},
		{"an HTML comment after it", " <!-- c --> after reseat", head + "<!-- c --> after " + m("reseat"),
			want + "&lt;!-- c --&gt; after <mark>reseat</mark>"},
		{"no tag after it", " after reseat", head + "after " + m("reseat"), want + "after <mark>reseat</mark>"},
	} {
		t.Run(row.name, func(t *testing.T) {
			title := "Astrolabe drifts " + long + row.after
			if got := snippetOfHeadline(t, database, title, row.headline); got != row.want {
				short := func(text string) string {
					return strings.Replace(text, html.EscapeString(long), "<long tag>", 1)
				}
				t.Errorf("the snippet of %q = %q, want %q", strings.Replace(title, long, "<long tag>", 1), short(got), short(row.want))
			}
		})
	}
}

func TestCreateIssueDuplicateCreatesACopyOfADoneIssue(t *testing.T) {
	t.Parallel()
	handler, database, deps := newTestServer(t, nearCopyVerdictOptions(t))
	createDuplicateTestProject(t, handler, "TEST")

	first := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	}))
	// Settle the spec before PATCH so the close does not compete with a scheduled settlement.
	settleDocumentNow(t, deps.Docs.(*docs.Service), database, first.PrimaryArtifactID)
	closed := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+first.Key, map[string]string{
		"status": "done",
	}, "alice")
	if closed.Code != http.StatusOK {
		t.Fatalf("close issue: status=%d body=%s", closed.Code, closed.Body.String())
	}
	second := requireAnsweredCreate(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	}))
	if second.Key != "TEST-2" {
		t.Fatalf("copy of a done issue = %q, want TEST-2", second.Key)
	}
}

func TestCreateIssueDuplicateCreatesACopyOfAnAncestor(t *testing.T) {
	t.Parallel()
	handler, _ := newDuplicateTestHandler(t)
	createDuplicateTestProject(t, handler, "TEST")

	// The grandparent is the only near copy in the project, so a gate that leaves out the parent
	// alone refuses the grandchild.
	grandparent := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	}))
	parent := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "parent": grandparent.Key,
		"title": "Orchard pickers cannot log a crate", "spec": duplicateSpecHarvest,
	}))
	grandchild := requireAnsweredCreate(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "parent": parent.Key,
		"title": "Astrolabe calibration drifts after a reseat", "spec": duplicateSpecAstrolabe,
	}))
	if grandchild.Key != "TEST-3" {
		t.Fatalf("copy of a grandparent = %q, want TEST-3", grandchild.Key)
	}

	// The parent itself is the other half of the clause.
	child := requireAnsweredCreate(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "parent": parent.Key,
		"title": "Orchard pickers cannot log a crate", "spec": duplicateSpecHarvest,
	}))
	if child.Key != "TEST-4" {
		t.Fatalf("copy of a parent = %q, want TEST-4", child.Key)
	}
}

func TestCreateIssueDuplicateCreatesATextSharingOnlyCommonWords(t *testing.T) {
	t.Parallel()
	handler, _ := newDuplicateTestHandler(t)
	createDuplicateTestProject(t, handler, "TEST")

	requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	}))
	// Every word these two texts share is an English stop word, which the tokenizer removes, so
	// no term of the new text is one the open issue holds.
	second := requireAnsweredCreate(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Orchard pickers cannot log a crate after the dock is down",
		"spec": duplicateSpecHarvest,
	}))
	if second.Key != "TEST-2" {
		t.Fatalf("text sharing only common words = %q, want TEST-2", second.Key)
	}
}

func TestCreateIssueDuplicateForcePassesTheGate(t *testing.T) {
	t.Parallel()
	handler, _ := newDuplicateTestHandler(t)
	createDuplicateTestProject(t, handler, "TEST")

	requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	}))
	forced := requireAnsweredCreate(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe, "force": true,
	}))
	if forced.Key != "TEST-2" {
		t.Fatalf("forced issue key = %q, want TEST-2", forced.Key)
	}
}

func TestCreateIssueDuplicateIgnoresACitedIssueKey(t *testing.T) {
	t.Parallel()
	handler, _ := newDuplicateTestHandler(t)
	createDuplicateTestProject(t, handler, "TEST")

	cited := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	}))
	// The new text shares nothing with the cited issue but its key, which `skill://dispatch-first`
	// tells a filer to write down. The key is the rarest lexeme in the project, so a gate that
	// scored it would refuse this create.
	second := requireAnsweredCreate(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Orchard pickers cannot log a crate",
		"spec": duplicateSpecHarvest + "\n\nNearest issue ruled out: dispatch://" + cited.Key + ".",
	}))
	if second.Key != "TEST-2" {
		t.Fatalf("create citing %s = %q, want TEST-2", cited.Key, second.Key)
	}
}

func TestCreateIssueDuplicateCreatesATitleThatNamesAnotherIssue(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	createDuplicateTestProject(t, handler, "TEST")

	// Issues filed from one template, one for each issue they concern, share every scored word:
	// the key each title names is the only difference, and the gate scores no key. Without the
	// title rule the second create scores 1.0 against the first and is refused.
	reviewed12 := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Review TEST-12 against its verification.md",
		"spec": duplicateSpecAstrolabe,
	}))
	reviewed15 := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Review TEST-15 against its verification.md",
		"spec": duplicateSpecAstrolabe,
	}))
	if reviewed15.Key != "TEST-2" {
		t.Fatalf("create naming TEST-15 = %q, want TEST-2", reviewed15.Key)
	}

	// The same issue reviewed twice is still a near copy, and the refusal names only the issue
	// whose title names the same key.
	body := requireDuplicateRefusal(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Review TEST-12 against its verification.md",
		"spec": duplicateSpecAstrolabe,
	}))
	if len(body.Candidates) != 1 || body.Candidates[0].Key != reviewed12.Key {
		t.Fatalf("candidates = %#v, want only %s", body.Candidates, reviewed12.Key)
	}

	// A title that names no issue is scored as before: a copy of the text with the key left out
	// of the title is still a near copy of both.
	body = requireDuplicateRefusal(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Review against its verification.md",
		"spec": duplicateSpecAstrolabe,
	}))
	if len(body.Candidates) != 2 {
		t.Fatalf("candidates = %#v, want %s and %s", body.Candidates, reviewed12.Key, reviewed15.Key)
	}
}

func TestCreateIssueDuplicateRefusesACopyWhoseTitleNamesTheCandidate(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	createDuplicateTestProject(t, handler, "TEST")

	// The candidate's title cites another issue, and the copy's title names the candidate itself,
	// as a copy whose title ends "(carries ACME-28)" names ACME-28 when ACME-28's own title cites
	// ACME-23. The two titles share no key, but the copy is about the candidate, so it is refused.
	original := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat under TEST-40",
		"spec": duplicateSpecAstrolabe,
	}))
	body := requireDuplicateRefusal(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat (carries " + original.Key + ")",
		"spec": duplicateSpecAstrolabe,
	}))
	if len(body.Candidates) != 1 || body.Candidates[0].Key != original.Key {
		t.Fatalf("candidates = %#v, want only %s", body.Candidates, original.Key)
	}
}

func TestCreateIssueDuplicateRefusesAKeyedCopyOfATitleThatNamesNoIssue(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	createDuplicateTestProject(t, handler, "TEST")

	// The rule leaves a candidate out only when both titles name a key. A copy that adds a key to
	// the title of an original whose title names none is still about the original, so it is
	// still refused.
	original := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	}))
	body := requireDuplicateRefusal(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat (see TEST-40)",
		"spec": duplicateSpecAstrolabe,
	}))
	if len(body.Candidates) != 1 || body.Candidates[0].Key != original.Key {
		t.Fatalf("candidates = %#v, want only %s", body.Candidates, original.Key)
	}
}

func TestCreateIssueDuplicateKeepsACopyThatTemplateIssuesWouldCrowdOut(t *testing.T) {
	t.Parallel()
	handler, database := newDuplicateTestHandler(t)
	createDuplicateTestProject(t, handler, "TEST")

	// Each newer title-only issue scores as high as the original. Filtering those
	// issues after the limit would leave no room for the original in the answer.
	const title = "Review TEST-12 against its verification.md before deployment"
	original := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": title,
	}))
	titles := make([]string, duplicateCandidateLimit)
	for i := range titles {
		titles[i] = fmt.Sprintf("Review TEST-%d against its verification.md before deployment", 13+i)
	}
	seedRelatedTitles(t, database, "TEST", titles)
	body := requireDuplicateRefusal(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": title,
	}))
	if len(body.Candidates) != 1 || body.Candidates[0].Key != original.Key {
		t.Fatalf("candidates = %#v, want only %s", body.Candidates, original.Key)
	}
}

func TestCreateIssueDuplicateScopesTheGateToTheProjectAndSkipsExternal(t *testing.T) {
	t.Parallel()
	handler, _ := newDuplicateTestHandler(t)
	createDuplicateTestProject(t, handler, "TEST")
	createDuplicateTestProject(t, handler, "OTHER")

	requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	}))
	other := requireAnsweredCreate(t, createIssueRequest(t, handler, map[string]any{
		"project": "OTHER", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	}))
	if other.Key != "OTHER-1" {
		t.Fatalf("cross-project issue key = %q, want OTHER-1", other.Key)
	}
	external := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"external": "owner/repo#41", "project": "TEST", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	}))
	if external.Key != "TEST-2" {
		t.Fatalf("external issue key = %q, want TEST-2", external.Key)
	}
}

func TestCreateIssueDuplicateOrdersCandidatesByScore(t *testing.T) {
	t.Parallel()
	handler, _ := newDuplicateTestHandler(t)
	createDuplicateTestProject(t, handler, "ORDER")

	// Three open issues holding progressively more of the new text's words. Each is forced in,
	// because each is a near copy of the one before it.
	whole := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "ORDER", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe, "force": true,
	}))
	half := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "ORDER", "title": "Astrolabe calibration drifts after a reseat",
		"spec":  "The astrolabe's calibration drifts whenever the gnomon is reseated.",
		"force": true,
	}))
	sliver := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "ORDER", "title": "Astrolabe calibration", "force": true,
	}))
	duplicate := createIssueRequest(t, handler, map[string]any{
		"project": "ORDER", "title": "Astrolabe calibration drifts after a reseat",
		"spec": duplicateSpecAstrolabe,
	})
	body := requireDuplicateRefusal(t, duplicate)
	keys := make([]string, 0, len(body.Candidates))
	for _, candidate := range body.Candidates {
		keys = append(keys, candidate.Key)
	}
	// Each named candidate is at or above the refusal bar; the order is by score, best first.
	if len(keys) == 0 || keys[0] != whole.Key {
		t.Fatalf("candidates = %v, want %q first", keys, whole.Key)
	}
	for index := 1; index < len(keys); index++ {
		if keys[index] == whole.Key {
			t.Fatalf("candidates = %v, want %q once and first", keys, whole.Key)
		}
	}
	rank := map[string]int{whole.Key: 0, half.Key: 1, sliver.Key: 2}
	for index := 1; index < len(keys); index++ {
		if rank[keys[index-1]] > rank[keys[index]] {
			t.Fatalf("candidates = %v, want them ordered %q, %q, %q", keys, whole.Key, half.Key, sliver.Key)
		}
	}
}

// pickRelatedTerms drops a lexeme more than a tenth of the project holds, and never fewer than
// relatedCommonFloor of its items (`commonAbove`). So in a project whose items have made the
// words of a title common, a title yields no picked term at all and there is no share to score.
//
// dispatch://INFRA-1160/artifact/verification-md's check k4 names INFRA-432 against INFRA-431 —
// two open issues with one title and no spec at all — as a pair the rule must refuse. Below
// duplicateMinTerms the gate scores nothing and asks the other question instead: does an open
// issue hold the same lexemes, title and spec alike (duplicateEqualLexemesQuery). A copy does,
// which is this case and that pair, and a title differing in one meaning word does not, which is
// TestCreateIssueDuplicateCreatesTwoTitlesThatDifferInTheirOneMeaningWord.
func TestCreateIssueDuplicateRefusesACopiedTitleWhoseWordsAreCommon(t *testing.T) {
	t.Parallel()
	handler, database := newDuplicateTestHandler(t)
	createDuplicateTestProject(t, handler, "COMMON")
	// Twelve issues holding the three words of the title below, so each word's document
	// frequency passes relatedCommonFloor and the picker drops it as a common word.
	titles := make([]string, 12)
	for i := range titles {
		titles[i] = fmt.Sprintf("Astrolabe gimbal reseat note %d", i)
	}
	seedRelatedTitles(t, database, "COMMON", titles)
	original := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "COMMON", "title": "Astrolabe gimbal reseated", "force": true,
	}))
	// The statistics as a create meets them in production: current, not ten creates behind.
	if _, err := refreshSearchTermStats(context.Background(), database.Pool, "COMMON"); err != nil {
		t.Fatalf("refresh the term statistics: %v", err)
	}

	copied := createIssueRequest(t, handler, map[string]any{
		"project": "COMMON", "title": "Astrolabe gimbal reseated",
	})

	body := requireDuplicateRefusal(t, copied)
	keys := make([]string, 0, len(body.Candidates))
	for _, candidate := range body.Candidates {
		keys = append(keys, candidate.Key)
	}
	if len(keys) == 0 || keys[0] != original.Key {
		t.Fatalf("candidates = %v, want %q first", keys, original.Key)
	}
}

// Two short titles that differ in the one word carrying their meaning are different work, and
// R2 says a text sharing only common words is created. pickRelatedTerms now fills its list back
// up to duplicateMinTerms from the words it dropped as common, so in a project of two issues the
// filled list is almost all shared words and the share the candidate holds reaches the refusal
// bar: the second issue is refused as a near copy of the first.
//
// These two titles are the seed of packages/dispatch/e2e/agent-name.e2e.ts, whose ten browser
// tests fail at this head with `POST /api/v1/issues failed: 409` on the second create.
func TestCreateIssueDuplicateCreatesTwoTitlesThatDifferInTheirOneMeaningWord(t *testing.T) {
	t.Parallel()
	handler, _ := newDuplicateTestHandler(t)
	createDuplicateTestProject(t, handler, "AGT")

	requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "AGT", "title": "Held by a running agent",
		"spec": "The running agent comments here. The stopped agent comments there.",
	}))
	requireAnsweredCreate(t, createIssueRequest(t, handler, map[string]any{
		"project": "AGT", "title": "Held by a stopped agent",
	}))
}

// A spec is stored as Dispatch renders it, not as the request wrote it: the seed parses the
// markdown and stores its rendering (docs' SeedText), which renumbers an ordered list, and
// Postgres keeps a list's numbers as lexemes. Below duplicateMinTerms the gate compares the new
// spec's lexemes with the stored row's, so it renders the new spec the same way first
// (storedMarkdown); built from the request's markdown instead, the copy of a spec written
// `1.` `1.` holds no `2` where the row it copies holds one, and the exact copy R2 refuses was
// created.
func TestCreateIssueDuplicateRefusesACopiedSpecWhoseListIsRenumbered(t *testing.T) {
	t.Parallel()
	handler, _ := newDuplicateTestHandler(t)
	createDuplicateTestProject(t, handler, "LIST")

	first := requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "LIST", "title": "Restart the scanner", "spec": "1. Restart\n1. Check\n",
	}))
	// The copy as the first create wrote it, the numbering the renderer changes.
	copied := requireDuplicateRefusal(t, createIssueRequest(t, handler, map[string]any{
		"project": "LIST", "title": "Restart the scanner", "spec": "1. Restart\n1. Check\n",
	}))
	if len(copied.Candidates) != 1 || copied.Candidates[0].Key != first.Key {
		t.Fatalf("candidates for the copy = %#v, want %q alone", copied.Candidates, first.Key)
	}
	// The same copy written with the numbers the renderer gives it: the other ordering of the
	// one spec, and the same near copy.
	renumbered := requireDuplicateRefusal(t, createIssueRequest(t, handler, map[string]any{
		"project": "LIST", "title": "Restart the scanner", "spec": "1. Restart\n2. Check\n",
	}))
	if len(renumbered.Candidates) != 1 || renumbered.Candidates[0].Key != first.Key {
		t.Fatalf("candidates for the renumbered copy = %#v, want %q alone", renumbered.Candidates, first.Key)
	}
}

// gateBoundStandIn reports the gate's context and lets only that context end the read.
type gateBoundStandIn struct {
	began chan context.Context
}

func (s gateBoundStandIn) read(ctx context.Context) error {
	s.began <- ctx
	<-ctx.Done()
	return ctx.Err()
}

// The gate's bound, production's duplicateGateTimeout, is what ends a read that does not answer.
// A read held until its context ends (gateBoundStandIn) is ended by that bound: the create of an
// exact copy of an open issue goes in rather than being refused, is told that no near-copy check
// was made in that time, and the server logs the bound it ran out of. The test moves the
// server's clock once the read has begun and the production bound is armed.
func TestCreateIssueGoesInUncheckedWhenTheGateRunsPastItsBound(t *testing.T) {
	// Not parallel: it swaps the default logger (captureLogs, logtest.SetDefault).
	fake := clocktest.New(fakeClockEpoch)
	handler, _, _, served := newRegisteredTestServer(t, testServerOptions{clock: fake})
	createDuplicateTestProject(t, handler, "BOUND")
	const title = "Astrolabe calibration drifts after a reseat"
	requireCreatedIssue(t, createIssueRequest(t, handler, map[string]any{
		"project": "BOUND", "title": title, "spec": duplicateSpecAstrolabe,
	}))
	standIn := gateBoundStandIn{began: make(chan context.Context, 1)}
	served.beforeDuplicateRead = standIn.read
	logs := captureLogs(t)

	bound := fake.Now().Add(duplicateGateTimeout)
	answered := createIssueOnTheSide(t, handler, map[string]any{
		"project": "BOUND", "title": title, "spec": duplicateSpecAstrolabe,
	})
	gateCtx := testwait.Receive(t, "the gate's read to begin", standIn.began)
	// A fake deadline context reports its parent's deadline. Read the actual arm on the
	// fake, which has held the request's start moment since before the create began.
	fake.AwaitArmedAt(t, "the gate's production bound", bound)
	if err := gateCtx.Err(); err != nil {
		t.Fatalf("the gate's read ended before its bound: %v", err)
	}
	fake.Set(bound)
	response := testwait.Receive(t, "the create's answer after the gate's bound", answered)
	created := requireCreatedIssue(t, response)
	if ended := gateCtx.Err(); !errors.Is(ended, context.DeadlineExceeded) {
		t.Fatalf("the gate's read ended with %v, want its bound's %v", ended, context.DeadlineExceeded)
	}
	if check, want := createdSuggestions(t, response).NearCopyCheck, nearCopyCheckNotMade(duplicateGateTimeout); check != want {
		t.Fatalf("near_copy_check = %q, want %q", check, want)
	}
	warned := false
	for _, line := range strings.Split(logs.String(), "\n") {
		warned = warned || strings.Contains(line, "level=WARN") &&
			strings.Contains(line, `msg="dispatch: the near-copy check did not answer within its bound"`) &&
			strings.Contains(line, "project=BOUND") && strings.Contains(line, "bound="+duplicateGateTimeout.String())
	}
	if !warned {
		t.Fatalf("no WARN line names the near-copy check's bound %s:\n%s", duplicateGateTimeout, logs.String())
	}
	if _, ok := rawCreatedPayload(t, handler, created.Key)["forced"]; ok {
		t.Fatalf("an unforced create the gate could not check carries a forced record")
	}
}

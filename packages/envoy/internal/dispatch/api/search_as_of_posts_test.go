// search_as_of_posts_test.go holds a meaning search at a past time to reading each item, and the
// issue and the document it belongs to, as they stood at the cut, whether they changed after the
// cut or not: the answer is the shadow's either way.
// It holds each arm to counting against its limit only the windows its test keeps
// (searchAsOfWindows).
package api

import (
	"cmp"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
)

// cutItem is one item of TestAMeaningSearchAtACutReadsEachItemAsItStoodThen: its name in the
// test's messages, its kind and id, a word only its text at the cut holds, the issue it belongs to
// ("" for a project document and its comments) and the document a document's comment is on, and
// what a search at the cut answers of it: whether the meaning search keeps its window (kept),
// whether the same search narrowed by the test's updated_since keeps it (since), and, for a
// comment or a message, the edit time it had at the cut (edited, nil for none). The rest say what
// the fixture does with it: a comment on the project document (onDocument), the document renamed
// after the cut, which those comments are on (renamed), a post deleted after the cut (deleted), a
// post an edit after the cut leaves its text (sameText), and a post whose text an edit or an
// answer after the cut changes (changedText).
type cutItem struct {
	name, kind, id, word string
	issue, document      string
	kept, since          bool
	edited               *time.Time

	onDocument, renamed            bool
	deleted, sameText, changedText bool
}

// windowKind is the kind of embeddings the item's windows are (searchMeaningArmKinds).
func (item cutItem) windowKind() string {
	return searchMeaningArmKinds[item.kind]
}

// owner is the owner key of the item's windows: an issue's key, a document's id, and a post's
// `<kind>/<id>` (refs.ItemKind.WindowOwnerKey).
func (item cutItem) owner() string {
	if item.kind == "issue" || item.kind == "document" {
		return item.id
	}
	return refs.ItemKind(item.kind).WindowOwnerKey(item.id)
}

// TestAMeaningSearchAtACutReadsEachItemAsItStoodThen writes, in one project, three issues, three
// project documents and a document of an issue, and comments, messages and asks, and changes some
// of them after the cut in each way the shadows tell apart.
//
//   - The posts: of each kind, one that does not change, one edited between the test's
//     updated_since and the cut, and, after the cut, one whose text an edit changes, one an edit
//     leaves its text (which moves its edit time alone), and a comment and a message deleted, a
//     comment thread resolved, and an ask answered and one resolved. One comment, one message and
//     one ask are on an issue that does not change, and two comments are on a project document.
//   - The issues: the one most posts are on is retitled and moved to backlog after the cut, one
//     does not change, and one is moved to backlog after the cut and keeps its title.
//   - The documents: of the project's, one does not change, one is renamed after the cut (the one
//     the two comments are on), and one is given a new version after the cut; the issue's
//     document, which does not change, is a document of the issue retitled after the cut.
//
// Every window is embedded before the cut. A meaning search at the cut keeps each window whose
// item at the cut passes the arm's test - a post whose text at the cut is its present text, an
// issue whose title and spec at the cut are its present ones, a document whose newest version at
// the cut is its present newest - and drops each other. Each kept hit carries what it had at the
// cut: the title and the status of its issue then, or the name of its document then; its author;
// its text at the cut in the snippet; and, for a comment or a message, its edit time at the cut.
// The same search narrowed by updated_since keeps the posts written at or after that time as of
// the cut alone, and so not the ones whose only edit after the cut kept their text; narrowed to
// the status every issue had at the cut, it keeps every kept item of an issue, and to the status
// two of them took after the cut, none; narrowed to the author, it keeps every kept item, and to
// another author none. A read of a present row in place of a shadow's, for an item or an issue
// that changed after the cut, answers otherwise in at least one of these: the edit time, for a
// comment or a message an edit after the cut left its text, and updated_since, for such a post or
// ask; the title and the status of the issue, and the two status filters, for the hits of the
// issue moved to backlog after the cut and of the posts and the document of the one retitled; and
// the name, for the document renamed after the cut and its comments. A document arm that took the
// present newest version for a document versioned after the cut keeps that document, which the
// test drops. Each search runs naming the project, so the walk reads its windows alone
// (searchAsOfMeaningScopedQuery, with the fill recorded done), and naming none
// (searchAsOfMeaningQuery).
func TestAMeaningSearchAtACutReadsEachItemAsItStoodThen(t *testing.T) {
	t.Parallel()
	const project, title = "ASPT", "Chart the reef passages"
	w := newSearchAtCutWorld(t, project, title, "The chart's notes.")
	other := asOfIssue(t, w.handler, map[string]any{"project": project, "title": "Sound the outer bar", "spec": "The sounding notes."})
	restated := asOfIssue(t, w.handler, map[string]any{"project": project, "title": "Buoy the narrow channel", "spec": "The buoyage notes."})
	titles := map[string]string{w.issue: title, other.Key: other.Title, restated.Key: restated.Title}
	text := func(word string) string { return "The " + word + " is charted on the reef." }
	question := func(word string) string { return "Do we chart the " + word + "?" }
	names := map[string]string{}
	document := func(owner, name, word string) string {
		made := asOfUpload(t, w.handler, owner, name, "# Notes\n\n"+text(word)+"\n")
		names[made.ID] = made.Name
		return made.ID
	}
	items := []*cutItem{
		{name: "the issue retitled after the cut", kind: "issue", id: w.issue, word: "passages"},
		{name: "the issue that does not change", kind: "issue", id: other.Key, word: "outer", kept: true},
		{name: "the issue whose status changed after the cut", kind: "issue", id: restated.Key, word: "narrow", kept: true},
		{name: "the document that does not change", kind: "document", word: "soundingline", kept: true},
		{name: "the document renamed after the cut", kind: "document", word: "pilotline", kept: true, renamed: true},
		{name: "the document versioned after the cut", kind: "document", word: "tideline"},
		{name: "the document of the issue retitled after the cut", kind: "document", word: "beaconline", issue: w.issue, kept: true},
		{name: "the comment that does not change", kind: "comment", word: "lagoonward", kept: true},
		{name: "the comment edited before the cut", kind: "comment", word: "atollside", kept: true, since: true},
		{name: "the comment edited after the cut", kind: "comment", word: "breakerline", changedText: true},
		{name: "the comment deleted after the cut", kind: "comment", word: "coralhead", deleted: true},
		{name: "the comment resolved after the cut", kind: "comment", word: "driftwood", kept: true},
		{name: "the comment edited after the cut to the same text", kind: "comment", word: "eddyline", kept: true, sameText: true},
		{name: "the comment on the issue that does not change", kind: "comment", word: "foreshore", issue: other.Key, kept: true},
		{name: "the document's comment that does not change", kind: "comment", word: "fathomline", kept: true, onDocument: true},
		{name: "the document's comment resolved after the cut", kind: "comment", word: "gullyside", kept: true, onDocument: true},
		{name: "the message that does not change", kind: "message", word: "harbourmouth", kept: true},
		{name: "the message edited before the cut", kind: "message", word: "inletward", kept: true, since: true},
		{name: "the message edited after the cut", kind: "message", word: "jettyside", changedText: true},
		{name: "the message deleted after the cut", kind: "message", word: "kelpbed", deleted: true},
		{name: "the message edited after the cut to the same text", kind: "message", word: "leewardly", kept: true, sameText: true},
		{name: "the message on the issue that does not change", kind: "message", word: "headland", issue: other.Key, kept: true},
		{name: "the ask that does not change", kind: "ask", word: "moorings", kept: true},
		{name: "the ask edited before the cut", kind: "ask", word: "narrowsway", kept: true, since: true},
		{name: "the ask edited after the cut", kind: "ask", word: "outcropping", changedText: true},
		{name: "the ask answered after the cut", kind: "ask", word: "passageway", changedText: true},
		{name: "the ask resolved after the cut", kind: "ask", word: "quayside", kept: true},
		{name: "the ask edited after the cut to the same wording", kind: "ask", word: "reefward", kept: true, sameText: true},
		{name: "the ask on the issue that does not change", kind: "ask", word: "shoalwater", issue: other.Key, kept: true},
	}
	named := map[string]*cutItem{}
	var handbook string
	for _, item := range items {
		named[item.name] = item
		if item.kind != "issue" && item.kind != "document" && item.issue == "" && !item.onDocument {
			item.issue = w.issue
		}
		if item.kind == "issue" {
			item.issue = item.id
		}
		switch {
		case item.kind == "issue":
		case item.kind == "document":
			owner := "/api/v1/projects/" + project
			if item.issue != "" {
				owner = "/api/v1/issues/" + item.issue
			}
			item.id = document(owner, item.word+".md", item.word)
			if item.renamed {
				handbook = item.id
			}
		case item.kind == "ask":
			item.id = createSearchAsk(t, w.handler, item.issue, question(item.word), "Yes", "No")
		case item.kind == "message":
			item.id = decodeBody[model.Message](t, asOfWrite(t, w.handler, http.MethodPost, "/api/v1/issues/"+item.issue+"/messages",
				map[string]any{"body": text(item.word)}, "alice")).ID
		case item.onDocument:
			item.document = handbook
			item.id = decodeBody[model.Comment](t, asOfWrite(t, w.handler, http.MethodPost, "/api/v1/artifacts/"+handbook+"/comments",
				map[string]any{"body": text(item.word)}, "alice")).ID
		default:
			item.id = decodeBody[model.Comment](t, asOfWrite(t, w.handler, http.MethodPost, "/api/v1/issues/"+item.issue+"/comments",
				map[string]any{"body": text(item.word)}, "alice")).ID
		}
	}
	// embed maps every window each item holds to a vector of its own, above searchMeaningFloor, and
	// embeds them. The documents' windows are written by the block-index tick (windowOwedOwners).
	embed := func() {
		w.settle(t)
		windowOwedOwners(t, w.served.deps)
		for index, item := range items {
			embedWindowsAs(t, w.database, w.embedder, item.windowKind(), item.owner(), angledVector(0.9-0.01*float64(index), index+2))
		}
		processAllPending(t, w.database, w.embedder)
	}
	embed()
	since := databaseCut(t, w.database)
	awaitDatabasePast(t, w.database, since.Time())

	// The edits between updated_since and the cut, each of a word of its own, and the windows of
	// their new text, embedded before the cut as the text it had then.
	for _, name := range []string{"the comment edited before the cut", "the message edited before the cut", "the ask edited before the cut"} {
		item := named[name]
		item.word += "cove"
		switch item.kind {
		case "comment":
			w.edit(t, "/api/v1/comments/"+item.id, text(item.word))
		case "message":
			w.edit(t, "/api/v1/messages/"+item.id, text(item.word))
		case "ask":
			asOfWrite(t, w.handler, http.MethodPatch, "/api/v1/asks/"+item.id, map[string]any{"question": question(item.word)}, "alice")
		}
	}
	embed()
	cut := w.cut(t)
	for _, item := range items {
		if item.kind != "comment" && item.kind != "message" {
			continue
		}
		if err := w.database.Pool.QueryRow(t.Context(), `select edited_at from `+item.kind+`s where id = $1`, item.id).Scan(&item.edited); err != nil {
			t.Fatalf("read the edit time of %s at the cut: %v", item.name, err)
		}
	}
	awaitDatabasePast(t, w.database, cut.Time())

	// After the cut.
	asOfWrite(t, w.handler, http.MethodPatch, "/api/v1/issues/"+w.issue, map[string]any{"title": "Chart the outer passages", "status": "backlog"}, "alice")
	asOfWrite(t, w.handler, http.MethodPatch, "/api/v1/issues/"+restated.Key, map[string]any{"status": "backlog"}, "alice")
	asOfWrite(t, w.handler, http.MethodPatch, "/api/v1/artifacts/"+handbook, map[string]any{"name": "harbour.md"}, "alice")
	asOfUpload(t, w.handler, "/api/v1/projects/"+project, names[named["the document versioned after the cut"].id], "# Notes\n\nThe tides are charted again.\n")
	w.edit(t, "/api/v1/comments/"+named["the comment edited after the cut"].id, text("seawall"))
	asOfWrite(t, w.handler, http.MethodDelete, "/api/v1/comments/"+named["the comment deleted after the cut"].id, nil, "alice")
	for _, name := range []string{"the comment resolved after the cut", "the document's comment resolved after the cut"} {
		asOfWrite(t, w.handler, http.MethodPost, "/api/v1/comments/"+named[name].id+"/resolve", nil, "alice")
	}
	w.edit(t, "/api/v1/comments/"+named["the comment edited after the cut to the same text"].id, text("eddyline"))
	w.edit(t, "/api/v1/messages/"+named["the message edited after the cut"].id, text("seawall"))
	asOfWrite(t, w.handler, http.MethodDelete, "/api/v1/messages/"+named["the message deleted after the cut"].id, nil, "alice")
	w.edit(t, "/api/v1/messages/"+named["the message edited after the cut to the same text"].id, text("leewardly"))
	asOfWrite(t, w.handler, http.MethodPatch, "/api/v1/asks/"+named["the ask edited after the cut"].id,
		map[string]any{"question": question("seawall")}, "alice")
	answerSearchAsk(t, w.handler, named["the ask answered after the cut"].id, map[string]any{"text": "Chart it at slack water."})
	asOfWrite(t, w.handler, http.MethodPost, "/api/v1/asks/"+named["the ask resolved after the cut"].id+"/resolve",
		map[string]any{"kind": "resolved", "reason": "Charted by the survey."}, "alice")
	asOfWrite(t, w.handler, http.MethodPatch, "/api/v1/asks/"+named["the ask edited after the cut to the same wording"].id,
		map[string]any{"question": question("reefward")}, "alice")
	w.settle(t)
	recordEmbeddingProjectKeyFill(t, w.database, true)
	w.fill(t, cut)

	// The fixture's own claims: every item but a deleted post has a window embedded at or before
	// the cut, so the test of its window is what keeps it or drops it; each edit after the cut
	// that keeps the text moved the post's edit time; and each post whose text an edit or an answer
	// changed after the cut has a newest version in the keyword table that holds its present text,
	// as its version at the cut does not. So such a post is dropped only by a test that takes its
	// version at the cut (searchAsOfVersionThen), and a test that took its newest version would keep
	// it.
	for _, item := range items {
		var embedded, editedAfter, newestIsPresent, thenIsPresent bool
		if err := w.database.Pool.QueryRow(t.Context(), `
			with present as (
			  select case $5
			           when 'comment' then (select body from comments where id::text = $3)
			           when 'message' then (select body from messages where id::text = $3)
			           when 'ask' then (select question || ' ' || ask_search_suffix(options, answer) from asks where id::text = $3)
			         end as body)
			select coalesce(bool_or(e.embedded_at <= $2), false),
			       coalesce((select edited_at > $2 from comments where id::text = $3), false)
			        or coalesce((select edited_at > $2 from messages where id::text = $3), false)
			        or coalesce((select edited_at > $2 from asks where id::text = $3), false),
			       coalesce((select n.body = present.body from search_text_versions n, present
			         where n.kind = $5 and n.id = $3 order by n.event_seq desc limit 1), false),
			       coalesce((select n.body = present.body from search_text_versions n, present
			         where n.kind = $5 and n.id = $3 and n.started_at <= $2 order by n.event_seq desc limit 1), true)
			  from embeddings e where e.kind = $4 and split_part(e.id, '#', 1) = $1`,
			item.owner(), cut.Time(), item.id, item.windowKind(), item.kind).Scan(&embedded, &editedAfter, &newestIsPresent, &thenIsPresent); err != nil {
			t.Fatalf("read the windows and the versions of %s: %v", item.name, err)
		}
		if !embedded && !item.deleted {
			t.Fatalf("%s has no window embedded at or before the cut: the fixture no longer gives the arm a window to test", item.name)
		}
		if item.sameText && !editedAfter {
			t.Fatalf("%s was not edited after the cut: its edit time is the case this test reads", item.name)
		}
		if item.changedText && (!newestIsPresent || thenIsPresent) {
			t.Fatalf("%s: its newest version holds its present text: %v, its version at the cut does: %v; want true and false",
				item.name, newestIsPresent, thenIsPresent)
		}
	}

	for _, scope := range []struct {
		name  string
		query url.Values
	}{
		{"naming the project", url.Values{"project": {project}}},
		{"naming no project", url.Values{}},
	} {
		t.Run(scope.name, func(t *testing.T) {
			search := func(more url.Values) searchAnswer {
				query := meaning(searchAtCutQuery)
				query.Set("limit", "50")
				maps.Copy(query, scope.query)
				maps.Copy(query, more)
				at := w.searchAt(t, query, cut)
				if at.Degraded != "" {
					t.Fatalf("the search at the cut for %s is degraded (%s): its meaning arms did not run", query.Encode(), at.Degraded)
				}
				return at
			}
			at := search(nil)
			for _, item := range items {
				hit := at.hit(item.kind, item.id)
				if (hit != nil) != item.kept {
					t.Errorf("the meaning search at the cut finds %s: %t, want %t", item.name, hit != nil, item.kept)
				}
				if hit == nil {
					continue
				}
				if !strings.Contains(hit.Snippet, item.word) {
					t.Errorf("%s at the cut has the snippet %q, which does not hold %q, a word of its text at the cut", item.name, hit.Snippet, item.word)
				}
				if item.issue == "" {
					document := cmp.Or(item.document, item.id)
					if hit.Owner.Kind != "document" || hit.Owner.ArtifactID != document || hit.Owner.Name != names[document] {
						t.Errorf("%s at the cut has the owner %+v, want the document %s with its name at the cut, %q", item.name, hit.Owner, document, names[document])
					}
				} else if hit.Owner.Kind != "issue" || hit.Owner.Key != item.issue || hit.Owner.Title != titles[item.issue] || hit.Owner.Status != model.IssueStatusTriage {
					t.Errorf("%s at the cut has the owner %+v, want the issue %s with its title and status at the cut, %q and %s",
						item.name, hit.Owner, item.issue, titles[item.issue], model.IssueStatusTriage)
				}
				if item.kind != "comment" && item.kind != "message" {
					continue
				}
				if hit.Author == nil || hit.Author.ID != "alice" {
					t.Errorf("%s at the cut has the author %+v, want alice", item.name, hit.Author)
				}
				if !sameInstant(hit.EditedAt, item.edited) {
					t.Errorf("%s at the cut has the edit time %v, want %v, its edit time at the cut", item.name, hit.EditedAt, item.edited)
				}
			}
			for _, narrowed := range []struct {
				name  string
				query url.Values
				finds func(*cutItem) bool
			}{
				{"updated_since " + since.String(), url.Values{"updated_since": {since.Time().Format(time.RFC3339Nano)}},
					func(item *cutItem) bool { return item.since }},
				{"the status every issue had at the cut", url.Values{"status": {model.IssueStatusTriage}},
					func(item *cutItem) bool { return item.kept && item.issue != "" }},
				{"the status two issues took after the cut", url.Values{"status": {"backlog"}},
					func(*cutItem) bool { return false }},
				{"alice's items", url.Values{"author": {"alice"}}, func(item *cutItem) bool { return item.kept }},
				{"bob's items", url.Values{"author": {"bob"}}, func(*cutItem) bool { return false }},
			} {
				answer := search(narrowed.query)
				for _, item := range items {
					if found, want := answer.hit(item.kind, item.id) != nil, narrowed.finds(item); found != want {
						t.Errorf("the meaning search at the cut narrowed to %s finds %s: %t, want %t", narrowed.name, item.name, found, want)
					}
				}
			}
		})
	}
}

// TestAMeaningSearchAtACutCountsOnlyTheWindowsItsTestKeeps holds each arm's limit at a cut to
// counting the windows its test keeps (searchAsOfWindows): more windows than the comment arm takes
// (searchWindowCandidates and one), every one nearer to the query than the project's own comments
// and every one failing the arm's test, since no comment stands behind it (crowdCommentWindows),
// are walked past, and the comments behind them are found. A limit that counted each window the
// walk hands up, before its test, would spend itself on the crowd and find none of them. The
// search runs naming the project, so the walk reads the crowd among the project's own windows, and
// naming none.
func TestAMeaningSearchAtACutCountsOnlyTheWindowsItsTestKeeps(t *testing.T) {
	t.Parallel()
	const project = "ASCR"
	w := newSearchAtCutWorld(t, project, "Moor the lighters", "The mooring notes.")
	own := []string{w.comment(t, "The lighter moors at the north quay."), w.comment(t, "The lighter moors at the south quay.")}
	for index, id := range own {
		w.embedPost(t, "comment", id, angledVector(0.5, 2+index))
	}
	crowdCommentWindows(t, w.database, w.embedder, project, searchWindowCandidates+1, angledVector(0.9, 1))
	processAllPending(t, w.database, w.embedder)
	recordEmbeddingProjectKeyFill(t, w.database, true)
	cut := w.cut(t)
	w.fill(t, cut)
	for _, scope := range []url.Values{{"project": {project}}, {}} {
		query := meaning(searchAtCutQuery)
		maps.Copy(query, scope)
		at := w.searchAt(t, query, cut)
		if at.Degraded != "" {
			t.Fatalf("the search at the cut for %s is degraded (%s): its meaning arms did not run", query.Encode(), at.Degraded)
		}
		for _, id := range own {
			if at.hit("comment", id) == nil {
				t.Errorf("the search at the cut for %s misses the comment %s past %d nearer windows its test refuses: %+v",
					query.Encode(), id, searchWindowCandidates+1, at.Results)
			}
		}
	}
}

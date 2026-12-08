package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// TestAPriorityListAnswersAsTheMergeBaseAnswers checks that the optimized listing gives the
// same bytes as the merge base's text. Over the corpus of production's counts (seedListCorpus),
// with component attachments of every kind (attachListCorpusComponents), each request below is
// made of the server, and the listing statement it sends is run again with the same arguments
// twice: in main's text of the same statement at 8d354c25, the commit this change is built on
// (mainListingText, frozen in testdata letter for letter, so no part of this change is on both
// sides), on a connection that plans each run for its arguments, and in its own text on one
// generic plan. The answer the server wrote, and the generic plan's answer encoded as the server
// encodes it, must each be the bytes of main's answer. Both fills are done, so a request that
// names an `advances` key sends the resolved text, which reads each row's repository, priority
// and component owner from issue_resolved (listingResolved).
//
// The requests are the `advances` filter in every form the route takes (one id, two, none, any, a
// keyword beside an id, the id of a priority that is gone and one no priority carries) and every
// filter the existing listIssues tests drive, each alone and beside it, unpaged and on two pages,
// and a page past the end. A comparison of two empty answers proves nothing, so each request
// whose filter can match must answer an issue in main's text, and the counts the corpus was built
// to must hold there: listCorpusLargest issues under the largest priority, listCorpusLargestOpen
// of them open, listCorpusAdvancing under any and the rest under none.
//
// /api/v2's texts are written over its own filters, which main's frozen texts do not cover, so
// its requests' stored and resolved texts are held to its walking text on the same arguments
// instead. Last, an issue parentDepthCap+1 links below an issue that states the same priority is
// added to the corpus (seedOriginPastTheCap), which `own=true` must keep as main's text does, and a
// chain of parentDepthCap+2 issues whose root alone holds a priority, a repository and a component
// attachment (seedValuesPastTheCap), whose issue parentDepthCap links below the root takes all
// three from it and whose issue one link deeper takes none, as main's walk answers.
func TestAPriorityListAnswersAsTheMergeBaseAnswers(t *testing.T) {
	t.Parallel()
	listAnswersAsTheMergeBaseAnswers(t, listingResolved)
}

// TestAPriorityListAnswersAsTheMergeBaseAnswersBeforeTheResolvedFill is the same comparison over a
// deployment whose fill of priority_members has recorded itself done and whose fill of
// issue_resolved has not, so a request that names an `advances` key sends the stored text, which
// takes the membership from priority_members and walks each row's chain for its other values: the
// listing must answer the same bytes on either side of the second fill.
func TestAPriorityListAnswersAsTheMergeBaseAnswersBeforeTheResolvedFill(t *testing.T) {
	t.Parallel()
	listAnswersAsTheMergeBaseAnswers(t, listingStored)
}

// TestAPriorityListAnswersAsTheMergeBaseAnswersBeforeTheFill is the same comparison over a
// deployment whose fills have not recorded themselves done, so the server sends the walking texts:
// the listing must answer the same bytes on either side of the fills.
func TestAPriorityListAnswersAsTheMergeBaseAnswersBeforeTheFill(t *testing.T) {
	t.Parallel()
	listAnswersAsTheMergeBaseAnswers(t, listingWalk)
}

// listAnswersAsTheMergeBaseAnswers is the comparison of all three, with the fills' records written
// before the server's first read as a deployment's stand where a request that names an `advances`
// key sends source's texts (server.listingSource): neither fill done for the walking texts,
// priority_members' alone for the stored ones, and both for the resolved ones. It holds the
// statement the server sends to a text only for the requests it checks explicitly: of those that
// name an `advances` key, to source's text, and of those that name none, to the walking text at
// every state of the fills. The comparison loop's requests take whichever of the texts the server
// sends, and are held to the answer of main's text on it (compareWithMergeBase).
func listAnswersAsTheMergeBaseAnswers(t *testing.T, source issueListingSource) {
	t.Helper()
	corpus := seedListCorpus(t)
	ctx := context.Background()
	membersDone, resolvedDone := source != listingWalk, source == listingResolved
	if _, err := corpus.database.Pool.Exec(ctx, `update priority_members_fill set done = $1`, membersDone); err != nil {
		t.Fatalf("write the fill of priority_members done = %t: %v", membersDone, err)
	}
	if _, err := corpus.database.Pool.Exec(ctx, `update issue_resolved_fill set done = $1`, resolvedDone); err != nil {
		t.Fatalf("write the fill of issue_resolved done = %t: %v", resolvedDone, err)
	}
	attachListCorpusComponents(t, corpus)
	t.Log(corpus.String())
	trace := &speedTrace{}
	handler, _, _, served := newRegisteredTestServer(t, testServerOptions{store: corpus.database, tracer: trace, identity: headerIdentity(corpus.database)})
	if got := served.priorityMembersFilled(ctx); got != membersDone {
		t.Fatalf("the server reads the fill of priority_members done = %t, want %t", got, membersDone)
	}
	if got := served.issueResolvedFilled(ctx); got != resolvedDone {
		t.Fatalf("the server reads the fill of issue_resolved done = %t, want %t", got, resolvedDone)
	}
	wantPagedTextV2 := listingTextsV2.selectText(false, true, source)
	for _, check := range []struct {
		target string
		source issueListingSource
		text   string
	}{
		{"/api/v1/issues?advances=" + corpus.priorities[0], source, listingTextsV1.selectText(false, false, source)},
		{"/api/v1/issues?advances=" + corpus.priorities[0] + "&limit=50", source, listingTextsV1.selectText(false, true, source)},
		// A request that names no `advances` key, `own=true` alone among them, filters nothing by
		// the membership, so it sends the walking text at every state of the fills.
		{"/api/v1/issues?limit=50", listingWalk, listingTextsV1.selectText(false, true, listingWalk)},
		{"/api/v1/issues?own=true&limit=50", listingWalk, listingTextsV1.selectText(false, true, listingWalk)},
	} {
		if _, sent := listingRequest(t, handler, trace, check.target); sent.sql != check.text {
			t.Fatalf("%s sent a statement that is not the text of source %d it must send where a request that names an `advances` key sends source %d's", check.target, check.source, source)
		}
	}
	mergeBase := &server{deps: Deps{Store: planCacheStore(t, corpus.database, "force_custom_plan", 4)}}
	generic := &server{deps: Deps{Store: planCacheStore(t, corpus.database, "force_generic_plan", 4)}}

	largest, second, third := corpus.priorities[0], corpus.priorities[1], corpus.priorities[2]
	moment := func(place int) string {
		return url.QueryEscape(corpus.start.Add(time.Duration(place) * time.Minute).Format(time.RFC3339))
	}
	for _, filter := range []struct {
		query string
		// total is the count the merge base's answer must carry, 0 for any count above none, and
		// empty marks a filter that matches no issue.
		total int
		empty bool
	}{
		{query: ""},
		{query: "project=PRD02"},
		{query: "status=in_progress"},
		{query: "status=todo&status=backlog"},
		{query: "parent=" + corpus.parents[0]},
		{query: "parent=" + corpus.parents[1]},
		{query: "updated_since=" + moment(listCorpusIssues/2)},
		{query: "label=alpha"},
		{query: "label=alpha&label=beta"},
		{query: "open=true"},
		{query: "priority=1"},
		{query: "priority=none"},
		{query: "priority=0&priority=none"},
		{query: "closed_since=" + moment(listCorpusIssues/3) + "&closed_before=" + moment(2*listCorpusIssues/3)},
		{query: "advances=" + largest, total: listCorpusLargest},
		{query: "advances=" + largest + "&open=true", total: listCorpusLargestOpen},
		{query: "advances=" + largest + "&advances=" + second},
		{query: "advances=none", total: listCorpusIssues - listCorpusAdvancing},
		{query: "advances=any", total: listCorpusAdvancing},
		{query: "advances=none&advances=" + third},
		{query: "advances=any&advances=" + third, total: listCorpusAdvancing},
		{query: "advances=none&advances=any", total: listCorpusIssues},
		{query: "advances=" + corpus.gone, empty: true},
		{query: "advances=no-such-priority", empty: true},
		{query: "advances=" + largest + "&open=true&status=in_progress"},
		{query: "advances=none&project=PRD03"},
		{query: "advances=any&label=alpha&priority=2"},
		{query: "advances=" + largest + "&parent=" + corpus.parents[0]},
		{query: "advances=none&parent=" + corpus.parents[1]},
		{query: "advances=" + largest + "&updated_since=" + moment(listCorpusIssues/2)},
		{query: "advances=any&closed_since=" + moment(listCorpusIssues/3) + "&closed_before=" + moment(2*listCorpusIssues/3)},
		{query: "pinned=true"},
		{query: "pinned=true&advances=" + largest},
		{query: "pinned=true&advances=none"},
		{query: "moved=true&status=backlog&advances=" + largest},
		{query: "advances=" + largest + "&own=true"},
		{query: "advances=any&own=true"},
		{query: "advances=none&own=true", empty: true},
		{query: "advances=any&own=true&status=backlog&status=icebox&moved=true"},
	} {
		for _, paging := range []string{"", "limit=50", "limit=50&offset=100"} {
			if filter.query == "" && paging == "" {
				// Every issue resolved, three times over, proves nothing the paged reads do not.
				continue
			}
			target := "/api/v1/issues?" + strings.Trim(filter.query+"&"+paging, "&")
			want, _ := compareWithMergeBase(t, handler, trace, mergeBase, generic, target)
			switch {
			case filter.empty && want.total != 0:
				t.Errorf("%s answers %d issues in the merge base's text, want none", target, want.total)
			case !filter.empty && want.total == 0:
				t.Errorf("%s answers no issue in the merge base's text, so its comparison proves nothing", target)
			case filter.total != 0 && want.total != filter.total:
				t.Errorf("%s answers %d issues in the merge base's text, want the corpus's %d", target, want.total, filter.total)
			}
		}
	}
	if want, _ := compareWithMergeBase(t, handler, trace, mergeBase, generic,
		fmt.Sprintf("/api/v1/issues?advances=%s&limit=50&offset=%d", largest, listCorpusLargest+2)); want.total != listCorpusLargest || len(want.keys) != 0 {
		t.Errorf("a page past the end answers %d issues of %d in the merge base's text, want none of %d", len(want.keys), want.total, listCorpusLargest)
	}

	for _, target := range []string{
		"/api/v2/issues?advances=" + largest + "&limit=50",
		"/api/v2/issues?advances=" + largest + "&own=true&limit=50",
		"/api/v2/issues?advances=none&limit=50&offset=100",
	} {
		_, sent := listingRequest(t, handler, trace, target)
		if sent.sql != wantPagedTextV2 {
			t.Fatalf("%s sent a statement that is not the /api/v2 text of source %d it must send", target, source)
		}
		page := &issuePage{}
		walked := listStatementAnswer(t, mergeBase, listingTextsV2.walk.paged, sent.arguments, page)
		if walked.total == 0 {
			t.Errorf("%s answers no issue in the walking text, so its comparison proves nothing", target)
		}
		for _, text := range []struct{ name, sql string }{
			{"stored", listingTextsV2.stored.paged},
			{"resolved", listingTextsV2.resolved.paged},
		} {
			holdToAnswer(t, target, "the "+text.name+" text's answer", "the walking text's",
				listStatementAnswer(t, mergeBase, text.sql, sent.arguments, page), walked)
			holdToAnswer(t, target, "the "+text.name+" text's answer under the generic plan", "the walking text's",
				listStatementAnswer(t, generic, text.sql, sent.arguments, page), walked)
		}
	}

	deepest, parent := seedOriginPastTheCap(t, corpus, third)
	for _, target := range []string{
		"/api/v1/issues?advances=" + third + "&own=true&parent=" + parent,
		"/api/v1/issues?advances=any&own=true&parent=" + parent + "&limit=50",
	} {
		if want, _ := compareWithMergeBase(t, handler, trace, mergeBase, generic, target); !slices.Equal(want.keys, []string{deepest}) {
			t.Errorf("%s answers %v in the merge base's text, want %s, which originates %s %d links below its root", target, want.keys, deepest, third, parentDepthCap+1)
		}
	}

	chain := seedValuesPastTheCap(t, corpus, second)
	for _, paging := range []string{"", "&limit=50"} {
		target := "/api/v1/issues?advances=any&advances=none&project=" + valuesPastTheCapProject + paging
		want, _ := compareWithMergeBase(t, handler, trace, mergeBase, generic, target)
		if len(want.keys) != len(chain) {
			t.Fatalf("%s answers %d issues in the merge base's text, want the chain's %d", target, len(want.keys), len(chain))
		}
		var issues []model.IssueSummary
		if paging == "" {
			if err := json.Unmarshal(want.body, &issues); err != nil {
				t.Fatalf("decode %s: %v", target, err)
			}
		} else {
			var page model.IssueSummaryPage
			if err := json.Unmarshal(want.body, &page); err != nil {
				t.Fatalf("decode %s: %v", target, err)
			}
			issues = page.Issues
		}
		holdValuesPastTheCap(t, target, chain, issues)
	}
	refuseRepoPastTheCap(t, handler, trace, mergeBase, generic, chain)
}

// valuesPastTheCapProject is the project of the chain seedValuesPastTheCap writes.
const valuesPastTheCapProject = "DEEPV"

// seedValuesPastTheCap writes into the corpus's database a project DEEPV of parentDepthCap+2
// issues in one chain, each DEEPV-n one link below DEEPV-(n-1), and answers their keys, the root
// first. The root alone holds a priority (1), a repository (acme/deepv-root) and a component
// attachment (`none`, with its reason), and states priority, so each issue of the chain is listed
// under `advances=any` or `advances=none`. Every walk stops parentDepthCap links up, so each issue
// down to the one parentDepthCap links below the root takes all three from the root, and the
// deepest, one link further, takes none of them: it names a repository of its own, so its
// repository walk answers rather than refusing the chain (repoScan.resolve). No write builds a
// chain that deep (refuseParentTooDeep), so the rows go in as SQL, as a direct database write
// leaves them, and the triggers of issue_resolved keep that table as each write commits.
func seedValuesPastTheCap(t *testing.T, corpus listCorpus, priority string) []string {
	t.Helper()
	ctx := context.Background()
	length := parentDepthCap + 2
	copySeededRows(t, corpus.database, "projects", seededProjectColumns, [][]any{seededProject(valuesPastTheCapProject, length, corpus.start)})
	if _, err := corpus.database.Pool.Exec(ctx, `
		insert into issues (key, project_key, number, title, parent_key, repo, priority, created_by, rank)
		select $1::text || '-' || n, $1::text, n, 'Deep value ' || n, case when n > 1 then $1::text || '-' || (n - 1) end,
		       case when n = 1 then 'acme/deepv-root' when n = $2::int then 'acme/deepv-deepest' end,
		       case when n = 1 then 1 end, $3::jsonb, lpad(n::text, 8, '0')
		from generate_series(1, $2::int) n
		order by n`, valuesPastTheCapProject, length, seededWriter); err != nil {
		t.Fatalf("insert a chain of %d links: %v", length-1, err)
	}
	chain := make([]string, 0, length)
	for n := 1; n <= length; n++ {
		chain = append(chain, seededIssueKey(valuesPastTheCapProject, n))
	}
	if _, err := corpus.database.Pool.Exec(ctx, `insert into issue_components (issue_key, mode, reason) values ($1, 'none', 'The root of a chain past the cap')`, chain[0]); err != nil {
		t.Fatalf("attach the chain's root to no component: %v", err)
	}
	copySeededRows(t, corpus.database, "priority_tuples", seededTupleColumns, [][]any{seededAdvancesTuple(chain[0], priority, corpus.start)})
	return chain
}

// holdValuesPastTheCap fails the test unless each issue of chain that issues lists takes the
// root's priority, repository and component attachment exactly when it sits at most
// parentDepthCap links below the root, which is what main's walk answers the rows of
// seedValuesPastTheCap.
func holdValuesPastTheCap(t *testing.T, target string, chain []string, issues []model.IssueSummary) {
	t.Helper()
	for _, issue := range issues {
		depth := slices.Index(chain, issue.Key)
		if depth < 0 {
			t.Fatalf("%s lists %s, which is not of the chain", target, issue.Key)
		}
		reaches := depth <= parentDepthCap
		gotPriority := issue.ResolvedPriority != nil && *issue.ResolvedPriority == 1
		gotRepo := issue.ResolvedRepo != nil && *issue.ResolvedRepo == "acme/deepv-root"
		gotComponents := issue.Components.Mode == "none"
		if gotPriority != reaches || gotRepo != reaches || gotComponents != reaches {
			t.Errorf("%s: %s, %d links below the root, takes the root's priority %t, repository %t, components %t; want %t for each",
				target, issue.Key, depth, gotPriority, gotRepo, gotComponents, reaches)
		}
	}
}

// refuseRepoPastTheCap holds the listing to refusing a chain its repository walk cannot finish, as
// main's walk refuses it: once the deepest issue of seedValuesPastTheCap names no repository of
// its own, its walk reaches parentDepthCap links up with no repository and a parent still above,
// and the listing of it must fail as main's text fails (repoScan.resolve), on either plan, rather
// than answer the project's default. The write that clears the repository fires the trigger that
// recomputes the deepest issue's row, which now holds too_deep.
func refuseRepoPastTheCap(t *testing.T, handler http.Handler, trace *speedTrace, mergeBase, generic *server, chain []string) {
	t.Helper()
	ctx := context.Background()
	deepest := chain[len(chain)-1]
	if _, err := mergeBase.deps.Store.Pool.Exec(ctx, `update issues set repo = null where key = $1`, deepest); err != nil {
		t.Fatalf("clear %s's repository: %v", deepest, err)
	}
	target := "/api/v1/issues?advances=none&project=" + valuesPastTheCapProject
	trace.take()
	request := httptest.NewRequestWithContext(context.WithValue(ctx, countedRead{}, true), http.MethodGet, target, nil)
	request.Header.Set("X-Dispatch-User", "alice")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	sent, _ := trace.take()
	listings := slices.DeleteFunc(sent, func(statement speedStatement) bool { return !slices.Contains(listingStatements, statement.sql) })
	if response.Code != http.StatusInternalServerError || len(listings) != 1 {
		t.Fatalf("%s answered %d after sending %d listing statements, want 500 after one: the walk of %s cannot finish", target, response.Code, len(listings), deepest)
	}
	mainErr := func() error {
		_, err := mergeBase.scanIssueSummaries(ctx, mainListingText(t, listings[0].sql), listings[0].arguments)
		return err
	}()
	for _, run := range []struct {
		what string
		s    *server
	}{{"its text", mergeBase}, {"its text under the generic plan", generic}} {
		_, err := run.s.scanIssueSummaries(ctx, listings[0].sql, listings[0].arguments)
		if mainErr == nil || err == nil || err.Error() != mainErr.Error() {
			t.Errorf("%s: %s refuses with %v, and main's text with %v; want both to refuse alike", target, run.what, err, mainErr)
		}
	}
}

// seedOriginPastTheCap writes into the corpus's database a project DEEP of parentDepthCap+2
// issues in one chain, each DEEP-n one link below DEEP-(n-1), whose root and deepest issue each
// state priority, and answers the deepest and its parent. The climb that decides whether an issue
// above carries a relation stops parentDepthCap links up, as every walk of the chain does, so the
// root, parentDepthCap+1 links above the deepest, carries nothing to it: the deepest originates
// the priority, and `own=true` keeps it. No write builds a chain that deep (refuseParentTooDeep),
// so the rows go in as SQL, as a direct database write leaves them, and the triggers of
// priority_members keep that table as each write commits. The deepest names a repository of its
// own, so its repository walk answers rather than refusing the chain (repoScan.resolve). It stops
// the test unless priority_members holds the deepest's relation as its own and not inherited.
func seedOriginPastTheCap(t *testing.T, corpus listCorpus, priority string) (deepest, parent string) {
	t.Helper()
	ctx := context.Background()
	const project = "DEEP"
	length := parentDepthCap + 2
	copySeededRows(t, corpus.database, "projects", seededProjectColumns, [][]any{seededProject(project, length, corpus.start)})
	if _, err := corpus.database.Pool.Exec(ctx, `
		insert into issues (key, project_key, number, title, parent_key, repo, created_by, rank)
		select $1::text || '-' || n, $1::text, n, 'Deep ' || n, case when n > 1 then $1::text || '-' || (n - 1) end,
		       case when n = $2::int then 'acme/deep' end, $3::jsonb, lpad(n::text, 8, '0')
		from generate_series(1, $2::int) n
		order by n`, project, length, seededWriter); err != nil {
		t.Fatalf("insert a chain of %d links: %v", length-1, err)
	}
	deepest, parent = seededIssueKey(project, length), seededIssueKey(project, length-1)
	copySeededRows(t, corpus.database, "priority_tuples", seededTupleColumns, [][]any{
		seededAdvancesTuple(seededIssueKey(project, 1), priority, corpus.start),
		seededAdvancesTuple(deepest, priority, corpus.start),
	})
	var own, inherited bool
	if err := corpus.database.Pool.QueryRow(ctx, `select own, inherited from priority_members where priority_id = $1 and issue_key = $2`,
		priority, deepest).Scan(&own, &inherited); err != nil || !own || inherited {
		t.Fatalf("priority_members holds %s's relation to %s as own = %t, inherited = %t (%v), want its own alone", deepest, priority, own, inherited, err)
	}
	return deepest, parent
}

// TestListIssuesOrderMatchesEnUSOnKeysAndRanksThatSortApart holds that over issue keys, ranks and
// priority ids that glibc en_US and byte order ("C") sort apart, the listing's order matches
// main's text byte for byte on both plans, unpaged and paged, walking and resolved. Specifically:
//   - Keys `AB-2` and `AB1-1` sort `AB-2 < AB1-1` in byte order (`-` < `1`) and `AB1-1 < AB-2`
//     under en_US (punctuation ignored on the primary pass: `AB11` < `AB2`);
//   - Ranks `a-b` and `ab`, and `U` and `u`, sort differently under en_US vs byte order (`issues.rank`
//     is collate "C", so byte order governs rank while en_US governs key ties);
//   - Priority ids `ci-fixes` and `cicd` sort `ci-fixes < cicd` in byte order and `cicd < ci-fixes`
//     under en_US, and a row's own and inherited `advances` ids come back in byte order.
//
// The fills of priority_members and issue_resolved have run, so a request that names an
// `advances` key sends the resolved text and one that names none the walking text, and each is
// held to main's.
func TestListIssuesOrderMatchesEnUSOnKeysAndRanksThatSortApart(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	ctx := context.Background()

	var keyOrderDiffers, idOrderDiffers bool
	var collate, provider string
	if err := database.Pool.QueryRow(ctx, `
		select ('AB1-1' < 'AB-2') <> ('AB1-1' collate "C" < 'AB-2' collate "C"),
		       ('cicd' < 'ci-fixes') <> ('cicd' collate "C" < 'ci-fixes' collate "C"),
		       datcollate::text, datlocprovider::text
		from pg_database where datname = current_database()`).Scan(&keyOrderDiffers, &idOrderDiffers, &collate, &provider); err != nil {
		t.Fatalf("check how the database collates AB1-1 and AB-2, and cicd and ci-fixes: %v", err)
	}
	if !keyOrderDiffers {
		t.Fatalf("database collation (%s, provider %s) sorts AB1-1 and AB-2 the same as byte order, so the test cannot detect a dropped en_US key comparison", collate, provider)
	}
	if !idOrderDiffers {
		t.Fatalf("database collation (%s, provider %s) sorts cicd and ci-fixes the same as byte order, so the test cannot detect `advances` ids sorted under it", collate, provider)
	}

	for _, project := range []string{"AB", "AB1"} {
		createTestProject(t, handler, project)
	}
	ciFixes := createTestPriority(t, handler, map[string]any{"id": "ci-fixes", "title": "CI fixes", "owner": "bob"}, "alice").ID
	cicd := createTestPriority(t, handler, map[string]any{"id": "cicd", "title": "CI and CD", "owner": "bob"}, "alice").ID
	create := func(project, title string, more map[string]any) string {
		t.Helper()
		body := map[string]any{"project": project, "title": title, "force": true}
		maps.Copy(body, more)
		resp := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", body, "alice")
		if resp.Code != http.StatusCreated {
			t.Fatalf("create issue in %s: status=%d body=%s", project, resp.Code, resp.Body.String())
		}
		return decodeBody[model.Issue](t, resp).Key
	}
	// AB-1 states both priorities, and AB1-1 and AB1-3 inherit both from it, AB1-3 stating
	// ci-fixes of its own besides: every issue advances one.
	ab1 := create("AB", "AB first", map[string]any{"advances": []string{cicd, ciFixes}})
	ab2 := create("AB", "AB second", map[string]any{"advances": []string{cicd}})
	ab11 := create("AB1", "AB1 first", map[string]any{"parent": ab1})
	ab12 := create("AB1", "AB1 second", map[string]any{"advances": []string{ciFixes}})
	ab13 := create("AB1", "AB1 third", map[string]any{"parent": ab1, "advances": []string{ciFixes}})
	ab3 := create("AB", "AB third", map[string]any{"advances": []string{cicd}})

	// Tie AB-2 and AB1-1 on identical (status, rank, created_at) so i.key decides their order;
	// place distinct ranks (`U`, `a-b`, `ab`, `u`) on the others so rank collation is exercised too.
	const tiedAt = "2026-10-01T12:00:00Z"
	for _, update := range []struct {
		key, rank string
	}{
		{ab2, "U"},
		{ab11, "U"},
		{ab1, "a-b"},
		{ab12, "ab"},
		{ab13, "u"},
		{ab3, "Z"},
	} {
		if _, err := database.Pool.Exec(ctx,
			`update issues set status = 'todo', rank = $1, created_at = $2 where key = $3`,
			update.rank, tiedAt, update.key); err != nil {
			t.Fatalf("set rank/created_at on %s: %v", update.key, err)
		}
	}
	fillPriorityMembers(t, database)
	fillIssueResolved(t, database)

	trace := &speedTrace{}
	tracedHandler, _, _, _ := newRegisteredTestServer(t, testServerOptions{store: database, tracer: trace, identity: headerIdentity(database)})
	mergeBase := &server{deps: Deps{Store: planCacheStore(t, database, "force_custom_plan", 2)}}
	generic := &server{deps: Deps{Store: planCacheStore(t, database, "force_generic_plan", 2)}}

	// Under rank collate "C": "U" < "Z" < "a-b" < "ab" < "u";
	// for the tied "U" pair, en_US puts AB1-1 before AB-2 (byte order would put AB-2 first).
	wantOrder := []string{ab11, ab2, ab3, ab1, ab12, ab13}
	for _, query := range []string{"", "advances=any", "advances=" + cicd + "&advances=" + ciFixes} {
		for _, paging := range []string{"", "limit=50", "limit=2&offset=0", "limit=2&offset=2"} {
			target := "/api/v1/issues"
			if both := strings.Trim(query+"&"+paging, "&"); both != "" {
				target += "?" + both
			}
			want, sent := compareWithMergeBase(t, tracedHandler, trace, mergeBase, generic, target)
			source := listingWalk
			if query != "" {
				source = listingResolved
			}
			if text := listingTextsV1.selectText(false, paging != "", source); sent.sql != text {
				t.Fatalf("%s sent a statement that is not the text it must send with both fills done (source %d)", target, source)
			}
			if (paging == "" || paging == "limit=50") && !slices.Equal(want.keys, wantOrder) {
				t.Fatalf("%s answered keys %v, want %v (en_US tie-break AB1-1 before AB-2, C-order ranks)", target, want.keys, wantOrder)
			}
		}
	}
}

// attachListCorpusComponents gives the corpus's issues component attachments of each kind the
// listing's component terms resolve (issueComponentsTermsWith), so the comparison covers those
// terms, which seedListCorpus leaves empty: each project a component model of four components,
// and every fifth issue of a project an attachment of its own, which each issue below it in its
// project inherits unless an issue between them has one. The corpus's parents are often of
// another project, where the walk stops. Every tenth issue's attachment is `none` and the others'
// explicit: with one to three of the model's components, but every thirty-fifth with none of
// them, and every fifteenth with a component a re-import retired besides, an `unknown` id. Two of
// the ids, web-ui and webapp, sort one way in byte order and the other way under a collation that
// weighs punctuation last, such as glibc's en_US (CI's and production's), so an array sorted in the
// wrong order shows. It first reads how the corpus's database sorts the pair, and fails, naming the
// server's collation, where webapp does not sort first: there the pair cannot show an array sorted
// in byte order. It vacuums and analyzes the five tables it writes, which seedListCorpus settled
// empty, as settleSpeedCorpus does every table, and issue_resolved, whose rows the attachments'
// triggers rewrite: left to autovacuum, a table analyzed in the middle of a reading changes the
// plan that reading counts.
func attachListCorpusComponents(t *testing.T, corpus listCorpus) {
	t.Helper()
	var weighsPunctuationLast bool
	var collate, provider string
	if err := corpus.database.Pool.QueryRow(context.Background(), `
		select 'webapp' < 'web-ui', datcollate::text, datlocprovider::text
		from pg_database where datname = current_database()`).Scan(&weighsPunctuationLast, &collate, &provider); err != nil {
		t.Fatalf("read how the corpus's database sorts web-ui and webapp: %v", err)
	}
	if !weighsPunctuationLast {
		t.Fatalf("the corpus's database (datcollate %s, datlocprovider %s) sorts web-ui before webapp, as byte order does, so the pair cannot show an array sorted in byte order", collate, provider)
	}
	t.Logf("the corpus's database (datcollate %s, datlocprovider %s) sorts webapp before web-ui, and byte order the other way", collate, provider)
	for _, statement := range []string{
		`insert into architecture_sources (project_key, id, repo, branch, installation_id, created_by)
			select key, 1, 'acme/' || lower(key), 'main', 1, '{"kind":"system","id":"test"}'::jsonb from projects`,
		`insert into architecture_snapshots (project_key, commit, files) select key, 'c1', '{}'::jsonb from projects`,
		`insert into components (project_key, id, title, prose, parent, snapshot_id, source_id)
			select s.project_key, c.id, 'Component ' || c.id, '', null, s.id, 1
			from architecture_snapshots s cross join unnest(array['api', 'daemon', 'web-ui', 'webapp']) c(id)`,
		`insert into issue_components (issue_key, mode, reason)
			select key, case when number % 10 = 0 then 'none' else 'explicit' end,
			       case when number % 10 = 0 then 'not architectural' end
			from issues where number % 5 = 0`,
		`insert into issue_component_members (issue_key, project_key, component_id)
			select i.key, i.project_key, c.id
			from issues i join issue_components ic on ic.issue_key = i.key and ic.mode = 'explicit'
			cross join unnest(array['webapp', 'web-ui', 'daemon']) with ordinality c(id, place)
			where c.place <= i.number % 3 + 1 and i.number % 35 <> 0
			union all
			select i.key, i.project_key, 'retired-part'
			from issues i join issue_components ic on ic.issue_key = i.key and ic.mode = 'explicit'
			where i.number % 15 = 0`,
	} {
		if _, err := corpus.database.Pool.Exec(context.Background(), statement); err != nil {
			t.Fatalf("write the corpus's component attachments: %v", err)
		}
	}
	if _, err := corpus.database.Pool.Exec(context.Background(),
		"vacuum (analyze) architecture_sources, architecture_snapshots, components, issue_components, issue_component_members, issue_resolved"); err != nil {
		t.Fatalf("vacuum and analyze the corpus's component tables: %v", err)
	}
}

// listAnswer is one listing answer: the bytes the route writes for it, its issues' keys in
// order, and the count of every issue its filters match.
type listAnswer struct {
	body  []byte
	keys  []string
	total int
}

// compareWithMergeBase makes one request of the server, runs the listing statement it sent in
// main's text at 8d354c25 (mainListingText, on mergeBase's connections) and in its own text under
// the generic plan (on generic's), and holds the server's answer and the generic plan's to main's,
// byte for byte. It answers main's answer, and the statement the server sent with its arguments.
func compareWithMergeBase(t *testing.T, handler http.Handler, trace *speedTrace, mergeBase, generic *server, target string) (listAnswer, speedStatement) {
	t.Helper()
	response, listing := listingRequest(t, handler, trace, target)
	parsed, err := url.Parse(target)
	if err != nil {
		t.Fatalf("parse %s: %v", target, err)
	}
	page, err := parseIssuePage(parsed.Query())
	if err != nil {
		t.Fatalf("read the page of %s: %v", target, err)
	}
	want := listStatementAnswer(t, mergeBase, mainListingText(t, listing.sql), listing.arguments, page)
	served := listAnswer{body: response.Body.Bytes()}
	served.keys, served.total = listAnswerKeys(t, served.body, page != nil)
	holdToAnswer(t, target, "the server's answer", "the merge base's", served, want)
	holdToAnswer(t, target, "the answer of its text under the generic plan", "the merge base's", listStatementAnswer(t, generic, listing.sql, listing.arguments, page), want)
	return want, listing
}

// listStatementAnswer runs one listing statement on s's connections, through the scan the route
// reads it with, and encodes the rows as the route writes them: the page it cut beside its count,
// or every row.
func listStatementAnswer(t *testing.T, s *server, statement string, arguments []any, page *issuePage) listAnswer {
	t.Helper()
	var (
		issues []model.IssueSummary
		total  int
		err    error
	)
	if page != nil {
		issues, total, err = s.scanIssuePage(context.Background(), statement, arguments)
	} else {
		issues, err = s.scanIssueSummaries(context.Background(), statement, arguments)
		total = len(issues)
	}
	if err != nil {
		t.Fatalf("run the listing statement: %v", err)
	}
	response := httptest.NewRecorder()
	if page != nil {
		WriteJSON(response, http.StatusOK, page.holding(issues, total))
	} else {
		WriteJSON(response, http.StatusOK, issues)
	}
	answer := listAnswer{body: response.Body.Bytes(), total: total}
	for _, issue := range issues {
		answer.keys = append(answer.keys, issue.Key)
	}
	return answer
}

// listAnswerKeys reads the keys and the count out of an answer the route wrote.
func listAnswerKeys(t *testing.T, body []byte, paged bool) ([]string, int) {
	t.Helper()
	var issues []model.IssueSummary
	total := 0
	if paged {
		var page model.IssueSummaryPage
		if err := json.Unmarshal(body, &page); err != nil {
			t.Fatalf("decode a page of the listing: %v", err)
		}
		issues, total = page.Issues, page.Total
	} else {
		if err := json.Unmarshal(body, &issues); err != nil {
			t.Fatalf("decode the listing: %v", err)
		}
		total = len(issues)
	}
	keys := []string{}
	for _, issue := range issues {
		keys = append(keys, issue.Key)
	}
	return keys, total
}

// holdToAnswer fails the test when got is not want's bytes, naming the issues one answers and
// the other does not, and where the bytes first part. base names whose answer want is: "the merge
// base's" or "the walking text's".
func holdToAnswer(t *testing.T, target, what, base string, got, want listAnswer) {
	t.Helper()
	if bytes.Equal(got.body, want.body) {
		return
	}
	missing, extra := []string{}, []string{}
	for _, key := range want.keys {
		if !slices.Contains(got.keys, key) {
			missing = append(missing, key)
		}
	}
	for _, key := range got.keys {
		if !slices.Contains(want.keys, key) {
			extra = append(extra, key)
		}
	}
	at := 0
	for at < min(len(got.body), len(want.body)) && got.body[at] == want.body[at] {
		at++
	}
	excerpt := func(body []byte) string { return string(body[max(at-80, 0):min(at+160, len(body))]) }
	t.Errorf("%s: %s is not %s bytes: %d issues of %d against %d of %d; missing from it %v, not in %s %v; the bytes part at %d:\n got  %s\n want %s",
		target, what, base, len(got.keys), got.total, len(want.keys), want.total, missing, base, extra, at, excerpt(got.body), excerpt(want.body))
}

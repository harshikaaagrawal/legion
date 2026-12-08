// Historical search answers are checked against the frozen oracle, while buffer costs are
// checked against the corresponding current present-time search. Keeping these references
// separate permits a candidate-index change without freezing its cost baseline to old SQL.
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// cutMainMeaningQuery is the oracle that the rules of the walk's acceptance hold the head's
// meaning statement at a cut to (cutWalkRules, cutStageProblems): main's meaning statement at a
// cut of scope, built by main's query builders, which this file freezes: cutMainMeaningBody,
// cutMainWindows, cutMainKeptIssues, cutMainRowThen and main's tests of a change of a comment, an
// ask and a message (cutMainCommentUnchangedAfter, cutMainAskUnchangedAfter,
// cutMainMessageUnchangedAfter). It is the oracle because its tests of each window, its walks and
// its reads of each issue are not the head's: the rules compare the head's walks and stages with
// what it gives, and built from the head's own, the comparison would hold the head to itself. What
// it does not copy it reads from the package as the head's statement does (the opener, the
// versions at the cut, each post's version at the cut, an issue's status at the cut, the status
// and author filters, the issue and document arms' date filter, the keyword legs, the projections
// and the ranked page), so a change to one of those reaches both sides alike. Each side makes two
// tests with its own builder, so a change to either builder reaches that test on one side alone:
// the visibility of a window's item, the oracle with refs.VisibleKind, a probe of graph_nodes by
// its primary key for each window it tests, and the head with its sets of hidden nodes, each read
// once for the search (searchAsOfHiddenNode); and the meaning comment, ask and message arms'
// updated_since filter, the oracle with searchWrittenFilter, through searchRowFilters, over
// coalesce(edited_at, created_at) of its post's row at the cut (cutMainRowThen), and the head
// with searchAsOfWrittenSince.
func cutMainMeaningQuery(versions store.TextVersions, ranksFirst bool, scope meaningProjectScope) string {
	return searchQOpener(12) + searchAsOfVersions(versions, ranksFirst, searchMeaningSeenParam, 0) +
		cutMainMeaningBody(searchAsOfLiteral(versions), ranksFirst, scope, "", searchMeaningSeenParam, 0)
}

func cutMainMeaningBody(cut string, ranksFirst bool, scope meaningProjectScope, exclude string, seen int, kinds searchKinds) string {
	project := meaningOneProjectJoined.candidateProject
	issueThen := func(optional bool) string {
		return cutMainRowThen(optional, "issues", "present_issue", "i", "key", asof.IssueUnchangedAfter("present_issue", cut),
			"key", "project_key", "title", "status", "created_by", "updated_at")
	}
	issue := `meaning_issue_candidates as (
  select w.item as issue_key, w.item as id, w.kept->>'title' as issue_title, w.kept->>'status' as issue_status,
         (w.kept->>'updated_at')::timestamptz as updated_at, w.distance
    from ` + cutMainWindows("issue", cut, `e.id`, scope,
		`jsonb_build_object('title', i.title, 'status', i.status, 'updated_at', i.updated_at)`, `
                from public.issues present_issue`+issueThen(false)+`
                join text_versions v on v.kind = 'issue' and v.id = i.key
                left join public.artifacts present_spec on present_spec.issue_key = present_issue.key and present_spec.is_primary, q
               where present_issue.key = e.id
                 and v.body = present_issue.title and v.spec_artifact_id is not distinct from present_spec.id
                 and v.spec_version is not distinct from (select max(n.number) from public.artifact_versions n where n.artifact_id = present_spec.id)
                 and `+refs.VisibleKind("issue", "i.key", searchParam(seen))+
			project("i.project_key")+searchRowFilters("i.status", "i.created_by", "i.updated_at", searchSince), "limit $7") + `
),
` + searchMeaningIssueProjection
	statusThen := searchAsOfIssueStatus("present_issue", cut)
	document := cutMainKeptIssues("document", cut, `w.kept->>'issue_key' as issue_key, w.item as id, w.window_id, w.covers,
         w.kept->>'owner_project' as owner_project, w.kept->>'owner_slug' as owner_slug, w.kept->>'owner_name' as owner_name`,
		cutMainWindows("document_block", cut, windowOwnerUUID, scope,
			`jsonb_build_object('issue_key', a.issue_key, 'owner_project', p.key, 'owner_slug', a.slug, 'owner_name', a.name,
                   'created_at', v.created_at, `+cutMainPresentIssue+`)`, `
                from artifacts a
                left join public.issues present_issue on present_issue.key = a.issue_key
                join meaning_projects p on p.key = a.project_key
                join lateral (select v.number, v.created_at from public.artifact_versions v where v.artifact_id = a.id order by v.number desc limit 1) v on true, q
               where a.id = `+windowOwnerUUID+` and a.kind = 'doc'
                 and v.created_at <= `+cut+`
                 and `+refs.VisibleKind("artifact", "a.ref_key", searchParam(seen))+
				project("p.key")+searchRowFilters(statusThen, "a.created_by", "v.created_at", searchSince), searchWindowLimit)) + `,
` + searchMeaningDocumentProjection
	commentThen := cutMainRowThen(false, "comments", "present_comment", "c", "id", cutMainCommentUnchangedAfter("present_comment", cut),
		"id", "issue_key", "artifact_id", "author", "anchor", "edited_at", "created_at")
	comment := cutMainKeptIssues("comment", cut, `w.kept->>'issue_key' as issue_key, (w.kept->>'artifact_id')::uuid as artifact_id,
         w.kept->'anchor' as anchor, w.item as id, w.window_id, w.covers, w.kept->>'owner_project' as owner_project,
         w.kept->>'owner_slug' as owner_slug, w.kept->>'owner_name' as owner_name`,
		cutMainWindows("comment_block", cut, windowItemUUID, scope,
			`jsonb_build_object('issue_key', c.issue_key, 'artifact_id', c.artifact_id, 'anchor', c.anchor, 'owner_project', p.key,
                   'owner_slug', a.slug, 'owner_name', a.name, 'created_at', c.created_at, `+cutMainPresentIssue+`)`, `
                from public.comments present_comment`+commentThen+`
                join `+searchAsOfVersionThen("comment", "c", cut)+` on true
                left join public.issues present_issue on present_issue.key = c.issue_key
                left join artifacts a on a.id = c.artifact_id
                left join meaning_projects p on p.key = a.project_key, q
               where present_comment.id = `+windowItemUUID+`
                 and present_comment.deleted_at is null and v.body = present_comment.body
                 and `+refs.VisibleKind("comment", "c.id::text", searchParam(seen))+
				project("coalesce(present_issue.project_key, p.key)")+
				searchRowFilters(statusThen, "c.author", "coalesce(c.edited_at, c.created_at)", searchSince), searchWindowLimit)) + `,
` + searchMeaningCommentJoinedProjection + ",\n"
	askThen := cutMainRowThen(false, "asks", "present_ask", "k", "id", cutMainAskUnchangedAfter("present_ask", cut),
		"id", "issue_key", "artifact_id", "block_artifact_id", "block_id", "author", "anchor", "edited_at", "created_at")
	ask := `meaning_ask_candidates as (
  select w.kept->>'issue_key' as issue_key, (w.kept->>'artifact_id')::uuid as artifact_id,
         (w.kept->>'block_artifact_id')::uuid as block_artifact_id, w.kept->'anchor' as anchor, w.item as id,
         w.kept->>'block_id' as block_id, w.window_id, w.covers, w.kept->>'issue_title' as issue_title,
         w.kept->>'issue_status' as issue_status, w.kept->>'owner_project' as owner_project, w.kept->>'owner_slug' as owner_slug,
         w.kept->>'owner_name' as owner_name, (w.kept->>'updated_at')::timestamptz as updated_at, w.distance
    from ` + cutMainWindows("ask_part", cut, windowItemUUID, scope,
		`jsonb_build_object('issue_key', k.issue_key, 'artifact_id', k.artifact_id, 'block_artifact_id', k.block_artifact_id,
                   'anchor', k.anchor, 'block_id', `+askBlockNodeSQL+`, 'issue_title', i.title, 'issue_status', i.status,
                   'owner_project', p.key, 'owner_slug', a.slug, 'owner_name', a.name, 'updated_at', coalesce(i.updated_at, k.created_at))`, `
                from public.asks present_ask`+askThen+`
                join `+searchAsOfVersionThen("ask", "k", cut)+` on true
                left join public.issues present_issue on present_issue.key = k.issue_key`+issueThen(true)+`
                left join artifacts a on a.id = coalesce(k.artifact_id, k.block_artifact_id)
                left join projects p on p.key = a.project_key, q
               where present_ask.id = `+windowItemUUID+`
                 and v.body = present_ask.question || ' ' || ask_search_suffix(present_ask.options, present_ask.answer)
                 and `+refs.VisibleKind("ask", "k.id::text", searchParam(seen))+
			project("coalesce(i.project_key, p.key)")+searchRowFilters("i.status", "k.author", "coalesce(k.edited_at, k.created_at)", searchSince), searchWindowLimit) + `
),
` + searchMeaningAskProjection
	messageThen := cutMainRowThen(false, "messages", "present_message", "m", "id", cutMainMessageUnchangedAfter("present_message", cut),
		"id", "issue_key", "author", "edited_at", "created_at")
	message := `meaning_message_candidates as (
  select w.kept->>'issue_key' as issue_key, w.item as id, w.window_id, w.covers, w.kept->>'issue_title' as issue_title,
         w.kept->>'issue_status' as issue_status, (w.kept->>'updated_at')::timestamptz as updated_at, w.distance
    from ` + cutMainWindows("message_block", cut, windowItemUUID, scope,
		`jsonb_build_object('issue_key', m.issue_key, 'issue_title', i.title, 'issue_status', i.status, 'updated_at', i.updated_at)`, `
                from public.messages present_message`+messageThen+`
                join `+searchAsOfVersionThen("message", "m", cut)+` on true
                join public.issues present_issue on present_issue.key = m.issue_key`+issueThen(false)+`, q
               where present_message.id = `+windowItemUUID+`
                 and present_message.deleted_at is null and v.body = present_message.body
                 and `+refs.VisibleKind("message", "m.id::text", searchParam(seen))+
			project("i.project_key")+searchRowFilters("i.status", "m.author", "coalesce(m.edited_at, m.created_at)", searchSince), searchWindowLimit) + `
),
` + searchMeaningMessageProjection
	return searchAsOfProjects + joinMeaningSearchArms(kinds, [...]string{issue, document, comment, ask, message}) +
		searchMeaningRankedPage(searchAsOfKeywordLegs(cut, ranksFirst, kinds), searchFusedSQL, exclude, searchAsOfTexts, searchAsOfShown, seen, kinds)
}

func cutMainWindows(kind, cut, item string, scope meaningProjectScope, kept, check, limit string) string {
	walk := ""
	if scope == meaningOneProject {
		walk = " and x.project_key = $2"
	}
	return `(
      select tested.window_id, tested.covers, tested.item, tested.distance, tested.kept
        from (
          select e.id as window_id, e.covers, ` + item + ` as item, e.distance,
                 (select ` + kept + check + `
                   limit 1) as kept
            from (
              select x.id, x.covers, x.embedding <=> $9::vector as distance
                from embeddings x
               where x.kind = '` + kind + `' and x.embedding is not null and x.model = $11 and x.embedded_at <= ` + cut + walk + `
               order by x.embedding <=> $9::vector
              offset 0
            ) e
          offset 0
        ) tested
       where tested.kept is not null
       ` + limit + `
    ) w`
}

func cutMainKeptIssues(arm, cut, columns, walk string) string {
	walked, issues := "meaning_"+arm+"_walk", "meaning_"+arm+"_issues"
	return `meaning_` + arm + `_candidates as (
  with ` + walked + ` as materialized (
    select w.window_id, w.covers, w.item, w.distance, w.kept
      from ` + walk + `
  ),
  ` + issues + ` as materialized (
    select i.key, i.title, i.status, i.updated_at
      from (select distinct w.kept->>'issue_key' as key, w.kept->>'present_title' as title, w.kept->>'present_status' as status,
                   (w.kept->>'present_updated_at')::timestamptz as updated_at
              from ` + walked + ` w) present_issue` +
		cutMainRowThen(false, "issues", "present_issue", "i", "key", asof.IssueUnchangedAfter("present_issue", cut),
			"key", "title", "status", "updated_at") + `
  )
  select ` + columns + `, i.title as issue_title, i.status as issue_status,
         coalesce(i.updated_at, (w.kept->>'created_at')::timestamptz) as updated_at, w.distance
    from ` + walked + ` w
    left join ` + issues + ` i on i.key = w.kept->>'issue_key'
)`
}

func cutMainRowThen(optional bool, table, present, as, key, unchanged string, columns ...string) string {
	now := make([]string, len(columns))
	then := make([]string, len(columns))
	for index, column := range columns {
		now[index] = present + "." + column
		then[index] = "x." + column
	}
	alias := as + "_unchanged"
	held := alias + ".unchanged"
	join, on := "cross join", ""
	if optional {
		join, on = "left join", " on true"
	}
	return `
                cross join lateral (select ` + unchanged + ` as unchanged offset 0) ` + alias + `
                ` + join + ` lateral (
                  select ` + strings.Join(now, ", ") + ` where ` + held + `
                  union all
                  select ` + strings.Join(then, ", ") + ` from ` + table + ` x where x.` + key + ` = ` + present + `.` + key + ` and not ` + held + `
                ) ` + as + on
}

const cutMainPresentIssue = `'present_title', present_issue.title, 'present_status', present_issue.status,
                   'present_updated_at', present_issue.updated_at`

// cutMainCommentStateList, cutMainCommentCreatedList, cutMainAskStateList and
// cutMainMessageStateList are the event types main's tests of a change read, as SQL lists quoted
// as main's asof package quoted them: the state events of a comment, of an ask and of a message,
// each list in the order of the predicate of the partial index its read takes
// (events_comment_state, events_ask_state, events_message_state), and the events that create a
// comment.
const (
	cutMainCommentStateList   = `('comment.created', 'comment.answered', 'comment.edited', 'comment.deleted', 'comment.resolved', 'comment.reopened', 'comment.anchor_refreshed', 'suggestion.accepted', 'suggestion.rejected')`
	cutMainCommentCreatedList = `('comment.created', 'comment.answered')`
	cutMainAskStateList       = `('ask.opened', 'ask.answered', 'ask.edited', 'ask.resolved', 'ask.handed_back', 'ask.asked_of', 'ask.anchor_refreshed')`
	cutMainMessageStateList   = `('message.created', 'message.answered', 'message.edited', 'message.deleted')`
)

// cutMainCommentUnchangedAfter is main's test that nothing the comments shadow reads from the
// events of the comment whose present row the alias comment names changed after the cut cut (a
// timestamptz literal): every state event of the comment began at or before the cut, and one of
// them creates it. It is false for a comment with no state event. It reads the comment's state
// events through events_comment_state, one probe of the comment's id, and tests each event's time
// with bool_and.
func cutMainCommentUnchangedAfter(comment, cut string) string {
	return `coalesce((select bool_and(e.created_at <= ` + cut + `) and bool_or(e.type in ` + cutMainCommentCreatedList + `)
		from public.events e
		where e.payload->>'id' = ` + comment + `.id::text and e.type in ` + cutMainCommentStateList + `), false)`
}

// cutMainAskUnchangedAfter is main's test that the newest state event of the ask whose present
// row the alias ask names is the same at the cut cut (a timestamptz literal) as now: the ask has a
// state event at or before the cut, and none after it. It is false for an ask with no state event.
// Its `e.created_at > '-infinity'`, which every event passes, is what proves the predicate of
// events_ask_state, `created_at is not null`, to the planner.
func cutMainAskUnchangedAfter(ask, cut string) string {
	return `coalesce((select bool_and(e.created_at <= ` + cut + `)
		from public.events e
		where e.payload->>'id' = ` + ask + `.id::text and e.type in ` + cutMainAskStateList + ` and e.created_at > '-infinity'), false)`
}

// cutMainMessageUnchangedAfter is main's test that the message whose present row the alias
// message names reads the same at the cut cut (a timestamptz literal) as the messages shadow reads
// it then: its row was made at or before the cut, and no state event of it began after the cut. A
// message with no state event passes.
func cutMainMessageUnchangedAfter(message, cut string) string {
	return `(` + message + `.created_at <= ` + cut + ` and coalesce((select bool_and(e.created_at <= ` + cut + `)
		from public.events e
		where e.payload->>'id' = ` + message + `.id::text and e.type in ` + cutMainMessageStateList + `), true))`
}

// TestASearchAtACutReadsNoMoreThanThePresentWhenNearestItemsFail holds each meaning arm of a
// search of one project at a past time, on newCutReadsCorpus's fixture without its tie group: its
// walk to main's, the frozen oracle (cutMainMeaningQuery) of the same scope with the same
// arguments at the same cut, by rules 1 to 4 of the walk's acceptance (cutWalksHold), so the
// scoped historical walk keeps the oracle's reach when nearer items fail; and its reads by rule 6
// to the current present-time statement of the same search and the historical budget
// (cutReadsHold, cutReadsCostProblems). It runs the cases of cutReadsEachCase: no item, one in
// twenty and one in two changed after the cut, each for every reader and for a reader who may see
// few. With nothing changed and every reader, it plants the two controls of rule 6 that read every
// arm (cutControlReadsPresentAsPast, cutControlReadsExtraScan), and for every reader with no item
// or one in twenty changed the control that makes the comment arm's check once more for each
// window (cutControlReadsDoubledCheck); with one in two changed, rule 6 cannot see that fault
// (cutReadsDoubledCheckSeen says why).
func TestASearchAtACutReadsNoMoreThanThePresentWhenNearestItemsFail(t *testing.T) {
	t.Parallel()
	built := newCutReadsCorpus(t, cutReadsCounts, false)
	database, cut := built.database, built.cut
	// The search of the corpus's project, the one with the most issues, as alice, whose model ($11)
	// is the stand-in embedder's identity, under which the corpus's windows are embedded.
	parameters := searchParameters{text: searchAtCutQuery, project: built.project, limit: searchDefaultLimit,
		who: model.Actor{Kind: "user", ID: "alice"}}
	args := searchMeaningQueryArguments(parameters, queryVector(), (&fakeEmbedder{}).Identity())
	liveSQL, err := asof.Bind(searchAsOfMeaningScopedQuery(store.TextVersions{Cut: cut.Time()}, true, 0), cut)
	if err != nil {
		t.Fatal(err)
	}
	mainSQL, err := asof.Bind(cutMainMeaningQuery(store.TextVersions{Cut: cut.Time()}, true, meaningOneProject), cut)
	if err != nil {
		t.Fatal(err)
	}
	live, main := explaintest.Statement{SQL: liveSQL, Args: args}, explaintest.Statement{SQL: mainSQL, Args: args}
	present := cutPresentMeaningStatement(parameters, true, queryVector(), (&fakeEmbedder{}).Identity())
	raw := cutWalkRawCounts(t, database, cut, live)
	cutReadsEachCase(t, database, cut, func(t *testing.T, every int, reader string) {
		label := fmt.Sprintf("changed=1/%d reader=%s", every, reader)
		cutWalksHold(t, database, raw, live, main, label)
		_, presentReads := cutReadsHold(t, database, live, present, label)
		if every == 0 && reader == "all" {
			cutControlReadsPresentAsPast(t, database, present, presentReads, label)
			cutControlReadsExtraScan(t, database, live, presentReads, label)
		}
		if reader == "all" && cutReadsDoubledCheckSeen(every) {
			cutControlReadsDoubledCheck(t, database, live, presentReads, label)
		}
	})
}

// TestASearchAtACutKeepsMainsWindowsAndAnswers holds a search at a past time to main's, the frozen
// oracle (cutMainMeaningQuery), on the same database by rules 1 to 5 of the walk's acceptance:
// rules 1 to 4 for each meaning arm's walk (cutWalkRules) and rule 5 for every stage after it
// (cutStageProblems), so historical walks, projected rows and routed answers keep the oracle's
// behavior. It holds each arm's reads by rule 6 instead to the current present-time statement of
// the same search, within the historical budget (cutReadsCostProblems). Each rule has a control,
// which plants the rule's fault on a copy of what the head's side gave and fails unless that
// rule's checker finds it (cutControl, cutControlReadsExtraScan); rule 6 has a second, which runs
// the present-time statement on both sides and fails unless its checker finds nothing
// (cutControlReadsPresentAsPast), and a third, which makes the comment arm's check once more for
// each window and fails unless its checker finds that arm reading past its budget
// (cutControlReadsDoubledCheck), in the cases where rule 6 can see that fault.
//
// It runs two scenarios of newCutReadsCorpus's fixture, each in a database of its own: original,
// whose forty tied windows of each kind stand at the front of each arm's list, and
// one_message_crosses_cap, where one message holds more windows at one vector than the window
// limit (cutReadsCrossingFixture). Each adds an ask of no issue on a document of the project
// searched (cutReadsDocumentAsk), original adds an issue row with no whole-issue event in that
// project with a message and three asks on it and one in another project with one ask on it
// (cutReadsEventlessIssue), and each takes its cut at the database's now after its own writes.
// Each runs the cases of cutReadsEachCase: no item, one in twenty and one in two changed after the
// cut, each for every reader and for a reader who may see few.
//
// In each case it holds the search of the project searched (searchAsOfMeaningScopedQuery against
// main's meaningOneProject) by rules 1 to 5 (cutSearchHolds) and by rule 6 (cutReadsHold).
// In original each case holds three searches more by rules 1 to 6, each a case of its own: the
// search that names no project (searchAsOfMeaningQuery against main's meaningEveryProject), whose
// ask and message arms keep every post in their item maps; and two searches of the project
// narrowed by a filter (cutReadsFilters), one by the status most of its issues hold, whose arms
// read each issue's status at the cut (searchAsOfIssueStatus), and one by an updated_since that
// some posts pass and some fail, whose post arms read each post's written time at the cut
// (searchAsOfWrittenSince). Original's fixture holds, for that filter, a comment created before
// its time and edited after it, before the cut (cutReadsEditedComment, cutEditedCommentStraddles).
// In that updated_since search, every case for both readers also holds the head's comment arm to
// reading at least one version and fewer versions than the windows it checks
// (cutReadsVersionHolds), as it holds the issue and document arms in the status search: row filters
// must run before the version read, even where the version read before the row filters stays
// within rule 6's budget and so would pass it.
// With nothing changed and every reader, it plants the controls of rules 1, 2 and 5 in original
// (cutControlTies, cutControlPage) and those of rules 3 and 4 in one_message_crosses_cap
// (cutControlCrossing), and requires there that main's message arm holds the run of one owner
// that crosses the limit, so that the scenario cannot stop testing rule 3 unseen; in each scenario
// it requires that the ask arm keeps the ask of no issue on both sides (cutKeepsDocumentAsk) and
// plants the two controls of rule 6 on the search of the project searched
// (cutControlReadsPresentAsPast, cutControlReadsExtraScan); and in original it requires that each
// side keeps of the eventless issues' posts what main's test keeps (cutKeepsEventlessIssuePosts),
// and plants the control of the ask and message arms' test that a post's issue exists at the cut
// (cutControlEventlessIssue) and, on each of the two filtered searches, the control of those arms'
// status and updated_since filters (cutControlPostFilters). There, too, it holds the ask arm of
// the search of the project searched as the route sends it before the embeddings project_key fill
// is done (searchAsOfMeaningQuery with $2 set against main's meaningEveryProject, cutSearchAt with
// filled false), and requires that each side keeps the other project's issue's ask
// (cutBeforeFillKeepsOtherProjectAsk), with a control that plants a head's ask map whose project
// test reads the project of the ask's issue alone, else its document's (cutControlBeforeFill). In
// the search narrowed by the updated_since, it requires that each side keeps the edited comment
// (cutKeepsEditedComment), and plants the control that reads that comment's created_at in place of
// its edited_at at the cut (cutControlEditedComment), and the control that reads the comment's
// version for every window before the arm's filters and fails unless the version-read checker
// finds it (cutControlReadsVersion). The status search plants that control for the issue and
// document arms together, on one copy of its statement. In each case with no item or one in
// twenty changed, for every reader, each scenario plants the control of rule 6 that makes the
// comment arm's check once more for each window on the search of the project searched
// (cutControlReadsDoubledCheck); with one in two changed, rule 6 cannot see that fault
// (cutReadsDoubledCheckSeen).
//
// The undegraded-page assertion has its own control, once in one_message_crosses_cap with nothing
// changed and every reader: cutControlDegradedPage holds the meaning statement behind a table
// lock until its 100 ms share ends it, and requires cutRoutedPageCheck to report meaning_timeout.
func TestASearchAtACutKeepsMainsWindowsAndAnswers(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"original", "one_message_crosses_cap"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			crossing := scenario == "one_message_crosses_cap"
			built := newCutReadsCorpus(t, cutReadsCounts, true)
			database, project := built.database, built.project
			embedder := &fakeEmbedder{vectors: map[string][]float32{searchAtCutQuery: queryVector()}}
			// The server's pool records each statement it sends, so every routed page's own SQL and
			// arguments are read back (searchStatementSent) rather than assumed.
			statements := &statementCounter{}
			handler, _, _, served := newRegisteredTestServer(t, testServerOptions{
				store: database, tracer: statements, embedder: embedder, cutStatementBound: cutRoutedStatementBound,
			})
			// The model ($11) each statement binds: the route binds its embedder's identity, and the
			// corpus's windows are embedded under the stand-in embedder's (newCutReadsCorpus).
			identity := embedder.Identity()
			documentAsk := cutReadsDocumentAsk(t, database, handler, served, embedder, project)
			var cut asof.Cut
			var eventless cutEventlessIssue
			var edited string
			if crossing {
				cut = cutReadsCrossingFixture(t, database, handler, embedder, project)
			} else {
				eventless = cutReadsEventlessIssue(t, database, handler, served, embedder, project)
				edited = cutReadsEditedComment(t, database, handler, served, embedder, project)
				cut = cutReadsCutNow(t, database, "embeddings", "search_text_versions", "asks", "issues", "messages", "comments")
			}
			alice := model.Actor{Kind: "user", ID: "alice"}
			scoped := cutSearchAt(t, database, cut, identity, "",
				searchParameters{text: searchAtCutQuery, project: project, limit: searchDefaultLimit, who: alice}, true)
			var others, filtered []cutSearch
			var beforeFill cutSearch
			if !crossing {
				status, since := cutReadsFilters(t, database, project, cut)
				cutEditedCommentStraddles(t, database, edited, since, cut)
				writtenSince := cutSearchAt(t, database, cut, identity, "updated_since",
					searchParameters{text: searchAtCutQuery, project: project, since: &since, limit: searchDefaultLimit, who: alice}, true)
				writtenSince.edited = edited
				filtered = []cutSearch{
					cutSearchAt(t, database, cut, identity, "status_"+status,
						searchParameters{text: searchAtCutQuery, project: project, status: status, limit: searchDefaultLimit, who: alice}, true),
					writtenSince,
				}
				others = append([]cutSearch{cutSearchAt(t, database, cut, identity, "naming_no_project",
					searchParameters{text: searchAtCutQuery, limit: searchDefaultLimit, who: alice}, true)}, filtered...)
				beforeFill = cutSearchAt(t, database, cut, identity, "before_fill",
					searchParameters{text: searchAtCutQuery, project: project, limit: searchDefaultLimit, who: alice}, false)
			}
			cutReadsEachCase(t, database, cut, func(t *testing.T, every int, reader string) {
				label := fmt.Sprintf("%s changed=1/%d reader=%s", scenario, every, reader)
				controls := every == 0 && reader == "all"
				arms, pages := cutSearchHolds(t, database, served, statements, handler, cut, scoped, label)
				switch {
				case controls && crossing:
					message := arms["message"]
					if _, _, found := cutWalkCrossing(message.main, message.limit); !found {
						t.Errorf("%s: main's message arm holds no run of one owner that crosses the limit of %d: the scenario no longer tests rule 3",
							label, message.limit)
					}
					cutControlCrossing(t, message)
					cutControlDegradedPage(t, database, embedder, cut, scoped, label)
				case controls:
					for _, kind := range searchIndexedKinds {
						cutControlTies(t, arms[kind])
					}
					cutControlPage(t, pages[0])
					cutKeepsEventlessIssuePosts(t, arms, eventless, label)
					cutControlEventlessIssue(t, database, scoped, cut, label)
					cutBeforeFillKeepsOtherProjectAsk(t, database, beforeFill, eventless, label)
					cutControlBeforeFill(t, database, beforeFill, eventless, label)
					for _, search := range filtered {
						cutControlPostFilters(t, database, search, cut, label+" "+search.name)
					}
				}
				_, presentReads := cutReadsHold(t, database, scoped.live, scoped.present, label)
				if controls {
					cutKeepsDocumentAsk(t, arms["ask"], documentAsk, label)
					cutControlReadsPresentAsPast(t, database, scoped.present, presentReads, label)
					cutControlReadsExtraScan(t, database, scoped.live, presentReads, label)
				}
				if reader == "all" && cutReadsDoubledCheckSeen(every) {
					cutControlReadsDoubledCheck(t, database, scoped.live, presentReads, label)
				}
				for _, other := range others {
					t.Run(other.name, func(t *testing.T) {
						caseLabel := label + " " + other.name
						arms, _ := cutSearchHolds(t, database, served, statements, handler, cut, other, caseLabel)
						if controls && other.name == "naming_no_project" {
							replayed := cutReplaySelectedANNWindows(t, database, other, label+" downstream control")
							normal := cutReadResponse(t, database, replayed.main, 0)
							broken := replayed.main
							broken.SQL = breakReplayPage(t, broken.SQL)
							mutated := cutReadResponse(t, database, broken, 0)
							if slices.Equal(cutResponseRows(t, normal), cutResponseRows(t, mutated)) {
								t.Fatal("historical independent replay did not detect its downstream page-offset mutation")
							}
							t.Log("historical independent replay detects a deliberately changed downstream page offset")
						}
						if controls && other.edited != "" {
							cutKeepsEditedComment(t, arms["comment"], other.edited, caseLabel)
							cutControlEditedComment(t, database, other, arms["comment"], other.edited, caseLabel)
						}
						var versionKinds []string
						switch {
						case other.edited != "":
							versionKinds = []string{"comment"}
						case other.query.Get("status") != "":
							versionKinds = []string{"issue", "document"}
						}
						if controls && len(versionKinds) > 0 {
							cutControlReadsVersion(t, database, other.live, cut, versionKinds, caseLabel)
						}
						headReads, _ := cutReadsHold(t, database, other.live, other.present, caseLabel)
						for _, kind := range versionKinds {
							cutReadsVersionHolds(t, headReads, kind, caseLabel)
						}
					})
				}
			})
		})
	}
}

// cutSearch is one search of TestASearchAtACutKeepsMainsWindowsAndAnswers at its cut: name, which
// names its case where it is one of a case's further searches; query, the parameters its routed
// request sends (cutRoutedPages); live, the head's statement the route sends for it, bound to the
// cut, with the arguments the route binds; main, the frozen oracle's statement of the same scope
// with those arguments (cutMainMeaningQuery), which rules 1 to 5 hold live to; present, the
// current present-time statement of the same search (cutPresentMeaningStatement), which rule 6
// holds live's reads to; raw, the counts of its walks' windows before any test
// (cutWalkRawCounts); and edited, for the search narrowed by an updated_since, the id of the
// comment cutReadsEditedComment edited, empty for any other. edited selects that search's comment
// checks alone: cutKeepsEditedComment, cutControlEditedComment and the comment arm's version reads
// (cutReadsVersionHolds, cutControlReadsVersion). The status search's issue and document version
// reads are selected by its status parameter, not by edited.
type cutSearch struct {
	name                string
	query               url.Values
	live, main, present explaintest.Statement
	raw                 map[string]map[string]int
	edited              string
}

// cutPresentMeaningStatement uses the same scope selector and arguments as a present-time search.
// It is the cost baseline; the frozen historical statement remains the answer-order oracle.
func cutPresentMeaningStatement(parameters searchParameters, filled bool, vector []float32, identity string) explaintest.Statement {
	parameters.versions = nil
	statement, _ := meaningStatementFor(parameters.kinds.statements(), parameters.project, filled, parameters.filtered())
	return explaintest.Statement{SQL: statement, Args: searchMeaningQueryArguments(parameters, vector, identity)}
}

// cutSearchAt is the search parameters names at cut (cutSearch), whose windows are embedded with
// identity, as the route sends it where filled is what the route read of the embeddings
// project_key fill (meaningStatementAtACut): searchAsOfMeaningScopedQuery for a search that names a
// project once the fill is done, and searchAsOfMeaningQuery, whose walks read every project's
// windows, for one that names none or that names one before the fill is done. main's is
// cutMainMeaningQuery of the same walk, meaningOneProject or meaningEveryProject, reading the posts
// as the route's does (ranksFirstAtACut), with the same arguments, and raw counts the windows of
// every project where the walk reads every project's (cutWalkRawCounts, given no project).
func cutSearchAt(t *testing.T, database *store.Store, cut asof.Cut, identity, name string, parameters searchParameters, filled bool) cutSearch {
	t.Helper()
	versions := store.TextVersions{Cut: cut.Time()}
	parameters.versions = &versions
	statement, _ := meaningStatementAtACut(parameters, filled)
	query, scope := url.Values{"q": {parameters.text}}, meaningEveryProject
	if parameters.project != "" {
		query.Set("project", parameters.project)
		if filled {
			scope = meaningOneProject
		}
	}
	if parameters.status != "" {
		query.Set("status", parameters.status)
	}
	if parameters.since != nil {
		query.Set("updated_since", parameters.since.Format(time.RFC3339Nano))
	}
	live, err := asof.Bind(statement, cut)
	if err != nil {
		t.Fatalf("bind the head's statement of %s to the cut: %v", query.Encode(), err)
	}
	main, err := asof.Bind(cutMainMeaningQuery(versions, parameters.ranksFirstAtACut(), scope), cut)
	if err != nil {
		t.Fatalf("bind main's statement of %s to the cut: %v", query.Encode(), err)
	}
	args := searchMeaningQueryArguments(parameters, queryVector(), identity)
	search := cutSearch{name: name, query: query,
		live: explaintest.Statement{SQL: live, Args: args}, main: explaintest.Statement{SQL: main, Args: args},
		present: cutPresentMeaningStatement(parameters, filled, queryVector(), identity)}
	walked := args
	if scope == meaningEveryProject {
		walked = slices.Clone(args)
		walked[cutArgProject] = ""
	}
	search.raw = cutWalkRawCounts(t, database, cut, explaintest.Statement{SQL: live, Args: walked})
	return search
}

// cutSearchHolds holds search at cut to main's by rules 1 to 5 of the walk's acceptance, label
// naming the case: rules 1 to 4 and the fixture's condition for every arm (cutWalksHold); rule 5
// for each arm's representative windows, ranked, legs, legs_unique, fused, totals, every routed
// page whole with its Dispatch-As-Of-Absent (cutRoutedPages) and the full reachable sequence
// (cutUnpaged); and, on every routed page, undegraded hits its reader may see, with real hits
// above the unchanged floor on the first (cutRoutedPages). It answers each arm's walks, by kind,
// and the routed pages, on which the caller plants its controls.
func cutSearchHolds(t *testing.T, database *store.Store, served *server, statements *statementCounter, handler http.Handler,
	cut asof.Cut, search cutSearch, label string) (map[string]cutWalkArm, []cutRoutedPage) {
	t.Helper()
	search = cutReplaySelectedANNWindows(t, database, search, label)
	arms := cutWalksHold(t, database, search.raw, search.live, search.main, label)
	for _, kind := range searchIndexedKinds {
		cutStageHolds(t, fmt.Sprintf("%s representative windows of the %s arm", label, kind),
			arms[kind].head.representativeRows(), arms[kind].main.representativeRows())
	}
	// The ask columns the head leaves null (owner_artifact_id, artifact_id, block_id,
	// owner_project, owner_slug, owner_name) are display-only, read for the page from
	// the shadows (searchAsOfShown), and stay out of these reads.
	for _, stage := range []struct{ name, columns, order string }{
		{"ranked", "kind, list, id, r, pos, window_id, covers, own, updated_at", "kind, list, pos, id"},
		{"legs", "kind, list, id, r, pos, window_id, covers, own, updated_at", "kind, list, pos, id"},
		{"legs_unique", "kind, id, covers, updated_at", "kind, id"},
		{"fused", "kind, id, score, own_lead", "kind, id"},
		{"totals", "total, reachable", "total, reachable"},
	} {
		relation := "(select " + stage.columns + " from " + stage.name + ")"
		cutStageHolds(t, label+" "+stage.name, cutRelationRows(t, database, search.live, relation, stage.order),
			cutRelationRows(t, database, search.main, relation, stage.order))
	}
	pages := cutRoutedPages(t, database, served, statements, handler, cut, search.live, search.main, search.query, label)
	for _, page := range pages {
		cutStageHolds(t, label+" "+page.stage, cutResponseRows(t, page.head), cutResponseRows(t, page.main))
		cutStageHolds(t, label+" "+page.stage+" "+contracts.DispatchAsOfAbsentHeader,
			[]string{page.absent}, []string{page.expectedAbsent})
	}
	whole, mainWhole := cutReadResponse(t, database, cutUnpaged(t, search.live), 0), cutReadResponse(t, database, cutUnpaged(t, search.main), 0)
	if len(whole.Results) != whole.Reachable || len(mainWhole.Results) != mainWhole.Reachable {
		t.Errorf("%s: the unpaged reads gave %d results of %d reachable on the head's side and %d of %d on main's, not the full reachable sequence",
			label, len(whole.Results), whole.Reachable, len(mainWhole.Results), mainWhole.Reachable)
	}
	cutStageHolds(t, label+" full reachable sequence", cutResponseRows(t, whole), cutResponseRows(t, mainWhole))
	return arms, pages
}

// ANN retrieval need not choose the frozen exact-sort oracle's identical nearest set.
// When a real binary walk supplies a full eligible list, replay the independent old eligibility,
// distance and downstream pipeline on those selected IDs. The real-vector recall test checks
// retrieval quality separately; scoped and short-walk exact paths keep the original oracle.
func cutReplaySelectedANNWindows(t *testing.T, database *store.Store, search cutSearch, label string) cutSearch {
	t.Helper()
	plan := explainSearch(t, database, search.live, searchMeaningScan, "analyze", label+" candidate path", 1)
	nodes := explaintest.Nodes(t, plan)
	cloned := false
	for _, kind := range searchIndexedKinds {
		windowKind := searchMeaningArmKinds[kind]
		rescored, filled := false, false
		for _, node := range nodes {
			if node.SubplanName == "CTE "+windowKind+"_rescored" && node.Rows > 0 {
				rescored = true
			}
			if node.SubplanName == "CTE "+windowKind+"_eligible" && node.Rows == float64(cutWalkLimit(kind)) {
				filled = true
			}
		}
		if !rescored || !filled {
			continue
		}
		walk, column := "meaning_"+kind+"_candidates", "window_id"
		read := search.live
		if kind == "issue" {
			column = "id"
		}
		if kind == "document" || kind == "comment" || strings.Contains(read.SQL, cutWalkOpener(kind)) {
			read.SQL, walk = cutWalkHoisted(t, read.SQL, kind), "meaning_"+kind+"_walk"
		}
		ids := cutReadStrings(t, database, cutReading(t, read, "select "+column+" from "+walk))
		if len(ids) != cutWalkLimit(kind) {
			t.Fatalf("%s: the %s ANN pool enumerated %d windows, want %d", label, kind, len(ids), cutWalkLimit(kind))
		}
		predicate := cutWalkTest(kind)
		if strings.Count(search.main.SQL, predicate) != 1 {
			t.Fatalf("%s: the independent %s oracle has no unique window source", label, kind)
		}
		if !cloned {
			search.main.Args = slices.Clone(search.main.Args)
			cloned = true
		}
		search.main.Args = append(search.main.Args, ids)
		filter := fmt.Sprintf("%s and x.id = any($%d::text[])", predicate, len(search.main.Args))
		search.main.SQL = strings.Replace(search.main.SQL, predicate, filter, 1)
		t.Logf("%s: %s uses binary ANN; independent eligibility and downstream checks replay %d selected windows", label, kind, len(ids))
	}
	return search
}

// cutReadsEachCase runs run as a subtest of t, named changed_1_in_<every>/<reader>, for each case
// of the fixture in database at cut, in this order: no item, one in twenty and one in two changed
// after the cut (cutReadsChangeEvery, whose changes stay for the cases after them), each for every
// reader ("all") and then for a reader who may see few ("few", cutReadsFewItems, whose nodes it
// removes again after that subtest).
func cutReadsEachCase(t *testing.T, database *store.Store, cut asof.Cut, run func(t *testing.T, every int, reader string)) {
	t.Helper()
	for _, every := range []int{0, 20, 2} {
		if every > 0 {
			cutReadsChangeEvery(t, database, cut, every)
		}
		for _, reader := range []string{"all", "few"} {
			if reader == "few" {
				cutReadsFewItems(t, database, true)
			}
			t.Run(fmt.Sprintf("changed_1_in_%d/%s", every, reader), func(t *testing.T) { run(t, every, reader) })
			if reader == "few" {
				cutReadsFewItems(t, database, false)
			}
		}
	}
}

// Mutate only the inputs compared with the present. Present item rows, events and embeddings
// stay fixed, so the cut must skip changed items rather than searching new vectors.
func cutReadsChangeEvery(t *testing.T, database *store.Store, cut asof.Cut, every int) {
	t.Helper()
	for _, change := range []struct {
		sql  string
		args []any
	}{
		{`update public.search_text_versions set body = body || ' (then)' where hashtext(id) % $1 = 0 and body not like '% (then)'`,
			[]any{every}},
		{`update public.artifact_versions v set created_at = $2
		   from (select artifact_id, max(number) as number from public.artifact_versions group by 1) newest
		  where v.artifact_id = newest.artifact_id and v.number = newest.number
		    and hashtext(v.artifact_id::text) % $1 = 0`,
			[]any{every, cut.Time().Add(time.Minute)}},
	} {
		if _, err := database.Pool.Exec(t.Context(), change.sql, change.args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"search_text_versions", "artifact_versions"} {
		if _, err := database.Pool.Exec(t.Context(), "vacuum analyze public."+table); err != nil {
			t.Fatal(err)
		}
	}
}

// Fixture-only nodes: Carol may see all of them, but Alice may see about one in ten. The
// sentinel belongs to this test's private database and identifies only rows this helper wrote.
func cutReadsFewItems(t *testing.T, database *store.Store, few bool) {
	t.Helper()
	if !few {
		if _, err := database.Pool.Exec(t.Context(), `delete from graph_nodes where source_event = -7`); err != nil {
			t.Fatal(err)
		}
	} else {
		for _, part := range []struct{ kind, from string }{
			{"issue", "select key as id from public.issues"},
			{"artifact", "select ref_key as id from public.artifacts"},
			{"comment", "select id::text from public.comments"},
			{"ask", "select id::text from public.asks"},
			{"message", "select id::text from public.messages"},
		} {
			if _, err := database.Pool.Exec(t.Context(), `insert into graph_nodes (kind, id, supertag, visibility, state, made_at, made_by, source_event)
				select $1, s.id, $1, case when hashtext('visibility:' || s.id) % 10 = 0 then 'project' else 'author' end,
				       'live', now(), '{"kind":"user","id":"carol"}'::jsonb, -7
				  from (`+part.from+`) s on conflict (kind, id) do nothing`, part.kind); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := database.Pool.Exec(t.Context(), "vacuum analyze public.graph_nodes"); err != nil {
		t.Fatal(err)
	}
}

// cutWalkLimit is the window limit of the arm of kind: contracts.SearchKindDepth for the issue arm,
// its $7, and searchWindowCandidates for every other arm (searchWindowLimit).
func cutWalkLimit(kind string) int {
	if kind == "issue" {
		return contracts.SearchKindDepth
	}
	return searchWindowCandidates
}

// The positions of the arguments of a meaning statement these tests read
// (searchMeaningQueryArguments): of searchQueryBase's, the project ($2), the offset ($6) and the
// depth of each kind's list and of the issue arm's limit ($7, contracts.SearchKindDepth); then the
// query's vector ($9) and the model ($11).
const (
	cutArgProject = 1
	cutArgOffset  = 5
	cutArgDepth   = 6
	cutArgVector  = 8
	cutArgModel   = 10
)

// cutMeaningColumns names the columns of a meaning_<kind> relation by position. Every arm is a
// member of the kinds union (searchMeaningRankedPage), so each has the keyword legs' seventeen
// columns in this order; meaning_document's own select names two of them id (its bare artifact id
// column and id::text), so it is read only through this list.
const cutMeaningColumns = "kind, list, issue_key, owner_artifact_id, artifact_id, id, block_id, window_id, covers, " +
	"issue_title, issue_status, owner_project, owner_slug, owner_name, updated_at, own, r"

// cutWalksHold holds the walk of each meaning arm in live, the head's statement, to its walk in
// main by rules 1 to 4 of the walk's acceptance and the fixture's condition (cutWalkRules): it
// logs each arm's counts, where its eligible windows come from and each place where either side's
// list breaks distance order (cutWalkOrderBreaks), which fails nothing, and fails the test on each
// problem the rules find. raw is cutWalkRawCounts' for the fixture, and label names the case. It
// answers each arm it read, by kind, for the checks after it.
func cutWalksHold(t *testing.T, database *store.Store, raw map[string]map[string]int, live, main explaintest.Statement, label string) map[string]cutWalkArm {
	t.Helper()
	arms := make(map[string]cutWalkArm, len(searchIndexedKinds))
	for _, kind := range searchIndexedKinds {
		arm := cutWalkArmOf(t, database, raw[kind], live, main, kind)
		eligibility := "the raw counts, which no full list falls short of"
		if arm.unlimited != nil {
			eligibility = fmt.Sprintf("main's walk without its limit, %d windows", len(arm.unlimited))
		}
		t.Logf("%s: the %s arm keeps %d windows on the head's side and %d on main's, against the limit of %d; its eligible windows are counted from %s",
			label, kind, len(arm.head.rows), len(arm.main.rows), arm.limit, eligibility)
		for at, rows := range [...][]string{arm.head.rows, arm.main.rows} {
			breaks := cutWalkOrderBreaks(rows)
			t.Logf("%s: the %s arm's list on %s side breaks distance order at %d places: %q", label, kind, cutSides[at], len(breaks), breaks)
		}
		for _, problem := range cutWalkRules(kind, arm.limit, arm.head, arm.main) {
			t.Errorf("%s: %s", label, problem.text)
		}
		arms[kind] = arm
	}
	return arms
}

// cutWalkArmOf reads the meaning arm of kind in live, the head's statement, and in main: each
// side's walk (cutWalkWindows) and representative windows (cutWalkRepresentatives), and the
// eligible windows both share (cutWalkEligible), from raw, the arm's counts before any test.
func cutWalkArmOf(t *testing.T, database *store.Store, raw map[string]int, live, main explaintest.Statement, kind string) cutWalkArm {
	t.Helper()
	arm := cutWalkArm{kind: kind, limit: cutWalkLimit(kind),
		head: cutWalkSide{rows: cutWalkWindows(t, database, live, kind), representatives: cutWalkRepresentatives(t, database, live, kind)},
		main: cutWalkSide{rows: cutWalkWindows(t, database, main, kind), representatives: cutWalkRepresentatives(t, database, main, kind)}}
	eligible, unlimited := cutWalkEligible(t, database, main, kind, arm.limit, raw, arm.head.rows, arm.main.rows)
	arm.head.eligible, arm.main.eligible, arm.unlimited = eligible, eligible, unlimited
	return arm
}

// cutWalkWindows is the rows the walk of the meaning arm of kind in statement keeps, in the walk's
// own order: each its window's identity and, after a colon, its exact distance as distance::text
// gives it (float8's shortest exact form). An issue window's identity is its id, the issue's key,
// and every other window's is its id and, after a colon, its covers.
//
// It reads the walk's own output. Where the candidates join the walk to its issues afterwards,
// whose rows do not come in the walk's order, the walk is the MATERIALIZED member
// meaning_<kind>_walk of meaning_<kind>_candidates' own WITH list (searchAsOfKeptIssues,
// cutMainKeptIssues), and it reads that member, raised into the statement's own WITH list
// (cutWalkHoisted): for the comment and document arms on both sides, and for the ask and message
// arms on the head's side. Elsewhere it reads meaning_<kind>_candidates, which selects straight
// from the walk with no join: for the issue arm on both sides, and for the ask and message arms on
// main's (cutMainMeaningBody). It reads both sides under the meaning scan's settings
// (cutReadStrings).
func cutWalkWindows(t *testing.T, database *store.Store, statement explaintest.Statement, kind string) []string {
	t.Helper()
	columns, walk := "window_id || ':' || covers::text || ':' || distance::text", "meaning_"+kind+"_candidates"
	if kind == "issue" {
		columns = "id || ':' || distance::text"
	}
	if kind == "comment" || kind == "document" || strings.Contains(statement.SQL, cutWalkOpener(kind)) {
		statement.SQL, walk = cutWalkHoisted(t, statement.SQL, kind), "meaning_"+kind+"_walk"
	}
	rows := cutReadStrings(t, database, cutReading(t, statement, "select "+columns+" from "+walk))
	for _, row := range rows {
		if _, distance := cutWalkWindow(row); distance == "" {
			t.Fatalf("the %s arm's walk gave the row %q, with no distance", kind, row)
		} else if _, err := strconv.ParseFloat(distance, 64); err != nil {
			t.Fatalf("the %s arm's walk gave the row %q, whose distance does not read: %v", kind, row, err)
		}
	}
	return rows
}

// cutWalkOpener is the text that opens the candidates of the arm of kind where they hold the
// arm's walk as the MATERIALIZED member meaning_<kind>_walk of their own WITH list
// (searchAsOfKeptIssues, cutMainKeptIssues).
func cutWalkOpener(kind string) string {
	return "meaning_" + kind + "_candidates as (\n  with meaning_" + kind + "_walk as materialized ("
}

// cutWalkTest is the test of the window kind of the meaning arm of kind in its walk, as
// searchAsOfWindows and cutMainWindows write it.
func cutWalkTest(kind string) string {
	return "x.kind = '" + searchMeaningArmKinds[kind] + "' and x.embedding is not null"
}

// cutWalkHoisted is sql with the walk of an arm whose candidates hold it (cutWalkOpener), the
// MATERIALIZED member meaning_<kind>_walk of meaning_<kind>_candidates' own WITH list, raised into
// the statement's WITH list in the candidates' place, where a select can read it, and the
// candidates after it, reading it there: the comment and document arms' walk on both sides, and
// the ask and message arms' on the head's (cutWalkWindows). The walk's text and its
// materialization stay as they were.
func cutWalkHoisted(t *testing.T, sql, kind string) string {
	t.Helper()
	candidates, walk, issues := "meaning_"+kind+"_candidates", "meaning_"+kind+"_walk", "meaning_"+kind+"_issues"
	opener := cutWalkOpener(kind)
	closer := "\n  ),\n  " + issues + " as materialized ("
	if strings.Count(sql, opener) != 1 || strings.Count(sql, closer) != 1 {
		t.Fatalf("the meaning statement no longer holds %s as a member of %s's own WITH list", walk, candidates)
	}
	sql = strings.Replace(sql, opener, walk+" as materialized (", 1)
	return strings.Replace(sql, closer, "\n  ),\n  "+candidates+" as (\n  with "+issues+" as materialized (", 1)
}

// cutWalkRepresentatives is the representative window of each item of the meaning arm of kind in
// statement, by its owner (cutWalkOwner of its window id, or its id where it has none, as an issue
// has): the row meaning_<kind> gives the item, its kind, id, window_id, covers and r, as JSON.
func cutWalkRepresentatives(t *testing.T, database *store.Store, statement explaintest.Statement, kind string) map[string]string {
	t.Helper()
	rows := cutRelationRows(t, database, statement, "(select kind, id, window_id, covers, r from meaning_"+kind+" m("+cutMeaningColumns+"))", "id")
	byOwner := make(map[string]string, len(rows))
	for _, row := range rows {
		var representative struct {
			ID       string  `json:"id"`
			WindowID *string `json:"window_id"`
		}
		if err := json.Unmarshal([]byte(row), &representative); err != nil {
			t.Fatalf("read the %s arm's representative window %s: %v", kind, row, err)
		}
		owner := representative.ID
		if representative.WindowID != nil {
			owner = cutWalkOwner(*representative.WindowID)
		}
		if held, repeated := byOwner[owner]; repeated {
			t.Fatalf("the %s arm gives %s two representative windows: %s and %s", kind, owner, held, row)
		}
		byOwner[owner] = row
	}
	return byOwner
}

// cutWalkRawCounts is how many windows of each meaning arm's kind, by arm, stand at each exact
// distance from the query's vector before any test: the windows every arm's walk in statement
// reads (searchAsOfWindows), of its kind, project (every project's where statement names none) and
// model, with an embedding, embedded at or before cut. One read, by one statement, serves every
// case of a fixture, since no case changes embeddings.
func cutWalkRawCounts(t *testing.T, database *store.Store, cut asof.Cut, statement explaintest.Statement) map[string]map[string]int {
	t.Helper()
	arms := make(map[string]string, len(searchMeaningArmKinds))
	windowKinds := make([]string, 0, len(searchMeaningArmKinds))
	for arm, window := range searchMeaningArmKinds {
		arms[window] = arm
		windowKinds = append(windowKinds, window)
	}
	rows, err := database.Pool.Query(t.Context(), `select kind, (embedding <=> $1::vector)::text, count(*)
		from public.embeddings
		where kind = any($2) and embedding is not null and model = $3 and embedded_at <= $4 and ($5 = '' or project_key = $5)
		group by 1, 2`,
		statement.Args[cutArgVector], windowKinds, statement.Args[cutArgModel], cut.Time(), statement.Args[cutArgProject])
	if err != nil {
		t.Fatalf("count the windows of each distance: %v", err)
	}
	defer rows.Close()
	counts := make(map[string]map[string]int, len(arms))
	for rows.Next() {
		var kind, distance string
		var count int
		if err := rows.Scan(&kind, &distance, &count); err != nil {
			t.Fatalf("scan the windows of each distance: %v", err)
		}
		if counts[arms[kind]] == nil {
			counts[arms[kind]] = make(map[string]int)
		}
		counts[arms[kind]][distance] = count
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("count the windows of each distance: %v", err)
	}
	return counts
}

// cutWalkEligible is how many windows of each distance pass the test of the arm of kind, which
// cutWalkRules reads only for a side whose list, of sides, is full, as long as limit. raw is the
// arm's counts before any test (cutWalkRawCounts), which no count of eligible windows exceeds.
// Where a full list keeps fewer windows than raw counts at a distance either side keeps, it reads
// main's walk of the arm with its limit removed (cutWalkUnlimited), every window whose test passes
// at every distance, and answers that walk's counts and its rows. Elsewhere every full list keeps
// at least raw's count of each such distance, so no run crosses the limit, and it answers raw. raw
// is no eligibility of its own: newCutReadsCorpus renames the creating event of one comment of
// the tie group, and that comment's windows fail main's test.
func cutWalkEligible(t *testing.T, database *store.Store, main explaintest.Statement, kind string, limit int, raw map[string]int, sides ...[]string) (map[string]int, []string) {
	t.Helper()
	kept := make([]map[string]int, len(sides))
	distances := make(map[string]bool)
	for at, rows := range sides {
		kept[at] = cutWalkDistances(rows)
		for distance := range kept[at] {
			distances[distance] = true
		}
	}
	for at, rows := range sides {
		if len(rows) != limit {
			continue
		}
		for distance := range distances {
			if raw[distance] > kept[at][distance] {
				unlimited := cutWalkWindows(t, database, cutWalkUnlimited(t, main, kind), kind)
				return cutWalkDistances(unlimited), unlimited
			}
		}
	}
	return raw, nil
}

// cutWalkUnlimited is main, the frozen oracle's statement, with the limit of the walk of the arm of
// kind removed (cutMainWindows): its $7 for the issue arm, searchWindowLimit for every other.
func cutWalkUnlimited(t *testing.T, main explaintest.Statement, kind string) explaintest.Statement {
	t.Helper()
	walk := cutWalkTest(kind)
	limit := searchWindowLimit
	if kind == "issue" {
		limit = "limit $7"
	}
	start := strings.Index(main.SQL, walk)
	if start < 0 || strings.Count(main.SQL, walk) != 1 {
		t.Fatalf("main's statement holds %d walks of the %s arm, want 1", strings.Count(main.SQL, walk), kind)
	}
	end := strings.Index(main.SQL[start:], "\n       "+limit+"\n    ) w")
	if end < 0 {
		t.Fatalf("main's walk of the %s arm ends in no %s", kind, limit)
	}
	end += start + len("\n       ")
	main.SQL = main.SQL[:end] + main.SQL[end+len(limit):]
	return main
}

// cutReading is statement with final in place of its final select, the page, which it keeps as a
// member of its WITH list that nothing reads, so that the member still types every parameter the
// page reads.
func cutReading(t *testing.T, statement explaintest.Statement, final string) explaintest.Statement {
	t.Helper()
	boundary := strings.Index(statement.SQL, "\nselect t.total,")
	if boundary < 0 {
		t.Fatal("the meaning statement has no final page select")
	}
	statement.SQL = statement.SQL[:boundary] + ", unused_page as (" + statement.SQL[boundary:] + ")\n" + final
	return statement
}

// cutReadStrings runs statement, whose rows are one text each, under the meaning scan's settings
// (runSearchStatement), and answers its rows in the order it gives them, an empty list for none.
func cutReadStrings(t *testing.T, database *store.Store, statement explaintest.Statement) []string {
	t.Helper()
	read := []string{}
	runSearchStatement(t, t.Context(), database, statement.SQL, statement.Args, searchScanSettings(searchMeaningScan, time.Minute),
		func(row pgx.CollectableRow) error {
			value, err := pgx.RowTo[string](row)
			if err != nil {
				return err
			}
			read = append(read, value)
			return nil
		})
	return read
}

// cutRelationRows is each row of relation, a relation of statement's WITH list or a select over
// one, as JSON, in the order order gives (cutReading, cutReadStrings).
func cutRelationRows(t *testing.T, database *store.Store, statement explaintest.Statement, relation, order string) []string {
	t.Helper()
	return cutReadStrings(t, database, cutReading(t, statement, "select to_jsonb(cut_row)::text from "+relation+" cut_row order by "+order))
}

// cutSearchRoute is the route a routed page is served by, the key of asof.AbsentFields that its
// Dispatch-As-Of-Absent is held to.
const cutSearchRoute = "GET /api/v1/search/results"

// cutRoutedPage is one page of the routed search at a cut (cutRoutedPages): stage, which names it
// in a problem; head and main, what the routed statement and main's, with the routed arguments,
// give on a second run, through the production scanner (cutReadResponse); and the
// Dispatch-As-Of-Absent the route answered, absent, and the one main's page gives, expectedAbsent.
type cutRoutedPage struct {
	stage                  string
	head, main             model.SearchResponse
	absent, expectedAbsent string
}

// cutRoutedStatementBound gives a large-corpus routed meaning statement at a cut 60 s and its
// keyword fallback the usual 6 s, through the server's cutStatementBound. These tests check
// answers and reads, not speed, so the production 9 s meaning share must not decide a routed page
// under load. Routed reads get the same margin as direct comparison reads (cutReadResponse).
const cutRoutedStatementBound = 66 * time.Second

// cutRoutedPageCheck builds the check of one routed page's meaning answer at offset. A degraded
// answer ran no undegraded meaning statement; an empty first page contradicts this corpus's
// positive vectors. searchStatementSent fails on the check's answer, and cutControlDegradedPage
// requires the same check to find a routed meaning_timeout page.
func cutRoutedPageCheck(offset int) func(model.SearchResponse) string {
	return func(answer model.SearchResponse) string {
		if answer.Degraded != "" {
			return fmt.Sprintf("answered degraded %q: the routed page ran no undegraded meaning statement", answer.Degraded)
		}
		if offset == 0 && len(answer.Results) == 0 {
			return "answered no results: the fixture's positive vectors give real hits above the unchanged similarity floor"
		}
		return ""
	}
}

// cutControlDegradedPage routes the first page of search through a server on the same corpus
// whose meaning statement has 100 ms. holdMeaningStatements prevents it from answering before
// that bound, however fast the machine is. The keyword fallback keeps its usual 6 s and finds the
// keyword hit that the unchanged one_message_crosses_cap corpus supplies, the message whose text
// holds the query's word (cutReadsCrossingFixture), so the route answers a real meaning_timeout
// page rather than a stand-in response. The control fails unless that response is degraded
// meaning_timeout and the routed sites' undegraded-page check (cutRoutedPageCheck) reports
// meaning_timeout for it, and logs what that check found.
func cutControlDegradedPage(t *testing.T, database *store.Store, embedder *fakeEmbedder, cut asof.Cut, search cutSearch, label string) {
	t.Helper()
	statements := &statementCounter{}
	handler, _, _, _ := newRegisteredTestServer(t, testServerOptions{
		store: database, tracer: statements, embedder: embedder, cutStatementBound: searchKeywordBudgetAtACut + 100*time.Millisecond,
	})
	release := holdMeaningStatements(t, database)
	defer release()
	target := withAsOf(t, "/api/v1/search/results?"+search.query.Encode(), cut)
	var answer model.SearchResponse
	routed := searchStatementSent(t, statements, handler, target, cut.String(), "meaning statements",
		func(sql string) bool { return strings.Contains(sql, "meaning_comment_candidates") },
		func(answered model.SearchResponse) string {
			answer = answered
			return ""
		})
	if answer.Degraded != contracts.SearchDegradedMeaningTimeout {
		t.Fatalf("%s control routed page at offset 0: answered degraded %q, want %q", label, answer.Degraded, contracts.SearchDegradedMeaningTimeout)
	}
	problem := cutRoutedPageCheck(0)(answer)
	if !strings.Contains(problem, contracts.SearchDegradedMeaningTimeout) {
		t.Fatalf("%s control routed page at offset 0: cutRoutedPageCheck = %q, want it to report %q", label, problem, contracts.SearchDegradedMeaningTimeout)
	}
	t.Logf("%s control routed page at offset 0: cutRoutedPageCheck found %s", label, problem)
	cutRoutedStatement(t, routed, search.live, 0, label+" control routed page at offset 0")
}

// cutRoutedPages reads every page of the routed search of query at cut, at the default page size,
// from offset 0 until neither the routed statement nor main's has a reachable row left. Each page
// is one request through the route, as alice, which must answer undegraded and, at offset 0, with
// a result at least, since the fixture's positive vectors give real hits above the unchanged
// similarity floor. Its own meaning statement is captured (searchStatementSent) and held to live at
// the page's offset (cutRoutedStatement), and each hit it returns is held visible to alice
// (cutHitsVisible). The routed statement, and main with the routed arguments, then each run again,
// read through the production scanner, and the routed statement's second run must give the routed
// answer's results, ranks and counts, so that a comparison of the two runs compares the routed page.
// main's page gives the Dispatch-As-Of-Absent the routed page must carry (cutExpectedAbsent).
func cutRoutedPages(t *testing.T, database *store.Store, served *server, statements *statementCounter, handler http.Handler, cut asof.Cut, live, main explaintest.Statement, query url.Values, label string) []cutRoutedPage {
	t.Helper()
	capture := &cutCapture{handler: handler}
	var pages []cutRoutedPage
	for offset := 0; ; offset += searchDefaultLimit {
		paged := maps.Clone(query)
		if offset > 0 {
			paged.Set("offset", strconv.Itoa(offset))
		}
		page := cutRoutedPage{stage: fmt.Sprintf("routed page at offset %d", offset)}
		capture.last = nil
		routed := searchStatementSent(t, statements, capture, withAsOf(t, "/api/v1/search/results?"+paged.Encode(), cut), cut.String(), "meaning statements",
			func(sql string) bool { return strings.Contains(sql, "meaning_comment_candidates") },
			cutRoutedPageCheck(offset))
		if capture.last == nil {
			t.Fatalf("%s %s: the routed answer was not recorded", label, page.stage)
		}
		cutRoutedStatement(t, routed, live, offset, label+" "+page.stage)
		answered := decodeBody[model.SearchResponse](t, capture.last)
		cutHitsVisible(t, database, answered.Results, routed.Args[len(routed.Args)-1], label+" "+page.stage)
		page.head = cutReadResponse(t, database, routed, offset)
		if len(main.Args) < len(live.Args) {
			t.Fatalf("%s: the independent oracle lost routed arguments", label)
		}
		referenceArgs := append(slices.Clone(routed.Args), main.Args[len(live.Args):]...)
		page.main = cutReadResponse(t, database, explaintest.Statement{SQL: main.SQL, Args: referenceArgs}, offset)
		page.absent = capture.last.Header().Get(contracts.DispatchAsOfAbsentHeader)
		page.expectedAbsent = cutExpectedAbsent(t, served, cut, page.main)
		if !slices.Equal(cutIdentities(answered), cutIdentities(page.head)) || answered.Total != page.head.Total || answered.Reachable != page.head.Reachable {
			t.Errorf("%s %s: a second run of the routed statement gives %q, total %d, reachable %d, not the routed answer's %q, total %d, reachable %d",
				label, page.stage, cutIdentities(page.head), page.head.Total, page.head.Reachable, cutIdentities(answered), answered.Total, answered.Reachable)
		}
		pages = append(pages, page)
		if offset+searchDefaultLimit >= max(page.head.Reachable, page.main.Reachable) {
			return pages
		}
	}
}

// cutCapture serves each request through handler and keeps the recorder of the last one, so that
// the headers of the request searchStatementSent sends can be read.
type cutCapture struct {
	handler http.Handler
	last    *httptest.ResponseRecorder
}

func (c *cutCapture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.handler.ServeHTTP(w, r)
	c.last, _ = w.(*httptest.ResponseRecorder)
}

// cutRoutedStatement holds routed, the meaning statement a routed page sent, to live at that page's
// offset: live's SQL, and live's arguments with the page's offset.
func cutRoutedStatement(t *testing.T, routed, live explaintest.Statement, offset int, label string) {
	t.Helper()
	if len(routed.Args) != len(live.Args) {
		t.Fatalf("%s: the route sent %d arguments, the head's statement takes %d", label, len(routed.Args), len(live.Args))
	}
	if routed.SQL != live.SQL {
		first := 0
		for first < len(routed.SQL) && first < len(live.SQL) && routed.SQL[first] == live.SQL[first] {
			first++
		}
		around := func(sql string) string { return sql[max(0, first-120):min(len(sql), first+120)] }
		t.Errorf("%s: the route sent other SQL than the head's statement, %d bytes against %d, first apart at byte %d: the route's %q, the head's %q",
			label, len(routed.SQL), len(live.SQL), first, around(routed.SQL), around(live.SQL))
	}
	expected := slices.Clone(live.Args)
	expected[cutArgOffset] = offset
	for at := range expected {
		if !reflect.DeepEqual(routed.Args[at], expected[at]) {
			t.Errorf("%s: the route sent $%d as %#v, the head's statement takes %#v", label, at+1, routed.Args[at], expected[at])
		}
	}
}

// cutExpectedAbsent is the Dispatch-As-Of-Absent the production writer gives page, a page of raw
// scanned results at cut: the search handler's /query/broadened, which it leaves out of every
// answer at a cut (server.search), and what served.searchAsksAtTheCut leaves out of the page's ask
// hits (searchAskBlocksMovedStatement and asof.AsksWordingUnknownStatement, sent through the store
// bound to cut as a routed request's context binds them), named by pastAnswer.WriteHeader
// (asof.WriteHeaders). dispatchRequest sends no Dispatch-Trees header, so the routed page reads no
// display trees.
func cutExpectedAbsent(t *testing.T, served *server, cut asof.Cut, page model.SearchResponse) string {
	t.Helper()
	answer := &pastAnswer{ResponseWriter: httptest.NewRecorder(), route: cutSearchRoute, cut: cut, misnamed: misnamedAbsent}
	ctx := context.WithValue(asof.WithCut(t.Context(), cut), pastAnswerKey{}, answer)
	leaveOut(ctx, "/query/broadened")
	if len(page.Results) > 0 {
		if err := served.searchAsksAtTheCut(ctx, page.Results, false); err != nil {
			t.Fatalf("searchAsksAtTheCut over main's page: %v", err)
		}
	}
	answer.WriteHeader(http.StatusOK)
	return answer.Header().Get(contracts.DispatchAsOfAbsentHeader)
}

// cutReadResponse runs statement under the meaning scan's settings and reads its rows through the
// production scanner. offset is the page's offset, which the scanner records and does not apply.
func cutReadResponse(t *testing.T, database *store.Store, statement explaintest.Statement, offset int) model.SearchResponse {
	t.Helper()
	ctx := t.Context()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	for _, setting := range searchScanSettings(searchMeaningScan, time.Minute) {
		if _, err := tx.Exec(ctx, setting); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := tx.Query(ctx, statement.SQL, statement.Args...)
	if err != nil {
		t.Fatalf("run the meaning statement: %v", err)
	}
	defer rows.Close()
	// scanSearchRows reads every row; its limit is recorded in the answer and truncates nothing.
	response, err := scanSearchRows(rows, searchAtCutQuery, searchDefaultLimit, offset, false)
	if err != nil {
		t.Fatalf("scan the meaning statement's rows: %v", err)
	}
	return response
}

// cutResponseRows is response as rule 5 holds it (cutStageProblems): each result whole, at its
// position, as JSON that holds every field scanSearchRows fills and the rank's exact float64 bits,
// then a last row of its total and reachable counts.
func cutResponseRows(t *testing.T, response model.SearchResponse) []string {
	t.Helper()
	rows := make([]string, 0, len(response.Results)+1)
	for at, result := range response.Results {
		rows = append(rows, asJSON(t, map[string]any{
			"position": at + 1, "rank_bits": fmt.Sprintf("%016x", math.Float64bits(result.Rank)), "result": result,
		}))
	}
	return append(rows, fmt.Sprintf("total %d, reachable %d", response.Total, response.Reachable))
}

// cutIdentities is each result's kind, id and exact rank bits, at the result's position.
func cutIdentities(response model.SearchResponse) []string {
	identities := make([]string, len(response.Results))
	for at, result := range response.Results {
		identities[at] = fmt.Sprintf("%s:%s:%016x", result.Kind, result.ID, math.Float64bits(result.Rank))
	}
	return identities
}

// cutHitsVisible fails the test on each of results that actor, a visibility argument
// (refs.VisibilityArg), may not see.
func cutHitsVisible(t *testing.T, database *store.Store, results []model.SearchResult, actor any, label string) {
	t.Helper()
	for _, result := range results {
		kind, address := result.Kind, "$1"
		if kind == "document" {
			kind, address = "artifact", "(select ref_key from public.artifacts where id = $1::uuid)"
		}
		var visible bool
		if err := database.Pool.QueryRow(t.Context(), "select "+refs.VisibleKind(kind, address, "$2"), result.ID, actor).Scan(&visible); err != nil {
			t.Fatalf("read whether %s %s is visible: %v", result.Kind, result.ID, err)
		}
		if !visible {
			t.Errorf("%s: returned the hidden %s %s", label, result.Kind, result.ID)
		}
	}
}

// cutUnpaged is statement with its page over every row of the ranked list, legs_unique joined to
// fused, instead of the page its offset and size cut, so that it reads the full reachable
// sequence.
func cutUnpaged(t *testing.T, statement explaintest.Statement) explaintest.Statement {
	t.Helper()
	boundary := strings.Index(statement.SQL, "\nselect t.total,")
	if boundary < 0 || strings.Count(statement.SQL[boundary:], "(page r left join") != 1 {
		t.Fatal("the meaning statement's page and tail no longer have the shape cutUnpaged reads")
	}
	shown := strings.Replace(searchAsOfShown, "\npage as (", "\nunpaged_page as (", 1)
	shown = strings.ReplaceAll(shown, searchAsOfRankedPage, "unpaged_ranked")
	statement.SQL = statement.SQL[:boundary] + `,
unpaged_ranked as (
  select l.*, f.score, f.own_lead
    from legs_unique l join fused f using (kind, id)
)` + shown + strings.Replace(statement.SQL[boundary:], "(page r left join", "(unpaged_page r left join", 1)
	return statement
}

// cutReadsCrossingFixture adds the scenario one_message_crosses_cap to newCutReadsCorpus's
// fixture: a message of project's first issue, whose two paragraphs are two real blocks, with
// searchWindowCandidates+3 windows at one vector nearer the query's than any other window
// (crowdOneItemsWindows), their covers alternating between the two blocks. The message arm's list
// then fills with windows of that one message, and its run crosses the window limit with one
// owner, rule 3's case (cutWalkRules). It answers the new cut, the database's now, once the keyword
// table's fill has reached it (cutReadsCutNow).
func cutReadsCrossingFixture(t *testing.T, database *store.Store, handler http.Handler, embedder *fakeEmbedder, project string) asof.Cut {
	t.Helper()
	ctx := t.Context()
	var issue string
	if err := database.Pool.QueryRow(ctx, `select key from public.issues where project_key = $1 order by key limit 1`, project).Scan(&issue); err != nil {
		t.Fatalf("read the first issue of %s: %v", project, err)
	}
	message := createIssueMessage(t, handler, issue, map[string]any{"body": "First wibbleflorp passage.\n\nSecond wibbleflorp passage."}, "alice")
	blockRows, err := database.Pool.Query(ctx, `select block_id from public.message_blocks where message_id = $1::uuid order by block_id`, message.ID)
	if err != nil {
		t.Fatalf("read the blocks of message %s: %v", message.ID, err)
	}
	blocks, err := pgx.CollectRows(blockRows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("collect the blocks of message %s: %v", message.ID, err)
	}
	if len(blocks) < 2 {
		t.Fatalf("message %s of two paragraphs has %d blocks, want 2: its windows cover real blocks", message.ID, len(blocks))
	}
	crowdOneItemsWindows(t, database, embedder, "message", refs.ItemMessage.WindowOwnerKey(message.ID), project,
		searchWindowCandidates+3, angledVector(0.999, 2))
	if _, err := database.Pool.Exec(ctx, `update public.embeddings
		set covers = array[case when substring(id from '#c([0-9]+)$')::int % 2 = 0 then $2::text else $3::text end]
		where kind = 'message_block' and id like $1`, "message/"+message.ID+"#c%", blocks[0], blocks[1]); err != nil {
		t.Fatalf("cover the windows of message %s with its blocks: %v", message.ID, err)
	}
	cut := cutReadsCutNow(t, database, "embeddings", "search_text_versions", "message_blocks")
	t.Logf("one_message_crosses_cap: message %s holds %d windows at a cosine of 0.999, against the window limit of %d, covering its blocks %q; the cut is %s",
		message.ID, searchWindowCandidates+3, searchWindowCandidates, blocks, cut)
	return cut
}

// cutReadsDocumentAsk adds to newCutReadsCorpus's fixture, in project, an ask of no issue:
// alice's ask on a document of project (createProjectDocument), with one window of kind ask_part
// at a cosine of 0.98 with the query's vector, nearer than every window of the corpus (0.3 to
// 0.95, loadCutReadsWindows) and farther than the tie group's (0.99, newCutReadsCorpus), so that
// the ask arm's walk keeps it while the tie group stays the least distance of its list
// (cutControlTies). Its project is its document's, which the ask arm's item map reads through
// searchAsOfAskDocumentProject, since it has no issue to read it from. It waits for the server's
// detached work on the two writes (awaitBackgroundWrites, safeHorizon) and answers the ask's id;
// the caller takes its cut after it.
func cutReadsDocumentAsk(t *testing.T, database *store.Store, handler http.Handler, served *server, embedder *fakeEmbedder, project string) string {
	t.Helper()
	document := createProjectDocument(t, handler, project, "Reef notes", "# Reef notes\n\nThe passages of the reef.\n")
	asked := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+document.ID+"/asks",
		map[string]any{"question": "Which passage do the notes chart?"}, "alice")
	if asked.Code != http.StatusCreated {
		t.Fatalf("ask on the document %s of %s: status=%d body=%s", document.ID, project, asked.Code, asked.Body.String())
	}
	ask := decodeBody[model.Ask](t, asked).ID
	awaitBackgroundWrites(t, served)
	safeHorizon(t, served)
	if _, err := database.Pool.Exec(t.Context(), `
		insert into embeddings (kind, id, text_snapshot, content_hash, embedded_hash, model, embedding, embedded_at, covers, project_key)
		values ('ask_part', $1, 'the window of an ask of no issue', md5($1), md5($1), $2, $3::vector, now(), array['b1'], $4)`,
		refs.ItemAsk.WindowOwnerKey(ask)+"#c1", embedder.Identity(), embed.Literal(angledVector(0.98, 2)), project); err != nil {
		t.Fatalf("write the window of the ask %s on the document %s: %v", ask, document.ID, err)
	}
	return ask
}

// cutSides names the two sides of an arm's walk as a problem names them, the head's first.
var cutSides = [...]string{"the head's", "main's"}

// cutSidesKeep answers, for each side of an arm's walk in cutSides' order, whether its rows
// (cutWalkWindows), head's or main's, hold a window of owner (cutWalkOwner).
func cutSidesKeep(head, main []string, owner string) [len(cutSides)]bool {
	var kept [len(cutSides)]bool
	for at, rows := range [...][]string{head, main} {
		kept[at] = slices.ContainsFunc(rows, func(row string) bool { return cutWalkOwner(row) == owner })
	}
	return kept
}

// cutKeepsDocumentAsk fails the test unless the ask arm's walk keeps a window of ask, the ask of no
// issue cutReadsDocumentAsk wrote, on the head's side and on main's (arm, cutWalkArmOf): a search
// of one project whose ask map took an ask's project from its issue alone would drop it on the
// head's side, and a fixture whose walk no longer reaches it would test nothing.
func cutKeepsDocumentAsk(t *testing.T, arm cutWalkArm, ask, label string) {
	t.Helper()
	for at, kept := range cutSidesKeep(arm.head.rows, arm.main.rows, refs.ItemAsk.WindowOwnerKey(ask)) {
		if !kept {
			t.Errorf("%s: the ask arm's walk on %s side keeps no window of the ask %s, which has no issue and is on a document of the project searched",
				label, cutSides[at], ask)
		}
	}
}

// cutEventlessIssue is what cutReadsEventlessIssue wrote: issue, the key of the issue row with no
// whole-issue event in the project searched; message, the id of the message on it; the ids of its
// three asks: noBlock, with no block, blockHere, whose block is in a document of the project
// searched, and blockElsewhere, whose block is in a document of another project; otherIssue, the
// key of an issue row with no whole-issue event in that other project; and otherAsk, the id of its
// one ask, whose block is in a document of the project searched.
type cutEventlessIssue struct {
	issue, message, noBlock, blockHere, blockElsewhere, otherIssue, otherAsk string
}

// cutReadsEventlessIssue adds to newCutReadsCorpus's fixture, in project, an issue row with no
// whole-issue event, inserted into public.issues as cmd/dispatch-seed's writeIssues writes its
// rows (write_core.go): created now, before the cut the caller takes after it, and updated a day
// later, after that cut, so that the issues shadow holds no issue at the cut and
// asof.IssueUnchangedAfter does not hold of the row. On it alice writes a message and three asks
// through their routes, so that the keyword table holds each post's version at the cut and the
// asks shadow holds each ask there; each route appends an event of its own, which names the issue
// as its owner and is no whole-issue event. Of the asks, one has no block, one's block is in a
// document of project (createProjectDocument), and one's is in a document of another project,
// inserted into public.artifacts as cmd/dispatch-seed's writeDocument writes one (write_docs.go).
// It adds a second such issue row in that other project, with one ask whose block is in the
// document of project: the shape the seed's planAsks gives a block ask, as the third ask's is, and
// no route gives one, which only a statement whose walk reads every project's windows reads
// (cutBeforeFillKeepsOtherProjectAsk). Each block is written onto its ask's row as
// cmd/dispatch-seed's writeAsks writes one (write_items.go). Both documents are written before the
// cut, since main's test reads a document's project at the cut.
//
// Each post has one window, at a cosine of its own with the query's vector: nearer than every
// window of the corpus (0.3 to 0.95, loadCutReadsWindows) and farther than the tie group's (0.99,
// newCutReadsCorpus), and each ask's farther than the ask of no issue's too (0.98,
// cutReadsDocumentAsk), so that each walk reaches it and no run of more than one owner stands at a
// limit. The windows are inserted with no project, and embeddings_project_key_label (migration
// 20261110064913) gives each its owner's, which for each of them is its issue's project: the test
// fails otherwise, since a search of one project walks that project's windows alone. It fails,
// too, where a whole-issue event of either issue exists once the writes are done: each row must
// stay one with no whole-issue event. It waits for the server's detached work on the writes
// (awaitBackgroundWrites, safeHorizon) before it writes the windows.
func cutReadsEventlessIssue(t *testing.T, database *store.Store, handler http.Handler, served *server, embedder *fakeEmbedder, project string) cutEventlessIssue {
	t.Helper()
	ctx := t.Context()
	var other string
	if err := database.Pool.QueryRow(ctx, `select key from public.projects where key <> $1 order by key limit 1`, project).Scan(&other); err != nil {
		t.Fatalf("read a project other than %s: %v", project, err)
	}
	eventless := func(project, title string) string {
		var key string
		if err := database.Pool.QueryRow(ctx, `
			insert into public.issues (key, project_key, number, title, created_by, created_at, updated_at, rank)
			select $1::text || '-' || seeded.number, $1, seeded.number, $2, '{"kind":"user","id":"alice"}'::jsonb,
			       now(), now() + interval '1 day', lpad(seeded.number::text, 20, '0')
			  from (select coalesce(max(number), 0) + 1 as number from public.issues where project_key = $1) seeded
			returning key`, project, title).Scan(&key); err != nil {
			t.Fatalf("insert an issue row of %s with no event: %v", project, err)
		}
		return key
	}
	row := cutEventlessIssue{issue: eventless(project, "Chart the shoal before the survey"), otherIssue: eventless(other, "Chart the reef from the lagoon")}
	here := createProjectDocument(t, handler, project, "Shoal notes", "# Shoal notes\n\nThe soundings of the shoal.\n").ID
	var elsewhere string
	if err := database.Pool.QueryRow(ctx, `
		insert into public.artifacts (project_key, slug, name, kind, is_primary, created_by)
		values ($1, 'lagoon-notes', 'Lagoon notes', 'doc', false, '{"kind":"user","id":"alice"}'::jsonb)
		returning id::text`, other).Scan(&elsewhere); err != nil {
		t.Fatalf("insert a document of %s: %v", other, err)
	}
	row.message = createIssueMessage(t, handler, row.issue, map[string]any{"body": "The soundings of the shoal came back."}, "alice").ID
	ask := func(issue, question string) string {
		asked := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue+"/asks", map[string]any{"question": question}, "alice")
		if asked.Code != http.StatusCreated {
			t.Fatalf("ask on the issue %s: status=%d body=%s", issue, asked.Code, asked.Body.String())
		}
		return decodeBody[model.Ask](t, asked).ID
	}
	row.noBlock = ask(row.issue, "Which sounding do we trust?")
	row.blockHere = ask(row.issue, "Which chart holds the shoal?")
	row.blockElsewhere = ask(row.issue, "Which chart holds the lagoon?")
	row.otherAsk = ask(row.otherIssue, "Which chart holds the reef?")
	for _, block := range []struct{ ask, id, document string }{
		{row.blockHere, "shoal-chart", here}, {row.blockElsewhere, "lagoon-chart", elsewhere}, {row.otherAsk, "reef-chart", here},
	} {
		if _, err := database.Pool.Exec(ctx, `update public.asks set block_id = $2, block_artifact_id = $3::uuid where id = $1::uuid`,
			block.ask, block.id, block.document); err != nil {
			t.Fatalf("put the block of the ask %s in the document %s: %v", block.ask, block.document, err)
		}
	}
	awaitBackgroundWrites(t, served)
	safeHorizon(t, served)
	for _, window := range []struct {
		kind, owner, project string
		cosine               float64
	}{
		{"message_block", refs.ItemMessage.WindowOwnerKey(row.message), project, 0.985},
		{"ask_part", refs.ItemAsk.WindowOwnerKey(row.noBlock), project, 0.975},
		{"ask_part", refs.ItemAsk.WindowOwnerKey(row.blockHere), project, 0.97},
		{"ask_part", refs.ItemAsk.WindowOwnerKey(row.blockElsewhere), project, 0.965},
		{"ask_part", refs.ItemAsk.WindowOwnerKey(row.otherAsk), other, 0.96},
	} {
		cutWriteLabelledWindow(t, database, embedder, window.kind, window.owner, "a window of a post on an issue with no whole-issue event",
			window.cosine, window.project, window.owner)
	}
	var stateEvents int
	if err := database.Pool.QueryRow(ctx, `select count(*) from public.events where issue_key = any($1) and type = any($2)`,
		[]string{row.issue, row.otherIssue}, asof.IssueStateTypes()).Scan(&stateEvents); err != nil {
		t.Fatalf("count the whole-issue events of %s and %s: %v", row.issue, row.otherIssue, err)
	}
	if stateEvents != 0 {
		t.Fatalf("the issues %s and %s hold %d whole-issue events, want none: the fixture's rows must stay ones with no whole-issue event",
			row.issue, row.otherIssue, stateEvents)
	}
	return row
}

// cutWriteLabelledWindow writes one window of kind of the item whose window owner key owner names,
// with snapshot as its text, at a cosine of cosine with the query's vector, embedded now under
// embedder's identity and inserted with no project, and fails the test unless
// embeddings_project_key_label (migration 20261110064913) gives it project, its issue's; what
// names the item in the failure.
func cutWriteLabelledWindow(t *testing.T, database *store.Store, embedder *fakeEmbedder, kind, owner, snapshot string, cosine float64, project, what string) {
	t.Helper()
	var labelled string
	if err := database.Pool.QueryRow(t.Context(), `
		insert into embeddings (kind, id, text_snapshot, content_hash, embedded_hash, model, embedding, embedded_at, covers)
		values ($1, $2, $3, md5($2), md5($2), $4, $5::vector, now(), array['b1'])
		returning coalesce(project_key, '')`,
		kind, owner+"#c1", snapshot, embedder.Identity(), embed.Literal(angledVector(cosine, 2))).Scan(&labelled); err != nil {
		t.Fatalf("write the window of %s: %v", what, err)
	}
	if labelled != project {
		t.Fatalf("the window of %s took the project %q from embeddings_project_key_label, want %s, its issue's", what, labelled, project)
	}
}

// cutKeepsEventlessIssuePosts fails the test unless each side of the search of one project, the
// head's and main's (arms, cutSearchHolds), keeps of the posts on cutReadsEventlessIssue's issues,
// neither of which exists at the cut, what main's test keeps (cutMainMeaningBody): no window of the
// message, which main's inner join of the issue at the cut drops; none of the ask with no block,
// whose project main's coalesce(i.project_key, p.key) reads as null, with no issue at the cut and
// no document; a window of the ask whose block is in a document of the project searched, whose
// project that coalesce reads from the document; none of the ask whose block is in another
// project's document; and none of the other project's issue's ask, whose window is of that other
// project, so that neither side's walk reads it, though its block is in a document of the project
// searched. A fixture whose walks no longer reach these posts, or whose issues exist at the cut,
// would test nothing of them.
func cutKeepsEventlessIssuePosts(t *testing.T, arms map[string]cutWalkArm, row cutEventlessIssue, label string) {
	t.Helper()
	for _, post := range []struct {
		kind, owner, what, issue string
		kept                     bool
	}{
		{"message", refs.ItemMessage.WindowOwnerKey(row.message), "the message", row.issue, false},
		{"ask", refs.ItemAsk.WindowOwnerKey(row.noBlock), "the ask with no block", row.issue, false},
		{"ask", refs.ItemAsk.WindowOwnerKey(row.blockHere), "the ask whose block is in a document of the project searched", row.issue, true},
		{"ask", refs.ItemAsk.WindowOwnerKey(row.blockElsewhere), "the ask whose block is in a document of another project", row.issue, false},
		{"ask", refs.ItemAsk.WindowOwnerKey(row.otherAsk), "the ask of another project's issue whose block is in a document of the project searched", row.otherIssue, false},
	} {
		arm := arms[post.kind]
		for at, kept := range cutSidesKeep(arm.head.rows, arm.main.rows, post.owner) {
			if kept != post.kept {
				t.Errorf("%s: the %s arm's walk on %s side keeps a window of %s on the issue %s, which does not exist at the cut: %t, want %t",
					label, post.kind, cutSides[at], post.what, post.issue, kept, post.kept)
			}
		}
	}
}

// cutBeforeFillKeepsOtherProjectAsk holds the ask arm of search, a search of the project searched
// before the fill (cutSearchAt, filled false), to main's by rules 1 to 4 (cutWalkRules) and by
// rule 5 on its representative windows (cutStageProblems), and fails the test unless each side's
// walk keeps a window of row.otherAsk (cutSidesKeep), label naming the case: that ask, of an
// issue of another project that does not exist at the cut, with its block in a document of the
// project searched, main's test keeps, its coalesce(i.project_key, p.key) reading the document's
// project with i null. The routed search takes the statement of one project once the fill is
// done, so cutSearchHolds cannot hold this statement, and this check reads the one arm it changes.
func cutBeforeFillKeepsOtherProjectAsk(t *testing.T, database *store.Store, search cutSearch, row cutEventlessIssue, label string) {
	t.Helper()
	arm := cutWalkArmOf(t, database, search.raw["ask"], search.live, search.main, "ask")
	for _, problem := range cutArmProblems(label+" before the fill, representative windows of the ask arm", arm) {
		t.Errorf("%s before the fill: %s", label, problem.text)
	}
	for at, kept := range cutSidesKeep(arm.head.rows, arm.main.rows, refs.ItemAsk.WindowOwnerKey(row.otherAsk)) {
		if !kept {
			t.Errorf("%s before the fill: the ask arm's walk on %s side keeps no window of the ask %s of the issue %s of another project, which does not exist at the cut, whose block is in a document of the project searched",
				label, cutSides[at], row.otherAsk, row.otherIssue)
		}
	}
}

// cutControlBeforeFill plants, on a copy of search's head statement (cutSearchAt, filled false), an
// ask map whose project test reads the project of the ask's issue alone, else its document's, and
// so keeps no ask by its block's document: searchAsOfAsksOfEveryProject replaced, by its text, by
// the test that coalesce(searchAsOfIssueProject, searchAsOfAskDocumentProject) is the project
// searched (searchOneProject). That map drops row.otherAsk, and the control fails the test unless
// the head's side then keeps no window of it (cutSidesKeep), label naming the case.
func cutControlBeforeFill(t *testing.T, database *store.Store, search cutSearch, row cutEventlessIssue, label string) {
	t.Helper()
	if count := strings.Count(search.live.SQL, searchAsOfAsksOfEveryProject); count != 1 {
		t.Fatalf("%s: the head's statement before the fill holds %d of the ask map's project test, want 1: the control has nothing to plant on", label, count)
	}
	planted := search.live
	planted.SQL = strings.Replace(planted.SQL, searchAsOfAsksOfEveryProject,
		searchOneProject.of("coalesce("+searchAsOfIssueProject("k.issue_key")+", "+searchAsOfAskDocumentProject+")"), 1)
	kept := cutSidesKeep(cutWalkWindows(t, database, planted, "ask"), cutWalkWindows(t, database, search.main, "ask"),
		refs.ItemAsk.WindowOwnerKey(row.otherAsk))
	if kept[0] {
		t.Errorf("%s: the control made the ask map before the fill test the project of the ask's issue alone, and the check found no window of the ask %s missing on the head's side (main's side keeps it: %t)",
			label, row.otherAsk, kept[1])
		return
	}
	t.Logf("%s: the control made the ask map before the fill test the project of the ask's issue alone, and the check found the ask %s missing on the head's side", label, row.otherAsk)
}

// cutControlEventlessIssue plants, on a copy of search's head statement (search.live, the search
// of one project at cut), the ask and message arms' test that a post's issue exists at the cut
// (searchAsOfEntryIssueAtCut, one in each arm's searchAsOfPostWindows) replaced by true, by its
// text, as cutReadsMapControl plants its copy. The copy keeps the message on
// cutReadsEventlessIssue's issue, which main's inner join drops, and takes the present issue's
// project for that issue's ask with no block and its ask whose block is in another project's
// document, which main drops. It fails the test unless, in each of the two arms, the rules
// (cutWalkRules) or rule 5 on the arm's representative windows (cutStageProblems) find a problem
// on the copy, label naming the case.
func cutControlEventlessIssue(t *testing.T, database *store.Store, search cutSearch, cut asof.Cut, label string) {
	t.Helper()
	test := searchAsOfEntryIssueAtCut(cut.Literal())
	if count := strings.Count(search.live.SQL, test); count != 2 {
		t.Fatalf("%s: the head's statement holds %d of the post windows' test that the issue exists at the cut, want 2, one in the ask arm and one in the message arm: the control has nothing to plant on",
			label, count)
	}
	planted := search.live
	planted.SQL = strings.ReplaceAll(planted.SQL, test, "true")
	cutControlPostArms(t, database, search, planted, label, func(kind string) string {
		return "made the " + kind + " arm's test that a post's issue exists at the cut true"
	})
}

// cutControlPostFilters plants, on a copy of search's head statement (search.live, a search of one
// project at cut narrowed by a status or by an updated_since, cutReadsFilters), both of
// searchAsOfPostFilters' filters taken out of the held of each of the ask and message arms, by
// their text, as cutControlEventlessIssue plants its copy; searchAsOfPostWindows says what those
// filters test. It fails the test unless, in each of the two arms, the rules (cutWalkRules) or
// rule 5 on the arm's representative windows (cutStageProblems) find a problem on the copy, label
// naming the case.
func cutControlPostFilters(t *testing.T, database *store.Store, search cutSearch, cut asof.Cut, label string) {
	t.Helper()
	at := cut.Literal()
	planted := search.live
	for _, of := range []struct{ kind, table string }{{"ask", "asks"}, {"message", "messages"}} {
		filters := searchAsOfPostFilters(of.table, at)
		if count := strings.Count(planted.SQL, filters); count != 1 {
			t.Fatalf("%s: the head's statement holds %d of the status and updated_since filters of the %s arm's held, want 1: the control has nothing to plant on",
				label, count, of.kind)
		}
		planted.SQL = strings.Replace(planted.SQL, filters, "", 1)
	}
	cutControlPostArms(t, database, search, planted, label, func(kind string) string {
		return "took the status and updated_since filters out of the " + kind + " arm's held"
	})
}

// cutControlPostArms holds the ask and the message arm of planted, a copy of search's head
// statement on which a control planted a fault, to main's (cutArmProblems), and fails the test
// unless each arm gives a problem, label naming the case. did is what the control did to the arm
// of a kind, as the failure and the log name it.
func cutControlPostArms(t *testing.T, database *store.Store, search cutSearch, planted explaintest.Statement, label string, did func(kind string) string) {
	t.Helper()
	for _, kind := range []string{"ask", "message"} {
		arm := cutWalkArmOf(t, database, search.raw[kind], planted, search.main, kind)
		problems := cutArmProblems(label+" representative windows of the "+kind+" arm", arm)
		if len(problems) == 0 {
			t.Errorf("%s: the control %s, and neither the rules nor rule 5 found a problem", label, did(kind))
			continue
		}
		t.Logf("%s: the control %s, and the checker found it: %s", label, did(kind), problems[0].text)
	}
}

// cutArmProblems is the problems of arm by rules 1 to 4 (cutWalkRules) and by rule 5 on its
// representative windows (cutStageProblems), the stage stage names.
func cutArmProblems(stage string, arm cutWalkArm) []cutRuleProblem {
	return slices.Concat(cutWalkRules(arm.kind, arm.limit, arm.head, arm.main),
		cutStageProblems(stage, arm.head.representativeRows(), arm.main.representativeRows()))
}

// cutReadsEditedComment adds to newCutReadsCorpus's fixture, in project, rule 5's case of the
// updated_since filter at the cut (searchAsOfWrittenSince): a comment created before the filter's
// time and edited after it, before the cut. It takes, of the comments on project's issues that a
// person wrote, with a creating event, and that are neither deleted, edited, replies nor in an
// ask's thread, the one written first: one of the synthetic corpus's, written in its span, long
// before the median of the times the posts were last written, which the filter takes
// (cutReadsFilters).
// It edits that comment through PATCH /api/v1/comments/{id} as its author (editThreadComment),
// which sets its edited_at to the edit's time (editCommentAs), the database's now, after every
// time of the corpus's span. It waits for the server's detached work on the edit
// (awaitBackgroundWrites, safeHorizon), then gives the comment one window at a cosine of 0.952
// with the query's vector, nearer than every window of the corpus (0.3 to 0.95,
// loadCutReadsWindows) and farther than the tie group's (0.99, newCutReadsCorpus), so that the
// comment arm's walk reaches it, inserted with no project, which embeddings_project_key_label
// gives it from the comment's issue (cutWriteLabelledWindow): the test fails otherwise, since a
// search of one project walks that project's windows alone. It answers the comment's id; the
// caller takes its cut after it, and holds the comment's times to the filter's
// (cutEditedCommentStraddles).
func cutReadsEditedComment(t *testing.T, database *store.Store, handler http.Handler, served *server, embedder *fakeEmbedder, project string) string {
	t.Helper()
	ctx := t.Context()
	var comment, author, body string
	if err := database.Pool.QueryRow(ctx, `
		select c.id::text, c.author->>'id', c.body
		  from public.comments c join public.issues i on i.key = c.issue_key
		 where i.project_key = $1 and c.author->>'kind' = 'user' and c.deleted_at is null and c.edited_at is null
		   and c.reply_to is null and c.ask_id is null
		   and exists (select from public.events e
		                where e.payload->>'id' = c.id::text and e.type in ('comment.created', 'comment.answered'))
		 order by c.created_at, c.id limit 1`, project).Scan(&comment, &author, &body); err != nil {
		t.Fatalf("read the first comment a person wrote on an issue of %s: %v", project, err)
	}
	editThreadComment(t, handler, comment, body+" Edited after the time the search narrows by.", author)
	awaitBackgroundWrites(t, served)
	safeHorizon(t, served)
	cutWriteLabelledWindow(t, database, embedder, refs.ItemComment.WindowKind(), refs.ItemComment.WindowOwnerKey(comment),
		"the window of a comment edited after the time the search narrows by", 0.952, project, "the comment "+comment)
	return comment
}

// cutEditedCommentStraddles fails the test unless comment, the comment cutReadsEditedComment
// edited, was created before since, the updated_since of the search that filter narrows, and
// edited at or after it and before cut (searchAsOfWrittenSince). A fixture whose comment does not
// straddle since tests nothing of it.
func cutEditedCommentStraddles(t *testing.T, database *store.Store, comment string, since time.Time, cut asof.Cut) {
	t.Helper()
	var created time.Time
	var edited *time.Time
	if err := database.Pool.QueryRow(t.Context(), `select created_at, edited_at from public.comments where id = $1::uuid`, comment).Scan(&created, &edited); err != nil {
		t.Fatalf("read the times of the comment %s: %v", comment, err)
	}
	if edited == nil || !created.Before(since) || edited.Before(since) || !edited.Before(cut.Time()) {
		t.Fatalf("the comment %s was created at %s and edited at %v, want created before the updated_since %s and edited at or after it, before the cut %s",
			comment, created, edited, since, cut)
	}
	t.Logf("the comment %s was created at %s, before the updated_since %s, and edited at %s, before the cut %s", comment, created, since, *edited, cut)
}

// cutKeepsEditedComment fails the test unless the comment arm's walk of the search narrowed by the
// updated_since keeps a window of comment, the comment cutReadsEditedComment edited, on the head's
// side and on main's (arm, cutSearchHolds): its text was last written at its edit, after the
// filter's time, and a fixture whose walk no longer reaches it would test nothing of it.
func cutKeepsEditedComment(t *testing.T, arm cutWalkArm, comment, label string) {
	t.Helper()
	for at, kept := range cutSidesKeep(arm.head.rows, arm.main.rows, refs.ItemComment.WindowOwnerKey(comment)) {
		if !kept {
			t.Errorf("%s: the comment arm's walk on %s side keeps no window of the comment %s, created before the updated_since and edited after it",
				label, cutSides[at], comment)
		}
	}
}

// cutControlEditedComment plants, on a copy of search's head statement (the search narrowed by the
// updated_since, at its cut), null::timestamptz in place of each comment arm's edited_at at the cut
// inside its updated_since filter (searchAsOfWrittenSince), by its text, so that each keeps a
// comment by its created_at alone: first the meaning comment arm's
// (searchAsOfMeaningCommentEditedAt, the comment's present row's where no state event of it is
// after the cut, else the comments shadow's), then the keyword comment arm's read of the comments
// shadow (searchAsOfEditedAt), which the meaning arm's held in its else. Each must stand in the
// statement once when the control plants it, or the control has nothing to plant on and fails the
// test. comment, the comment cutReadsEditedComment edited, was created before the updated_since and
// edited before the cut, with no state event after it, so the meaning arm reads its present row's
// edited_at, the path the control plants on. The copy drops comment, which main keeps, and the
// control fails the test unless rule 5 on the meaning comment arm's representative windows
// (cutStageProblems), the copy's against main's side of arm, the comment arm cutSearchHolds read
// for search, then finds a problem that names it, label naming the case.
func cutControlEditedComment(t *testing.T, database *store.Store, search cutSearch, arm cutWalkArm, comment, label string) {
	t.Helper()
	planted := search.live
	for _, read := range []struct{ arm, text string }{
		{"meaning comment arm's edited_at at the cut", searchAsOfMeaningCommentEditedAt},
		{"keyword comment arm's read of a comment's edited_at at the cut from the comments shadow", searchAsOfEditedAt("comments", "c.id")},
	} {
		if count := strings.Count(planted.SQL, read.text); count != 1 {
			t.Fatalf("%s: the head's statement holds %d of the %s, want 1 where the control plants it: the control has nothing to plant on",
				label, count, read.arm)
		}
		planted.SQL = strings.Replace(planted.SQL, read.text, "null::timestamptz", 1)
	}
	head := cutWalkSide{representatives: cutWalkRepresentatives(t, database, planted, "comment")}
	problems := cutStageProblems(label+" representative windows of the comment arm", head.representativeRows(), arm.main.representativeRows())
	found := make([]string, len(problems))
	for at, problem := range problems {
		if strings.Contains(problem.text, comment) {
			t.Logf("%s: the control read the comments' created_at in place of their edited_at at the cut, and rule 5 found it: %s", label, problem.text)
			return
		}
		found[at] = problem.text
	}
	t.Errorf("%s: the control read the comments' created_at in place of their edited_at at the cut, and rule 5 found no problem naming the comment %s, created before the updated_since and edited after it; it found %q",
		label, comment, found)
}

// cutReadsCutNow answers a cut at the database's now, once the keyword table's fill has reached
// it, with tables, those the fixture wrote to since the last analyze of them, vacuumed and
// analyzed.
func cutReadsCutNow(t *testing.T, database *store.Store, tables ...string) asof.Cut {
	t.Helper()
	ctx := t.Context()
	var now time.Time
	if err := database.Pool.QueryRow(ctx, "select clock_timestamp()").Scan(&now); err != nil {
		t.Fatal(err)
	}
	cut := asof.CutAt(now)
	fillTextVersionsPast(t, database, cut)
	for _, table := range tables {
		if _, err := database.Pool.Exec(ctx, "vacuum analyze public."+table); err != nil {
			t.Fatal(err)
		}
	}
	return cut
}

// cutReadsHistoricalRatio is rule 6's budget: the existing historical-search budget, at most 1.5
// times the present arm's blocks after subtracting only the extra candidate-walk buffers the
// historical arm reads. cutReadsTinyPostBudget bounds the tiny ask and message tables' metadata
// per checked window instead, where the present arm reads its posts whole.
// https://github.com/cybermonklabs/legion/pull/6941
// dispatch://INFRA-3786/comment/4362edbd-4927-4ede-81b6-ac754de8a048
// dispatch://INFRA-3786/comment/aec72ecd-6185-423d-95f7-3a4c05208a0b
const cutReadsHistoricalRatio = 1.5

var cutReadsTinyPostBudget = map[string]float64{"ask": 19.5, "message": 18}

// cutReadsCostProblems holds the reads of each meaning arm of kinds (every indexed kind where
// kinds is empty) under past, the head's statement of a search at a cut, to the same arm's reads
// under present, the current present-time statement of the same search, each measured in the same
// run (cutReadsArmBlocks), by rule 6: no arm reads more than its historical budget
// (cutReadsHistoricalRatio, cutReadsTinyPostBudget). The answer oracle stays separate from this
// live cost comparison, so changing candidate indexes does not freeze the cost baseline to an
// obsolete exact-sort statement. It answers, by the arm's kind, the text of a problem of rule 6
// for each arm past its budget and for each arm either side measured no blocks or no walk of, so
// a missing observation fails instead of passing, and none for an arm that holds. It logs each arm
// both sides measured, label naming the case, and, for an arm with a problem, that arm by scan
// under each side's statement.
func cutReadsCostProblems(t *testing.T, past, present map[string]cutReadsArm, label string, kinds ...string) map[string]string {
	t.Helper()
	problems := make(map[string]string)
	if len(kinds) == 0 {
		kinds = searchIndexedKinds[:]
	}
	for _, kind := range kinds {
		then, now := past[searchMeaningArmKinds[kind]], present[searchMeaningArmKinds[kind]]
		if then.blocks == 0 || now.blocks == 0 || then.walk == 0 || now.walk == 0 {
			problems[kind] = fmt.Sprintf("rule 6: the %s arm has incomplete measured reads (present %.0f blocks / %.0f walk, historical %.0f blocks / %.0f walk)",
				kind, now.blocks, now.walk, then.blocks, then.walk)
			continue
		}
		adjusted := then.blocks - max(then.walk-now.walk, 0)
		ratio := adjusted / now.blocks
		t.Logf("READ COST %s arm=%s present=%.0f historical=%.0f adjusted_ratio=%.3f present_walk=%.0f historical_walk=%.0f checked=%.0f",
			label, kind, now.blocks, then.blocks, ratio, now.walk, then.walk, then.checked)
		budget, tiny := cutReadsTinyPostBudget[kind]
		if tiny && now.wholePosts && then.checked > 0 {
			if perWindow := then.perWindow(); perWindow > budget {
				problems[kind] = fmt.Sprintf("rule 6: the %s arm reads %.2f metadata buffers per checked window, above %.2f", kind, perWindow, budget)
			}
		} else if ratio > cutReadsHistoricalRatio {
			problems[kind] = fmt.Sprintf("rule 6: the %s arm reads %.0f adjusted historical buffers, %.3f times the %.0f present buffers, above %.1f",
				kind, adjusted, ratio, now.blocks, cutReadsHistoricalRatio)
		}
		if _, failed := problems[kind]; failed {
			t.Logf("%s: historical %s arm by scan:\n%s", label, kind, then.reads)
			t.Logf("%s: present-time %s arm by scan:\n%s", label, kind, now.reads)
		}
	}
	return problems
}

// cutReadsCostHolds fails the test on each problem rule 6 finds (cutReadsCostProblems) between
// past and present, the reads of each meaning arm of kinds under the head's statement of a search
// at a cut and under the present-time statement of the same search, label naming the case.
func cutReadsCostHolds(t *testing.T, past, present map[string]cutReadsArm, label string, kinds ...string) {
	t.Helper()
	problems := cutReadsCostProblems(t, past, present, label, kinds...)
	for _, kind := range searchIndexedKinds {
		if problem, found := problems[kind]; found {
			t.Errorf("%s: %s", label, problem)
		}
	}
}

// cutReadsVersionProblem holds the kind arm under head, the head's reads of the original
// scenario's search at its cut (cutReadsArmBlocks, cutReadsFilters), to reading at least one version
// and fewer versions than the windows it checks: 0 < versionReads < checked. The filter is
// updated_since for the comment arm and status_<status> for the issue and document arms, and
// label names it. Each filter keeps some of that arm's windows and drops others, so an arm that
// applies its row filters before its version read reads fewer versions than the windows it
// checks; an arm that reads the version first reads one for each. This check does not depend on
// the plan of either reference statement. Rule 6 alone does not hold that order: a version read
// before the row filters can stay within the arm's budget and pass rule 6.
//
// It answers a problem naming both counts, or "" where the arm holds, and logs both in every
// case, label naming it. cutControlReadsVersion plants a version read before the filters
// and fails unless this checker finds it.
func cutReadsVersionProblem(t *testing.T, head map[string]cutReadsArm, kind, label string) string {
	t.Helper()
	arm := head[searchMeaningArmKinds[kind]]
	t.Logf("VERSION READS %s arm=%s version_reads=%.0f checked=%.0f", label, kind, arm.versionReads, arm.checked)
	if arm.versionReads > 0 && arm.versionReads < arm.checked {
		return ""
	}
	return fmt.Sprintf("the %s arm reads its version %.0f times for %.0f windows it checks under the head's statement at the cut, want at least one version read and fewer than the windows checked",
		kind, arm.versionReads, arm.checked)
}

// cutReadsVersionHolds fails the test on the problem cutReadsVersionProblem finds in the kind
// arm under head, the head's reads of a search at its cut, label naming the case.
func cutReadsVersionHolds(t *testing.T, head map[string]cutReadsArm, kind, label string) {
	t.Helper()
	if problem := cutReadsVersionProblem(t, head, kind, label); problem != "" {
		t.Errorf("%s: %s", label, problem)
	}
}

// cutReadsHold reads each meaning arm of live and of present, the head's statement of one search
// at one cut and the current present-time statement of the same search (cutReadsArmBlocks), holds
// them by rule 6 (cutReadsCostHolds), label naming the case, and answers the head's and the
// present's reads: the version-read check reads the head's (cutReadsVersionHolds), and the
// controls of rule 6 read against the present's.
func cutReadsHold(t *testing.T, database *store.Store, live, present explaintest.Statement, label string) (headReads, presentReads map[string]cutReadsArm) {
	t.Helper()
	presentReads = cutReadsArmBlocks(t, database, present)
	headReads = cutReadsArmBlocks(t, database, live)
	cutReadsCostHolds(t, headReads, presentReads, label)
	return headReads, presentReads
}

// cutControlReadsPresentAsPast is the control of rule 6's checker (cutReadsCostProblems) on two
// sides that run one statement: present, the present-time statement of a search, read again
// (cutReadsArmBlocks) as the head's side, against presentReads, the reads of present the case read
// as the reference side. It fails the test, naming the arm and both numbers, unless the checker
// finds no problem and each meaning arm reads the same blocks on both sides: a checker that finds
// a problem where both sides run one statement, or a count that moves from one run of a statement
// to the next, would judge noise. label names the case.
func cutControlReadsPresentAsPast(t *testing.T, database *store.Store, present explaintest.Statement, presentReads map[string]cutReadsArm, label string) {
	t.Helper()
	label += " control with the present-time statement on both sides"
	again := cutReadsArmBlocks(t, database, present)
	problems := cutReadsCostProblems(t, again, presentReads, label)
	for _, kind := range searchIndexedKinds {
		if problem, found := problems[kind]; found {
			t.Errorf("%s: the checker found a problem for identical statements: %s", label, problem)
		}
		past, now := again[searchMeaningArmKinds[kind]], presentReads[searchMeaningArmKinds[kind]]
		if past.blocks != now.blocks {
			t.Errorf("%s: the %s arm reads %.0f blocks on one side and %.0f on the other, want identical reads",
				label, kind, past.blocks, now.blocks)
		}
	}
}

// cutReadsPlantedScan is the test cutControlReadsExtraScan plants in the walk of each meaning arm:
// true of every window, through two independent uncorrelated subqueries that each scan the whole
// of embeddings and read each row's vector, which vector_dims detoasts. Two scans make a fault
// large enough to exceed the 1.5 times budget, not merely a few buffers more, and their different
// predicates prevent common-subplan reuse. Neither is a candidate walk, so neither falls into the
// extra-walk allowance. The walk keeps the windows it kept, and the arm reads more.
const cutReadsPlantedScan = `(
  (select count(*) from public.embeddings planted_a where vector_dims(planted_a.embedding) > 0) +
  (select count(*) from public.embeddings planted_b where vector_dims(planted_b.embedding) > 1)
) >= 0`

// cutControlReadsExtraScan plants the fault of rule 6 on a copy of head, the head's statement of a
// search at a cut: cutReadsPlantedScan beside the test of the window kind in the walk of each
// meaning arm (searchAsOfWindows), by its text, which head must hold once for each arm, so that a
// plant that did not take fails the test. It reads the copy as cutReadsArmBlocks reads head, and
// fails the test unless rule 6's checker (cutReadsCostProblems), against presentReads, the reads
// of the present-time statement of the same search, finds every meaning arm of the copy past its
// budget (cutControlReadsFound); label names the case.
func cutControlReadsExtraScan(t *testing.T, database *store.Store, head explaintest.Statement, presentReads map[string]cutReadsArm, label string) {
	t.Helper()
	label += " control with two extra full-vector scans in each arm"
	planted := head
	for _, kind := range searchIndexedKinds {
		walk := cutWalkTest(kind)
		if count := strings.Count(planted.SQL, walk); count != 1 {
			t.Fatalf("%s: the head's statement holds %d of the %s arm's walk test %q, want 1: the control has nothing to plant on", label, count, kind, walk)
		}
		planted.SQL = strings.Replace(planted.SQL, walk, walk+" and "+cutReadsPlantedScan, 1)
	}
	reads := cutReadsArmBlocks(t, database, planted)
	problems := cutReadsCostProblems(t, reads, presentReads, label)
	for _, kind := range searchIndexedKinds {
		cutControlReadsFound(t, label, kind, "planted two extra full-vector scans in the "+kind+" arm's walk", reads, presentReads, problems)
	}
}

// cutControlReadsDoubledCheck plants a fault of rule 6 in the comment arm's check of each window,
// where cutControlReadsExtraScan plants one in each arm's walk: on a copy of head, the head's
// statement of a search of one project at a cut, the comment arm makes its check once for each
// comment owner its walk reaches (searchAsOfWindows' comment_owner_checks), and the copy makes that
// check once more for each window its walk hands up, as an arm without the owner checks would: a
// test of each window, as comment_exact_windows materializes it (cutReadsPlantInCommentWindows),
// that a count of the rows of the check, reading the comment's present row itself where the owner
// check reads the row its batch read, is at least 0. Every count is, so the walk keeps the windows
// it kept, and the plan above the materialized windows stays as it was. The control finds the check
// by its text (cutReadsOwnerCheck), which head must hold once, so that a plant that did not take
// fails the test. It reads the copy as cutReadsArmBlocks reads head, and fails the test unless
// rule 6's checker (cutReadsCostProblems), against presentReads, the reads of the present-time
// statement of the same search, finds the copy's comment arm past its budget
// (cutControlReadsFound); label names the case.
//
// Its callers plant it for every reader in the cases of cutReadsEachCase where rule 6 can see it
// (cutReadsDoubledCheckSeen), where the head's arm checks each owner its walk reaches, so the
// copy's extra reads are the cost of checking each window where the arm checks each owner: the
// cost the owner checks save.
func cutControlReadsDoubledCheck(t *testing.T, database *store.Store, head explaintest.Statement, presentReads map[string]cutReadsArm, label string) {
	t.Helper()
	label += " control of rule 6 with the comment arm's check made once more for each window"
	check := cutReadsOwnerCheck(t, head.SQL, label)
	const batched, own = "from (select lookup.*) c\n", "from public.comments c\n"
	if count := strings.Count(check, batched); count != 1 {
		t.Fatalf("%s: the comment arm's owner check reads %d batched owner rows, want 1: the control has nothing to plant on", label, count)
	}
	perWindow := strings.ReplaceAll(strings.Replace(check, batched, own, 1), "e.owner_id", windowItemUUID)
	planted := head
	planted.SQL = cutReadsPlantInCommentWindows(t, head.SQL, "("+perWindow+") twice", label)
	reads := cutReadsArmBlocks(t, database, planted)
	cutControlReadsFound(t, label, "comment", "made the comment arm's check once more for each window", reads, presentReads, cutReadsCostProblems(t, reads, presentReads, label))
}

// cutReadsDoubledCheckSeen reports whether rule 6 can see cutControlReadsDoubledCheck's fault in
// the case of cutReadsEachCase where one item in every changed after the cut (none where every is
// 0): with no item and with one in twenty changed it can, and with one in two changed it cannot.
//
// Rule 6 cannot see a doubled comment-arm check with one in two changed. There the present-time
// comment arm walks more windows, so its budget grows, while the head's arm walks as before.
// Measured on newCutReadsCorpus's fixture in TestASearchAtACutReadsNoMoreThanThePresentWhenNearestItemsFail,
// comment arm, every reader: the head read 13,246 blocks; the copy with the check made once more
// for each window read 33,040; the present-time arm read 26,217, 22,864 of them in its walk; so the
// copy reads 1.260 times the present's, inside the budget of cutReadsHistoricalRatio (1.5), and
// rule 6 finds nothing. In the same run the copy read 2.107 times the present's with no item
// changed and 1.861 times with one in twenty changed, where rule 6 finds it. This is a blind spot of
// rule 6, not a property of the fault: the case stays in cutReadsEachCase and holds the head to
// rule 6, and no larger fault is planted there to make the control fire.
func cutReadsDoubledCheckSeen(every int) bool {
	return every != 2
}

// cutControlReadsVersion plants a version read before the row filters of each arm of kinds on one
// copy of head, the head's statement of the original scenario's search of one project at cut: the
// comment arm under updated_since, the issue and document arms under status_<status>. For the
// issue and document arms it finds by its text each arm's test of a window's visibility, which the
// copy must hold once, and after that test and before the arm's check, it tests that a count of
// the window item's version is at least 0: the issue's version at the cut (searchAsOfVersionAt),
// or the document's newest version, as each arm reads it. The comment arm makes its check once for
// each owner (searchAsOfWindows' comment_owner_checks), so its plant, as cutControlReadsDoubledCheck's
// is, is the same count of the comment's version at the cut in a test of each of the arm's windows
// as comment_exact_windows materializes them (cutReadsPlantInCommentWindows). Every count is at
// least 0, so the copy keeps the windows head keeps and reads a version for every window each arm
// of kinds checks, before the row filters.
//
// It reads the copy once, as cutReadsArmBlocks reads head: each plant is in its own arm, and
// cutReadsArmBlocks counts an arm's version reads from that arm's nodes alone. For each kind it
// fails unless the version-read checker (cutReadsVersionProblem) finds versionReads >= checked in
// that kind's arm, with at least one window checked, and logs what the checker found, label
// naming the case. Its caller plants it with nothing changed and reader=all: for the comment arm
// beside cutControlEditedComment on updated_since, and for the issue and document arms on the
// status search.
func cutControlReadsVersion(t *testing.T, database *store.Store, head explaintest.Statement, cut asof.Cut, kinds []string, label string) {
	t.Helper()
	kindLabel := func(kind string) string {
		return label + " control with the " + kind + "'s version read before the row filters"
	}
	planted := head
	for _, kind := range kinds {
		var visibility, probe string
		switch kind {
		case "issue":
			visibility = searchAsOfVisibleItem(kind, "e.id", searchMeaningSeenParam)
			probe = searchAsOfVersionAt(kind, "e.id", "n.body", cut.Literal())
		case "document":
			visibility = searchAsOfVisibleDocument(windowOwnerUUID, searchMeaningSeenParam)
			probe = "(select v.number from public.artifact_versions v where v.artifact_id = " + windowOwnerUUID + " order by v.number desc limit 1) v"
		case "comment":
			probe = searchAsOfVersionAt(kind, windowItemUUID+"::text", "n.body", cut.Literal())
			planted.SQL = cutReadsPlantInCommentWindows(t, planted.SQL, probe, kindLabel(kind))
			continue
		default:
			t.Fatalf("%s: no version-read control for the %s arm", kindLabel(kind), kind)
		}
		planted.SQL = cutReadsPlantBeforeCheck(t, planted.SQL, visibility, probe, kindLabel(kind))
	}
	reads := cutReadsArmBlocks(t, database, planted)
	for _, kind := range kinds {
		problem := cutReadsVersionProblem(t, reads, kind, kindLabel(kind))
		arm := reads[searchMeaningArmKinds[kind]]
		if problem != "" && arm.checked > 0 && arm.versionReads >= arm.checked {
			t.Logf("%s: the control read the %s's version before the row filters, and the checker found it: %s", kindLabel(kind), kind, problem)
			continue
		}
		t.Errorf("%s: the control read the %s's version before the row filters, and the checker did not find versionReads >= checked: the copy reads %.0f versions for %.0f windows checked; problem %q",
			kindLabel(kind), kind, arm.versionReads, arm.checked, problem)
	}
}

// cutReadsCommentWindowsEnd is the end of comment_exact_windows, the comment arm's windows of a
// search of one project at a cut, materialized once in walk order before the arm reads their
// owners (searchAsOfWindows): a test placed before it tests each window the walk reads, under the
// alias e, and the plan above the materialized windows does not change.
const cutReadsCommentWindowsEnd = "), comment_owner_rows as materialized ("

// cutReadsPlantInCommentWindows adds a count of probe, a from item over e, to each window
// comment_exact_windows materializes in sql. The count is always at least zero, so it keeps the
// same windows. sql must hold the end of comment_exact_windows once; otherwise it fails the test
// with label and the count.
func cutReadsPlantInCommentWindows(t *testing.T, sql, probe, label string) string {
	t.Helper()
	if count := strings.Count(sql, cutReadsCommentWindowsEnd); count != 1 {
		t.Fatalf("%s: the statement holds %d ends of the comment arm's materialized windows, want 1: the control has nothing to plant on", label, count)
	}
	return strings.Replace(sql, cutReadsCommentWindowsEnd,
		" where (select count(*) from "+probe+") >= 0\n              "+cutReadsCommentWindowsEnd, 1)
}

// cutReadsOwnerCheckAnchor is the SQL that keeps a comment owner's check in the comment arm of a
// search of one project at a cut (searchAsOfWindows' comment_owner_checks): the owner's visibility
// test over e.owner_id (searchAsOfVisibleItem), then the test of the check's answer.
func cutReadsOwnerCheckAnchor() string {
	visibility := searchAsOfVisibleItem("comment", windowItemUUID+"::text", searchMeaningSeenParam)
	return "where " + strings.ReplaceAll(visibility, windowItemUUID, "e.owner_id") + " and checked.kept is not null"
}

// cutReadsOwnerCheck is the comment arm's check of one owner in sql: the select of the lateral
// checked, which follows the lateral that names the owner (select lookup.id as owner_id) e, and
// which stands just before the owner check's anchor (cutReadsOwnerCheckAnchor). The check holds
// laterals of its own, so it is found from the owner's lateral forward, not from the anchor back.
// It fails the test with label where sql holds the anchor other than once or no such select before
// it.
func cutReadsOwnerCheck(t *testing.T, sql, label string) string {
	t.Helper()
	anchor := cutReadsOwnerCheckAnchor()
	if count := strings.Count(sql, anchor); count != 1 {
		t.Fatalf("%s: the statement holds %d of the comment arm's owner visibility test beside its check, want 1: the control has nothing to plant on", label, count)
	}
	before, _, _ := strings.Cut(sql, anchor)
	const owner, opener, closer = "cross join lateral (select lookup.id as owner_id) e", "cross join lateral (", ") checked"
	at := strings.LastIndex(before, owner)
	if at < 0 {
		t.Fatalf("%s: the comment arm's owner checks name no owner before their visibility test: the control has nothing to plant on", label)
	}
	lateral := before[at+len(owner):]
	start, end := strings.Index(lateral, opener), strings.LastIndex(lateral, closer)
	if start < 0 || end < start {
		t.Fatalf("%s: the comment arm's owner checks hold no lateral check before their visibility test: the control has nothing to plant on", label)
	}
	check := strings.TrimSpace(lateral[start+len(opener) : end])
	if !strings.HasPrefix(check, "select jsonb_build_object(") || !strings.Contains(check, " as kept") || !strings.HasSuffix(check, "limit 1") {
		t.Fatalf("%s: the comment arm's owner check is not one select of kept: %q", label, check)
	}
	return check
}

// cutReadsCheckAnchor is the SQL that selects an arm's check of a window when its visibility
// test holds (searchAsOfWindows).
func cutReadsCheckAnchor(visibility string) string {
	return "case when " + visibility + " then "
}

// cutReadsPlantBeforeCheck adds a count of probe after the arm's visibility test and before its
// check of a window. The count is always at least zero, so it keeps the same windows. sql must
// hold the anchor once; otherwise it fails the test with label and the count.
func cutReadsPlantBeforeCheck(t *testing.T, sql, visibility, probe, label string) string {
	t.Helper()
	anchor := cutReadsCheckAnchor(visibility)
	if count := strings.Count(sql, anchor); count != 1 {
		t.Fatalf("%s: the statement holds %d of the arm's test of a window's visibility before its check, want 1: the control has nothing to plant on", label, count)
	}
	return strings.Replace(sql, anchor, strings.TrimSuffix(anchor, " then ")+" and (select count(*) from "+probe+") >= 0 then ", 1)
}

// cutControlReadsFound is the end of a control of rule 6 that plants its fault on a copy of the
// head's statement of a search at a cut: it fails the test unless rule 6's checker
// (cutReadsCostProblems) found the kind arm of the copy past its budget, naming both numbers where
// it did not, and logs the problem the checker found where it did. label names the case, fault
// says what the control did to the kind arm, reads is the copy's reads of each meaning arm
// (cutReadsArmBlocks), presentReads the present-time statement's reads of the same search, and
// problems what the checker answered for reads against presentReads.
func cutControlReadsFound(t *testing.T, label, kind, fault string, reads, presentReads map[string]cutReadsArm, problems map[string]string) {
	t.Helper()
	copied, now := reads[searchMeaningArmKinds[kind]], presentReads[searchMeaningArmKinds[kind]]
	if problem, found := problems[kind]; found && copied.blocks > 0 && now.blocks > 0 {
		t.Logf("%s: the control %s, and the checker found it: %s", label, fault, problem)
		return
	}
	t.Errorf("%s: the control %s, and the checker did not find the arm past its budget: the copy's arm reads %.0f blocks, the present's %.0f",
		label, fault, copied.blocks, now.blocks)
}

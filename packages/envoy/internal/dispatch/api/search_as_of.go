package api

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// A search at a past time, the cut (decision 8 of INFRA-4620's plan), runs statements of its own.
// Leg builders of their own make them (searchAsOfKeywordLegs, searchAsOfMeaningBody), beside the
// present ones, so no statement of the related-item check changes (related_statements.go). They
// run under the cut, so the store binds them (asof.Bind): a table that a statement names bare is
// its shadow at the cut, and a table that it names with its schema is the present table.
//
//   - The keyword arms of issues, comments, messages and asks read the keyword table at the cut
//     (store.TextVersions, the CTE text_versions) in place of the items' search columns. Each arm
//     matches and ranks the version of the item that held at the cut: it matches through the
//     table's GIN index on the vector each row stores (match_search) with the query's words alone,
//     and keeps and ranks the versions whose whole vector (search) the query matches
//     (searchAsOfVersions), since an issue version that the keyword fill's background pass
//     narrowed stores its spec's lexemes without positions. The relation puts a whole vector
//     together once for each version at the cut that text_matched reads - each version of the
//     search's kinds that the index matched, or each version of those kinds where the query has no
//     part the index can answer - and the test of the whole query and the rank read that one value.
//     A comment or a message that has a present deleted_at gives no hit (decision 14).
//   - The keyword arms of comments, asks and messages read each post's issue at the cut once for
//     all its matched posts, and a post's own columns from its present row; a column a write
//     changes they read from the shadow only where a filter or the page needs it
//     (searchAsOfPosts, searchAsOfShown). A search that narrows by no status, author or time and
//     whose query has a word to rank by reads the issue and the present row only of the posts that
//     can take one of their kind's places, ranked by the keyword table's columns first
//     (searchAsOfBoundedPosts).
//   - The document arm reads each document's newest version at the cut (searchAsOfDocumentLegs).
//   - The issue arms read the issues shadow, and every row filter reads the state at the cut.
//   - A meaning arm walks its windows nearest first and keeps a window only when its item did not
//     change after the cut, and only a window embedded at or before the cut (searchAsOfMeaningBody).
//     A search of one project walks that project's windows alone once the embeddings project_key
//     fill is done (searchAsOfMeaningScopedQuery), and its ask and message arms test that
//     project's posts alone (searchAsOfAsksOfProject, searchAsOfMessagesOfProject). Posts use
//     their immutable present columns; mutable filter columns and the fields a hit shows come from
//     the shadows when needed. Issues use their present rows where unchanged at the cut
//     (searchAsOfIssueThen), and documents use the artifacts shadow. Each window carries what the
//     arm projects of it. Every arm but the issue arm reads the issue of the windows it keeps as
//     it stood at the cut after its walk, once for each distinct issue (searchAsOfKeptIssues), and
//     the comment and document arms read the projects at the cut once for the statement
//     (searchAsOfProjects). The ask and message arms test each post once for all its windows
//     (searchAsOfPostWindows).
//   - Each hit's snippet comes from the text of its item at the cut (searchAsOfTexts).
//
// A search at a cut does not broaden (D2): search_term_stats counts the present text only.

// searchAsOfVersions is the members of a past-time statement's WITH list after q, for a search
// that ranks each post kind's matches first (ranksFirst: one that narrows by no status, author or
// time, and whose query has a word to rank by; searchParameters.ranksFirstAtACut) or for one that
// reads them whole:
//
//   - text_versions, the keyword table at the cut. It is NOT MATERIALIZED, so that each read of
//     it reaches the table's indexes. The arm of the issues the query names by key, the meaning
//     arms and the snippets read it.
//   - text_matched, its versions that the query matches, which the keyword arms read. It is
//     MATERIALIZED: it reads the table's GIN index once, by the words alone, unless the query's
//     querytree is T. The index holds each row's stored vector, match_search, which for an issue
//     version that the keyword fill's background pass narrowed holds its spec's lexemes without
//     positions; the words alone are lexemes, & and | (below), which such a vector answers as its
//     whole vector does, since the two hold the same lexemes. It tests the whole query, and ranks
//     each match, on the version's whole vector, search, which the relation puts together for a
//     narrowed row from the row and its spec version's vector (store.TextVersions), once for each
//     version at the cut that a select of it reads: each version of the search's kinds that the
//     index matched in the first, and each version of those kinds in the second (below). As one
//     relation joined by each arm, the planner took the table's versions at the cut as the outer
//     side, for an estimate of a few dozen rows (it cannot read how many versions a later version
//     ends), joined each version to its item's shadow, and tested the match last: on a copy of
//     production's event log, every comment of a cut, and more than two minutes for a search at
//     the newest cut. It carries each match's rank (searchKeywordRank) in place of its vector, so
//     its rows are small, and not the relation's deleted_at, which the relation reads from the
//     post's present row by its primary key: text_standing reads the index of the deleted posts
//     when ranksFirst, and text_posts reads that column from the row itself when not. When
//     ranksFirst, it carries the version's project_key too, which text_standing narrows by.
//   - The matched posts at the cut: the bounded pipeline when ranksFirst (searchAsOfBoundedPosts,
//     whose text_bounds binds the acting credential at seen), or text_posts when not
//     (searchAsOfPosts).
//   - text_issues, the issues of text_posts at the cut (searchAsOfIssues).
//
// text_matched reads the GIN index by the query's words alone, unless the query's querytree is T,
// and tests the whole query on the versions at the cut alone. The table holds every version of
// every item, and its GIN index cannot answer a phrase (<-> or <N>) by itself: a read of it by the
// whole query would test the vector of each version the index gives, a long text's stored out of
// line, before it could leave out the versions not at the cut, and so read the vector of every
// version that holds the words, whenever it started and whatever later version replaced it. The
// words alone (searchAsOfQueryWords) are the query's querytree, which leaves out each negated
// part, with each phrase operator made &: lexemes, & and | alone, which the index answers with no
// vector read. The first select's subquery keeps of the versions the index gives those at the cut
// (text_versions' started_at test and its test for a later version) of the kinds the search asks
// for; OFFSET 0 keeps it a subquery of its own, so no test of the select over it is pushed into
// it. That select tests the whole query on those versions alone and ranks them.
//
// The answer is the whole query's over the versions at the cut, since the words alone match every
// version the whole query matches. querytree reads a negated part as true, so it drops it from an
// & or a phrase and makes an | with a negated operand true, and it keeps every other operand; a
// phrase matches only where both its operands match, so & is wider; and | stays |. The rewrite
// replaces a < and a > with digits or a - between, so it cannot touch a lexeme, which a tsquery's
// text quotes: q reads every query with websearch_to_tsquery (searchQOpener), whose lexemes come
// from the default parser's tokens that the english configuration maps to a dictionary - words of
// letters and digits, hyphenated words, numbers, versions, hosts, emails, URLs and file paths -
// none of which holds < or >. The parser reads either as a space, as the end of a URL, or as part
// of an XML tag, a token english maps to no dictionary. A query of stop words alone is empty, as
// its querytree is, and matches nothing either way.
//
// A query whose querytree is T - every part of it negated (-word), or an | with a negated
// operand - has no part the index can answer, and T cast to tsquery is the lexeme T. The second
// select reads such a query: its subquery reads the versions at the cut of the kinds the search
// asks for, each with its whole vector, and the select over it tests the whole query on that
// vector and ranks each match on it. The subquery ends in OFFSET 0, as the first select's does,
// so the planner does not flatten the relation into the select: the relation puts each version's
// whole vector together once, in the subquery, and the test and the rank both read that one
// value. Flattened, the select would copy the relation's search expression into the test and the
// rank, and so read twice, for each issue version at the cut that the query matches, its mark and,
// for a narrowed one, its spec version's vector. Each select is gated by the query's querytree
// (searchAsOfQueryTree), a scalar subquery of q that PostgreSQL computes once and tests as a
// one-time filter, so the select that does not apply reads nothing and casts nothing.
func searchAsOfVersions(versions store.TextVersions, ranksFirst bool, seen int, kinds searchKinds) string {
	columns, posts := "v.kind, v.id, ", searchAsOfPosts
	if ranksFirst {
		columns, posts = "v.kind, v.id, v.project_key, ", searchAsOfBoundedPosts(seen)
	}
	onlyKinds := ""
	if exclude := kinds.exclusionOn("v.kind"); exclude != "" {
		onlyKinds = " and not (" + exclude + ")"
	}
	matched := "select " + columns + searchKeywordRank("v.search") + " as r"
	return "text_versions as not materialized " + versions.SQL() + ",\n" +
		"text_matched as materialized (\n" +
		"  " + matched + "\n" +
		"    from (select " + columns + "v.search from text_versions v, q\n" +
		"           where " + searchAsOfQueryTree + " <> 'T' and v.match_search @@ " + searchAsOfQueryWords + onlyKinds + "\n" +
		"          offset 0) v, q\n" +
		"   where v.search @@ q.tsq\n" +
		"  union all\n" +
		"  " + matched + "\n" +
		"    from (select " + columns + "v.search from text_versions v, q\n" +
		"           where " + searchAsOfQueryTree + " = 'T'" + onlyKinds + "\n" +
		"          offset 0) v, q\n" +
		"   where v.search @@ q.tsq\n" +
		"),\n" + posts + searchAsOfIssues
}

// searchAsOfQueryTree is querytree of the query of q, as a scalar subquery of q: the query with
// each negated part read as true, and T where that leaves no part an index can answer
// (searchAsOfVersions).
const searchAsOfQueryTree = `(select querytree(q.tsq) from q)`

// searchAsOfQueryWords is the query's words alone: its querytree with each phrase operator, <-> or
// <N>, made & (searchAsOfVersions says why it matches every version the query matches). It is no
// query where querytree is T, which text_matched never casts.
const searchAsOfQueryWords = `regexp_replace(querytree(q.tsq), '<[0-9]*-?>', '&', 'g')::tsquery`

// searchAsOfPosts is text_posts for a search that reads each post kind's matches whole: one that
// narrows by a status, an author or a time, or whose query has no word to rank by
// (searchParameters.ranksFirstAtACut). The keyword arms of comments, asks and messages read it
// with text_issues (searchAsOfIssues) in place of the shadows of their items and of the items'
// issues (searchAsOfPostArms).
//
// text_posts is each matched version of a comment, an ask or a message, with the post's columns
// that no write changes after its insert - id, issue_key, artifact_id, author and created_at, as
// asof's commentsShadow, asksShadow and messagesShadow name them - read from its present row
// (public.comments, public.asks, public.messages) by its primary key, and a comment or a message
// whose present row has a deleted_at left out (decision 14; the relation's own deleted_at is that
// column of that row). The version at the cut proves the post was there at the cut: a post's
// first version starts at the event that made it, and a version holds at the cut only once it has
// started. So the present row stands for the shadow's in every column the arms rank and filter by.
// Every row is read: a filter may leave out any of them, and a query with no word to rank by
// ranks every row 0, so no bound on the rank can leave one out. A row a filter leaves out must
// take no place in its kind's ranking.
//
// Measured on a copy of production's event log, the keyword-only statement for `issue` at the
// copy's newest event (2026-11-24T13:41:25.812227Z): 55,084 versions match, 38,588 of them
// comments, 13,376 messages, 2,644 asks and 476 issues, and the 55,326 posts belong to 8,695
// issues. Two plain runs of a statement that joins each match to its post's shadow and its
// issue's took 31.1 s and 7.7 s: its comments shadow probed events_comment_state 38,588 times
// (7.0 s in the first run, 0.5 s in the second), and its issues shadow read events_issue_state
// and events_issue_activity 38,381 times for the comments alone (about 3.8 s and 1.5 s). This
// statement reads the issues shadow for 8,695 issues, and a post's shadow only where a filter or
// the page needs a column a write changes: its edited_at inside the updated_since filter
// (searchAsOfWrittenSince), an ask's typed block inside the project filter when its issue does
// not decide it (searchAsOfAskProject), and the columns a hit shows (searchAsOfShown). Two
// EXPLAIN (ANALYZE, BUFFERS) runs of each statement, back to back on that copy, took 37.3 s and
// 31.2 s for the statement that joins each match to its post's shadow and its issue's, whose
// second run still read 215,231 blocks from outside shared_buffers, and 20.3 s and 3.3 s for
// this one. Of this statement's 20.3 s, text_matched took 7.3 s, text_posts 6.5 s and text_issues
// 4.8 s; of its 3.3 s, 0.8 s, 0.9 s and 0.4 s.
var searchAsOfPosts = `text_posts as materialized (
  select 'comment' as kind, c.id, c.issue_key, c.artifact_id, c.author, c.created_at, v.r
    from text_matched v join public.comments c on c.id = ` + store.CanonicalUUID(`v.id`) + `
   where v.kind = 'comment' and c.deleted_at is null
  union all
  select 'ask', k.id, k.issue_key, k.artifact_id, k.author, k.created_at, v.r
    from text_matched v join public.asks k on k.id = ` + store.CanonicalUUID(`v.id`) + `
   where v.kind = 'ask'
  union all
  select 'message', m.id, m.issue_key, null::uuid, m.author, m.created_at, v.r
    from text_matched v join public.messages m on m.id = ` + store.CanonicalUUID(`v.id`) + `
   where v.kind = 'message' and m.deleted_at is null
),
`

// searchAsOfBoundedPosts is the post CTEs for a search that ranks each post kind first
// (searchParameters.ranksFirstAtACut): one that narrows by no status, author or time and whose
// query has a word to rank by. It reads a post's present row and its issue at the cut only for the
// posts that can take one of their kind's places. ranked orders each kind's rows by own, r,
// updated_at and id, and only its first $7 (contracts.SearchKindDepth) reach legs
// (searchQueryBodyReading, searchMeaningRankedPage, where the keyword rows of a kind are a list of
// their own). Every comment, ask and message row has own false, and updated_at, which the issue at
// the cut gives, orders only rows of equal r. So a row whose r is below the r of its kind's $7-th
// row by r takes no place, whatever its updated_at, and each kind's rows are ranked by r first,
// from columns the keyword table holds:
//
//   - text_standing is each matched version of a comment, an ask or a message that the project
//     filter keeps, by the version's own project_key, and that names no post a delete has marked,
//     an anti-join on the index of the deleted posts (migrations 20261124162630_comments_deleted
//     and 20261124162631_messages_deleted), so no row of a post that stands is read. Its id is a
//     uuid's canonical spelling, the one a present row's id joins (store.CanonicalUUID) and the
//     one the arms write as c.id::text.
//   - text_bounds is each kind's boundary: the least r of its first $7 rows by r that the acting
//     person may see (refs.VisibleKind, bound at seen), since kinds leaves out every other row
//     before it ranks. The predicate is read as the rows come in order of r, so for $7 rows and
//     those the person may not see among them, not for every row. A kind with fewer such rows has
//     the least r of them all as its boundary, and keeps every row the person may see.
//   - text_candidates keeps all rows of text_standing at or above the boundary, including ties.
//     It is materialized so the join to the post's present row (text_posts) cannot pull that
//     read below the rank comparison.
//
// The post arms read text_posts and text_issues for those rows, and pass each row below its
// kind's boundary with its id and its rank alone. These rows still pass through kinds' visibility
// check, so matches and totals count the same rows. A visible row below the boundary ranks after
// at least $7 visible rows, so it reaches no leg. If the boundary is null, no row of that kind
// was visible in the first place.
//
// text_standing keeps the rows searchAsOfPosts and searchAsOfPostArms keep for a search that
// narrows by nothing but a project, by what the present rows hold. Nothing moves a post or an
// issue between projects (project_scope.go), so the project_key the fill wrote for a version (its
// event's, else its issue's, else its document's) is the project the arms of searchAsOfPostArms
// test. No route removes a post row: deletion marks a comment or message instead, and an
// artifact with posts cannot be removed. The keyword table holds only issue messages, and a
// message that stood at the cut is on an issue that stood at the cut.
// If a write starts removing posts or moving them between projects, revisit this bound and
// the stub rows it passes to the final ranking.
func searchAsOfBoundedPosts(seen int) string {
	matched := store.CanonicalUUID(`v.id`)
	standing := func(kind, deleted string) string {
		arm := `  select v.kind, v.id, v.r
    from text_matched v
   where v.kind = '` + kind + `' and ($2 = '' or v.project_key = $2) and ` + matched + ` is not null`
		if deleted != "" {
			arm += `
     and not exists (select from public.` + deleted + ` d where d.id = ` + matched + ` and d.deleted_at is not null)`
		}
		return arm
	}
	bound := func(kind string) string {
		return `  select '` + kind + `' as kind, (
           select min(top.r) from (
             select s.r from (select w.id, w.r from text_standing w where w.kind = '` + kind + `' order by w.r desc offset 0) s
              where ` + refs.VisibleKind(kind, "s.id", searchParam(seen)) + `
              order by s.r desc limit $7) top) as r`
	}
	kept := func(kind, columns, table, alias string) string {
		return `  select w.kind, ` + columns + `, w.r
    from text_candidates w
    join public.` + table + ` ` + alias + ` on ` + alias + `.id = w.id
   where w.kind = '` + kind + `'`
	}
	return `text_standing as materialized (
` + standing("comment", "comments") + `
  union all
` + standing("ask", "") + `
  union all
` + standing("message", "messages") + `
),
text_bounds as materialized (
` + bound("comment") + `
  union all
` + bound("ask") + `
  union all
` + bound("message") + `
),
text_candidates as materialized (
  select w.kind, w.id::uuid as id, w.r
    from text_standing w join text_bounds b on b.kind = w.kind and w.r >= b.r
),
text_posts as materialized (
` + kept("comment", "c.id, c.issue_key, c.artifact_id, c.created_at", "comments", "c") + `
  union all
` + kept("ask", "k.id, k.issue_key, k.artifact_id, k.created_at", "asks", "k") + `
  union all
` + kept("message", "m.id, m.issue_key, null::uuid, m.created_at", "messages", "m") + `
),
`
}

// searchAsOfIssues is text_issues: each issue at the cut (the issues shadow) that a post of
// text_posts names, read once however many of its posts match, and each post arm joins it in
// place of the shadow.
const searchAsOfIssues = `text_issues as materialized (
  select i.key, i.project_key, i.title, i.status, i.updated_at
    from issues i
   where i.key in (select p.issue_key from text_posts p)
),
`

// searchAsOfLiteral is the cut of versions as a timestamptz literal (asof.Cut.Literal). It comes
// from the time value alone, never from the text of a request, as the relation writes it.
func searchAsOfLiteral(versions store.TextVersions) string {
	return asof.CutAt(versions.Cut).Literal()
}

// searchAsOfKeywordLegs is searchKeywordLegs at the cut, a timestamptz literal: the same arms,
// filters and rank (searchKeywordRank), over the version of each item at the cut that the query
// matches (text_matched, searchAsOfVersions, which carries each match's rank as r) in place of the
// item's search column. The issue arm joins the issues shadow by the version's id. The comment,
// ask and message arms read text_posts and text_issues: what ranks a row, scores it and orders the
// page (own, r, updated_at and id) and what the filters read comes from there. They are
// searchAsOfBoundedPostArms for a search that ranks first (ranksFirst, searchAsOfBoundedPosts) and
// searchAsOfPostArms for one that reads each post kind's matches whole. The columns a hit only
// shows that a write changes - a comment's document as its anchor names it, an ask's documents and
// its typed block - are null here and read for the page's rows alone (searchAsOfShown).
func searchAsOfKeywordLegs(cut string, ranksFirst bool, kinds searchKinds) string {
	posts := searchAsOfPostArms
	if ranksFirst {
		posts = searchAsOfBoundedPostArms
	}
	rank := searchKeywordRank("v.search")
	issue := `
  select 'issue' as kind, 'keyword' as list, i.key as issue_key, null::uuid as owner_artifact_id, null::uuid as artifact_id, i.key as id, null::text as block_id,
         null::text as window_id, null::text[] as covers,
         i.title as issue_title, i.status as issue_status,
         null::text as owner_project, null::text as owner_slug, null::text as owner_name, i.updated_at,
         false as own, v.r as r
    from text_matched v join issues i on i.key = v.id, q
   where v.kind = 'issue' and not (i.key = any(q.own_keys)) and ($2 = '' or i.project_key = $2)` +
		searchRowFilters("i.status", "i.created_by", "i.updated_at", searchSince) + `
  union all
  select 'issue', 'keyword', i.key, null::uuid, null::uuid, i.key, null::text,
         null::text, null::text[],
         i.title, i.status, null::text, null::text, null::text, i.updated_at,
         true, ` + rank + `
    from q, unnest(q.own_keys) as named(key), issues i, text_versions v
   where i.key = named.key and v.kind = 'issue' and v.id = i.key and ($2 = '' or i.project_key = $2)` +
		searchRowFilters("i.status", "i.created_by", "i.updated_at", searchSince)
	legs := joinKeywordSearchArms(kinds, [...]string{issue, "\n" + searchAsOfDocumentLegs(cut), posts[0], posts[1], posts[2]})
	if ranksFirst && kinds&asOfPostKinds != asOfPostKinds {
		legs = "select * from (" + legs + ") kept\n  union all\n" + searchAsOfBoundedTail
	}
	return legs
}

// searchAsOfCommentArm, searchAsOfAskArm and searchAsOfMessageArm are each post kind's arm at the
// cut up to its last join: the columns of the kind's arm in searchKeywordLegs, read from text_posts
// and text_issues. searchAsOfPostArms and searchAsOfBoundedPostArms hold them once and each ends
// an arm with a tail of its own: the project test and the row filters in a search that reads each
// post kind whole, the kind test alone in a search that ranks first.
const (
	searchAsOfCommentArm = `  select 'comment' as kind, 'keyword', c.issue_key, c.artifact_id, null::uuid, c.id::text, null::text,
         null::text, null::text[],
         i.title, i.status, p.key, a.slug, a.name,
         coalesce(i.updated_at, c.created_at),
         false, c.r
    from text_posts c
    left join text_issues i on i.key = c.issue_key
    left join artifacts a on a.id = c.artifact_id
    left join projects p on p.key = a.project_key`
	searchAsOfAskArm = `  select 'ask' as kind, 'keyword', k.issue_key, null::uuid, null::uuid, k.id::text, null::text,
         null::text, null::text[],
         i.title, i.status, null::text, null::text, null::text, coalesce(i.updated_at, k.created_at),
         false, k.r
    from text_posts k
    left join text_issues i on i.key = k.issue_key`
	searchAsOfMessageArm = `  select 'message' as kind, 'keyword', m.issue_key, null::uuid, null::uuid, m.id::text, null::text,
         null::text, null::text[],
         i.title, i.status, null::text, null::text, null::text, i.updated_at,
         false, m.r
    from text_posts m join text_issues i on i.key = m.issue_key`
)

// searchAsOfPostArms is the comment, ask and message arms at the cut for a search that reads each
// post kind's matches whole (searchAsOfPosts): each matched post of text_posts, with its issue at
// the cut from text_issues, narrowed by the project and the three filters as the present arms
// narrow (searchKeywordLegs), the date by the post's written time at the cut
// (searchAsOfPostRowFilters).
var searchAsOfPostArms = [...]string{
	"\n" + searchAsOfCommentArm + `, q
   where c.kind = 'comment' and ($2 = '' or coalesce(i.project_key, p.key) = $2)` +
		searchAsOfPostRowFilters("i.status", "c", searchAsOfEditedAt("comments", "c.id")),
	"\n" + searchAsOfAskArm + `, q
   where k.kind = 'ask' and ($2 = '' or ` + searchAsOfAskProject + ` = $2)` +
		searchAsOfPostRowFilters("i.status", "k", searchAsOfEditedAt("asks", "k.id")),
	"\n" + searchAsOfMessageArm + `, q
   where m.kind = 'message' and ($2 = '' or i.project_key = $2)` +
		searchAsOfPostRowFilters("i.status", "m", searchAsOfEditedAt("messages", "m.id")),
}

// searchAsOfBoundedPostArms reads posts at or above their kind's boundary.
var searchAsOfBoundedPostArms = [...]string{
	"\n" + searchAsOfCommentArm + ` where c.kind = 'comment'`,
	"\n" + searchAsOfAskArm + ` where k.kind = 'ask'`,
	"\n" + searchAsOfMessageArm + ` where m.kind = 'message'`,
}

// The tail keeps the rank and identity of posts below the boundary so total remains exact.
const asOfPostKinds searchKinds = (1 << searchCommentKind) | (1 << searchAskKind) | (1 << searchMessageKind)
const searchAsOfBoundedTail = `  select w.kind, 'keyword', null::text, null::uuid, null::uuid, w.id, null::text,
         null::text, null::text[],
         null::text, null::text, null::text, null::text, null::text, null::timestamptz,
         false, w.r
    from text_standing w join text_bounds b on b.kind = w.kind
   where w.r < b.r`

// searchAsOfEditedAt is the edited_at at the cut of the post whose id the expression id gives (a
// column of a row of text_posts or of the post's present table, or a post window's item), read
// from table's shadow (comments, asks or messages) by that id. It is the one column the row
// filters read of a post that a write changes.
func searchAsOfEditedAt(table, id string) string {
	return "(select x.edited_at from " + table + " x where x.id = " + id + ")"
}

// searchAsOfMeaningCommentEditedAt is the edited_at at the cut that the meaning comment arm gives
// searchAsOfWrittenSince, of the comment whose present row the alias c names, beside the lateral
// s of its events (asof.CommentCreatedAndUnchanged): the present row's where s.unchanged holds,
// and the comments shadow's (searchAsOfEditedAt) where it does not, which the case reads only in
// its else.
//
// The present row's edited_at is the comments shadow's at the cut where s.unchanged holds: no
// state event of the comment began after the cut, and one that creates it began at or before it.
// The shadow reads edited_at from the comment's newest state payload at the cut, which with no
// state event after the cut is the comment's newest of all, and that payload's edited_at is the
// row's: each write of a comment's edited_at is an edit, which appends comment.edited carrying the
// comment as the edit leaves it; every payload shape of a comment's state events carries
// edited_at but one of comment.created, whose comment has none; and the two writes that change a
// comment's anchor with no event (asof.CommentAnchorsOrphanedNotGivenStatement,
// asof.CommentAnchorBlocksNotGivenStatement) leave its edited_at.
var searchAsOfMeaningCommentEditedAt = `(case when s.unchanged then c.edited_at else ` + searchAsOfEditedAt("comments", "c.id") + ` end)`

// searchAsOfWrittenSince is the updated_since filter at the cut of the post whose edited_at at the
// cut the expression edited gives, and whose created_at the expression created gives: the column
// of its present row, which no write changes after the insert, or the created_at a post window's
// map entry carries (searchAsOfEntryCreatedAt). It keeps the post where coalesce(edited, created)
// >= q.updated_since, the time its text was last written at the cut, as searchWrittenFilter keeps
// a row by its written time.
//
// It reads edited only for a post created before q.updated_since. An edit is never earlier than
// its post's creation, so a post created at or after q.updated_since passes whatever its
// edited_at:
//
//   - A post's created_at is its creating transaction's time at the insert, or, for a row a seed
//     writes, the seed's own value, earlier than any edited_at the seed gives that row.
//   - Each write of edited_at sets it to its own transaction's time, on a row it locks or reads
//     first, so on a post whose insert has committed. A request names the post it edits by the
//     id the insert gave it, fresh at the insert; a system message, whose id the server chose, no
//     request edits. So an edit's request, and its transaction, begins after the insert has
//     committed.
//   - The shadows read a post's edited_at from its newest state payload at the cut, which carries
//     the edited_at its write read back from the row, or none.
//
// The test is a case, whose order PostgreSQL keeps: it reads edited, and so a shadow, only in its
// else. An or, whose operands the planner may reorder, would not hold that. The created_at test is
// the start of the window alone. No statement at a cut reads updated_to (searchUntil), and the
// argument does not hold for the end: a post created before updated_to and edited at or after it
// was last written after the window.
func searchAsOfWrittenSince(edited, created string) string {
	return `
     and (case when q.updated_since is null or ` + created + ` >= q.updated_since then true
               else coalesce(` + edited + `, ` + created + `) >= q.updated_since end)`
}

// searchAsOfPostRowFilters is searchRowFilters at the cut for the post aliased post, whose issue's
// status at the cut the expression status gives, and whose edited_at at the cut the expression
// edited gives: the status and author filters, and the updated_since filter over the post's
// written time at the cut (searchAsOfWrittenSince) in place of searchWrittenFilter.
func searchAsOfPostRowFilters(status, post, edited string) string {
	return searchStatusFilter(status) + searchAuthorFilter(post+".author") + searchAsOfWrittenSince(edited, post+".created_at")
}

// searchAsOfAskProject is the project the ask aliased k (a row of text_posts) belongs to at the
// cut, as the present ask arm reads it, coalesce(i.project_key, p.key): its issue's (i, a row of
// text_issues), else the project of its document (searchAsOfAskDocumentProject).
var searchAsOfAskProject = `coalesce(i.project_key, ` + searchAsOfAskDocumentProject + `)`

// searchAsOfAskDocumentProject is the project at the cut of the document of the ask aliased k: the
// document coalesce(artifact_id, block_artifact_id) names, which is the ask's own document where
// it has one, else the document its typed block was in at the cut. A write changes
// block_artifact_id, so the asks shadow gives it. Each reader reads it only for an ask its issue
// does not place: the keyword ask arm after its issue's project in a coalesce, which evaluates no
// value after the first that is not null (searchAsOfAskProject), the meaning ask arm's item map
// the same way, or for an ask of no issue alone (searchAsOfAsksOfProject), and the meaning ask
// arm's test of a window whose ask's issue does not exist at the cut (searchAsOfAskWindowProject).
// An ask has an issue or a document of its own, never both (asks_one_owner), so the shadow is read
// only for an ask whose issue is not at the cut.
const searchAsOfAskDocumentProject = `(
           select p.key from artifacts a join projects p on p.key = a.project_key
            where a.id = coalesce(k.artifact_id, (select b.block_artifact_id from asks b where b.id = k.id)))`

// searchAsOfDocumentLegs is searchDocumentKeywordLeg at the cut, a timestamptz literal: each
// document's newest version at the cut, the newest artifact_versions row with markdown whose
// insert began at or before the cut (the shadow). document_search holds each document's present
// newest version with markdown, and its created_at is that version's: trigger 20261101182454 and
// store.FillDocumentSearch both copy it from the version, and the boot's fill gives every document
// with markdown its row before the server serves. So a document's newest version at the cut is its
// present newest one exactly when that row's created_at is at or before the cut, and the two arms
// split the documents on it:
//
//   - At or before the cut: the row's own version, matched through document_search's GIN index.
//   - After the cut: the newest version at the cut, read through
//     artifact_versions_artifact_id_number_key, its own search column tested, which no index
//     holds.
//
// Each arm compares the row's created_at with the cut in place of reading the document's newest
// version at the cut to compare numbers: the second arm read it for every document, 43,910 probes
// of artifact_versions_artifact_id_number_key and 1.6 s of the first run of the keyword-only
// statement for `issue` at the newest event of a copy of production's event log, to find the
// documents whose newest version came later, of which that cut has none. Both arms carry the
// present arm's columns, filters and rank.
func searchAsOfDocumentLegs(cut string) string {
	columns := `  select 'document' as kind, 'keyword', a.issue_key, case when a.issue_key is null then a.id else null::uuid end, a.id, a.id::text, null::text,
         null::text, null::text[],
         i.title, i.status, p.key, a.slug, a.name,
         coalesce(i.updated_at, v.created_at),
         false, ` + searchKeywordRank("v.search")
	return columns + `
    from document_search v
    join artifacts a on a.id = v.artifact_id
    left join issues i on i.key = a.issue_key
    join projects p on p.key = a.project_key, q
   where a.kind = 'doc' and v.search @@ q.tsq and ($2 = '' or p.key = $2) and v.created_at <= ` + cut +
		searchRowFilters("i.status", "a.created_by", "v.created_at", searchSince) + `
  union all
` + columns + `
    from document_search d
    join artifacts a on a.id = d.artifact_id
    cross join lateral (select n.number, n.created_at, n.search from artifact_versions n
                         where n.artifact_id = a.id and n.markdown is not null
                         order by n.number desc limit 1) v
    left join issues i on i.key = a.issue_key
    join projects p on p.key = a.project_key, q
   where a.kind = 'doc' and d.created_at > ` + cut + ` and v.search @@ q.tsq and ($2 = '' or p.key = $2)` +
		searchRowFilters("i.status", "a.created_by", "v.created_at", searchSince)
}

// searchAsOfTexts is the page's texts at a cut (searchPageAndTailReading): a document hit's
// newest version at the cut (the artifact_versions shadow); an ask hit's text as the present
// reads it (askSearchTextOf), over the ask as the asks shadow gives it at the cut, whose answer is
// the one its newest state event at the cut carries, so an ask resolved at the cut shows no answer,
// as the present shows none for an ask resolved now; and every other hit's version in the keyword
// table at the cut, the text its arm matched. The keyword table's version of an ask holds the
// answer of the event that wrote it, and a resolution writes no version, so that version shows the
// answer of an ask resolved after it was answered. It is a var, not a const, because
// askSearchTextOf builds it, as it builds searchPresentTexts.
var searchAsOfTexts = `  -- At a cut, each hit's text as it stood at the cut: a document's newest version at the cut, an
  -- ask's text from the asks shadow, as the present reads it, and every other kind's version in
  -- the keyword table, which its arm matched.
  left join lateral (
    select case r.kind
      when 'document' then (select v.markdown from artifact_versions v where v.artifact_id = r.artifact_id order by v.number desc limit 1)
      when 'ask' then (select ` + askSearchTextOf("k") + ` from asks k where k.id = r.id::uuid)
      else (select tv.body from text_versions tv where tv.kind = r.kind and tv.id = r.id)
    end as text
  ) txt on true
`

// searchAsOfRankedPage is the name that searchPageAndTailReading gives the ranked page at a cut,
// and searchAsOfShown reads the page from it. One constant names it in both, so the two cannot
// differ.
const searchAsOfRankedPage = "ranked_page"

// searchAsOfShown is the page at a cut (searchPageAndTailReading's shown): the ranked page, with
// the columns a comment's or an ask's hit shows read for the page's rows alone, from the shadows.
// They are the columns a write changes - a comment's anchor, an ask's typed block and the
// document it is in - which the keyword arms leave null (searchAsOfKeywordLegs), since reading
// them there read the shadow of every match. No order reads them, so reading them after the page
// is cut moves no row. They are what the present arms answer: a comment's document, its own or
// its anchor's; an ask's owner document where it has no issue, its document (its own, its block's
// or its anchor's), its typed block while that block is a node of the graph (askBlockNodeSQL), and
// the project, slug and name of its own or its block's document. A meaning arm's row carries the
// same values from the same shadows, so its rows take them from here too.
var searchAsOfShown = `,
page as (
  select r.kind, r.issue_key,
         case r.kind when 'ask' then shown_ask.owner_artifact_id else r.owner_artifact_id end as owner_artifact_id,
         case r.kind when 'ask' then shown_ask.artifact_id when 'comment' then shown_comment.artifact_id else r.artifact_id end as artifact_id,
         r.id, case r.kind when 'ask' then shown_ask.block_id else r.block_id end as block_id, r.covers,
         r.issue_title, r.issue_status,
         case r.kind when 'ask' then shown_ask.owner_project else r.owner_project end as owner_project,
         case r.kind when 'ask' then shown_ask.owner_slug else r.owner_slug end as owner_slug,
         case r.kind when 'ask' then shown_ask.owner_name else r.owner_name end as owner_name,
         r.updated_at, r.score, r.own_lead
    from ` + searchAsOfRankedPage + ` r
    left join lateral (
      select case when k.issue_key is null then coalesce(k.artifact_id, k.block_artifact_id) end as owner_artifact_id,
             coalesce(k.artifact_id, k.block_artifact_id, ` + store.CastableUUID(`k.anchor->>'artifact_id'`) + `) as artifact_id,
             ` + askBlockNodeSQL + ` as block_id,
             p.key as owner_project, a.slug as owner_slug, a.name as owner_name
        from asks k
        left join artifacts a on a.id = coalesce(k.artifact_id, k.block_artifact_id)
        left join projects p on p.key = a.project_key
       where r.kind = 'ask' and k.id = ` + store.CanonicalUUID(`r.id`) + `
      offset 0
    ) shown_ask on true
    left join lateral (
      select coalesce(c.artifact_id, (c.anchor->>'artifact_id')::uuid) as artifact_id
        from comments c
       where r.kind = 'comment' and c.id = ` + store.CanonicalUUID(`r.id`) + `
      offset 0
    ) shown_comment on true
)`

// searchAsOfQuery is searchQuery at the cut of versions: the same parameters, the acting
// credential at searchSeenParam among them, over the keyword legs at the cut
// (searchAsOfKeywordLegs), their texts (searchAsOfTexts) and the page that reads what a hit shows
// (searchAsOfShown). Which nodes the acting person may see is read as it stands now
// (refs.VisibleKind and refs.VisibleEnd over graph_nodes, which keeps no history), so a past-time
// search answers no node the reader may not see today. ranksFirst is whether the search ranks each
// post kind first (searchParameters.ranksFirstAtACut), which chooses how the post arms read their
// posts (searchAsOfVersions): a statement built with ranksFirst true applies none of the three
// filters to its posts, so it serves only a search that narrows by none of them.
func searchAsOfQuery(versions store.TextVersions, ranksFirst bool, kinds searchKinds) string {
	return searchQOpener(9) + searchAsOfVersions(versions, ranksFirst, searchSeenParam, kinds) +
		searchQueryBodyReading(searchAsOfKeywordLegs(searchAsOfLiteral(versions), ranksFirst, kinds.candidateKinds()), searchFusedSQL, kinds.exclusion(), searchAsOfTexts, searchAsOfShown, searchSeenParam)
}

// searchAsOfMeaningQuery is searchQueryMeaning at the cut of versions: the same seventeen
// parameters, over searchAsOfMeaningBody. Each meaning arm joins its owner and narrows by the
// project and the three filters inside its candidate limit, as the joined shape does
// (meaningOneProjectJoined), which answers for every row whether or not the fill of
// embeddings.project_key labelled it, and each walks the windows of every project. ranksFirst
// chooses its keyword legs' reading of the posts, as it does searchAsOfQuery's. It is the
// statement of a search at a cut that names no project, or that names one before the fill is done
// (meaningStatementAtACut).
func searchAsOfMeaningQuery(versions store.TextVersions, ranksFirst bool, kinds searchKinds) string {
	return searchAsOfMeaningQueryWalking(versions, ranksFirst, meaningEveryProject, kinds)
}

// searchAsOfMeaningScopedQuery is searchAsOfMeaningQuery with each arm's walk narrowed to the one
// project $2 names, by the window's own column (searchAsOfWindows under meaningOneProject), as
// meaningOneProject narrows each candidate CTE at the present: the statement of a search at a cut
// that names one project once the fill has labelled every window (meaningStatementAtACut). Each
// arm's test keeps its project predicate on the owner it joins, as searchAsOfMeaningQuery's does,
// or, in the item maps of the ask and message arms, on the post's own issue or document
// (searchAsOfAsksOfProject, searchAsOfMessagesOfProject). So the walk only leaves out windows that
// test refuses or that are of another project, and both statements keep the same windows in the
// same order but those of one shape of ask, which searchAsOfMeaningQuery keeps and this walk does
// not read (searchAsOfAskWindowProject).
func searchAsOfMeaningScopedQuery(versions store.TextVersions, ranksFirst bool, kinds searchKinds) string {
	return searchAsOfMeaningQueryWalking(versions, ranksFirst, meaningOneProject, kinds)
}

// searchAsOfMeaningQueryWalking is searchAsOfMeaningQuery with each arm's walk reading the
// windows of scope (searchAsOfWindows): meaningEveryProject for every project's, meaningOneProject
// for those of the project $2 names.
func searchAsOfMeaningQueryWalking(versions store.TextVersions, ranksFirst bool, scope meaningProjectScope, kinds searchKinds) string {
	return searchQOpener(12) + searchAsOfVersions(versions, ranksFirst, searchMeaningSeenParam, kinds) +
		searchAsOfMeaningBody(searchAsOfLiteral(versions), ranksFirst, scope, kinds.exclusion(), searchMeaningSeenParam, kinds.candidateKinds())
}

// searchAsOfMeaningBody is searchQueryMeaningBody at the cut, a timestamptz literal: each meaning
// arm keeps a window only when the window was embedded at or before the cut with the query's
// model identity ($11), since a window embedded later was pending at the cut (D1), and only when
// its item did not change after the cut. The item's version at the cut (text_versions) is
// compared with its present row, as text and version and never as vectors: an edit of case or
// punctuation alone keeps the vector, and the fill lags, so the time a version ended is no
// evidence.
//
//   - An issue: its title, and its primary document and that document's version, equal the
//     present title, the present primary document and its newest version.
//   - A document: its newest version at the cut is its present newest version.
//   - A comment, a message or an ask: its text equals the present text (an ask's question, a
//     space and ask_search_suffix of its options and answer), and a post has no present
//     deleted_at.
//
// Each arm's limit counts only windows whose items pass every test. The test carries the columns
// needed by the arm, so projection does not read each item again. Every arm but the issue arm
// reads its kept windows' issues after the walk, once per distinct issue (searchAsOfKeptIssues).
// searchAsOfPostWindows says what the ask and message arms test of each window. scope selects the
// projects each walk reads (searchAsOfWindows), and the posts the ask and message arms test
// (searchAsOfPostWindows).
//
// Post tests compare their text version at the cut with their present text. Immutable post
// columns come from present rows, and edited_at is read only inside the updated_since filter
// (searchAsOfWrittenSince): from a shadow, or, in the comment arm, from the comment's present row
// where no state event of the comment is after the cut (searchAsOfMeaningCommentEditedAt).
// The page reads anchors, ask documents and ask blocks from the shadows (searchAsOfShown);
// the ask's project filter reads its shadow only when its issue does not decide the project.
// A document uses the artifacts shadow, including its name at the cut, and its present newest
// version only if that version was made at or before the cut. Delete marks are always present
// values, as in store.TextVersions.SQL.
//
// The keyword legs are the ones at the cut (searchAsOfKeywordLegs, whose reading of the posts
// ranksFirst chooses), the snippets come from the texts at the cut (searchAsOfTexts) and the page
// reads what a hit shows (searchAsOfShown). seen is the parameter the acting credential is bound
// at: each walk's test binds its own kind's visibility predicate, as searchQueryMeaningBody's
// candidate CTEs do before their limits, so a node the acting person may not see takes no place
// in the cut. Each arm tests the window's item against sets of the hidden nodes of its kind, each
// read once for the search (searchAsOfHiddenNode), and not by refs.VisibleKind's probe of
// graph_nodes by its primary key for each window it tests (searchAsOfVisibleItem says why):
//
//   - The issue and comment arms test the set of their kind before they read the window's item
//     (searchAsOfWindows' visible, searchAsOfVisibleItem).
//   - The document arm tests the window's document by its id, which the window's id holds,
//     against the ids of the hidden documents, in its walk's middle level, before its test
//     (searchAsOfWindows' visible, searchAsOfVisibleDocument); and in its test by the ref_key of
//     the document's row at the cut (searchAsOfVisibleItem), which decides each window it tests.
//   - The ask and message arms test the set of their kind in their walk, before its sort
//     (searchAsOfWindows' windowFilter), and in their item map (searchAsOfPostWindows).
//
// exclude is the kinds the search leaves out (searchKinds.exclusion), applied where the arms meet
// as searchQueryMeaningBody applies it.
func searchAsOfMeaningBody(cut string, ranksFirst bool, scope meaningProjectScope, exclude string, seen int, kinds searchKinds) string {
	project := meaningOneProjectJoined.candidateProject
	issueThen := searchAsOfIssueThen(cut, "key", "project_key", "title", "status", "created_by", "updated_at")
	// The arm applies every row filter before it reads the issue's version at the cut, its
	// primary document and that document's newest version. issue_row is a MATERIALIZED member
	// inside the check: it reads the issue at the cut and applies the project, status, author
	// and updated_since filters on its own, once for each window the arm checks. Visibility
	// already ran before the check. The version lateral depends on the row issue_row keeps,
	// so no plan reads a version for a window those filters drop. The text and primary-document
	// comparisons follow the version read, using the present title carried by issue_row.
	issue := `meaning_issue_candidates as (
  select w.item as issue_key, w.item as id, w.kept->>'title' as issue_title, w.kept->>'status' as issue_status,
         (w.kept->>'updated_at')::timestamptz as updated_at, w.distance
    from ` + searchAsOfWindows("issue", cut, `e.id`, scope, "", searchAsOfVisibleItem("issue", "e.id", seen),
		`jsonb_build_object('title', i.title, 'status', i.status, 'updated_at', i.updated_at)`, `
                from (
                  with issue_row as materialized (
                    select i.key, i.title, i.status, i.updated_at, present_issue.title as present_title
                      from public.issues present_issue`+issueThen+`, q
                     where present_issue.key = e.id`+
			project("i.project_key")+searchRowFilters("i.status", "i.created_by", "i.updated_at", searchSince)+`
                  )
                  select * from issue_row
                ) i
                join `+searchAsOfVersionAt("issue", "i.key", "n.body, n.spec_artifact_id, n.spec_version", cut)+` on v.body = i.present_title
                left join public.artifacts present_spec on present_spec.issue_key = i.key and present_spec.is_primary
               where v.spec_artifact_id is not distinct from present_spec.id
                 and v.spec_version is not distinct from (select max(n.number) from public.artifact_versions n where n.artifact_id = present_spec.id)`, "limit $7") + `
),
` + searchMeaningIssueProjection
	// The arm applies every filter that needs no version in document_row, a MATERIALIZED member
	// inside the check: the document kind, visibility, project, author and status at the cut.
	// It evaluates those filters on their own for each window the arm checks. The newest-version
	// lateral depends on the document document_row keeps, so every plan reads that version only
	// for a window those filters pass. Its creation time then decides whether the version stood
	// at the cut and passes updated_since; neither test can run before the version read.
	document := searchAsOfKeptIssues("document", cut, `w.kept->>'issue_key' as issue_key, w.item as id, w.window_id, w.covers,
         w.kept->>'owner_project' as owner_project, w.kept->>'owner_slug' as owner_slug, w.kept->>'owner_name' as owner_name`,
		searchAsOfWindows("document_block", cut, windowOwnerUUID, scope, "", searchAsOfVisibleDocument(windowOwnerUUID, seen),
			`jsonb_build_object('issue_key', a.issue_key, 'owner_project', a.owner_project, 'owner_slug', a.slug, 'owner_name', a.name,
                   'created_at', v.created_at)`, `
                from (
                  with document_row as materialized (
                    select a.id, a.issue_key, a.slug, a.name, p.key as owner_project
                      from artifacts a
                      join meaning_projects p on p.key = a.project_key, q
                     where a.id = `+windowOwnerUUID+` and a.kind = 'doc'
                       and `+searchAsOfVisibleItem("artifact", "a.ref_key", seen)+
				project("p.key")+searchStatusFilter(searchAsOfIssueStatusOf("a.issue_key", cut))+searchAuthorFilter("a.created_by")+`
                  )
                  select * from document_row
                ) a
                join lateral (select v.number, v.created_at from public.artifact_versions v where v.artifact_id = a.id order by v.number desc limit 1) v on true, q
               where v.created_at <= `+cut+searchWrittenFilter("v.created_at", searchSince), searchWindowLimit)) + `,
` + searchMeaningDocumentProjection
	// The arm applies its row filters before it reads the comment's version at the cut. A version
	// read is a probe of search_text_versions made for each window it is read for, so a window a
	// row filter drops reads none. Two MATERIALIZED members of a WITH list inside the check hold
	// that order in every plan: PostgreSQL evaluates such a member on its own, apart from the query
	// that reads it (its manual's "Common Table Expression Materialization"), here once for each
	// window the arm checks, over that window's comment alone. searchAsOfWindows makes that check
	// once for each comment owner instead of once for each window (commentOwnerCheck); the order
	// inside it stays the same.
	//
	//   - comment_row reads the comment's present row by the window's item, its state events in one
	//     probe that answers both of the arm's tests of them (asof.CommentCreatedAndUnchanged, the
	//     lateral s), and applies the filters that read neither the issue nor the version: a
	//     creating event at or before the cut (s.created), since a seeded or retained comment can
	//     get an edit version without one; the author filter; and the updated_since filter, which
	//     takes the present row's edited_at where no state event of the comment is after the cut
	//     (s.unchanged) and reads it from the comments shadow where one is
	//     (searchAsOfMeaningCommentEditedAt).
	//   - comment_owner reads, for a comment comment_row keeps, its issue's present row, its document
	//     and that document's project, and applies the project test and the status filter at the cut.
	//
	// They are two members and not one select: PostgreSQL tests a filter at the join that brings in
	// the last relation the filter reads, and a plan may join q, the search's parameters, which the
	// author and updated_since filters read, after the issue, and so read the issue of each window
	// before those filters. The version is a lateral over the row comment_owner answers, so no plan
	// reads it first, and its body is compared with the present body.
	//
	// Read present issue metadata only for a status filter, or for a project test whose vector
	// labels are not complete: the lateral present_issue is gated on the search naming a project
	// ($2) or a status, and a search of one project (meaningOneProject) drops both its project test
	// and that half of the gate, since its walk's completed project labels already enforce the
	// ownership below the vector limit. The gate names no column of the arm's rows, so PostgreSQL
	// plans it as a one-time filter above the scan of issues_pkey; OFFSET 0 keeps the subquery from
	// being flattened into the join, where the gate would be a join condition and no one-time
	// filter. The answers stay the same: where the gate is false, present_issue is null, and $2 = ''
	// passes the project test and status_filter = '' the status filter whatever present_issue holds.
	// Owner, author and creation time never change; the page reads the shown anchor.
	commentProject := project("coalesce(present_issue.project_key, p.key)")
	commentIssueGate := "$2 <> '' or (select q.status_filter from q) <> ''"
	if scope == meaningOneProject {
		// A completed project label already enforces this ownership test in the vector scan.
		// Do not read the same issue once per window merely to repeat that project test.
		commentProject = ""
		commentIssueGate = "(select q.status_filter from q) <> ''"
	}
	comment := searchAsOfKeptIssues("comment", cut, `w.kept->>'issue_key' as issue_key, (w.kept->>'artifact_id')::uuid as artifact_id,
         w.kept->'anchor' as anchor, w.item as id, w.window_id, w.covers, w.kept->>'owner_project' as owner_project,
         w.kept->>'owner_slug' as owner_slug, w.kept->>'owner_name' as owner_name`,
		searchAsOfWindows("comment_block", cut, windowItemUUID, scope, "", searchAsOfVisibleItem("comment", windowItemUUID+"::text", seen),
			`jsonb_build_object('issue_key', c.issue_key, 'artifact_id', c.artifact_id, 'anchor', c.anchor, 'owner_project', c.owner_project,
                   'owner_slug', c.owner_slug, 'owner_name', c.owner_name, 'created_at', c.created_at)`, `
                from (
                  with comment_row as materialized (
                    select c.id, c.body, c.issue_key, c.artifact_id, c.anchor, c.created_at
                      from public.comments c
                      cross join lateral (`+asof.CommentCreatedAndUnchanged("c", cut)+`) s, q
                     where c.id = `+windowItemUUID+` and c.deleted_at is null and s.created`+
				searchAuthorFilter("c.author")+searchAsOfWrittenSince(searchAsOfMeaningCommentEditedAt, "c.created_at")+`
                  ),
                  comment_owner as materialized (
                    select c.*,
                           p.key as owner_project, a.slug as owner_slug, a.name as owner_name
                      from comment_row c
                      left join lateral (
                        select present_issue.key, present_issue.project_key, present_issue.status, present_issue.updated_at
                          from public.issues present_issue
                         where present_issue.key = c.issue_key and (`+commentIssueGate+`)
                        offset 0
                      ) present_issue on true
                      left join artifacts a on a.id = c.artifact_id
                      left join meaning_projects p on p.key = a.project_key, q
                     where true`+commentProject+
				searchStatusFilter(searchAsOfIssueStatus("present_issue", cut))+`
                  )
                  select * from comment_owner
                ) c
                join `+searchAsOfVersionThen("comment", "c", cut)+` on v.body = c.body`, searchWindowLimit)) + `,
` + searchMeaningCommentJoinedProjection + ",\n"
	askProject := " and " + searchAsOfAsksOfEveryProject
	messageProject := project(searchAsOfIssueProject("m.issue_key"))
	if scope == meaningOneProject {
		askProject, messageProject = " and "+searchAsOfAsksOfProject, " and "+searchAsOfMessagesOfProject
	}
	ask := searchAsOfKeptIssues("ask", cut, `w.kept->>'issue_key' as issue_key, null::uuid as artifact_id, null::uuid as block_artifact_id,
         null::jsonb as anchor, w.item as id, null::text as block_id, w.window_id, w.covers,
         null::text as owner_project, null::text as owner_slug, null::text as owner_name`,
		searchAsOfPostWindows("ask_part", cut, "k.id", scope,
			searchAsOfVisibleItem("ask", windowItemUUIDOf("x")+"::text", seen),
			`jsonb_build_object('issue_key', k.issue_key, 'created_at', k.created_at)`, `
                from public.asks k
                join `+searchAsOfVersionThen("ask", "k", cut)+`
                  on v.body = k.question || ' ' || ask_search_suffix(k.options, k.answer), q
               where `+searchAsOfVisibleItem("ask", "k.id::text", seen)+askProject+searchAuthorFilter("k.author"),
			searchAsOfAskWindowProject(cut, scope)+searchAsOfPostFilters("asks", cut), searchWindowLimit)) + `,
` + searchMeaningAskProjection
	message := searchAsOfKeptIssues("message", cut, `w.kept->>'issue_key' as issue_key, w.item as id, w.window_id, w.covers`,
		searchAsOfPostWindows("message_block", cut, "m.id", scope,
			searchAsOfVisibleItem("message", windowItemUUIDOf("x")+"::text", seen),
			`jsonb_build_object('issue_key', m.issue_key, 'created_at', m.created_at)`, `
                from public.messages m
                join `+searchAsOfVersionThen("message", "m", cut)+` on v.body = m.body, q
               where m.deleted_at is null and m.created_at <= `+cut+`
                 and `+searchAsOfVisibleItem("message", "m.id::text", seen)+messageProject+searchAuthorFilter("m.author"),
			searchAsOfEntryIssueAtCut(cut)+searchAsOfPostFilters("messages", cut), searchWindowLimit)) + `,
` + searchMeaningMessageProjection
	return searchAsOfProjects + joinMeaningSearchArms(kinds, [...]string{issue, document, comment, ask, message}) +
		searchMeaningRankedPage(searchAsOfKeywordLegs(cut, ranksFirst, kinds), searchFusedSQL, exclude, searchAsOfTexts, searchAsOfShown, seen, kinds)
}

// searchAsOfWindows supplies one meaning arm at the cut under alias w. Unscoped searches
// oversample the binary graph and rescore by exact cosine, with an exact short-walk fallback.
// Scoped searches keep an exact project-index read to avoid multiplying historical item checks.
// Model, project, embedding time, visibility and historical eligibility stay below each limit.
//
// Unscoped item checks remain scalar: joining them into the vector walk can make the planner
// read embeddings once per item. Scoped comments materialize their ordered vector stream
// first, then share one metadata result per comment owner. Ask and message arms share a
// post-state map through searchAsOfPostWindows. Each kept object carries historical fields
// to the projection; null means the item is ineligible.
// visible tests the window alias e before that item check; windowFilter tests x before ordering.
func searchAsOfWindows(kind, cut, item string, scope meaningProjectScope, windowFilter, visible, kept, check, limit string) string {
	walk := ""
	if scope == meaningOneProject {
		walk = " and x.project_key = $2"
	}
	if windowFilter != "" {
		walk += " and " + windowFilter
	}
	windows := func(distance, order, gate string) string {
		return `
              select x.id, x.covers, x.ctid as embedding_row, ` + distance + ` as distance
                from embeddings x
               where x.kind = '` + kind + `' and x.embedding is not null and x.model = $11 and x.embedded_at <= ` + cut + walk + gate + `
               order by ` + order + `
              offset 0`
	}
	tested := func(source, visibility string) string {
		return `
      select tested.window_id, tested.covers, tested.item, tested.distance, tested.kept, tested.embedding_row
        from (
          select e.id as window_id, e.covers, ` + item + ` as item, e.distance, e.embedding_row,
                 case when ` + visibility + ` then (select ` + kept + check + `
                   limit 1) end as kept
            from (` + source + `
            ) e
          offset 0
        ) tested
       where tested.kept is not null`
	}
	commentOwnerCheck := ""
	if kind == "comment_block" {
		// Batch the present-row lookup while keeping historical checks parameterized: the check's
		// comment_row reads the owner row already read for the batch, not comments_pkey again. The
		// check is fixed text (the comment arm's, searchAsOfMeaningQueryWalking), so its read of
		// public.comments is found on every call or on none, and a check that no longer holds it
		// stops here, where every search at a cut of the comment arm runs, rather than reading the
		// row again for each window with nothing in the answer to show it.
		const ownerRead, ownerRow = "from public.comments c\n", "from (select lookup.*) c\n"
		commentOwnerCheck = strings.ReplaceAll(check, item, "e.owner_id")
		if !strings.Contains(commentOwnerCheck, ownerRead) {
			panic("searchAsOfWindows: the comment check no longer reads public.comments as c, so the per-owner row cannot replace that read")
		}
		commentOwnerCheck = strings.ReplaceAll(commentOwnerCheck, ownerRead, ownerRow)
	}
	if scope == meaningOneProject {
		// Keep scoped historical reads on the project index and test items only to their final
		// depth. On the scoped corpus the exact walk used at most 6,413 comment-walk buffers;
		// binary oversampling used 22,958 and tested 2,000 windows instead of 1,000. The order adds
		// zero to the distance so no float HNSW index can serve it: with one standing, the planner
		// walks it instead, an approximate walk that passes over every other project's vectors.
		exact := "(x.embedding <=> $9::vector) + 0"
		if kind == "comment_block" {
			// Several windows share one comment version and state. Read that metadata once
			// per owner, independently of the ordered vector stream, then join it back.
			return `(
              with comment_exact_windows as materialized (
                select e.*, ` + item + ` as owner_id
                  from (` + windows("x.embedding <=> $9::vector", exact, "") + `) e
              ), comment_owner_rows as materialized (
                select lookup.* from public.comments lookup
                 where lookup.id = any(array(select distinct owner_id from comment_exact_windows))
              ), comment_owner_checks as materialized (
                select e.owner_id, checked.kept
                  from comment_owner_rows lookup
                  cross join lateral (select lookup.id as owner_id) e
                  cross join lateral (
                    select ` + kept + ` as kept` + commentOwnerCheck + `
                     limit 1
                  ) checked
                 where ` + strings.ReplaceAll(visible, item, "e.owner_id") + ` and checked.kept is not null
              )
              select e.id as window_id, e.covers, e.owner_id as item, e.distance, checked.kept
                from comment_exact_windows e
                join comment_owner_checks checked on checked.owner_id = e.owner_id
               order by e.distance + 0
              ` + limit + `
            ) w`
		}
		return "(" + tested(windows("x.embedding <=> $9::vector", exact, ""), visible) + "\n " + limit + ") w"
	}
	depth := strings.TrimPrefix(limit, "limit ")
	over := "greatest((" + depth + ") * 2, " + strconv.Itoa(searchMeaningMinCandidates) + ")"
	binaryWalk, binaryFull := kind+"_binary_walk", kind+"_binary_full"
	rescored, eligible, full := kind+"_rescored", kind+"_eligible", kind+"_walk_full"
	ownerChecks := ""
	eligibleSQL := tested("select * from "+rescored+" order by distance + 0 offset 0", "true")
	if kind == "comment_block" {
		// Cache historical state by owner within the bounded ANN pool, not across the
		// entire corpus. Multiple windows must not repeat the same comment-state reads.
		owners := kind + "_owner_checks"
		ownerChecks = `, ` + kind + `_owner_rows as materialized (
          select lookup.* from public.comments lookup
           where lookup.id = any(array(select distinct ` + item + ` from ` + rescored + ` e))
        ), ` + owners + ` as materialized (
          select e.owner_id, checked.kept
            from ` + kind + `_owner_rows lookup
            cross join lateral (select lookup.id as owner_id) e
            cross join lateral (
              select ` + kept + ` as kept` + commentOwnerCheck + `
               limit 1
            ) checked
           where checked.kept is not null
        )`
		eligibleSQL = `
          select e.id as window_id, e.covers, ` + item + ` as item, e.distance, checked.kept, e.embedding_row
            from ` + rescored + ` e join ` + owners + ` checked on checked.owner_id = ` + item + `
           order by e.distance + 0`
	}
	// Discover and rescore before reading historical item state. A short graph goes straight
	// to the exact path, without testing every item twice. A full graph tests its cosine-nearest
	// rows only until the original depth is filled; insufficient eligible rows still fall back.
	return `(
      with ` + binaryWalk + ` as materialized (
        select e.* from (` + windows("null::double precision",
		"binary_quantize(x.embedding)::bit(1536) <~> binary_quantize($9::vector)::bit(1536)", "") + `
        ) e where ` + visible + `
        limit ` + over + `
      ), ` + binaryFull + ` as materialized (
        select count(*) = ` + over + ` as complete from ` + binaryWalk + `
      ), ` + rescored + ` as materialized (
        select b.id, b.covers, b.embedding_row,
               (select v.embedding <=> $9::vector from embeddings v where v.ctid = b.embedding_row) as distance
          from ` + binaryWalk + ` b where (select complete from ` + binaryFull + `)
      )` + ownerChecks + `, ` + eligible + ` as materialized (` +
		eligibleSQL + `
        ` + limit + `
      ), ` + full + ` as materialized (
        select count(*) = ` + depth + ` as complete from ` + eligible + `
      )
     (select window_id, covers, item, distance, kept from ` + eligible + `
       where (select complete from ` + full + `))
      union all
     (select exact.window_id, exact.covers, exact.item, exact.distance, exact.kept
        from (` + tested(windows("x.embedding <=> $9::vector", "(x.embedding <=> $9::vector) + 0",
		" and not (select complete from "+full+")"), visible) + `
        ) exact
       order by exact.distance + 0 ` + limit + `)
    ) w`
}

// searchAsOfVisibleItem is the visibility test of a meaning arm at the cut over the node of kind
// whose id, as graph_nodes keys it, id names: id is not in the set of the nodes of kind the acting
// person may not see (searchAsOfHiddenNode), read once for the search as an uncorrelated hashed
// subplan. searchAsOfMeaningBody says where each arm binds it. Graph ids are non-null, so not in
// is true of every id the set does not hold, a node the store holds no row for among them, which
// refs.VisibleKind passes as visible. An id that is null names no item, and the arm's test drops
// its window either way.
//
// Each arm tests a materialized set of hidden nodes rather than probing graph_nodes for each
// window. Historical eligibility can reject more windows than the present-time query does,
// so per-window visibility probes multiply that extra work. The shared set costs only the
// hidden nodes of its kind, independent of how many windows the arm visits.
func searchAsOfVisibleItem(kind, id string, seen int) string {
	return id + ` not in (
                   select item_node.id from graph_nodes item_node
                    where ` + searchAsOfHiddenNode(kind, seen) + `)`
}

// searchAsOfVisibleDocument is the document arm's test at the cut of a window's document by the
// document's id, which id names (a uuid): id is not in the set of the ids of the documents the
// acting person, bound at seen, may not see. The set is each row of public.artifacts whose ref_key
// is the id of an artifact node that person may not see (searchAsOfHiddenNode): graph_nodes keys
// an artifact's node by the ref_key its dispatch:// address spells (refs' artifactStoreAddress),
// and artifacts_ref_key_key (migration 0009) keeps ref_key unique, so each such node names one
// document at most.
//
// The set is read once for the search, as an uncorrelated hashed subplan. The arm tests each
// window its walk reaches against it in the walk's middle level (searchAsOfWindows' visible),
// after the walk's scan of embeddings and its sort, which do not read it, and before the arm's
// test: a window of a hidden document takes no check, so that test does not probe artifacts for
// it, and no place.
//
// The arm's test keeps its own test of the document's node, by the ref_key of the document's row
// at the cut (searchAsOfVisibleItem), and that test decides each window it tests. The set refuses
// no window that test would pass: the artifacts shadow takes each row's ref_key from its present
// row (asof's artifactsShadow), so a document the set holds is one that test refuses as well, or
// one with no row at the cut, made after it, whose window that test drops. A document with no
// present row, one removed after the cut, is in no set, and that test drops its window. The set's
// ids are artifacts' primary key, non-null, so not in is true of every id the set does not hold.
// An id that is null names no document, and the arm's test drops its window either way.
func searchAsOfVisibleDocument(id string, seen int) string {
	return id + ` not in (
                   select hidden_document.id from public.artifacts hidden_document
                     join graph_nodes item_node on item_node.id = hidden_document.ref_key
                    where ` + searchAsOfHiddenNode("artifact", seen) + `)`
}

// searchAsOfHiddenNode is the where clause of each set of hidden nodes at the cut
// (searchAsOfVisibleItem, searchAsOfVisibleDocument): the graph_nodes row aliased item_node is of
// a node of kind the acting person, bound at seen, may not see. It keeps refs.VisibleKind's rule:
// it holds of the rows of kind for which refs.VisibleKindRow is false, the nodes VisibleKind
// refuses, and of no other.
//
// It reads the rows of graph_nodes_hidden of kind (migration 20261207023303). That index holds the
// nodes whose visibility is not 'project', and VisibleKind refuses a node only where its
// visibility is 'author' and the reader is not its author, so the index holds every row the clause
// can hold. The clause states the index's predicate through refs.MayBeRefusedRow, word for word,
// so the planner matches the index with no proof of its own; the conjunct changes no answer, since
// VisibleKindRow refuses no 'project' node.
// TestAMeaningSearchAtACutCountsNoWindowOfAnItemItsReaderMayNotSee holds each arm's reads of
// graph_nodes to that index.
func searchAsOfHiddenNode(kind string, seen int) string {
	return `item_node.kind = '` + kind + `' and ` + refs.MayBeRefusedRow(kind, "item_node") + `
                      and not ` + refs.VisibleKindRow(kind, "item_node", searchParam(seen))
}

// searchAsOfPostWindows shares each ask's or message's test across its windows without joining
// anything beside the ordered walk. The item joins run once into a materialized map; each window
// looks up only its item's entry, under the alias entry, and passes where that entry is not null
// and held, a test over entry, the window and q that the walk makes for such a window alone,
// holds. A window whose entry is missing or fails held gives SQL null and consumes no candidate
// place. Keeping these joins out of the walk preserves its scan and tied-distance order, and
// prevents a join estimate from making embeddings the inner side for every item. The map is
// fetched by an uncorrelated scalar subquery, so an InitPlan can hold the one object for all
// windows instead of scanning even a one-row, spilled CTE again for every lookup; OFFSET 0 keeps
// the lookup a subquery of its own, so held and the window's kept read the one value it gives.
//
// The map tests every post of its scope, whatever the limit: it reads each post's present row,
// its version at the cut (one probe of search_text_versions, searchAsOfVersionAt) and its
// visibility, project and author. So check holds only the tests that read no issue at the cut and
// no post's shadow, and kept carries what held needs of the post: its issue's key and its
// created_at. windowFilter is the arm's test of the window's item's visibility
// (searchAsOfVisibleItem), which the walk makes before its sort (searchAsOfWindows), so a window
// of a post the acting person may not see takes no lookup and no place.
//
// held is the tests of a window that read its post's issue at the cut or its post's shadow, in
// this order:
//
//   - The arm's test of the issue at the cut. The message arm's is that the message's issue
//     exists at the cut (searchAsOfEntryIssueAtCut), which reads the issue for each window,
//     whatever the filters. The ask arm's is that the ask is of the project $2 names at the cut
//     (searchAsOfAskWindowProject), which reads the issue only for an ask with an issue, in a
//     search that names a project.
//   - The status filter, over the status at the cut of the entry's issue (searchAsOfIssueStatus),
//     behind its test that the search narrows by a status (searchStatusFilter).
//   - The updated_since filter over the post's written time at the cut (searchAsOfWrittenSince),
//     behind its test that the search narrows by that date.
//
// The walk's middle level makes held for each window it tests whose entry the map holds
// (searchAsOfWindows), so each of those reads is made once for each window the walk reaches
// before its limit, and for no post the walk does not reach. Production holds 10,388 asks and
// 29,642 messages (asOfProductionCounts), where a walk reaches about 1,000 windows, and each read
// of an issue at the cut from the issues shadow costs about 22 to 28 blocks
// (searchAsOfKeptIssues).
//
// The message arm's test passes a window only where the read of its kept windows' issues
// (searchAsOfKeptIssues) gives the message's issue a row, so each window it keeps takes its
// issue's title, status and updated_at. Of a message the map keeps, an issue that read gives no
// row is a row with no whole-issue event whose updated_at is after the cut
// (asof.IssueUnchangedAfter names the writers that leave one). The ask arm can keep a window of
// such an issue, which takes its ask's created_at as its updated_at.
//
// In a search of one project (meaningOneProject) the scope is that project's posts
// (searchAsOfAsksOfProject, searchAsOfMessagesOfProject); in every other search it is every post,
// as the walk reads every project's windows.
func searchAsOfPostWindows(kind, cut, key string, scope meaningProjectScope, windowFilter, kept, check, held, limit string) string {
	return `(
      with item_tests as materialized (
        select jsonb_object_agg(` + key + `::text, ` + kept + `) as kept` + check + `
      )
      select w.window_id, w.covers, w.item, w.distance, w.kept
        from ` + searchAsOfWindows(kind, cut, windowItemUUID, scope, windowFilter, "true", "entry.kept", `
                  from (select (select t.kept from item_tests t) -> (`+windowItemUUID+`)::text as kept offset 0) entry, q
                 where case when entry.kept is null then false else `+held+` end`, limit) + `
    ) w`
}

// searchAsOfEntryIssue and searchAsOfEntryCreatedAt are the key of the issue and the created_at of
// the post whose map entry a post window looked up, under the alias entry (searchAsOfPostWindows):
// the issue_key and the created_at that the ask and message arms' entries carry, the key null for
// an ask of no issue.
const (
	searchAsOfEntryIssue     = `(entry.kept->>'issue_key')`
	searchAsOfEntryCreatedAt = `(entry.kept->>'created_at')::timestamptz`
)

// searchAsOfEntryIssueAtCut is the test that the issue of a post window's map entry exists at the
// cut, a timestamptz literal: asof.IssueAtCut, which holds exactly where the read of the issue at
// the cut (searchAsOfIssueThen) gives it a row.
func searchAsOfEntryIssueAtCut(cut string) string {
	return asof.IssueAtCut(searchAsOfEntryIssue, cut)
}

// searchAsOfAskWindowProject is the ask arm's project test of a window (searchAsOfPostWindows),
// in the statement of scope, at the cut, a timestamptz literal: the test that the window's ask is
// of the project $2 names at the cut. An ask's project at the cut is its issue's where that issue
// exists at the cut (searchAsOfEntryIssueAtCut), and else the project of its document at the cut
// (searchAsOfAskDocumentProject). The item map reads no issue at the cut, so this test decides
// the project for each window whose issue at the cut can change it: an ask with an issue, in a
// search that names a project. Such a window passes where its ask's issue exists at the cut and is
// of $2, or where it does not exist at the cut and the ask's document is of $2. An ask with an
// issue has no document of its own (asks_one_owner), so that document is its block's, and an ask
// with no block has none: its project reads null, and its window does not pass. An ask of no
// issue, and every ask of a search that names no project, pass as the map passed them.
//
// In the statement of one project (meaningOneProject) the map keeps an ask with an issue only where
// that issue's present project is $2 (searchAsOfAsksOfProject), which is its project at every cut
// (searchAsOfIssueProject), so an ask whose issue exists at the cut passes here with no read of its
// project. The walk reads only the windows of $2 (searchAsOfWindows, x.project_key = $2), and an
// ask with an issue is walked only in a search of its issue's present project:
//
//   - An ask window's embeddings.project_key is coalesce(i.project_key, a.project_key): its ask's
//     present issue's project, else the project of the document that holds its block
//     (store/migrations/20261109120000_embeddings_project_key.up.sql, the ask_part rule of
//     embeddings_owner_project_key's header and that function's ask_part arm).
//   - The column keeps that value: embeddings_enqueue_window writes it with each write of a
//     window's text, from that function (the same migration), and a row inserted with none takes
//     it from the same function (20261110064913_embeddings_project_key_label.up.sql). No write
//     changes an issue's project_key or an ask's issue_key (the header of 20261109120000, and
//     project_scope.go), and the one write that moves an ask with an issue to another document,
//     docs' issueRestore.moveRows (decision_restore.go), leaves the rule reading the same issue.
//
// So this statement's walk does not reach the windows of an ask whose issue is of another project
// and does not exist at the cut, with its block in a document of $2, though that ask is of $2 at
// the cut. cmd/dispatch-seed writes block asks whose document is another project's (its planAsks
// and planDocuments, plan.go), and no route does (docs' createAskBlock takes the ask's issue from
// its block's document, lockArtifactOwner; moveRows moves an ask to its own issue's spec).
//
// The statement whose walk reads every project's windows (meaningEveryProject) serves a search
// that names a project before the embeddings project_key fill is done (meaningStatementAtACut),
// and walks the windows of the asks of every project. Its map keeps an ask with an issue whose
// block is in a document of $2 (searchAsOfAsksOfEveryProject), so here an ask whose issue exists at
// the cut passes only where that issue's present project is $2: one more read of an issue's present
// row for each window of such an ask that the walk tests, paid only by that statement, so only
// until the fill is done. So that statement keeps each ask of $2 at the cut, the seeded one above
// among them, and no other.
func searchAsOfAskWindowProject(cut string, scope meaningProjectScope) string {
	issueProject := "true"
	if scope != meaningOneProject {
		issueProject = searchAsOfIssueProject(searchAsOfEntryIssue) + " = $2"
	}
	return `(case when ` + searchAsOfEntryIssue + ` is null or $2 = '' then true
                       when ` + searchAsOfEntryIssueAtCut(cut) + ` then ` + issueProject + `
                       else (select ` + searchAsOfAskDocumentProject + ` = $2 from public.asks k where k.id = ` + windowItemUUID + `)
                  end)`
}

// searchAsOfIssueProject is the project_key of the issue whose key key names, read from the
// issue's present row by its primary key, and null where key is null. No write changes an issue's
// project_key after its insert (searchAsOfIssueThen), so it is the issue's project at the cut too.
func searchAsOfIssueProject(key string) string {
	return "(select present_issue.project_key from public.issues present_issue where present_issue.key = " + key + ")"
}

// searchAsOfProjectIssues is the key of each issue of the project $2 names, read from the issues'
// present rows, whose project_key no write changes (searchAsOfIssueProject).
const searchAsOfProjectIssues = `(select present_issue.key from public.issues present_issue where present_issue.project_key = $2)`

// searchAsOfAsksOfProject and searchAsOfMessagesOfProject are the project tests of the ask and
// message arms' item maps (searchAsOfPostWindows) in the statement of one project
// (meaningOneProject), by the post's own columns, so each runs at the scan of the posts' table,
// and no post of another project reaches the test's read of its version at the cut. Each keeps a
// post on an issue of the project $2 names (searchAsOfProjectIssues), and the ask test also an ask
// of no issue whose document is of that project (searchAsOfAskDocumentProject), which the case
// reads for such an ask alone. searchAsOfAskWindowProject tests, for each window, the project at
// the cut of an ask whose issue does not exist at the cut.
//
// Each opens with the test that $2 is empty, never true in a statement of one project: under the
// or, PostgreSQL keeps the in a hashed subplan of the scan, which reads the project's issues once.
// An in at the top of the where clause it would plan as a semi-join, whose place among the test's
// joins is the planner's to choose.
const (
	searchAsOfAsksOfProject = `($2 = '' or k.issue_key in ` + searchAsOfProjectIssues + `
                   or case when k.issue_key is null then ` + searchAsOfAskDocumentProject + ` = $2 end)`
	searchAsOfMessagesOfProject = `($2 = '' or m.issue_key in ` + searchAsOfProjectIssues + `)`
)

// searchAsOfAsksOfEveryProject is the project test of the ask arm's item map in the statement whose
// walk reads every project's windows (meaningEveryProject), which a search that names a project
// runs before the embeddings project_key fill is done (meaningStatementAtACut). The map reads no
// issue at the cut, so it keeps every ask that can be of $2 at the cut (searchAsOfAskWindowProject
// states the rule): an ask of no issue whose document is of $2, an ask whose issue's present
// project is $2, and an ask with an issue whose block is in a document of $2 now
// (searchAsOfAskBlockProject). An ask with an issue has no document of its own but its block's
// (asks_one_owner), and its block's document now is of the project its block's document was of at
// the cut, so the map leaves out no ask that can be of $2. searchAsOfAskWindowProject decides, for
// each window, which of the last two the ask is.
//
// Of each ask of another project it reads one probe of issues_pkey for an ask with an issue, and
// its document's project at the cut for an ask of none, and beside that one probe of
// artifacts_pkey for each ask with an issue and a block, which reads no shadow. Only this statement
// pays the last, so only until the fill is done, and with $2 empty it reads nothing, opening with
// that test as searchAsOfAsksOfProject does.
var searchAsOfAsksOfEveryProject = `($2 = '' or coalesce(` + searchAsOfIssueProject("k.issue_key") + `, ` + searchAsOfAskDocumentProject + `) = $2
                   or case when k.issue_key is not null then ` + searchAsOfAskBlockProject + ` = $2 end)`

// searchAsOfAskBlockProject is the project of the document that holds the block of the ask aliased
// k now, read from the present rows, the ask's block_artifact_id and that document's project_key
// by artifacts_pkey, and null for an ask with no block. It is the project of every document the
// ask's block was ever in, so of its block's document at any cut where it had one, which the asks
// shadow gives from its newest state payload's block_artifact, else from the row (asof's
// asksShadow):
//
//   - Two writes give block_artifact_id a value. An ask block's insert, docs' createAskBlock or
//     cmd/dispatch-seed's writeAsks (write_items.go), gives the ask its first. docs'
//     issueRestore.moveRows (decision_restore.go) moves one of an issue's asks to that issue's
//     spec, from the issue's decisions document (refs.DecisionsDocumentOf) or from the spec
//     itself: documents of one issue, whose project is the issue's (api's artifact upload reads
//     it from the issue, and createIssueFrom writes the spec in the issue's project).
//   - No write sets it back to null: moveRows' update is the one write of it after the insert,
//     and the removal of a document clears no key to it (artifact_removal.go, which refuses to
//     remove a document an ask names), so an ask with no block now had none at any cut.
//   - No write changes a document's project_key (the header of migration 20261109120000).
const searchAsOfAskBlockProject = `(select present_block.project_key from public.artifacts present_block where present_block.id = k.block_artifact_id)`

// searchAsOfProjects is the projects at the cut, the key of each, read once for the statement as
// the member meaning_projects of its WITH list, which the tests of the comment and document arms
// join for a window's document's project in place of the projects shadow. The shadow is
// public.projects narrowed to the projects created at or before the cut, and each column it reads
// from events is a scalar subquery of its select list, which a read of the key alone drops. Joined
// in each test, the shadow was planned as a Seq Scan of projects for each window the test checked:
// at a search's cut on production, 3,922 blocks of the comment arm, 24 rows for each window, and
// 2,000 of the document arm, where the same arms at the present read projects_pkey's index alone,
// in 2 blocks. MATERIALIZED reads the shadow once, and each test reads the member's rows, which
// are no table's blocks. The member holds the shadow's keys, so each test keeps and carries what
// it did. A statement whose kinds leave out both arms reads the member nowhere, and PostgreSQL
// plans no member that the statement does not read.
const searchAsOfProjects = `meaning_projects as materialized (select p.key from projects p),
`

// searchAsOfIssueStatus is the status at the cut of the issue whose present row the alias present
// names: the present row's where asof.IssueUnchangedAfter holds of it, else the issues shadow's,
// which is null for an issue the shadow does not hold at the cut, as searchAsOfIssueThen gives it;
// null for no issue.
func searchAsOfIssueStatus(present, cut string) string {
	return `(case when ` + asof.IssueUnchangedAfter(present, cut) + ` then ` + present + `.status
                   else (select x.status from issues x where x.key = ` + present + `.key) end)`
}

// searchAsOfIssueStatusOf is the status at the cut, a timestamptz literal, of the issue whose key
// the expression key gives, read through the issue's present row (searchAsOfIssueStatus).
func searchAsOfIssueStatusOf(key, cut string) string {
	return "(select " + searchAsOfIssueStatus("present_issue", cut) +
		" from public.issues present_issue where present_issue.key = " + key + ")"
}

// searchAsOfPostFilters is the status and updated_since filters of the held of the ask or the
// message arm, whose posts' table is table, at the cut, a timestamptz literal
// (searchAsOfPostWindows).
func searchAsOfPostFilters(table, cut string) string {
	return searchStatusFilter(searchAsOfIssueStatusOf(searchAsOfEntryIssue, cut)) +
		searchAsOfWrittenSince(searchAsOfEditedAt(table, windowItemUUID), searchAsOfEntryCreatedAt)
}

// searchAsOfKeptIssues is meaning_<arm>_candidates, the candidates of a meaning arm at the cut:
// the windows walk keeps (searchAsOfWindows), each with its issue as it stood at the cut
// (searchAsOfIssueThen), read once for each distinct issue of those windows after the walk.
// columns are the candidates' columns read off a kept window (w); the issue's title, status and
// updated_at come from that read, and a window of no issue, or of an issue that read gives no
// row, takes its item's created_at (kept) as its updated_at.
//
// The walk and the issues are each a MATERIALIZED member of the CTE's own WITH list: the issues
// read the walk a second time, and an issues member that PostgreSQL inlined into its join with
// the walk could be planned as an inner side run again for each kept window. They are members of
// the candidates' own list, not the statement's, so their plans are under the arm's, where a
// reading of the arm's plan (TestASearchAtACutReadsNoMoreBlocksPerArmThanThePresent) counts them.
//
// On production most windows the arms keep belong to an issue whose updated_at is after the cut
// (at a search's cut, 720 of the 759 windows of the comment arm whose test read an issue, and 808
// of the document arm's 819), many of them share an issue, and each read of an issue at the cut,
// from the issues shadow, costs about 22 to 28 blocks.
func searchAsOfKeptIssues(arm, cut, columns, walk string) string {
	walked, issues := "meaning_"+arm+"_walk", "meaning_"+arm+"_issues"
	return `meaning_` + arm + `_candidates as (
  with ` + walked + ` as materialized (
    select w.window_id, w.covers, w.item, w.distance, w.kept
      from ` + walk + `
  ),
  ` + issues + ` as materialized (
    select i.key, i.title, i.status, i.updated_at
      from (
        select present_issue.*
          from (select distinct w.kept->>'issue_key' as key from ` + walked + ` w) keys
          join public.issues present_issue on present_issue.key = keys.key
        offset 0
      ) present_issue` +
		searchAsOfIssueThen(cut, "key", "title", "status", "updated_at") + `
  )
  select ` + columns + `, i.title as issue_title, i.status as issue_status,
         coalesce(i.updated_at, (w.kept->>'created_at')::timestamptz) as updated_at, w.distance
    from ` + walked + ` w
    left join ` + issues + ` i on i.key = w.kept->>'issue_key'
)`
}

// searchAsOfIssueThen is the joins that give a meaning arm's read at the cut, a timestamptz
// literal, an issue under the alias i, after the read of the issue's present row under the alias
// present_issue. The first joins asof.IssueUnchangedAfter once for the present row, under the
// alias i_unchanged: no input the issues shadow reads changed after the cut. The second gives the
// issue's columns: the present row's where that holds, the issues shadow's at the cut (issues,
// which the store binds to its shadow) where it does not, and no row, which the cross join then
// drops, where the shadow holds none. Each arm of its union is gated by the first join's column
// alone, which PostgreSQL holds as a one-time filter of that arm, so the shadow is read for an
// issue that changed after the cut and for no other; OFFSET 0 keeps the first join a subquery of
// its own, so the test is not pulled up into both arms and made twice. The issue arm's test reads
// its issue so, and every other arm reads the issues of its kept windows so after its walk
// (searchAsOfKeptIssues). Every comparison the arm makes with the present row is made either way;
// only where the issue's columns come from moves.
//
// columns are the columns the arm reads of the issue. Where the test holds, each of them is the
// same in the present row as in the shadow:
//
//   - key, project_key and created_by: the row's own in the issues shadow, which no write changes
//     after the insert.
//   - title, status and updated_at: asof.IssueUnchangedAfter says why.
func searchAsOfIssueThen(cut string, columns ...string) string {
	now := make([]string, len(columns))
	then := make([]string, len(columns))
	for index, column := range columns {
		now[index] = "present_issue." + column
		then[index] = "x." + column
	}
	return `
                cross join lateral (select ` + asof.IssueUnchangedAfter("present_issue", cut) + ` as unchanged offset 0) i_unchanged
                cross join lateral (
                  select ` + strings.Join(now, ", ") + ` where i_unchanged.unchanged
                  union all
                  select ` + strings.Join(then, ", ") + ` from issues x where x.key = present_issue.key and not i_unchanged.unchanged
                ) i`
}

// searchAsOfVersionThen is the lateral select that gives a meaning arm's test at the cut, a
// timestamptz literal, the body of the version that the post aliased post of kind had at the cut
// in the keyword table, under the alias v, whether the post changed after the cut or not
// (searchAsOfVersionAt). The test compares that body with the present text, so a window whose
// post's text changed after the cut with no event, which the post's asof test, a read of its
// events, does not see, is not taken.
func searchAsOfVersionThen(kind, post, cut string) string {
	return searchAsOfVersionAt(kind, post+".id::text", "n.body", cut)
}

// searchAsOfVersionAt is the lateral select of columns, over the alias n, of the version in the
// keyword table that the item of kind whose id the text expression id gives had at the cut, a
// timestamptz literal, under the alias v: a post's body (searchAsOfVersionThen), and an issue's
// title with its primary document and that document's version (the issue arm's test).
//
// It reads that version by one probe of search_text_versions_item_start: the item's versions that
// started at or before the cut, the one of the highest event_seq first. That is the version at the
// cut as store.TextVersions.SQL defines it, the version that started at or before the cut with no
// later version, in seq order, that did; the table's key, (kind, id, event_seq), leaves one such
// version at most. It is read by the seq and never by started_at: two edits whose transactions
// overlap commit in seq order, and the later of them can have started first.
func searchAsOfVersionAt(kind, id, columns, cut string) string {
	return `lateral (
                  select ` + columns + ` from public.search_text_versions n
                   where n.kind = '` + kind + `' and n.id = ` + id + ` and n.started_at <= ` + cut + `
                   order by n.event_seq desc limit 1
                ) v`
}

// searchAskBlocksMovedStatement reads, of the asks whose ids $1 holds (uuid[]), the id of each
// ask whose typed block at the cut (the asks shadow) is in a document whose newest version at the
// cut (the artifact_versions shadow) is not its present newest version (public.artifact_versions).
// The graph indexes each document's newest version, so the graph now holds the nodes of the
// document at the cut for every other ask's block.
const searchAskBlocksMovedStatement = `select k.id::text from asks k
	where k.id = any($1::uuid[]) and k.block_artifact_id is not null and k.block_id is not null
	  and (select max(n.number) from artifact_versions n where n.artifact_id = k.block_artifact_id)
	      is distinct from (select max(p.number) from public.artifact_versions p where p.artifact_id = k.block_artifact_id)`

// searchAsksAtTheCut names what a search at a cut leaves out of each ask hit of results, from one
// reading of the hits' asks:
//   - the href, where the ask's typed block is in a document that changed after the cut
//     (searchAskBlocksMovedStatement), with reason G. Such a hit's href links the block only while
//     the block is a node of the reference graph (askBlockNodeSQL), and the graph is the graph
//     now, which no record holds at the cut for that document. Every other ask hit's link is the
//     one the graph gave at the cut.
//   - the snippet, and its tree where the answer carries display trees (trees), where the ask's
//     wording at the cut no record gives (reason E, asof.AsksWordingUnknownStatement). The snippet
//     is cut from the ask as the asks shadow gives it at the cut (searchAsOfTexts), whose wording
//     is that of the ask's newest state event at the cut, and a restore changed that wording with
//     no event at a time no record gives. The keyword arm finds such an ask by that wording. The
//     meaning arm keeps an ask's window only where the ask's text at the cut is its present text
//     (searchAsOfPostWindows("ask_part", ...), v.body = k.question || ' ' ||
//     ask_search_suffix(...)), so it skips an ask whose present wording is the one a restore gave
//     back. The snippet is left out whichever arm found the hit.
//
// A request at no cut leaves out nothing and sends no statement.
func (s *server) searchAsksAtTheCut(ctx context.Context, results []model.SearchResult, trees bool) error {
	cut, atCut := asof.CutFrom(ctx)
	if !atCut {
		return nil
	}
	var asks []string
	for _, result := range results {
		if result.Kind == "ask" {
			asks = append(asks, result.ID)
		}
	}
	if len(asks) == 0 {
		return nil
	}
	rows, err := s.deps.Store.Pool.Query(ctx, searchAskBlocksMovedStatement, asks)
	if err != nil {
		return fmt.Errorf("read which asks' block documents changed after the cut: %w", err)
	}
	moved, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("read which asks' block documents changed after the cut: %w", err)
	}
	wordingUnknown, err := s.idsReadAtTheCut(ctx, asof.AsksWordingUnknownStatement, asks, cut)
	if err != nil {
		return fmt.Errorf("read which asks of a search have no wording at the cut: %w", err)
	}
	for index, result := range results {
		if result.Kind != "ask" {
			continue
		}
		place := "/results/" + strconv.Itoa(index)
		if slices.Contains(moved, result.ID) {
			leaveOut(ctx, place+"/href")
		}
		if wordingUnknown[result.ID] {
			leaveOut(ctx, place+"/snippet")
			if trees {
				leaveOut(ctx, place+"/snippet_tree")
			}
		}
	}
	return nil
}

// writeSearchNotFilled refuses a search at a cut that the keyword table's fill has not reached
// (decision 7): 409 AS_OF_SEARCH_NOT_FILLED, which names the time the fill reached in its message
// and in Dispatch-As-Of-Filled-Through, and no result. A fill that has reached no time names
// none.
func writeSearchNotFilled(w http.ResponseWriter, r *http.Request, cut asof.Cut, refusal *store.TextVersionsNotReachedError) {
	if !refusal.Reached {
		writeError(w, r, apicode.AsOfSearchNotFilled,
			"as_of: a search at "+cut.String()+" reads the keyword index of past text, and its fill has reached no time yet; search again later")
		return
	}
	reach := asof.CutAt(refusal.Reach).String()
	w.Header().Set(contracts.DispatchAsOfFilledThroughHeader, reach)
	writeError(w, r, apicode.AsOfSearchNotFilled,
		"as_of: a search at "+cut.String()+" reads the keyword index of past text, and its fill has reached "+reach+
			" only; search at "+reach+" or before, or search again later")
}

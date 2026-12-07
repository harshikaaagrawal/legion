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
//     fill is done (searchAsOfMeaningScopedQuery). An issue, a comment, an ask or a message that
//     did not change after the cut is read from its present row, and so is the issue a post or a
//     document belongs to (searchAsOfRowThen); a document itself is read from the artifacts shadow
//     whether it changed or not. Each item is read once, by the test of its window, which carries
//     what the arm projects of it. The comment and document arms read the issue of the windows
//     they keep as it stood at the cut after their walk, once for each distinct issue
//     (searchAsOfKeptIssues), and the projects at the cut once for the statement
//     (searchAsOfProjects).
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
// issues. With each match joined to its post's shadow and its issue's, the comments shadow probed
// events_comment_state 38,588 times (7.0 s on a first run, 0.5 s on a second) and the issues
// shadow read events_issue_state and events_issue_activity 38,381 times for the comments alone
// (about 3.8 s and 1.5 s), and the statement took 31.1 s and 7.7 s. Read here, the issues shadow
// is read for 8,695 issues, and a post's shadow only where a filter or the page needs a column a
// write changes: its edited_at inside the updated_since filter (searchAsOfEditedAt), an ask's
// typed block inside the project filter when its issue does not decide it (searchAsOfAskProject),
// and the columns a hit shows (searchAsOfShown). The same EXPLAIN (ANALYZE, BUFFERS), run twice
// back to back on that copy before and after this change, where the second run of the old
// statement still read 215,231 blocks from outside shared_buffers: 37.3 s and 31.2 s before,
// 20.3 s and 3.3 s after. Of the 20.3 s, text_matched took 7.3 s, text_posts 6.5 s and
// text_issues 4.8 s; of the 3.3 s, 0.8 s, 0.9 s and 0.4 s.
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
// narrow (searchKeywordLegs).
var searchAsOfPostArms = [...]string{
	"\n" + searchAsOfCommentArm + `, q
   where c.kind = 'comment' and ($2 = '' or coalesce(i.project_key, p.key) = $2)` +
		searchRowFilters("i.status", "c.author", "coalesce("+searchAsOfEditedAt("comments", "c")+", c.created_at)", searchSince),
	"\n" + searchAsOfAskArm + `, q
   where k.kind = 'ask' and ($2 = '' or ` + searchAsOfAskProject + ` = $2)` +
		searchRowFilters("i.status", "k.author", "coalesce("+searchAsOfEditedAt("asks", "k")+", k.created_at)", searchSince),
	"\n" + searchAsOfMessageArm + `, q
   where m.kind = 'message' and ($2 = '' or i.project_key = $2)` +
		searchRowFilters("i.status", "m.author", "coalesce("+searchAsOfEditedAt("messages", "m")+", m.created_at)", searchSince),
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

// searchAsOfEditedAt is the edited_at at the cut of the post aliased post (a row of text_posts),
// read from table's shadow (comments, asks or messages) by the post's id. It is the one column the
// row filters read of a post that a write changes, and only the updated_since filter reads it,
// which searchRowFilters writes as `q.updated_since is null or ...`: a search that does not narrow
// by that filter stops at the first term and reads no shadow of a post for it.
func searchAsOfEditedAt(table, post string) string {
	return "(select x.edited_at from " + table + " x where x.id = " + post + ".id)"
}

// searchAsOfAskProject is the project the ask aliased k (a row of text_posts) belongs to at the
// cut, as the present ask arm reads it, coalesce(i.project_key, p.key): its issue's (i, a row of
// text_issues), else the project of the document coalesce(artifact_id, block_artifact_id) names,
// which is its own document where it has one, else the document its typed block was in at the
// cut. A write changes block_artifact_id, so the asks shadow gives it. coalesce evaluates no value
// after the first that is not null, and an ask has an issue or a document of its own, never both
// (asks_one_owner), so the shadow is read only for an ask whose issue is not at the cut.
var searchAsOfAskProject = `coalesce(i.project_key, (
           select p.key from artifacts a join projects p on p.key = a.project_key
            where a.id = coalesce(k.artifact_id, (select b.block_artifact_id from asks b where b.id = k.id))))`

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
// so the walk only leaves out windows that test refuses, and both statements keep the same windows
// in the same order.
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
// Each arm walks its windows nearest first and tests each one as the scan hands it up
// (searchAsOfWindows): the test holds what the arm's joins and filters held, so the arm's limit
// counts the windows that pass them all, in the same order, and the test carries out of the walk
// the columns the arm projects of each window it keeps, so no item is read twice. The comment and
// document arms' tests carry their issue's present columns in place of its columns at the cut,
// and the arm reads the issue at the cut after the walk, once for each distinct issue of the
// windows it keeps (searchAsOfKeptIssues). searchAsOfWindows says why it walks so. scope is the
// projects whose windows each walk reads (searchAsOfWindows).
//
// Each test reads the item, and the issue it belongs to, each from its present row where its own
// test of a change holds, and from its shadow where it does not (searchAsOfRowThen): a comment,
// an ask or a message through its kind's asof test, and an issue, an arm's own or a post's or a
// document's, through asof.IssueUnchangedAfter. The comment and document arms make that choice
// for the issue after their walk, and their tests read the issue's status at the cut for the
// status filter alone (searchAsOfIssueStatus); their tests read a document's project from the
// projects at the cut, which the statement reads once (searchAsOfProjects). A document is read
// from the artifacts shadow, which reads its row and, for the name a hit shows, the document's
// renames after the cut: what any test of a change would read. Its newest version at the cut is
// its present newest version exactly when that version was made at or before the cut, so the
// document arm reads that one version in place of the newest version at the cut beside the
// present newest. A post's delete mark is its present row's, which the keyword table's deleted_at
// reads again by the same id (store.TextVersions.SQL), so the test reads it off the row it holds.
// Every comparison with the present row and the keyword table is made whichever way the item is
// read.
//
// The keyword legs are the ones at the cut (searchAsOfKeywordLegs, whose reading of the posts
// ranksFirst chooses), the snippets come from the texts at the cut (searchAsOfTexts) and the page
// reads what a hit shows (searchAsOfShown). seen is the parameter the acting credential is bound
// at: each walk's test binds its own kind's visibility predicate, as searchQueryMeaningBody's
// candidate CTEs do before their limits, so a node the acting person may not see takes no place
// in the cut. exclude is the kinds the search leaves out (searchKinds.exclusion), applied where
// the arms meet as searchQueryMeaningBody applies it.
func searchAsOfMeaningBody(cut string, ranksFirst bool, scope meaningProjectScope, exclude string, seen int, kinds searchKinds) string {
	project := meaningOneProjectJoined.candidateProject
	issueThen := func(optional bool) string {
		return searchAsOfRowThen(optional, "issues", "present_issue", "i", "key", asof.IssueUnchangedAfter("present_issue", cut),
			"key", "project_key", "title", "status", "created_by", "updated_at")
	}
	issue := `meaning_issue_candidates as (
  select w.item as issue_key, w.item as id, w.kept->>'title' as issue_title, w.kept->>'status' as issue_status,
         (w.kept->>'updated_at')::timestamptz as updated_at, w.distance
    from ` + searchAsOfWindows("issue", cut, `e.id`, scope,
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
	document := searchAsOfKeptIssues("document", cut, `w.kept->>'issue_key' as issue_key, w.item as id, w.window_id, w.covers,
         w.kept->>'owner_project' as owner_project, w.kept->>'owner_slug' as owner_slug, w.kept->>'owner_name' as owner_name`,
		searchAsOfWindows("document_block", cut, windowOwnerUUID, scope,
			`jsonb_build_object('issue_key', a.issue_key, 'owner_project', p.key, 'owner_slug', a.slug, 'owner_name', a.name,
                   'created_at', v.created_at, `+searchAsOfPresentIssue+`)`, `
                from artifacts a
                left join public.issues present_issue on present_issue.key = a.issue_key
                join meaning_projects p on p.key = a.project_key
                join lateral (select v.number, v.created_at from public.artifact_versions v where v.artifact_id = a.id order by v.number desc limit 1) v on true, q
               where a.id = `+windowOwnerUUID+` and a.kind = 'doc'
                 and v.created_at <= `+cut+`
                 and `+refs.VisibleKind("artifact", "a.ref_key", searchParam(seen))+
				project("p.key")+searchRowFilters(statusThen, "a.created_by", "v.created_at", searchSince), searchWindowLimit)) + `,
` + searchMeaningDocumentProjection
	commentThen := searchAsOfRowThen(false, "comments", "present_comment", "c", "id", asof.CommentUnchangedAfter("present_comment", cut),
		"id", "issue_key", "artifact_id", "author", "anchor", "edited_at", "created_at")
	// The comment's project is searchMeaningCommentProject over the issue's present row, whose
	// project_key is the issue's at the cut (searchAsOfKeptIssues).
	comment := searchAsOfKeptIssues("comment", cut, `w.kept->>'issue_key' as issue_key, (w.kept->>'artifact_id')::uuid as artifact_id,
         w.kept->'anchor' as anchor, w.item as id, w.window_id, w.covers, w.kept->>'owner_project' as owner_project,
         w.kept->>'owner_slug' as owner_slug, w.kept->>'owner_name' as owner_name`,
		searchAsOfWindows("comment_block", cut, windowItemUUID, scope,
			`jsonb_build_object('issue_key', c.issue_key, 'artifact_id', c.artifact_id, 'anchor', c.anchor, 'owner_project', p.key,
                   'owner_slug', a.slug, 'owner_name', a.name, 'created_at', c.created_at, `+searchAsOfPresentIssue+`)`, `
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
	askThen := searchAsOfRowThen(false, "asks", "present_ask", "k", "id", asof.AskUnchangedAfter("present_ask", cut),
		"id", "issue_key", "artifact_id", "block_artifact_id", "block_id", "author", "anchor", "edited_at", "created_at")
	ask := `meaning_ask_candidates as (
  select w.kept->>'issue_key' as issue_key, (w.kept->>'artifact_id')::uuid as artifact_id,
         (w.kept->>'block_artifact_id')::uuid as block_artifact_id, w.kept->'anchor' as anchor, w.item as id,
         w.kept->>'block_id' as block_id, w.window_id, w.covers, w.kept->>'issue_title' as issue_title,
         w.kept->>'issue_status' as issue_status, w.kept->>'owner_project' as owner_project, w.kept->>'owner_slug' as owner_slug,
         w.kept->>'owner_name' as owner_name, (w.kept->>'updated_at')::timestamptz as updated_at, w.distance
    from ` + searchAsOfWindows("ask_part", cut, windowItemUUID, scope,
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
	messageThen := searchAsOfRowThen(false, "messages", "present_message", "m", "id", asof.MessageUnchangedAfter("present_message", cut),
		"id", "issue_key", "author", "edited_at", "created_at")
	message := `meaning_message_candidates as (
  select w.kept->>'issue_key' as issue_key, w.item as id, w.window_id, w.covers, w.kept->>'issue_title' as issue_title,
         w.kept->>'issue_status' as issue_status, (w.kept->>'updated_at')::timestamptz as updated_at, w.distance
    from ` + searchAsOfWindows("message_block", cut, windowItemUUID, scope,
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

// searchAsOfWindows is one meaning arm's walk at the cut, under the alias w: the windows of
// embeddings of kind embedded at or before the cut with the query's model, of every project under
// scope meaningEveryProject and of the project $2 names under meaningOneProject, nearest to the
// query's embedding ($9) first, each kept only when check holds of it, until limit of them are
// kept. check is the from list and the where clause of a select over the window e: the window's
// item, its version at the cut, its present row and the arm's filters, which the arm joined and
// filtered before. kept is what that select answers for a window that passes, a jsonb object of
// the columns the arm projects of the window's item, its issue and its document, where the comment
// and document arms carry their issue's present row in place of the issue at the cut
// (searchAsOfKeptIssues) (never null: jsonb_build_object answers an object). Each kept window
// carries its id, its covers, its distance, item, an expression over e that gives the item's key,
// and kept, so the arm reads no item again for the windows it keeps.
//
// The walk is three levels. The inner one reads the kind's windows with their cheap filters alone,
// nearest first; OFFSET 0 keeps it a subquery of its own, so the planner pushes no outer test into
// it. The middle one tests each window the walk hands up, answering kept, or null where the test
// fails; OFFSET 0 keeps it a subquery too, so the outer level's test of kept is not pulled into it
// and made a second time. The outer one keeps the windows whose kept is not null and stops at
// limit, so limit counts the windows that pass. So the test runs only on the windows the walk
// reaches before limit of them pass, whichever way the planner reads the kind: through
// embeddings_cosine, or, for a kind of few windows, by reading them all through
// embeddings_kind_project and sorting them by distance. With the test beside the scan in one
// level, a plan of the second kind tested every window of the kind before it sorted them. Each
// level above the inner one has the one subquery for its table and no ORDER BY, so the planner
// passes the LIMIT down through both and plans the walk for its first rows.
//
// The test is a scalar subquery of the middle level's select list, so no plan can read the item
// side first and the windows again for each item, whatever the planner estimates of a join: the
// test runs once for each window the walk hands up, as the outer level asks for the next. An
// EXISTS would not hold that: the planner turns an EXISTS of the where clause into a semi-join, a
// join whose order is its own again, and a join above the walk, a lateral one among them, would
// have the planner plan the walk for every row. LIMIT 1 holds the test to one row, which its keys
// already do. On the corpus at scale 0.01, with the test joined inside the ordered, limited
// select, the planner read the comments first, expecting 1 and getting 1,478, and read all 2,796
// comment windows again for each of them, so every search with meaning at the corpus's newest
// event ended at searchStatementBound and answered 503 SEARCH_TIMEOUT.
func searchAsOfWindows(kind, cut, item string, scope meaningProjectScope, kept, check, limit string) string {
	walk := ""
	if scope == meaningOneProject {
		// The window's own column, as meaningOneProject reads it at the present (migration
		// 20261109120000). Once the fill is done every window carries the project of its item, and
		// no route moves an item between projects (project_scope.go), so a window's present project
		// is its item's project at the cut.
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

// searchAsOfPresentIssue is the members of the kept object (searchAsOfWindows) of a comment's or a
// document's window that carry its issue's present row, present_issue in the arm's test, out of
// the walk: its title, status and updated_at, each null for an item of no issue
// (searchAsOfKeptIssues).
const searchAsOfPresentIssue = `'present_title', present_issue.title, 'present_status', present_issue.status,
                   'present_updated_at', present_issue.updated_at`

// searchAsOfIssueStatus is the status at the cut of the issue whose present row the alias present
// names: the present row's where asof.IssueUnchangedAfter holds of it, else the issues shadow's,
// which is null for an issue the shadow does not hold at the cut, as searchAsOfRowThen gives it;
// null for no issue. The tests of the comment and document arms compare it with the status filter
// (searchRowFilters), which reads it only where q.status_filter is not empty, so the test of a
// search that narrows by no status reads no issue at the cut.
func searchAsOfIssueStatus(present, cut string) string {
	return `(case when ` + asof.IssueUnchangedAfter(present, cut) + ` then ` + present + `.status
                   else (select x.status from issues x where x.key = ` + present + `.key) end)`
}

// searchAsOfKeptIssues is the candidates of the comment or the document arm at the cut,
// meaning_<arm>_candidates: the windows walk keeps (searchAsOfWindows), each with its issue as it
// stood at the cut, read once for each distinct issue of those windows and not by the test of
// each window. columns are the candidates' columns read off a kept window (w); the issue's title,
// status and updated_at come from that read, and a window of no issue, or of an issue the shadow
// does not hold at the cut, takes its item's created_at (kept) as its updated_at, as the test's
// coalesce gave it before.
//
// The test of each window reads its issue's present row, present_issue, and carries its title,
// status and updated_at out of the walk (searchAsOfPresentIssue). The comment arm's project filter
// reads that row's project_key: no write changes it after the insert, and the shadow's is the
// row's (searchAsOfRowThen), so it is the project_key at the cut of each issue the shadow holds
// then, and a comment that stood at the cut was written on an issue that stood before it. The
// status filter is the one comparison with the issue at the cut that a test makes before the
// limit, and only in a search that narrows by a status (searchAsOfIssueStatus). After the walk,
// searchAsOfRowThen reads each distinct issue of the kept windows once, over the columns carried:
// from those columns where the present updated_at is at or before the cut
// (asof.IssueUnchangedAfter), and from the issues shadow where it is not. So each window carries
// the issue its test read before.
//
// The walk and the issues are each a MATERIALIZED member of the CTE's own WITH list: the issues
// read the walk a second time, and an issues member that PostgreSQL inlined into its join with
// the walk could be planned as an inner side run again for each kept window. They are members of
// the candidates' own list, not the statement's, so their plans are under the arm's, where a
// reading of the arm's plan (TestASearchAtACutReadsNoMoreBlocksPerArmThanThePresent) counts them.
//
// On production most windows these arms keep belong to an issue whose updated_at is after the cut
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
      from (select distinct w.kept->>'issue_key' as key, w.kept->>'present_title' as title, w.kept->>'present_status' as status,
                   (w.kept->>'present_updated_at')::timestamptz as updated_at
              from ` + walked + ` w) present_issue` +
		searchAsOfRowThen(false, "issues", "present_issue", "i", "key", asof.IssueUnchangedAfter("present_issue", cut),
			"key", "title", "status", "updated_at") + `
  )
  select ` + columns + `, i.title as issue_title, i.status as issue_status,
         coalesce(i.updated_at, (w.kept->>'created_at')::timestamptz) as updated_at, w.distance
    from ` + walked + ` w
    left join ` + issues + ` i on i.key = w.kept->>'issue_key'
)`
}

// searchAsOfRowThen is the joins that give a meaning arm's test at the cut a row under the alias
// as, after the test's read of that row's present row (public.<table>) under the alias present by
// its key: a cross join for a row the test requires, and, where optional, a left join for one it
// may lack. The ask arm's issue is the one such row: an ask of a document has no issue. The first
// joins unchanged once for the present row, under the alias <as>_unchanged: an asof test that no
// input the row's shadow reads changed after the cut (asof.CommentUnchangedAfter,
// asof.AskUnchangedAfter, asof.MessageUnchangedAfter, asof.IssueUnchangedAfter). The second gives
// the row's columns: the present row's where the test holds, and the shadow's at the cut (table,
// which the store binds to its shadow) where it does not. Each arm of its union is gated by the
// first join's column alone, which PostgreSQL holds as a one-time filter of that arm, so the
// shadow is read for a row that changed after the cut and for no other; OFFSET 0 keeps the first
// join a subquery of its own, so the test is not pulled up into both arms and made twice. Where
// the present row is missing, as for the issue of an ask of no issue, unchanged is null, neither
// arm answers, and the left join gives the row as null. The comment and document arms read their
// issue after their walk with a cross join (searchAsOfKeptIssues), over the issue columns each
// kept window carries, and that function's own left join gives a window of no issue a null issue.
// Every comparison the arm makes with the present row is made either way; only where the row's
// columns come from moves.
//
// columns are the columns the arm reads of the row. Where the test holds, each of them is the same
// in the present row as in the shadow:
//
//   - id, issue_key, artifact_id, author and created_at of a post, and key, project_key and
//     created_by of an issue: the row's own in each shadow, which no write changes after the
//     insert.
//   - a post's edited_at: the newest payload's in each shadow. Each write of it is an edit, which
//     appends the post's edit event (comment.edited, message.edited, ask.edited, the last for an
//     ask's rewording by its approval request or its block's reconciliation too) carrying the post
//     as the edit leaves it; every payload shape of a comment's state events carries edited_at but
//     one of comment.created, whose comment has none.
//   - anchor, of a comment or an ask: the newest payload's, of which an arm reads only the
//     document it names (artifact_id, searchMeaningCommentJoinedProjection and
//     searchMeaningAskProjection). Two writes change an anchor with no event, the orphaning of a
//     suggestion's mark and the anchor block backfill (asof.CommentAnchorsOrphanedNotGivenStatement,
//     asof.CommentAnchorBlocksNotGivenStatement); they set its orphaned flag and its block id, and
//     leave its document.
//   - block_id and block_artifact_id, of an ask: the ask's insert writes them, with the ask.opened
//     that carries them, and the decisions step's restore points a restored ask's row at its block
//     in the spec with no event (docs' issueRestore.moveRows); the shadow takes block_artifact_id
//     from a payload that carries the block's document, and else from the row.
//   - an issue's title, status and updated_at: asof.IssueUnchangedAfter says why.
func searchAsOfRowThen(optional bool, table, present, as, key, unchanged string, columns ...string) string {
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

// searchAsOfVersionThen is the lateral select that gives a meaning arm's test at the cut, a
// timestamptz literal, the body of the version that the post aliased post of kind had at the cut
// in the keyword table, under the alias v, whether the post changed after the cut or not. The
// test compares that body with the present text, so a window whose post's text changed after the
// cut with no event, which the post's asof test, a read of its events, does not see, is not taken.
//
// It reads that version by one probe of search_text_versions_item_start: the post's versions that
// started at or before the cut, the one of the highest event_seq first. That is the version at the
// cut as store.TextVersions.SQL defines it, the version that started at or before the cut with no
// later version, in seq order, that did; the table's key, (kind, id, event_seq), leaves one such
// version at most. It is read by the seq and never by started_at: two edits whose transactions
// overlap commit in seq order, and the later of them can have started first.
func searchAsOfVersionThen(kind, post, cut string) string {
	return `lateral (
                  select n.body from public.search_text_versions n
                   where n.kind = '` + kind + `' and n.id = ` + post + `.id::text and n.started_at <= ` + cut + `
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
//     (searchAsOfWindows("ask_part", ...), v.body = present_ask.question || ' ' ||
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

package api

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/accesslog"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/itemblocks"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/searchorigin"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/text"
	"github.com/sjawhar/envoy/internal/dispatch/texttrees"
)

const (
	searchDefaultLimit = 20
	searchMaxLimit     = 50
	// searchFusionK is the fusion constant: a row's legs contribute their own weighted scores,
	// and their sum is divided by searchFusionK + 1 - the score reciprocal rank fusion gave the
	// first row of a list, 1/61 - so the keyword leg's rank and the meaning leg's cosine, each on
	// a scale of its own and weighted below, are softened onto that one scale, the scale every
	// result's rank has been published on since LEGION-386: a row one leg found at full strength
	// still scores about 1/61, as the best row of a list did. 60 is the value of the paper that
	// introduced the method (Cormack, Clarke and Buettcher, 2009) and Elasticsearch's and
	// OpenSearch's default; nothing tunes it.
	searchFusionK = 60
	// searchKeywordWeight is what a keyword hit's own rank is worth in the fused score, and the
	// unit searchMeaningWeight is written in: 1, so a keyword-only search ranks by the row's
	// length-normalised ts_rank_cd (searchKeywordLegsSQL) and nothing else.
	searchKeywordWeight = 1.0
	// searchMeaningWeight is what a meaning hit's cosine similarity is worth beside it. The two
	// legs score on different scales, and 0.4 is what lines them up on the corpus
	// searchMeaningFloor was derived from: ts_rank_cd with length normalisation scores a title
	// hit 0.5, an issue matched by its spec alone 0.167 and a one-word comment or message body
	// 0.091 (measured on this corpus's own lexeme weights, A 1.0, C 0.2, D 0.1), while a meaning
	// hit's cosine runs 0.45-0.50 for a true paraphrase and 0.9 for a near-copy. At 0.4 a
	// near-copy (0.36) still sits below a title hit, a true paraphrase (0.20) above an issue
	// found by its spec alone, and a hit at the floor (0.10) beside the weakest keyword hit
	// there is, so meaning fills what the words miss without displacing an exact match.
	searchMeaningWeight = 0.4
	// searchOwnKeyLead is what q.own_key is worth: an issue whose key is the whole query leads
	// the page, since ts_rank_cd scores its own key no higher than the title of another issue
	// citing it (TestSearchListsAnIssueFirstForItsOwnKey). 1 is above every score the legs can
	// reach together, (searchKeywordWeight + searchMeaningWeight) / (searchFusionK + 1), about
	// 0.023, so the lead is absolute rather than one more term to be outweighed.
	searchOwnKeyLead = 1.0
	// searchBroadenWords is how many of a query's own words the fallback searches for when the
	// query as typed answers nothing at all (searchRarestWords): its rarest words, and no more of
	// them. It is no longer a length threshold - a query of any length is answered by
	// websearch_to_tsquery's AND of its words for as long as that AND matches anything (runSearch)
	// - but the bound survives on the fallback, for the reason the number was chosen: a person
	// naming a thing writes two to five words ("astrolabe", "search ranking fusion"), so the five
	// rarest words of a sentence are the thing it is about, and the words past them are what a row
	// holding nothing of its subject still matches. ORing all of one ask's own thirty words
	// matched 3,424 asks, 36,059 comments and 3,710 issues of a corpus of 79,555 items where the
	// AND of them matched the one ask asked for, and no leg being read deeper than
	// contracts.SearchKindDepth, the right row never reached the page at all.
	searchBroadenWords = 5
	// searchAuthorMax bounds the author filter's value, in UTF-16 units as every other cap on
	// this route counts: 320 is the longest address RFC 5321 allows, and an author is a person's
	// login (an address) or a session's id, which is shorter.
	searchAuthorMax = 320
	// searchEmbedTimeout bounds the one model-service call search makes (the query's own embedding).
	// Past it, or any other embedder failure, search answers keyword-only and says so (LEGION-549)
	// rather than making every search wait indefinitely on a degraded embedder.
	searchEmbedTimeout = 3 * time.Second
	// searchMeaningFloor is the lowest cosine similarity a meaning-leg row may score to reach legs
	// at all: below it, a row is noise, not a weak match, and letting it through would put a row
	// the query means nothing to on the page, where every row is read as an answer, and give it
	// searchMeaningWeight's share of a score besides. Chosen from embed-v4 pairs on
	// this corpus: true paraphrase matches scored 0.45-0.50, same-domain-different-issue
	// near-misses 0.34-0.40, and unrelated content topped out at 0.18 (one query, eight unrelated
	// documents) - 0.25 sits with a wide margin on both sides of that gap. It is not re-derived
	// per request or per corpus; a corpus whose true matches cluster lower would need a new floor
	// chosen the same way.
	searchMeaningFloor = 0.25
	// headlineOptions is ts_headline's options after the row's StartSel and StopSel
	// (searchHeadlineSelectSQL). A headline that a comment here or in pmdoc says was measured with
	// headlineOptions was cut with them after StartSel U+E000 and StopSel U+E001, the first pair
	// of searchSentinelLateralSQL, as the tests' headlineOptionsFor writes them.
	headlineOptions = "MaxWords=24, MinWords=12, MaxFragments=1"
	// searchWindowCandidates is how many nearest windows one window arm takes before its
	// `distinct on (id)` keeps the nearest window of each item. Every arm is held to
	// contracts.SearchKindDepth items afterwards (ranked), but a window is not an item: one
	// long document holds hundreds of them, and at a candidate depth of SearchKindDepth its
	// windows alone fill the arm, which then yields that one document and every other document
	// the query matches is lost. Ten times the depth leaves room for a thousand windows, which
	// is the one document's hundreds and the rest of the page's items beside them, and the arm
	// still reads them through embeddings_cosine, nearest first.
	searchWindowCandidates = 10 * contracts.SearchKindDepth
)

// searchKeywordLegs is the five-kind keyword-ranked union - issue, document, comment, ask,
// message, each matched against q.tsq and ranked by rank of its own search column - shared
// verbatim by searchQueryBody's "kinds" CTE and searchQueryMeaningBody's "kinds" CTE, where it is
// unioned with the five meaning_* CTEs below it - this, searchFusedSQL and searchPageAndTailSQL
// are the whole of the duplication between the two queries. rank is search's ts_rank_cd
// (searchKeywordLegsSQL) or the related-item check's coordination rank
// (relatedCoordinationRank). Every arm carries 'keyword' as its own list column, which the shared
// fused CTE reads to weigh this leg's score against the meaning leg's; in the keyword-only query
// it is the only value the column ever takes. Every arm carries q's three filters
// (searchRowFilters) in the arm itself, so a filtered search reads its own matches as deep as
// any other search reads, rather than a page of unfiltered ones with the rest struck out.
//
// The issue arm is two arms, not one: the issues q.tsq finds, and the issues the query names by
// key (q.own_keys, searchOwnIssueKeys). A key is indexed with its project ('infra' <-> '-1042'),
// so the number alone, or a space where the hyphen is, matches no issue's vector, and the issue
// a person asked for would be absent from the answer rather than first in it - but the two are
// different access paths, and one predicate ORing them together is never an index condition on
// issues_search: it is a join filter over a sequential scan of issues, or at best the recheck
// of a BitmapOr that re-tests the vector of every candidate row on the heap. Either way the arm
// pays for the whole row, which an issue's own spec in issues.search made expensive (migration
// 20261105145242_issues_search_spec): 8.5 kB a row against 190 bytes, 36 MB of out-of-line
// values the planner prices at nothing (INFRA-1042). Split, the vector match is
// `i.search @@ q.tsq` alone, the shape the comment, ask, message and document arms already take,
// and the planner reads issues_search for it. Measured on a fixture of production's size with
// the parameters bound as the route binds them (explain (analyze, buffers) of a generic plan):
// the OR takes a BitmapOr of issues_search and issues_pkey whose recheck is the OR itself, 2.4
// and 6.0 ms over 32 and 147 buffers for two queries; the two arms take one bitmap index scan
// of issues_search whose condition is the match alone, 0.2 and 1.1 ms over 10 and 40 buffers,
// with the key arm never executed for a query that names no issue.
//
// The two arms are disjoint, so the union is `union all` and no issue is listed twice: the
// vector arm leaves out every issue the key arm answers (`not (i.key = any(q.own_keys))`), and
// an issue matched both ways comes from the key arm alone, with the own flag and the ts_rank_cd
// rank it had when one arm carried both. own is therefore a constant per arm - false on the
// vector arm, true on the key arm - rather than a test. The key arm reads the keys themselves
// (unnest) and joins issues on its primary key, so a search naming no issue walks no row of
// issues at all and one naming an issue reads that issue by key. Both arms carry q's project
// narrowing and q's three filters, as the one arm did.
//
// Neither arm reads q.own_keys as anything but an array: it is never null (searchOwnIssueKeys
// answers '{}', relatedQOpener binds '{}'), which `not (... = any(...))` and unnest both need.
//
// Column shape after kind, list: issue_key, owner_artifact_id, artifact_id, id, block_id,
// window_id, covers, issue_title, issue_status, owner_project, owner_slug, owner_name,
// updated_at, own, r. block_id is an ask's typed block only while it is a node of the reference
// graph (askBlockNodeSQL). window_id and covers are the embeddings window a meaning arm matched
// and the blocks its vector covers; a keyword arm matched no window and carries null for both,
// as it carries 'keyword' as list, so the two unions have one column shape. The ask arm's anchor
// cast is store.CastableUUID's, which answers the document every spelling of an artifact_id
// Postgres casts names.
//
// The document arm is a named piece of its own (searchDocumentKeywordLeg), so that it can be
// ranked, read and measured apart from the four arms beside it.
//
// Every arm narrows its rows to the one project $2 names, or keeps every project's where $2 is
// empty, and by a date window of its start alone. buildSearchKeywordLegs also supports
// multiple projects, an end to the date window, and an explicit kind set.
func searchKeywordLegs(rank func(searchColumn string) string) string {
	return buildSearchKeywordLegs(rank, searchOneProject, searchSince, 0)
}

// searchProjectScope is how a statement narrows its rows to the projects a search names: to the
// one project $2 names, or to every project where $2 is empty (searchOneProject); or to
// each project of the list $2 names (searchSeveralProjects), two or more
// (R1.3 of dispatch://INFRA-4071/spec). They are forms of each
// statement rather than one list predicate, so the statements a search of one project or of
// every project runs keep the text, and so the plans, their measurements were taken of.
type searchProjectScope int

const (
	searchOneProject searchProjectScope = iota
	searchSeveralProjects
)

// of is the predicate that keeps a row whose project column holds a project the scope names.
func (scope searchProjectScope) of(column string) string {
	if scope == searchSeveralProjects {
		return column + " = any($2::text[])"
	}
	return "($2 = '' or " + column + " = $2)"
}

// searchWindow is the date window a statement's legs keep: from its start alone (searchSince); or
// from its start to its end (searchUntil).
// searchQOpenerIn binds the end, and searchRowFilters reads it, in that form alone.
type searchWindow int

const (
	searchSince searchWindow = iota
	searchUntil
)

// buildSearchKeywordLegs emits only the arms admitted by kinds for the given project and date scope.
func buildSearchKeywordLegs(rank func(string) string, projects searchProjectScope, window searchWindow, kinds searchKinds) string {
	issue := `
  select 'issue' as kind, 'keyword' as list, i.key as issue_key, null::uuid as owner_artifact_id, null::uuid as artifact_id, i.key as id, null::text as block_id,
         null::text as window_id, null::text[] as covers,
         i.title as issue_title, i.status as issue_status,
         null::text as owner_project, null::text as owner_slug, null::text as owner_name, i.updated_at,
         false as own, ` + rank("i.search") + ` as r
    from issues i, q
   where i.search @@ q.tsq and not (i.key = any(q.own_keys)) and ` + projects.of("i.project_key") +
		searchRowFilters("i.status", "i.created_by", "i.updated_at", window) + `
  union all
  select 'issue', 'keyword', i.key, null::uuid, null::uuid, i.key, null::text,
         null::text, null::text[],
         i.title, i.status, null::text, null::text, null::text, i.updated_at,
         true, ` + rank("i.search") + `
    from q, unnest(q.own_keys) as named(key), issues i
   where i.key = named.key and ` + projects.of("i.project_key") +
		searchRowFilters("i.status", "i.created_by", "i.updated_at", window)
	document := searchDocumentKeywordLegIn(rank, projects, window)
	comment := `
  select 'comment' as kind, 'keyword', c.issue_key, c.artifact_id, coalesce(c.artifact_id, (c.anchor->>'artifact_id')::uuid), c.id::text, null::text,
         null::text, null::text[],
         i.title, i.status, p.key, a.slug, a.name,
         coalesce(i.updated_at, c.created_at),
         false, ` + rank("c.search") + `
    from comments c
    left join issues i on i.key = c.issue_key
    left join artifacts a on a.id = c.artifact_id
    left join projects p on p.key = a.project_key, q
   where c.search @@ q.tsq and ` + projects.of("coalesce(i.project_key, p.key)") +
		searchRowFilters("i.status", "c.author", "coalesce(c.edited_at, c.created_at)", window)
	ask := `
  select 'ask' as kind, 'keyword', k.issue_key, case when k.issue_key is null then coalesce(k.artifact_id, k.block_artifact_id) else null::uuid end,
         coalesce(k.artifact_id, k.block_artifact_id, ` + store.CastableUUID(`k.anchor->>'artifact_id'`) + `), k.id::text, ` + askBlockNodeSQL + `,
         null::text, null::text[],
         i.title, i.status, p.key, a.slug, a.name, coalesce(i.updated_at, k.created_at),
         false, ` + rank("k.search") + `
    from asks k
    left join issues i on i.key = k.issue_key
    left join artifacts a on a.id = coalesce(k.artifact_id, k.block_artifact_id)
    left join projects p on p.key = a.project_key, q
   where k.search @@ q.tsq and ` + projects.of("coalesce(i.project_key, p.key)") +
		searchRowFilters("i.status", "k.author", "coalesce(k.edited_at, k.created_at)", window)
	message := `
  select 'message' as kind, 'keyword', m.issue_key, null::uuid, null::uuid, m.id::text, null::text,
         null::text, null::text[],
         i.title, i.status, null::text, null::text, null::text, i.updated_at,
         false, ` + rank("m.search") + `
    from messages m join issues i on i.key = m.issue_key, q
   where m.search @@ q.tsq and ` + projects.of("i.project_key") +
		searchRowFilters("i.status", "m.author", "coalesce(m.edited_at, m.created_at)", window)
	return joinKeywordSearchArms(kinds, [...]string{issue, "\n" + document, comment, ask, message})
}

// Only the first issue select names every column. Supply the same names for a subset that
// starts with a different kind, so ranking, text reads, and visibility use the same shape.
func joinKeywordSearchArms(kinds searchKinds, arms [len(searchIndexedKinds)]string) string {
	selected := make([]string, 0, len(arms))
	for index, arm := range arms {
		if kinds&(1<<index) == 0 {
			selected = append(selected, arm)
		}
	}
	sql := strings.Join(selected, "\n  union all")
	if kinds&1 == 0 {
		return sql
	}
	return `select * from (` + sql + `
) keyword_arms(kind, list, issue_key, owner_artifact_id, artifact_id, id, block_id, window_id, covers,
                issue_title, issue_status, owner_project, owner_slug, owner_name, updated_at, own, r)`
}

// searchRowFilters is the status, author and date filter every leg of every search narrows by,
// read from q (searchQOpener) rather than bound into each arm, so the related-item check's own q
// names them once as no filter at all. Each is a no-op while its own value is empty.
//
// status is the issue status the row belongs to: a row whose kind has no issue - a project
// document, and a comment or ask on one - matches no status at all, since the filter asks for
// the rows of the issues in that status and such a row belongs to none. author is the jsonb
// actor that wrote the item the row names, matched on its id, which is a person's login or a
// session's id; every kind has one, an issue and a document their creator. written is when the
// item's text was last written: a comment, an ask and a message each record an edit of their own
// (comments.edited_at, asks.edited_at, messages.edited_at), and an edit rewrites the row's search
// vector, so each of those arms passes coalesce(edited_at, created_at) and a search that finds an
// edit's text does not drop the row for the date the text it replaced was written. The arms whose
// table records no edit pass the one time they have: an issue's updated_at, and a document
// version's created_at, the moment that version's text was written. The date filter reads that in
// place of the recency the row is ordered by: an issue's updated_at moves whenever anything on it
// moves, and a comment written last year on an issue touched today is not a comment from today.
// The date filter is a window, [updated_since, updated_to): /api/v1 names its start alone
// (updated_since), and /api/v2 its start and its end (from, to); the end is read under
// searchUntil alone, so a statement that binds none is the text it was measured as.
func searchRowFilters(status, author, written string, window searchWindow) string {
	filters := `
     and (q.status_filter = '' or ` + status + ` = q.status_filter)
     and (q.author_filter = '' or ` + author + `->>'id' = q.author_filter)
     and (q.updated_since is null or ` + written + ` >= q.updated_since)`
	if window == searchUntil {
		filters += `
     and (q.updated_to is null or ` + written + ` < q.updated_to)`
	}
	return filters
}

// searchDocumentKeywordLeg is searchKeywordLegs' document arm, written apart from the four arms
// beside it so that it can be ranked, read and measured on its own: it is a small part of the
// cost of every statement that unions it, and a cost that small is legible only when the arm is
// read apart from theirs.
//
// It reads document_search (migration 20261101182447), one row per document holding its latest
// version's vector under a GIN index, rather than a lateral over artifact_versions: that table's
// search column has no index and can have none (0010 left it out, and its 5.2 GiB is above what
// the pre-deploy census lets a migration touch), so an arm reading it tests every document's
// latest version in turn. The rows are the same ones - 20261101182454's trigger holds
// document_search at each document's latest version with markdown - and the join to artifacts
// decides the arm's project, kind and issue.
//
// The text carries no newline of its own at either end: searchKeywordLegs joins it to its
// neighbours with the union the arms are separated by, and a caller running the arm by itself
// wraps it in a select of its own.
func searchDocumentKeywordLeg(rank func(searchColumn string) string) string {
	return searchDocumentKeywordLegIn(rank, searchOneProject, searchSince)
}

// searchDocumentKeywordLegIn is searchDocumentKeywordLeg narrowed by projects (searchProjectScope)
// and by window.
func searchDocumentKeywordLegIn(rank func(searchColumn string) string, projects searchProjectScope, window searchWindow) string {
	return `  select 'document' as kind, 'keyword', a.issue_key, case when a.issue_key is null then a.id else null::uuid end, a.id, a.id::text, null::text,
         null::text, null::text[],
         i.title, i.status, p.key, a.slug, a.name,
         coalesce(i.updated_at, v.created_at),
         false, ` + rank("v.search") + `
    from document_search v
    join artifacts a on a.id = v.artifact_id
    left join issues i on i.key = a.issue_key
    join projects p on p.key = a.project_key, q
   where a.kind = 'doc' and v.search @@ q.tsq and ` + projects.of("p.key") +
		searchRowFilters("i.status", "a.created_by", "v.created_at", window)
}

// searchKeywordLegsSQL is search's own keyword legs, each arm ranked by ts_rank_cd with length
// normalisation (searchKeywordRank), searchKeywordLegsSeveralSQL the same legs narrowed to several
// projects, and the Until forms each of them with the date window's end (searchWindow).
var (
	searchKeywordLegsSQL             = searchKeywordLegs(searchKeywordRank)
	searchKeywordLegsSeveralSQL      = buildSearchKeywordLegs(searchKeywordRank, searchSeveralProjects, searchSince, 0)
	searchKeywordLegsUntilSQL        = buildSearchKeywordLegs(searchKeywordRank, searchOneProject, searchUntil, 0)
	searchKeywordLegsSeveralUntilSQL = buildSearchKeywordLegs(searchKeywordRank, searchSeveralProjects, searchUntil, 0)
)

// searchKeywordRank is search's rank of a keyword arm's row by its search vector, searchColumn.
// 32 is ts_rank_cd's "divide the rank by itself plus one" normalisation flag: the raw rank grows
// with every further matching lexeme a text holds, and dividing it by itself plus one maps it
// onto [0, 1), so a long document no longer scores above a short issue merely by holding more of
// the query's lexemes, and the one score every kind is now ranked on (searchFusedSQL) can weigh a
// rank against a cosine similarity. The related-item check's own rank already passes it
// (relatedCoordinationRank).
func searchKeywordRank(searchColumn string) string {
	return "ts_rank_cd(" + searchColumn + ", q.tsq, 32)"
}

// askBlockNodeSQL is the block id of ask k's typed block while that block is a node of the
// reference graph (a document_blocks row of the document holding it), and null otherwise: an id
// past text.MaxBlockIDBytes is stored but never a node, and a later edit can remove the block.
// searchHref links an ask's block only when this is set, since a reader of the `#b-` link reads
// the block's node, and links the ask itself (`?ask=`) when it is not. Search's two ask arms -
// the keyword one above and meaning_ask_candidates - and the related-item check's cross-project
// leg (relatedOtherProjectsSQL) all select it.
const askBlockNodeSQL = `case when exists (select 1 from document_blocks d where d.artifact_id = k.block_artifact_id and d.block_id = k.block_id) then k.block_id end`

// searchFusedSQL is the one score every match of both versions' search routes is ranked by, which
// searchQuery and searchQueryMeaning each pass their body as its "fused" CTE: one scored list
// across every kind, rather than five lists of their own merged by the position a row holds in
// its kind. Each leg contributes its own score - the keyword leg's length-normalised ts_rank_cd
// (searchKeywordLegsSQL), the meaning leg's cosine similarity - weighted onto the one scale the
// two can be added on (searchKeywordWeight, searchMeaningWeight), the sum divided by
// searchFusionK + 1. Grouping by
// (kind, id) is what makes a row both legs found one row scoring the sum of both, which is
// strictly above what either leg alone gives it, since every leg's own term is positive (a
// matched tsquery ranks above zero, and a meaning row below searchMeaningFloor never reaches
// legs). No kind is ranked ahead of another here or in the page, which orders by this score
// alone, then recency, then id (searchPageAndTailSQL); what position still decides is depth, how
// many of a leg's rows reach legs at all ($7, contracts.SearchKindDepth), and nothing else. An
// issue the query names by key leads the page by searchOwnKeyLead, read from the own column the
// issue arm carries (q.own_keys), and own_lead carries that fact out of the score so the page can
// order such issues among themselves by their key, which for one number is their project's order
// (searchPageAndTailSQL).
//
// The keyword-only body has one list, so its 'meaning' arm never fires there; the one text is
// passed to both bodies rather than kept as two near-identical copies, as the keyword legs
// themselves are. The related-item check passes a fused CTE of its own (relatedFusedSQL) in
// place of this one; its comment says why this weighted sum cannot rank that check's two legs.
var searchFusedSQL = fmt.Sprintf(`fused as (
  select kind, id, bool_or(own) as own_lead,
         sum(case list when 'keyword' then %[1]g * r else %[2]g * r end) / ($8 + 1)
           + case when bool_or(own) then %[3]g else 0 end as score
    from legs group by kind, id
),
`, searchKeywordWeight, searchMeaningWeight, searchOwnKeyLead)

// windowOwnerUUID and windowItemUUID read the item a window belongs to out of the window's own
// id, "<owner key>#<the first block it covers>": the owner key is the id up to the first #, and
// it is the artifact id for a document's window and "<kind>/<uuid>" for a comment's, a message's
// or an ask's (refs.ItemKind.WindowOwnerKey). Each meaning arm joins its item on that item's
// primary key through one of these, so the planner reaches the row through the key rather than
// reading the whole table to compare a text it computes per row. The cast is guarded
// (store.CanonicalUUID) so a window id in any other shape resolves to no item instead of
// answering SQLSTATE 22P02 for the whole search.
var (
	windowOwnerUUID = store.CanonicalUUID(`split_part(e.id, '#', 1)`)
	windowItemUUID  = store.CanonicalUUID(`split_part(split_part(e.id, '#', 1), '/', 2)`)
)

// searchPageAndTailSQL is the "page the fused ranking, then stitch back the snippet" tail shared
// by searchQuery and searchQueryMeaning - the other half of the LEGION-549 round-5 dedup above:
// identical but for legsSource, the name of the CTE each query's own ranked/fused machinery hands
// it - searchQuery's single-list legs, or searchQueryMeaning's legs_unique (one representative
// row per (kind, id) after scoring the keyword and the meaning list together, searchFusedSQL).
// legsSource is always one of those two Go identifiers below, never caller input, so there is no
// SQL injection surface in formatting it directly into the query text.
//
// The order is the fused score, then the key of an issue the query named (own_lead), then
// recency, then id, and no kind is named in it: a kind leads only by scoring highest. id breaks
// what is left, so the order is total and consecutive offsets walk the reachable rows once while
// the corpus holds still. The own_lead term orders nothing but those issues: for every other row
// it is null, and every issue it does order already stands above them by searchOwnKeyLead. A
// number alone names one issue of each project (searchOwnIssueKeys), and their ids are their
// keys, so ordering them by id is ordering them by project key.
//
// The page also names the block a meaning hit matched (hit.block_id, INFRA-370). A meaning leg
// matched one window of an owner's blocks, and that window covers a run of them (r.covers); the
// block named is the covered block whose own text ranks highest for the query by ts_rank_cd over
// the configuration the keyword legs are built with ('english' over search_text), ties broken by
// the block's place in the window, and so the window's first block when no covered block shares a
// term with the query. A search for the text of a one-line ask option therefore names the option,
// not the question that gives the option its context and stands in the same window. The rank runs
// in the page's own lateral join, over the rows of one page and the few blocks each window covers,
// never over every candidate; a keyword row and an issue carry no covers, so the join answers
// nothing for them.
//
// A covered block is named only where the acting person may see it, by the registry's own
// predicate over the block's node (refs.VisibleEnd, bound at seen, the parameter the acting
// credential is bound at): the hit is the best covered block the reader may see, and a window
// whose every block is hidden from them names none. A row's own predicate is its item's or its
// document's, so a visible document's window can cover a block its author keeps to themselves,
// and naming that block would answer its id and its link to a reader who may not see it. The
// block's node kind is its owner's block kind - `block` for a document's, `<kind>_block` for a
// comment's, an ask's or a message's (refs.ItemKind.BlockKind) - and its id is the address the
// store keys it by: `<ref_key>#<block>` for a document's block, `<kind>/<uuid>#<block>` for an
// item's (refs.ParseItemBlockNode). None of those is a finding of a lens, or any other standing
// kind, so the predicate binds no staleness test (refs.NodeKinds).
func searchPageAndTailSQL(legsSource string, seen int) string {
	return searchPageAndTailReading(legsSource, searchPresentTexts, "", seen)
}

// searchPresentTexts is the page's lateral join that gives each hit the text its snippet is cut
// from (txt.text): the item's present text. It is a var, not a const, because askSearchTextOf
// builds its read of the ask's node from graphstore.CurrentTupleRead.
var searchPresentTexts = `  -- Mirrors the kind arms in kinds above (issue/document/comment/ask/message -> table and text
  -- column); the two must stay in sync. issue reuses r.issue_title, already carried from the
  -- same issues row by kinds, rather than re-reading it. ask reads the text its search vector is
  -- built from (asks_search: the question, then ask_search_suffix's option labels and
  -- descriptions, answer text and selected labels), so its snippet shows what the query matched,
  -- with the answer read from the ask's node (askSearchTextOf, which says why the vector is the
  -- row's).
  left join lateral (
    select case r.kind
      when 'issue' then r.issue_title
      when 'document' then (select v.markdown from artifact_versions v where v.artifact_id = r.artifact_id order by v.number desc limit 1) -- re-resolves the latest version kinds already found once; accepted, bounded by the page size
      when 'comment' then (select c.body from comments c where c.id = r.id::uuid)
      when 'ask' then (select ` + askSearchTextOf("k") + ` from asks k where k.id = r.id::uuid)
      when 'message' then (select m.body from messages m where m.id = r.id::uuid)
    end as text
  ) txt on true
`

// searchHeadlineSelectSQL and searchSentinelLateralSQL give each hit of the page the pair of
// private-use characters its headline is cut and read with, selected beside the headline and
// src.text for scanSearchRows: the first of eight pairs, U+E000 and U+E001 to U+E00E and U+E00F,
// of which src.text, the text ts_headline reads, holds neither character (is_free), so no
// character of that text is read as a match. Where src.text holds a character of every pair, or
// is null, the pair is the first and is_free is false, and scanSearchRows reads the headline
// alone.
const (
	searchHeadlineSelectSQL = `ts_headline('english', src.text, q.tsq,
         'StartSel=' || sel.start_sel || ', StopSel=' || sel.stop_sel || ', ' || $5) as headline,
       src.text, sel.start_sel, sel.stop_sel, sel.is_free`
	searchSentinelLateralSQL = `  -- The pair of private-use characters the headline is cut and read with (searchHeadlineSelectSQL).
  left join lateral (
    select p.start_sel, p.stop_sel,
           coalesce(strpos(src.text, p.start_sel) = 0 and strpos(src.text, p.stop_sel) = 0, false) as is_free
      from (values (1, U&'\E000', U&'\E001'), (2, U&'\E002', U&'\E003'), (3, U&'\E004', U&'\E005'),
                   (4, U&'\E006', U&'\E007'), (5, U&'\E008', U&'\E009'), (6, U&'\E00A', U&'\E00B'),
                   (7, U&'\E00C', U&'\E00D'), (8, U&'\E00E', U&'\E00F')) as p(ord, start_sel, stop_sel)
     order by is_free desc, p.ord
     limit 1
  ) sel on true
`
)

// searchPageAndTailReading is searchPageAndTailSQL with texts, the lateral join that gives each
// hit of the page the text its snippet is cut from (txt.text): searchPresentTexts, or at a cut
// searchAsOfTexts. texts, like legsSource, is always this package's own text, never a request's.
//
// shown is empty for every statement of the present, and the page is the CTE `page`. At a cut it
// is searchAsOfShown: the ranked page is then searchAsOfRankedPage, and shown, which this text
// follows with nothing but the select, defines `page` over it, with the columns a hit only shows
// read for the page's own rows. An empty shown leaves the text as it was before the hook existed.
func searchPageAndTailReading(legsSource, texts, shown string, seen int) string {
	visibleBlock := refs.VisibleEnd(searchBlockKinds, `case r.kind when 'document' then 'block' else r.kind || '_block' end`,
		`case r.kind when 'document' then ar.ref_key else r.kind || '/' || r.id end || '#' || covered.block_id`,
		true, searchParam(seen))
	page := "page"
	if shown != "" {
		page = searchAsOfRankedPage
	}
	return fmt.Sprintf(`%[4]s as (
  select l.*, f.score, f.own_lead
    from %[1]s l join fused f using (kind, id)
   order by f.score desc, case when f.own_lead then l.id end, l.updated_at desc, l.id
   limit $3 offset $6
)%[5]s
select t.total, t.reachable, r.kind, case when r.owner_artifact_id is null then 'issue' else 'document' end,
       r.issue_key, r.issue_title, r.issue_status,
       r.owner_project, r.owner_slug, r.owner_artifact_id::text, r.owner_name,
       ar.slug, ar.name, coalesce(ar.is_primary, false), r.id, r.block_id, hit.block_id, r.score::float8,
       %[6]s
  from totals t cross join q
  left join (page r left join artifacts ar on ar.id = r.artifact_id) on true
%[2]s  -- The window of the text the headline is cut from: the 4000 characters from 1500 before the
  -- query's first term, or the text's head. It is selected beside the headline as well, so the
  -- scan has the very text ts_headline read and can set the headline back into it
  -- (pmdoc.SearchSnippet).
  left join lateral (
    select search_text(case when q.term <> '' and strpos(lower(txt.text), lower(q.term)) > 0
             then substr(txt.text, greatest(1, strpos(lower(txt.text), lower(q.term)) - 1500), 4000)
             else left(txt.text, 4000) end) as text
  ) src on true
%[7]s  -- The block of r.covers that matched, if the row carries a window. Each covered block's own
  -- text comes from the table its indexer writes it to: a document's, a comment's and an ask's
  -- block texts are kept per version or revision, the latest being the current text. A message
  -- records no revisions, so it keeps no text table (refs/item_blocks.go's table map) and its
  -- block is ranked on the excerpt its row holds, the block's head as refs.BlockExcerpt cuts it,
  -- which an edit of the message rewrites with the block it changed.
  left join lateral (
    select covered.block_id
      from unnest(r.covers) with ordinality as covered(block_id, ord)
      cross join lateral (
        select case r.kind
          when 'document' then (select x.text from document_block_texts x
                                 where x.artifact_id = r.artifact_id and x.block_id = covered.block_id
                                 order by x.version desc limit 1)
          when 'comment' then (select x.text from comment_block_texts x
                                 where x.comment_id = r.id::uuid and x.block_id = covered.block_id
                                 order by x.revision desc limit 1)
          when 'ask' then (select x.text from ask_block_texts x
                                 where x.ask_id = r.id::uuid and x.block_id = covered.block_id
                                 order by x.revision desc limit 1)
          when 'message' then (select x.excerpt from message_blocks x
                                 where x.message_id = r.id::uuid and x.block_id = covered.block_id)
        end as text
      ) block
     where %[3]s
     order by ts_rank_cd(to_tsvector('english', search_text(coalesce(block.text, ''))), q.tsq) desc, covered.ord
     limit 1
  ) hit on true
 order by r.score desc, case when r.own_lead then r.id end, r.updated_at desc, r.id
`, legsSource, texts, visibleBlock, page, shown, searchHeadlineSelectSQL, searchSentinelLateralSQL)
}

// searchQuery scores every kind of content on one list, so a page holds the query's best matches
// whatever kind they are: kinds unions the five kinds' matches (searchKeywordLegsSQL) with no
// per-kind limit or order of its own; one window over it, partitioned by kind, orders each
// kind's matches by own, then ts_rank_cd, then recency, then id, and numbers them (pos), and the
// same partition's count(*), taken before any cut, is that kind's every match (matches).
// Filtering to pos <= $7 (contracts.SearchKindDepth) then keeps each kind's best $7 as legs,
// which is how deep a kind is read and no longer where it is ranked: fused (searchFusedSQL)
// scores what survives by each row's own rank, and the page orders by that score, then the key of
// an issue the query named (own_lead, which orders nothing else), then recency, then id, which
// makes the order total, so consecutive offsets cover the reachable rows once
// while the corpus holds still. A kind's one weak match therefore no longer outranks the second
// of fifty strong ones in another kind, and no kind leads a tie by being named first. An issue
// the query names by key leads the page (searchOwnKeyLead), since ts_rank_cd scores its own key
// no higher than the title of another issue citing it. legs and fused carry no row's text, so
// the union, the window and the fused score cost nothing per kind's full body; only the page's
// own rows pay for one lateral fetch of their text and, after that, a snippet. totals is joined
// outside the page, so a page past the end still answers how many rows the query matches. This is
// the keyword-only fallback (LEGION-549 degraded mode); the related-item check runs its body,
// with its keyword arms ranked by relatedCoordinationRank, over its own q and with the owners it
// leaves out filtered out of kinds (searchKindsCTE).
//
// Parameters: $1 q, $2 project (empty for every project), $3 limit, $4 firstTerm,
// $5 headlineOptions, $6 offset, $7 contracts.SearchKindDepth, $8 searchFusionK, then
// searchQOpener's own six from $9: $9 the fallback's rarest words, $10 the words it excludes,
// $11 the issues the query names by key, $12 status, $13 author, $14 updated_since
// (searchQueryArguments), and $15 the acting credential (refs.VisibilityArg). searchQuerySeveral
// is the same statement over several projects, $2 their list (searchProjectScope), and the
// Until forms each of them with the date window's end at $15, updated_to (searchWindow), and the
// acting credential at $16.
var (
	searchQuery             = searchQOpener(9) + searchQueryBody(searchKeywordLegsSQL, searchFusedSQL, "", searchSeenParam)
	searchQuerySeveral      = searchQOpener(9) + searchQueryBody(searchKeywordLegsSeveralSQL, searchFusedSQL, "", searchSeenParam)
	searchQueryUntil        = searchQOpenerIn(9, searchUntil) + searchQueryBody(searchKeywordLegsUntilSQL, searchFusedSQL, "", searchSeenParamUntil)
	searchQuerySeveralUntil = searchQOpenerIn(9, searchUntil) + searchQueryBody(searchKeywordLegsSeveralUntilSQL, searchFusedSQL, "", searchSeenParamUntil)
)

// searchSeenParam and searchMeaningSeenParam are where each of search's own two queries binds
// the acting credential: after every parameter the query already had, the opener's own six
// included, so neither query's numbering moved. An Until form's opener binds a seventh, the date
// window's end, and the credential comes after it (searchSeenParamUntil,
// searchMeaningSeenParamUntil), as searchQueryArguments appends it. The related-item check numbers
// its own (related_statements.go).
const (
	searchSeenParam             = 15
	searchSeenParamUntil        = searchSeenParam + 1
	searchMeaningSeenParam      = 18
	searchMeaningSeenParamUntil = searchMeaningSeenParam + 1
)

// searchQOpener opens searchQuery and searchQueryMeaning: their q, the query text read as
// websearch_to_tsquery, its first term ($4) for the snippet window, the issues the query names by
// key (own_keys, searchOwnIssueKeys) and the three filters every leg narrows by
// (searchRowFilters). base is the first parameter index of the six values the opener itself
// binds, which differs between the two statements because the keyword body's own parameters end
// at $8 and the meaning body's at $11. The related-item check prefixes the same two bodies with
// its own q (relatedQOpener), which names the same columns with no key and no filter, their
// keyword legs ranked by its idf-weighted coordination rank (relatedCoordinationRank); the rest
// of each body, the fused score and the page, is search's own.
//
// tsq is websearch_to_tsquery's own reading of the text - the phrase, OR and -word forms a person
// already has - and that is what every search runs, whatever its length. The fallback runs this
// same statement a second time, and only for a query whose first run matched nothing at all
// (runSearch), with the query's rarest words bound at $base (searchRarestWords): tsq is then the
// OR of those words alone, never OR-ed onto the AND that has just matched nothing, since the
// AND's own lexemes would otherwise be counted a second time by ts_rank_cd and rank the
// fallback's rows by the words it dropped. The words the query excludes are ANDed onto that OR
// ($base+1), since ORing the words back in without them would return the rows a -word left out;
// a query that excludes nothing binds the empty string and takes the shorter form.
func searchQOpener(base int) string {
	return searchQOpenerIn(base, searchSince)
}

// searchQOpenerIn is searchQOpener for window: under searchUntil it binds a seventh value, the
// date window's end, as updated_to.
func searchQOpenerIn(base int, window searchWindow) string {
	until := ""
	if window == searchUntil {
		until = fmt.Sprintf(",\n         $%d::timestamptz as updated_to", base+6)
	}
	return fmt.Sprintf(`
with q as (select
         case when $%[1]d = '' then websearch_to_tsquery('english', $1)
              when $%[2]d = '' then websearch_to_tsquery('english', $%[1]d)
              else websearch_to_tsquery('english', $%[1]d) && websearch_to_tsquery('english', $%[2]d)
         end as tsq,
         $4::text as term, $%[3]d::text[] as own_keys,
         $%[4]d::text as status_filter, $%[5]d::text as author_filter, $%[6]d::timestamptz as updated_since%[7]s),
`, base, base+1, base+2, base+3, base+4, base+5, until)
}

// searchKindsCTE is the kinds CTE both bodies open with: the arms whose rows the query ranks,
// with every row exclude names dropped before anything ranks, counts or pages them, and every
// row the acting person may not see dropped with them. exclude is an SQL predicate over the
// arms' own columns, true of a row the caller leaves out, and empty for a query that leaves
// nothing out. Search leaves out the kinds the request did not name (searchKinds.exclusion), so
// ranked, legs, total and reachable are the asked-for kinds' rows and not only their page; the
// related-item check passes relatedExcludedOwners, because the page it takes is ten rows deep
// (suggestionSearchDepth) and rows dropped after that page took places in it and hid the matches
// the check exists to find.
//
// seen is the parameter the acting credential is bound at. This is the one choke point both
// bodies pass through, and the related-item check's two shapes of each with them, so binding
// the registry's predicate here (refs.VisibleEnd, over the arms' own kind and id) reaches
// every keyword arm at once; a meaning arm binds its own besides, because its candidate CTE
// cuts to its limit before this filter ever sees a row. A search row's kind is the reader's
// word for it, and `document` is the node kind `artifact`. A row is an issue, a document, an ask,
// a comment or a message (searchRowKinds), none of them a standing kind, so the predicate binds no
// staleness test (refs.NodeKinds).
//
// The arms are a union whose first select names every column, so the derived table the filter
// reads carries those names on to ranked below unchanged.
func searchKindsCTE(arms, exclude string, seen int) string {
	visible := refs.VisibleEnd(searchRowKinds, `case arms.kind when 'document' then 'artifact' else arms.kind end`, `arms.id::text`, false, searchParam(seen))
	if exclude != "" {
		visible = `not (` + exclude + `) and ` + visible
	}
	return `kinds as (select * from (` + arms + `
) arms where ` + visible + `
),
`
}

const (
	searchIssueKind = iota
	searchDocumentKind
	searchCommentKind
	searchAskKind
	searchMessageKind
)

// searchIndexedKinds are the five kinds the search index holds, spelled as every keyword arm and
// every meaning_* CTE spells its own kind column: the whole vocabulary of the route's kind
// parameter. A party, a component or any other node of the reference graph is read from its own
// route and is in no index here, so naming one is a refusal and not an empty page.
var searchIndexedKinds = [...]string{
	searchIssueKind:    "issue",
	searchDocumentKind: "document",
	searchCommentKind:  "comment",
	searchAskKind:      "ask",
	searchMessageKind:  "message",
}

// searchKinds is which kinds one search leaves out: a bit per kind of searchIndexedKinds, set
// when that kind is not ranked, counted or paged. It names the kinds left out rather than the
// kinds asked for so that its zero value is every kind - what a searchParameters built without
// one searches, which is the query this route ran before it took the parameter and what every
// other caller of the run functions means. searchNoKind, every bit set, is the whole vocabulary
// a parsed set is taken out of and the largest set searchStatementsByKinds holds a pair for; no
// request names it, since a request naming a kind at all takes that kind's bit back out.
type searchKinds uint8

const searchNoKind = searchKinds(1<<len(searchIndexedKinds) - 1)

// parseSearchKinds reads the route's repeated kind parameter as the handler hands it over,
// r.URL.Query()["kind"]: no value at all leaves out nothing, a value outside searchIndexedKinds
// is refused (the handler's 400 INVALID_QUERY), and a kind named twice leaves out what a kind
// named once does. The values are read here rather than through parseQueryInt, whose rule for a
// repeated parameter is a refusal.
func parseSearchKinds(values []string) (searchKinds, bool) {
	if len(values) == 0 {
		return 0, true
	}
	var asked searchKinds
	for _, value := range values {
		index := slices.Index(searchIndexedKinds[:], value)
		if index < 0 {
			return 0, false
		}
		asked |= 1 << index
	}
	return searchNoKind &^ asked, true
}

// exclusion is the exclude predicate searchKindsCTE takes for this set: the kinds it leaves out,
// named positively, so the CTE's `where not (…)` keeps the asked-for kinds' rows alone, before
// ranked numbers them and before total and reachable count them. Leaving nothing out is the
// empty predicate, the arms as they stand.
//
// The names are searchIndexedKinds' own literals and never a caller's text, and they are written
// into the statement rather than bound, as searchWindowLimit is: both bodies are reused by the
// related-item check, whose derived statements number their own parameters on from search's
// (related_statements.go), and four tests pin those numbers.
//
// Live statements omit unused candidate arms. This predicate also protects totals and ranking
// when a caller supplies a shared SQL source.
func (k searchKinds) exclusion() string {
	return k.exclusionOn("kind")
}

// exclusionOn qualifies the predicate with a SQL column literal supplied by the caller.
func (k searchKinds) exclusionOn(column string) string {
	if k == 0 {
		return ""
	}
	left := make([]string, 0, len(searchIndexedKinds))
	for index, kind := range searchIndexedKinds {
		if k&(1<<index) != 0 {
			left = append(left, "'"+kind+"'")
		}
	}
	return column + " in (" + strings.Join(left, ", ") + ")"
}

// candidateKinds keeps typed source arms when the predicate excludes every kind.
func (k searchKinds) candidateKinds() searchKinds {
	if k == searchNoKind {
		return 0
	}
	return k
}

// ranked is the names of the kinds this set ranks, in searchIndexedKinds' order, and nil for the
// zero set: it leaves out nothing, which is what a search that named no kind means, so it names
// none (a search's record leaves its kinds filter out).
func (k searchKinds) ranked() []string {
	if k == 0 {
		return nil
	}
	var kinds []string
	for index, kind := range searchIndexedKinds {
		if k&(1<<index) == 0 {
			kinds = append(kinds, kind)
		}
	}
	return kinds
}

// searchStatements is one set's statements: searchQuery's text and each of the three
// searchQueryMeaning texts, every one of them over that set's kinds alone, and beside them the
// forms /api/v2's search runs over the same kinds: over several projects (searchQuerySeveral and
// the meaning shapes of several projects) and naming the date window's end (the Until forms,
// searchWindow). A set is one of 32, a closed vocabulary, so each is built once - on the first
// search that asks for it - and kept for the life of the process, rather than built again for
// every request a reader's typing makes. The three meanings are the three project scopes
// `meaningStatementFor` chooses between, built here so the choice of scope and the choice of
// kinds compose rather than one overriding the other.
type searchStatements struct {
	once                      sync.Once
	keyword                   string
	keywordSeveral            string
	keywordUntil              string
	keywordSeveralUntil       string
	meaningEvery              string
	meaningScoped             string
	meaningJoined             string
	meaningSeveral            string
	meaningSeveralJoined      string
	meaningJoinedUntil        string
	meaningSeveralJoinedUntil string
}

var searchStatementsByKinds [int(searchNoKind) + 1]searchStatements

// statements answers the texts this set runs, building them on the first ask. The set that
// leaves nothing out builds searchQuery, the three searchQueryMeaning texts and their several and
// Until forms themselves: its exclusion is empty, and searchKindsCTE writes the arms as they
// stand for an empty one, so the bytes the pool prepares for a search naming no kind are the
// bytes the tests read by name. Each binds the acting credential where its search binds it
// (searchSeenParam, searchMeaningSeenParam, and their Until forms).
func (k searchKinds) statements() *searchStatements {
	pair := &searchStatementsByKinds[k]
	pair.once.Do(func() {
		exclude := k.exclusion()
		k = k.candidateKinds()
		one := buildSearchKeywordLegs(searchKeywordRank, searchOneProject, searchSince, k)
		several := buildSearchKeywordLegs(searchKeywordRank, searchSeveralProjects, searchSince, k)
		oneUntil := buildSearchKeywordLegs(searchKeywordRank, searchOneProject, searchUntil, k)
		severalUntil := buildSearchKeywordLegs(searchKeywordRank, searchSeveralProjects, searchUntil, k)
		pair.keyword = searchQOpener(9) + searchQueryBody(one, searchFusedSQL, exclude, searchSeenParam)
		pair.keywordSeveral = searchQOpener(9) + searchQueryBody(several, searchFusedSQL, exclude, searchSeenParam)
		pair.keywordUntil = searchQOpenerIn(9, searchUntil) +
			searchQueryBody(oneUntil, searchFusedSQL, exclude, searchSeenParamUntil)
		pair.keywordSeveralUntil = searchQOpenerIn(9, searchUntil) +
			searchQueryBody(severalUntil, searchFusedSQL, exclude, searchSeenParamUntil)
		meaning := func(legs string, scope meaningProjectScope) string {
			return searchQOpener(12) +
				buildSearchMeaningBody(legs, searchFusedSQL, exclude, searchMeaningSeenParam, scope, searchSince, k)
		}
		meaningUntil := func(legs string, scope meaningProjectScope) string {
			return searchQOpenerIn(12, searchUntil) +
				buildSearchMeaningBody(legs, searchFusedSQL, exclude, searchMeaningSeenParamUntil, scope, searchUntil, k)
		}
		pair.meaningEvery = meaning(one, meaningEveryProject)
		pair.meaningScoped = meaning(one, meaningOneProject)
		pair.meaningJoined = meaning(one, meaningOneProjectJoined)
		pair.meaningSeveral = meaning(several, meaningSeveralProjects)
		pair.meaningSeveralJoined = meaning(several, meaningSeveralProjectsJoined)
		pair.meaningJoinedUntil = meaningUntil(oneUntil, meaningOneProjectJoined)
		pair.meaningSeveralJoinedUntil = meaningUntil(severalUntil, meaningSeveralProjectsJoined)
	})
	return pair
}

// searchParam is the placeholder of a numbered parameter, as the query bodies name theirs.
func searchParam(number int) string {
	return "$" + strconv.Itoa(number)
}

// searchRowKinds is the node kind of every row a search arm answers, as the graph addresses it:
// an issue, a document, an ask, a comment and a message. searchBlockKinds is the node kind of every
// block a meaning hit can name: a document's block and each item kind's (refs.ItemKind.BlockKind).
var (
	searchRowKinds   = refs.KindsOf("issue", "artifact", string(refs.ItemAsk), string(refs.ItemComment), string(refs.ItemMessage))
	searchBlockKinds = refs.KindsOf(refs.BlockNodeKind, refs.ItemAsk.BlockKind(), refs.ItemComment.BlockKind(), refs.ItemMessage.BlockKind())
)

// searchQueryBody is searchQuery after its q, over keywordLegs (searchKeywordLegs), fused (the
// "fused" CTE scoring what the legs matched, searchFusedSQL or relatedFusedSQL) and without or
// with an exclusion (searchKindsCTE): every CTE it reads q from and the page. seen is the
// parameter the acting credential is bound at, which every caller numbers after its own.
func searchQueryBody(keywordLegs, fused, exclude string, seen int) string {
	return searchQueryBodyReading(keywordLegs, fused, exclude, searchPresentTexts, "", seen)
}

// searchQueryBodyReading is searchQueryBody with the page's texts and shown
// (searchPageAndTailReading).
func searchQueryBodyReading(keywordLegs, fused, exclude, texts, shown string, seen int) string {
	return searchKindsCTE(keywordLegs, exclude, seen) + `ranked as (
  select *, row_number() over (partition by kind order by own desc, r desc, updated_at desc, id) as pos,
         count(*) over (partition by kind) as matches
    from kinds
),
legs as (
  select * from ranked where pos <= $7
),
` + fused + `totals as (
  select (select coalesce(sum(matches), 0) from (select max(matches) as matches from legs group by kind) each_kind) as total,
         (select count(*) from fused) as reachable
),
` + searchPageAndTailReading("legs", texts, shown, seen)
}

// searchWindowLimit is the LIMIT a window arm's candidate CTE takes, searchWindowCandidates as
// SQL. It is written into the statement rather than bound, so that the two queries built from
// searchQueryMeaningBody keep the parameters they have: the number is this build's own, never a
// caller's.
var searchWindowLimit = "limit " + strconv.Itoa(searchWindowCandidates)

// searchMeaningScan is what a meaning query's transaction sets before it runs, every statement
// local to that transaction and no other. beginSearchScan sets the first setting below, the
// server's bound, ahead of the list (searchScanSettings), and the list holds the rest:
//
//   - statement_timeout: the only bound the server itself holds on a meaning query,
//     searchStatementBound, and at a cut the meaning share of it (searchBoundsAtACut). The
//     request's own context does reach the query - runMeaningSearch and relatedMeaningSearch
//     each pass it to tx.Query - but pgx cancels out of band: a CancelRequest
//     is a new connection of its own, and under saturation, which is exactly when meaning searches
//     pile up, there is none to open, so the cancellation never arrives and a search whose caller
//     has gone keeps running. One measured 60-minute step of a load test left 219
//     backends on searchQueryMeaning, 5,049 seconds old on average, still running an hour after
//     the load had stopped, holding the connection pool full and 15 GiB of temporary files;
//     cancelling them by hand took that deployment from 221 active backends to 2 and released the
//     15 GiB. The bound sits between the two numbers it has to separate: a healthy meaning search,
//     under a second on production's data, and the 30-second deadline the generator and
//     Dispatch's own clients give a request. It holds each statement, not the whole search: a
//     search whose first statement finds nothing reads its rarest words and runs a second,
//     broadened statement under a bound of its own (runSearch). A search with a broadened run can
//     therefore take up to two bounds after its query's embedding, and pass the web app's
//     30-second deadline (REQUEST_DEADLINE_MS, packages/dispatch/web/src/api/client.ts): the page
//     then meets its own deadline error, which isRetryableQueryError retries, not 503
//     SEARCH_TIMEOUT. Either way the backend goes with the statement rather than an hour after its
//     caller left. A statement the bound ends is SQLSTATE 57014 (searchStatementEnded).
//     The search can return marked keyword results, and the related-item check reports its timeout.
//   - client_connection_check_interval: how often Postgres checks, while the statement runs, that
//     its client is still connected (searchClientConnectionCheck), 1 second. A request whose
//     caller has gone ends pgx's read and closes the connection, and the CancelRequest pgx sends
//     with it needs a connection the saturated server may refuse; with the check, the backend
//     reads the closed socket within a second and ends the statement itself, rather than running
//     it to the bound for nobody.
//   - hnsw.ef_search: how many nearest vectors the HNSW index walks before the kind, project
//     and model filters run. pgvector's default, 40, is spent on whichever kind holds the most
//     vectors - the document windows, tens of thousands of them against one row per issue - so
//     the issue and message arms are left with few candidates or none, and the project filter
//     can take the rest. 400 keeps them, at a wider walk of the index paid once per query.
//   - hnsw.iterative_scan: with it off, an arm whose kind filter rejects every one of those 400
//     answers nothing at all; relaxed_order lets the scan carry on past them instead of stopping
//     there. It does not promise the arm's LIMIT: measured on the load-test corpus, an arm forced
//     through embeddings_cosine over 1,104 qualifying rows took 245 of them, and that number did
//     not move at ef_search 40, 400 or 1,000, with iterative_scan relaxed_order or off, at
//     work_mem 256MB or hnsw.scan_mem_multiplier 16 - so neither the LIMIT nor
//     hnsw.max_scan_tuples (20,000) was what ended the walk. Near-duplicate vectors can exhaust
//     the graph before its limit (INFRA-988). The issue, ask and message arms replace a short
//     per-kind walk with an exact sort (searchMeaningCandidates). The document and comment
//     arms keep the shared index's approximate reach. Relaxed rather than
//     strict: every arm re-ranks its rows by r (distinct on, then ranked), so nothing downstream
//     reads the index's order.
//
// Both meaning queries run in a transaction beginMeaningScan opens, and set them there.
var searchMeaningScan = []string{
	searchClientConnectionCheck,
	`set local hnsw.ef_search = 400`,
	`set local hnsw.iterative_scan = relaxed_order`,
}

// searchKeywordScan is what the keyword statement's transaction sets before it runs
// (beginKeywordScan), after the same bound: the same connection check as searchMeaningScan, for
// the same reasons, and neither index setting, since searchQuery reads no vector. The keyword
// statement serves the bar's keystroke request (keywords_only) and every search whose query
// embedding could not be had, so a deployment under load runs it as often as the meaning ones.
var searchKeywordScan = []string{
	searchClientConnectionCheck,
}

// SearchStatementBound is the 15-second bound on each regular search statement, as every
// deployment runs it: cmd/dispatch refuses a DISPATCH_SEARCH_HEDGE_AFTER that does not start the
// hedge inside it (Deps.SearchHedgeAfter).
const SearchStatementBound = 15 * time.Second

// searchStatementBound is the bound each regular search statement runs under, SearchStatementBound.
// A search whose first statement matches nothing can run another statement with its own bound.
// A search at a cut splits it between its meaning statement and the keyword statement a meaning
// timeout falls back to (searchBoundsAtACut), and a hedged search of the present ends its keyword
// statement within it too (runHedgedMeaningSearch).
// endSearchStatementsAt shortens the bound in timeout tests.
var searchStatementBound = SearchStatementBound

// The fallback of a search of the present uses a short budget so a slow meaning search cannot
// consume two full allowances. A search at a cut keeps a budget of its own out of the bound
// instead (searchKeywordBudgetAtACut), and a hedged search of the present runs its keyword
// statement beside the meaning statement rather than after it (runHedgedMeaningSearch).
const searchTimeoutFallbackBudget = time.Second

// searchKeywordBudgetAtACut is the part of searchStatementBound that a search at a cut keeps for
// the keyword statement at the cut (searchAsOfQuery), which its meaning timeout falls back to:
// 6 s, so the meaning statement at a cut runs under the other 9 s (searchBoundsAtACut).
//
// The keyword statement at a cut reads the keyword table of past text, and on production's data
// it takes seconds (2.9 s for a search of one project at a cut, limit 50), where the present's
// takes milliseconds. 6 s is about twice that, and the meaning statement keeps the other 9 s. The
// cost: a meaning statement at a cut that runs past 9 s is answered by its keyword hits, marked.
//
// Tests shorten it with the bound (splitSearchStatementsAtACut) and call no t.Parallel
// (endSearchStatementsAt says why).
var searchKeywordBudgetAtACut = 6 * time.Second

// searchBoundsAtACut splits searchStatementBound, read at the call since tests shorten it, between
// a search at a cut's meaning statement and the keyword statement its timeout falls back to: the
// keyword statement keeps searchKeywordBudgetAtACut and the meaning statement has the rest, so a
// search whose meaning statement runs out answers its keyword hits with its two statements
// together within the bound. A bound no longer than the budget, which only a test sets, is split
// in half, which keeps both statements inside it: the budget would give the keyword statement
// more than the whole bound and leave the meaning statement none.
func searchBoundsAtACut() (meaning, keyword time.Duration) {
	bound := searchStatementBound
	keyword = searchKeywordBudgetAtACut
	if keyword >= bound {
		keyword = bound / 2
	}
	return bound - keyword, keyword
}

// searchBounds is the bound of a search's meaning statement and the budget of the keyword
// statement its timeout falls back to, both read at the call since tests shorten them: at a cut
// the two shares of searchStatementBound (searchBoundsAtACut), and at the present the whole
// bound and the server's fallback allowance (searchFallbackAllowance).
func (s *server) searchBounds(ctx context.Context) (meaning, fallback time.Duration) {
	if _, atCut := asof.CutFrom(ctx); atCut {
		return searchBoundsAtACut()
	}
	return searchStatementBound, s.searchFallbackAllowance()
}

// searchFallbackAllowance is the budget the keyword fallback after a meaning timeout of a search
// of the present runs under: searchTimeoutFallbackBudget on every server the deployment builds,
// since register sets no searchFallbackBudget, and whatever a test set otherwise. A search at a
// cut keeps its own share of the bound instead (searchBoundsAtACut).
func (s *server) searchFallbackAllowance() time.Duration {
	return cmp.Or(s.searchFallbackBudget, searchTimeoutFallbackBudget)
}

// searchClientConnectionCheck is the connection check both scans set (searchMeaningScan says
// what it is for).
const searchClientConnectionCheck = `set local client_connection_check_interval = '1s'`

// searchStatementEnded reports whether err is Postgres ending a search statement itself - a
// meaning statement, or the keyword one - rather than answering it: SQLSTATE 57014,
// query_canceled, which is what searchStatementBound raises when a query outlasts it, and
// what an operator's pg_cancel_backend raises too. A caller's own context ending is not this
// error - pgx answers that with the context's error - so a caller that tells a timeout from a
// failure has to read the error as well as its context (relatedMeaningStage, searchFailed).
func searchStatementEnded(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "57014"
}

// errSearchTimedOut is what runSearch answers, wrapped around Postgres's own error, when Postgres
// ended a search's keyword or meaning statement at its bound (endedSearchStatement) while the
// caller still waited for it: nothing was found, and a later search may answer. The handler
// answers it 503 SEARCH_TIMEOUT.
var errSearchTimedOut = errors.New("the search statement ran past its statement_timeout")

// endedSearchStatement is a search statement Postgres ended (searchStatementEnded), with the
// bound that statement ran under, put on it where that bound is known (searchEndedAt, in
// runKeywordSearch and runMeaningSearch). The 503 SEARCH_TIMEOUT a statement its bound ended is
// answered with names that bound (searchAnswer): a meaning statement at a cut runs under its
// share of searchStatementBound (searchBounds), not the whole. A fallback that fails after a
// meaning timeout answers the meaning statement's own error (runMeaningSearchWithFallback), so
// that 503 names the meaning statement's bound.
type endedSearchStatement struct {
	bound time.Duration
	err   error
}

func (e *endedSearchStatement) Error() string { return e.err.Error() }
func (e *endedSearchStatement) Unwrap() error { return e.err }

// searchEndedAt is err with bound on it (endedSearchStatement) where err is Postgres ending a
// search statement that ran under bound, and err as it came otherwise.
func searchEndedAt(err error, bound time.Duration) error {
	if !searchStatementEnded(err) {
		return err
	}
	return &endedSearchStatement{bound: bound, err: err}
}

// searchFailed wraps err, an error of a search's keyword or meaning statement or of the scan that
// bounds it, as runSearch answers it. A statement Postgres ended (SQLSTATE 57014,
// query_canceled) while ctx is still live is the bound's doing, or an operator's
// pg_cancel_backend, which found nothing either: errSearchTimedOut. One that meets ctx already
// ended is the caller's close and not the bound - Postgres answers the CancelRequest a client
// sends as it leaves with the same SQLSTATE - so it is wrapped in ctx's own error, and the
// handler answers it as it answers every request whose client closed it. Any other error is
// answered as it came.
func searchFailed(ctx context.Context, err error) error {
	if !searchStatementEnded(err) {
		return err
	}
	if ctx.Err() != nil {
		return fmt.Errorf("dispatch search: %w: %w", ctx.Err(), err)
	}
	return fmt.Errorf("dispatch search: %w: %w", errSearchTimedOut, err)
}

// beginMeaningScan opens the read transaction a meaning query runs in, searchMeaningScan's
// settings applied to it (beginSearchScan). Search's own query (runMeaningSearch) and the
// related-item check's (relatedMeaningSearch) both start here, so neither can read the index on
// other settings than the other, and neither can outlive the bound. At a cut the bound is the
// meaning statement's share of it (searchBounds), which leaves the keyword fallback its
// time; only a search runs at a cut, since the related-item check's routes hold no history.
func (s *server) beginMeaningScan(ctx context.Context) (pgx.Tx, error) {
	bound, _ := s.searchBounds(ctx)
	return s.beginSearchScan(ctx, searchMeaningScan, bound)
}

// beginKeywordScan opens a transaction with the bound for this keyword read.
func (s *server) beginKeywordScan(ctx context.Context, bound time.Duration) (pgx.Tx, error) {
	return s.beginSearchScan(ctx, searchKeywordScan, bound)
}

// searchScanSettings puts the timeout before the other transaction settings.
func searchScanSettings(scan []string, bound time.Duration) []string {
	settings := make([]string, 0, len(scan)+1)
	settings = append(settings, store.StatementTimeoutSetting(bound))
	return append(settings, scan...)
}

// beginSearchScan opens a read transaction with scan applied to it after the bound
// (searchScanSettings): `set local` holds every setting to this transaction, so a pooled
// connection carries none of them - the bound included - back to the next request. The caller
// ends the transaction, a rollback deferred, since no search statement writes; a transaction a
// setting failed on is rolled back here and never handed back.
//
// The settings go in one Exec, joined with "; ", rather than one Exec each: they carry no
// argument, so pgx sends them over the simple protocol, which takes a statement list and drains
// every result (pgx v5 conn.go's execSimpleProtocol), and every search and every related-item
// check pays one round trip of setup rather than one per setting.
//
// A setting Postgres refuses fails the whole Exec, and the Go-side error no longer names which
// of them failed; Postgres's own message still does, since it quotes the parameter it refused.
//
// At a cut the store refuses a list of statements, since the simple protocol would run every
// statement after the first unbound (asof.Bind), so each setting goes in an Exec of its own: a
// search at a cut runs under the bound its caller passes, a meaning statement under its share of
// searchStatementBound (searchBounds), and the same connection check as a search of the present,
// and pays one round trip for each setting.
func (s *server) beginSearchScan(ctx context.Context, scan []string, bound time.Duration) (pgx.Tx, error) {
	tx, err := s.deps.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	settings := searchScanSettings(scan, bound)
	if _, atCut := asof.CutFrom(ctx); atCut {
		for _, setting := range settings {
			if _, err := tx.Exec(ctx, setting); err != nil {
				_ = tx.Rollback(context.WithoutCancel(ctx))
				return nil, err
			}
		}
		return tx, nil
	}
	if _, err := tx.Exec(ctx, strings.Join(settings, "; ")); err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		return nil, err
	}
	return tx, nil
}

// searchQueryMeaning extends searchQuery with a second list per kind, ranked by cosine distance
// to the query's own embedding ($9, a pgvector literal) against embeddings.embedding
// (0072_embeddings_core.up.sql), rather than ts_rank_cd. Each kind's meaning candidates are their
// own CTE (meaning_issue_candidates and so on), with a walk doing plainly
// `order by embedding <=> $9 limit n`, which pgvector's HNSW index serves directly
// (TestSearchMeaningLegsUseTheHNSWIndexNotASequentialScan), rather than joining meaning rows into
// one shared window spanning every kind, which would force a sequential scan of embeddings once
// per leg. The document and comment arms walk embeddings_cosine, which holds every kind's vectors
// and most of them theirs; the issue, ask and message arms each have the HNSW index of its own
// kind's vectors alone (migrations 20261206023335 to 20261206023337) to walk, because in the
// shared graph such a kind is a small share - 0.6%, 0.75% and 2.2% of production's 3,471,625
// vectors on 2026-12-06 - and the planner sorted every vector of it exactly instead: about 1.14
// million of the statement's 1.25 million shared buffers in production's split of 2026-11-26
// (dispatch://INFRA-6601). Whether a statement's plan walks such an index is the planner's choice;
// searchMeaningIssueArm says what the issue arm needed for it. Each of those indexes is partial on the arm's own
// `kind = '…' and embedding is not null`, which the arm writes as literals so the planner proves
// it in a generic plan too. The vector is the bound parameter itself ($9::vector), never a column
// of q: the index orders by distance only to a value fixed for the whole scan, and a column
// joined in from q is not one, so ordering by it sorts every candidate in memory instead. Each
// candidate CTE reads
// only vectors whose embeddings.model is $11, the query embedder's own identity
// (embed.Embedder.Identity, INFRA-393): a vector another model or place made lives in a different
// space, and its cosine distance to this query means nothing. The coverage pass (embedqueue.Cover)
// drops such vectors once the configured embedder has answered, so the filter has to catch what a
// differently configured process writes during a roll, and every vector of the identity before
// it while a newly configured embedder has not embedded anything yet. Each candidate set is then
// floor-filtered (searchMeaningFloor) before kinds ever sees it: a candidate below the floor is
// noise, not a weak match, and reaching legs at all would put it on the page as an answer and
// score it as one.
//
// The per-kind arms count their materialized walk once (searchMeaningCandidates). When it
// reaches its candidate limit, only those rows are read. When it stops short, the candidates
// come from an exact sort of the same qualifying rows instead, with `distance + 0` preventing
// another HNSW walk. This also applies to both issue branches and every joined scope.
//
// Four of the five arms read windows of neighbouring blocks (INFRA-370: kinds document_block,
// comment_block, message_block and ask_part), where an issue's arm still reads the issue's one
// whole-text row. A window's id is "<owner key>#<suffix>", so the item it belongs to is
// split_part(id, '#', 1) - the artifact id for a document, "<kind>/<uuid>" for a comment, a
// message or an ask - and each arm projects the item's own kind and id, so fusion still ranks
// one row per item however many of its windows the index hands back. A window arm takes
// searchWindowCandidates of them, ten times the items any arm keeps, because one long
// document's windows would otherwise fill an arm of contracts.SearchKindDepth and leave every
// other document of the page out. Each arm then keeps the item's
// nearest window alone (distinct on (id), the highest cosine first) and carries that window's
// id and covers, the blocks its vector holds, on to legs_unique and the page, which names the
// one of them that matched (searchPageAndTailSQL).
//
// The comment arm is a named piece of its own (searchMeaningCommentArm), and it is two arms:
// scoped on the candidate row's own column or unscoped, it takes its windows through the index
// under the kind, model and project filters alone and joins the comment above that limit, where
// the three window arms beside it join inside the ordered select; scoped on the owner it joins
// inside that select as they do, which is the arm the release before this change ran and the
// arm a request narrowing by status, author or updated_since takes (meaningStatementFor).
//
// Every arm's project filter is one predicate on the candidate row itself,
// `e.project_key = $2` (meaningProjectScope), and the statement is composed three times: once
// scoped on that column, with the predicate in each candidate CTE; once scoped on the owner
// table each arm already joins, as every arm found a project before that column existed; and
// once unscoped, with no project predicate in any of them. runMeaningSearch picks between them
// over three things: whether the request narrows by any of q's three filters, whether the caller
// named a project, and whether the fill that labels the stored rows has finished
// (meaningStatementFor). A filtered request takes the joined one whatever the other two say,
// because its comment arm is the only one of the three that applies those filters inside its
// candidate limit. Statements rather than one predicate reading "$2 is empty, or it is the
// row's project", because one generic plan of that OR has to serve both cases and
// can lose the good plan of either: measured on the load-test deployment, the scoped form
// takes a small project's windows through embeddings_kind_project (800 of 800 rows, 13.7 ms)
// and the unscoped form takes every project's through embeddings_cosine (INFRA-988, migration
// 20261109120000's header holds the four measured plans). All three take the same eighteen
// parameters with the same meanings; in the unscoped one $2 is read by the keyword
// legs alone, which keep the project predicate they share with searchQuery.
//
// kinds unions searchKeywordLegs - the same five-arm keyword text searchQuery's own kinds CTE
// uses verbatim, each arm already carrying 'keyword' as list - with the five meaning_* CTEs
// above. Every leg now carries which list it belongs to (list), and ranked's window partitions by
// (kind, list): each list keeps its own top $7, so a row that matches both lists for the same
// (kind, id) occupies two rows of legs - one per list - each carrying its own score, a
// ts_rank_cd rank on one list and a cosine similarity on the other. fused weighs those two scales
// against each other and sums them grouped by (kind, id) (searchFusedSQL): an item only the
// keyword list reached, only the meaning list reached, or both, is ranked once, and an item both
// lists found scores above what either list alone would have given it. legs_unique picks one
// representative row's owner/text-location columns per (kind, id) - both lists' rows carry the
// same ones, read from the same underlying issue/document/comment/ask/message - preferring the
// row that names a window, since only that row knows which blocks the hit covers, before the
// page is cut and joined back to fused's score. total is every distinct (kind, id) either list
// matched, not a sum of list sizes, so an id both lists reach is counted once.
//
// Parameters: $1 q, $2 project, $3 limit, $4 firstTerm, $5 headlineOptions, $6 offset,
// $7 contracts.SearchKindDepth, $8 searchFusionK, $9 the query's embedding (a vector literal),
// $10 searchMeaningFloor, $11 the query embedder's identity, then searchQOpener's own six from
// $12: $12 the fallback's rarest words, $13 the words it excludes, $14 the issues the query names
// by key, $15 status, $16 author, $17 updated_since (searchMeaningQueryArguments), and $18 the
// acting credential. All three shapes take all eighteen; searchQueryMeaning reads $2 in its
// keyword legs alone. The shapes over several projects take the same eighteen, $2 their list
// (searchProjectScope): on the candidate row's own column, and on the owner each arm joins. The
// Until forms, the joined shapes a search naming the date window's end runs
// (meaningStatementFor), take $18 updated_to (searchWindow) and the acting credential at $19.
var (
	searchQueryMeaning       = searchQOpener(12) + searchQueryMeaningBody(searchKeywordLegsSQL, searchFusedSQL, "", searchMeaningSeenParam, meaningEveryProject)
	searchQueryMeaningScoped = searchQOpener(12) + searchQueryMeaningBody(searchKeywordLegsSQL, searchFusedSQL, "", searchMeaningSeenParam, meaningOneProject)
	searchQueryMeaningJoined = searchQOpener(12) + searchQueryMeaningBody(searchKeywordLegsSQL, searchFusedSQL, "", searchMeaningSeenParam, meaningOneProjectJoined)

	searchQueryMeaningSeveral       = searchQOpener(12) + searchQueryMeaningBody(searchKeywordLegsSeveralSQL, searchFusedSQL, "", searchMeaningSeenParam, meaningSeveralProjects)
	searchQueryMeaningSeveralJoined = searchQOpener(12) + searchQueryMeaningBody(searchKeywordLegsSeveralSQL, searchFusedSQL, "", searchMeaningSeenParam, meaningSeveralProjectsJoined)

	searchQueryMeaningJoinedUntil = searchQOpenerIn(12, searchUntil) +
		buildSearchMeaningBody(searchKeywordLegsUntilSQL, searchFusedSQL, "", searchMeaningSeenParamUntil, meaningOneProjectJoined, searchUntil, 0)
	searchQueryMeaningSeveralJoinedUntil = searchQOpenerIn(12, searchUntil) +
		buildSearchMeaningBody(searchKeywordLegsSeveralUntilSQL, searchFusedSQL, "", searchMeaningSeenParamUntil, meaningSeveralProjectsJoined, searchUntil, 0)
)

// meaningProjectScope is which of the three shapes of the meaning statement is being composed,
// and candidateProject is the whole of the difference: the project predicate each meaning
// candidate CTE carries, on the candidate row's own column (migration 20261109120000), on the
// owner table the arm already joins, or nothing at all. searchQueryMeaningBody's own comment
// argues the shapes; every statement built from it is built three times, search's and the
// related-item check's alike (related_statements.go).
//
// Why the joined shape outlived the column. project_key is nullable, and every row stored
// before 20261109120000 carries null until store.FillEmbeddingProjectKeys labels it - 31 m 41 s
// for 1,109,536 rows on a clone of the load-test database, and longer in production, where the
// HNSW index is there to maintain. `null = $2` is unknown in SQL, so for as long as that pass
// runs the column's own predicate hides every row it has not reached, and a project-scoped
// meaning search answers from the labelled part of the corpus alone. The joined predicate reads
// the project off the owner, which every row has whether it is labelled or not, so it answers
// for the whole corpus, at the recall and the plan this change exists to improve: the read
// path serves it until the fill's own row reads done, and the pass retires it for the
// unfiltered searches (meaningStatementFor), which is every search but the one narrowing by
// status, author or updated_since - that one keeps it for its filters' sake, not for the
// column's.
//
// column is the owner column the joined shape reads, one per arm, each of them a predicate on
// a table the arm joins: the issue arm an "$2 is empty, or it matches" over issues.project_key,
// the document arm the same over `p.key`, the ask arm over `coalesce(i.project_key, p.key)`,
// the message arm over its issue's `i.project_key`, and the comment arm the same coalesce,
// inside its candidate limit as the others carry theirs - which for that arm means its joins go
// below the limit too, since the column is theirs (searchMeaningCommentArmJoined). What
// meaningOneProject replaces is the plan that costs, not the rows it finds.
// meaningOneProject ignores column: the candidate row carries the project itself. What moves
// between the shapes beside the project predicate is where the comment arm carries q's three
// filters (searchRowFilters): inside the candidate limit under meaningOneProjectJoined, as every
// other arm carries them in every shape, and above it in the arm the other two scopes take,
// which is why a request narrowing by one of them runs the joined statement whatever project it
// names (meaningStatementFor).
//
// meaningSeveralProjects and meaningSeveralProjectsJoined are meaningOneProject and
// meaningOneProjectJoined over the list of projects a search of GET /api/v2/search-results names
// when it names more than one: each keeps a row whose project is any of the list, chosen between
// as the one-project shapes are (meaningStatementForSeveral).
type meaningProjectScope int

const (
	meaningEveryProject meaningProjectScope = iota
	meaningOneProject
	meaningOneProjectJoined
	meaningSeveralProjects
	meaningSeveralProjectsJoined
)

func (scope meaningProjectScope) candidateProject(column string) string {
	switch scope {
	case meaningOneProject:
		return " and e.project_key = $2"
	case meaningOneProjectJoined:
		return " and " + searchOneProject.of(column)
	case meaningSeveralProjects:
		return " and " + searchSeveralProjects.of("e.project_key")
	case meaningSeveralProjectsJoined:
		return " and " + searchSeveralProjects.of(column)
	default:
		return ""
	}
}

// joined reports whether the scope reads the project off the owner each arm joins, which puts
// the comment arm's joins inside its candidate limit (searchMeaningCommentArmJoined).
func (scope meaningProjectScope) joined() bool {
	return scope == meaningOneProjectJoined || scope == meaningSeveralProjectsJoined
}

// searchQueryMeaningBody is searchQueryMeaning after its q, over keywordLegs (searchKeywordLegs),
// fused (searchFusedSQL or relatedFusedSQL, as searchQueryBody takes it), without or with an
// exclusion (searchKindsCTE), and scoped to one project - on the row's own column or on the
// owner each arm joins - or to every one, each arm keeping a date window of its start alone. seen
// is the parameter the acting credential is bound at.
//
// Each candidate CTE binds the predicate of its own node kind besides the one searchKindsCTE
// binds over every arm: a candidate CTE cuts to its own limit by distance before anything
// downstream filters it, so a node the acting person may not see would otherwise take a place
// in that cut and hide a node they may.
//
// The document arm probes document_search by its key once for each candidate artifact (the
// lateral join), because a plain join let the planner read all of document_search and probe
// artifacts once for each embedding row. The probe's `limit 1` keeps Postgres from pulling the
// subquery up into that join, and it changes no answer, since artifact_id is document_search's
// key.
func searchQueryMeaningBody(keywordLegs, fused, exclude string, seen int, scope meaningProjectScope) string {
	return buildSearchMeaningBody(keywordLegs, fused, exclude, seen, scope, searchSince, 0)
}

// buildSearchMeaningBody emits the selected meaning arms. keywordLegs must use the same
// project scope, date window and kinds so the fused result observes the same filters.
func buildSearchMeaningBody(keywordLegs, fused, exclude string, seen int, scope meaningProjectScope, window searchWindow, kinds searchKinds) string {
	issue := searchMeaningIssueArm(scope, window, seen)
	document := `meaning_document_candidates as (
  select a.issue_key, a.id, e.id as window_id, e.covers, i.title as issue_title, i.status as issue_status, p.key as owner_project, a.slug as owner_slug, a.name as owner_name,
         coalesce(i.updated_at, ds.created_at) as updated_at,
         e.embedding <=> $9::vector as distance
    from embeddings e
    join artifacts a on a.id = ` + windowOwnerUUID + `
    left join issues i on i.key = a.issue_key
    join projects p on p.key = a.project_key
    join lateral (select ds.created_at from document_search ds where ds.artifact_id = a.id limit 1) ds on true, q
   where e.kind = 'document_block' and a.kind = 'doc' and e.embedding is not null and e.model = $11` + scope.candidateProject("p.key") + `
     and ` + refs.VisibleKind("artifact", "a.ref_key", searchParam(seen)) +
		searchRowFilters("i.status", "a.created_by", "ds.created_at", window) + `
   order by distance
   ` + searchWindowLimit + `
),
` + searchMeaningDocumentProjection
	comment := searchMeaningCommentArm(scope, window, seen) + ",\n"
	ask := searchMeaningCandidates("meaning_ask", `
  select k.issue_key, k.artifact_id, k.block_artifact_id, k.anchor, k.id, `+askBlockNodeSQL+` as block_id, e.id as window_id, e.covers,
         i.title as issue_title, i.status as issue_status,
         p.key as owner_project, a.slug as owner_slug, a.name as owner_name, coalesce(i.updated_at, k.created_at) as updated_at,
         e.embedding <=> $9::vector as distance
    from embeddings e
    join asks k on k.id = `+windowItemUUID+`
    left join issues i on i.key = k.issue_key
    left join artifacts a on a.id = coalesce(k.artifact_id, k.block_artifact_id)
    left join projects p on p.key = a.project_key, q
   where e.kind = 'ask_part' and e.embedding is not null and e.model = $11`+scope.candidateProject("coalesce(i.project_key, p.key)")+`
     and `+refs.VisibleKind("ask", "k.id::text", searchParam(seen))+
		searchRowFilters("i.status", "k.author", "coalesce(k.edited_at, k.created_at)", window),
		"e.embedding <=> $9::vector", strconv.Itoa(searchWindowCandidates)) + searchMeaningAskProjection
	message := searchMeaningCandidates("meaning_message", `
  select m.issue_key, m.id, e.id as window_id, e.covers, i.title as issue_title, i.status as issue_status, i.updated_at,
         e.embedding <=> $9::vector as distance
    from embeddings e
    join messages m on m.id = `+windowItemUUID+`
    join issues i on i.key = m.issue_key, q
   where e.kind = 'message_block' and e.embedding is not null and e.model = $11`+scope.candidateProject("i.project_key")+`
     and `+refs.VisibleKind("message", "m.id::text", searchParam(seen))+
		searchRowFilters("i.status", "m.author", "coalesce(m.edited_at, m.created_at)", window),
		"e.embedding <=> $9::vector", strconv.Itoa(searchWindowCandidates)) + searchMeaningMessageProjection
	return joinMeaningSearchArms(kinds, [...]string{issue, document, comment, ask, message}) +
		searchMeaningRankedPage(keywordLegs, fused, exclude, searchPresentTexts, "", seen, kinds)
}

// searchMeaningCandidates keeps a per-kind HNSW walk's fast path without losing candidate
// reach when near-duplicate vectors or filters exhaust the graph before its limit. Count the
// materialized walk once. A full walk supplies the candidates; a short walk is replaced by an
// exact sort of the same filtered rows. Adding zero to the distance prevents pgvector from
// serving that sort through the same short index walk. Both alternatives have one-time gates,
// so the exact read does no work while the walk is full.
func searchMeaningCandidates(name, selection, distance, depth string) string {
	walk, full := name+"_walk", name+"_walk_full"
	return walk + ` as materialized (` + selection + `
   order by ` + distance + `
   limit ` + depth + `
),
` + full + ` as materialized (
  select count(*) = ` + depth + ` as complete from ` + walk + `
),
` + name + `_candidates as (
  select * from ` + walk + ` where (select complete from ` + full + `)
  union all
(` + selection + `
     and not (select complete from ` + full + `)
   order by (` + distance + `) + 0
   limit ` + depth + `)
),
`
}

func joinMeaningSearchArms(kinds searchKinds, arms [len(searchIndexedKinds)]string) string {
	var sql strings.Builder
	for index, arm := range arms {
		if kinds&(1<<index) == 0 {
			sql.WriteString(arm)
		}
	}
	return sql.String()
}

// searchMeaningSimilarity converts the distance carried through the candidate limit
// to the score used by both ranking and the similarity floor. The projection uses
// the distance the scan already sorted, without reading or scoring the vector again.
const searchMeaningSimilarity = `1 - distance`

// searchMeaningIssueProjection, searchMeaningDocumentProjection, searchMeaningAskProjection and
// searchMeaningMessageProjection are the meaning arms over their candidate CTEs, each kind's
// candidates at or above the floor ($10) in the row shape of searchKeywordLegs, a window arm's
// item at its nearest window. searchQueryMeaningBody and searchAsOfMeaningBody share them, each
// over candidates of its own.
var (
	searchMeaningIssueProjection = `meaning_issue as (
  select 'issue' as kind, 'meaning' as list, issue_key, null::uuid as owner_artifact_id, null::uuid as artifact_id, id, null::text as block_id,
         null::text as window_id, null::text[] as covers,
         issue_title, issue_status, null::text as owner_project, null::text as owner_slug, null::text as owner_name, updated_at,
         false as own, ` + searchMeaningSimilarity + ` as r
    from meaning_issue_candidates where ` + searchMeaningSimilarity + ` >= $10
),
`
	searchMeaningDocumentProjection = `meaning_document as (
  select distinct on (meaning_document_candidates.id) 'document' as kind, 'meaning' as list, issue_key, case when issue_key is null then id else null::uuid end, id, id::text, null::text,
         window_id, covers,
         issue_title, issue_status, owner_project, owner_slug, owner_name, updated_at,
         false, ` + searchMeaningSimilarity + ` as r
    from meaning_document_candidates where ` + searchMeaningSimilarity + ` >= $10
   order by meaning_document_candidates.id, r desc, window_id
),
`
	searchMeaningAskProjection = `meaning_ask as (
  select distinct on (meaning_ask_candidates.id) 'ask' as kind, 'meaning' as list, issue_key, case when issue_key is null then coalesce(artifact_id, block_artifact_id) else null::uuid end,
         coalesce(artifact_id, block_artifact_id, ` + store.CastableUUID(`anchor->>'artifact_id'`) + `), id::text, block_id,
         window_id, covers,
         issue_title, issue_status, owner_project, owner_slug, owner_name, updated_at,
         false, ` + searchMeaningSimilarity + ` as r
    from meaning_ask_candidates where ` + searchMeaningSimilarity + ` >= $10
   order by meaning_ask_candidates.id, r desc, window_id
),
`
	searchMeaningMessageProjection = `meaning_message as (
  select distinct on (meaning_message_candidates.id) 'message' as kind, 'meaning' as list, issue_key, null::uuid, null::uuid, id::text, null::text,
         window_id, covers,
         issue_title, issue_status, null::text, null::text, null::text, updated_at,
         false, ` + searchMeaningSimilarity + ` as r
    from meaning_message_candidates where ` + searchMeaningSimilarity + ` >= $10
   order by meaning_message_candidates.id, r desc, window_id
),
`
)

// searchMeaningRankedPage joins the selected keyword and meaning arms, then ranks and pages
// their results. seen is the parameter for the acting credential.
func searchMeaningRankedPage(keywordLegs, fused, exclude, texts, shown string, seen int, kinds searchKinds) string {
	var arms strings.Builder
	arms.WriteString(keywordLegs)
	for index, kind := range searchIndexedKinds {
		if kinds&(1<<index) == 0 {
			arms.WriteString("\n  union all select * from meaning_")
			arms.WriteString(kind)
		}
	}
	return searchKindsCTE(arms.String(), exclude, seen) + `ranked as (
  select *, row_number() over (partition by kind, list order by own desc, r desc, updated_at desc, id) as pos
    from kinds
),
legs as (
  select * from ranked where pos <= $7
),
` + fused + `legs_unique as (
  select distinct on (kind, id) kind, issue_key, owner_artifact_id, artifact_id, id, block_id, covers,
         issue_title, issue_status, owner_project, owner_slug, owner_name, updated_at
    from legs
   order by kind, id, (window_id is null), r desc
),
totals as (
  select (select count(*) from (select distinct kind, id from kinds) u) as total,
         (select count(*) from fused) as reachable
),
` + searchPageAndTailReading("legs_unique", texts, shown, seen)
}

// searchMeaningIssueArm is searchQueryMeaningBody's issue arm. Under a joined scope it is
// searchMeaningIssueArmJoined, which joins issues inside its ordered, limited select, where that
// scope's project predicate and q's three filters stand. Under every other scope it is two
// branches, of which a request runs one: with none of q's filters set, it takes the nearest issue
// vectors from embeddings alone and joins issues above its limit, for the row's own fields; with
// any of them set, it is the joined arm, so the filters still narrow the issues inside the limit.
// Each branch is gated by a test of q alone (searchUnfiltered), an uncorrelated subquery that
// Postgres runs once, before either branch, and the branch it refuses reads nothing.
//
// Why the join moved. The arm walks embeddings_cosine_issue (migration 20261206023335), and the
// planner takes that walk only while it believes the limit cuts it short. Inside the select, the
// join `i.key = e.id` is priced by the distinct ids of the whole of embeddings, every kind's, so
// the planner counts a few dozen issues where every issue qualifies, prices a walk of the whole
// index to fill $7, and sorts every issue vector instead: on production on 2026-12-06 it planned
// 25 rows for 21,947 issues and sorted them all (dispatch://INFRA-6601/artifact/infra6601-meaning-plans-out-txt),
// and on a seeded copy with the index present it planned 349 for 10,000 and did the same. Above
// the limit the join reads $7 issues by their key. Nothing it could drop takes a place in the
// limit: an issue vector's id is its issue's key, and no path deletes an issue row. The project
// predicate stays inside, on the vector's own column (meaningProjectScope.candidateProject), as
// does the visibility predicate, over the issue key the vector's id is, so neither another
// project's issues nor issues the acting person may not see take a place in the limit.
//
// The filtered branch keeps the join inside for its filters' sake. A search a person sends with a
// filter runs the joined statement in any case (meaningStatementFor); this branch is for a caller
// that runs an unjoined statement with one, which answers as it did before the walk
// (TestSearchAnswersMainsRowsOrderTotalAndReachable).
func searchMeaningIssueArm(scope meaningProjectScope, window searchWindow, seen int) string {
	if scope.joined() {
		return searchMeaningIssueArmJoined(scope, window, seen)
	}
	unfiltered := searchUnfiltered(window)
	return searchMeaningCandidates("meaning_issue", `
  select e.id as issue_key, e.embedding <=> $9::vector as distance
    from embeddings e
   where e.kind = 'issue' and e.embedding is not null and e.model = $11`+scope.candidateProject("e.project_key")+`
     and `+refs.VisibleKind("issue", "e.id", searchParam(seen))+`
     and (select `+unfiltered+` from q)`, "e.embedding <=> $9::vector", "$7") +
		searchMeaningCandidates("meaning_issue_filtered", `
  select i.key as issue_key, i.title as issue_title, i.status as issue_status, i.updated_at,
         e.embedding <=> $9::vector as distance
    from embeddings e
    join issues i on i.key = e.id, q
   where e.kind = 'issue' and e.embedding is not null and e.model = $11`+scope.candidateProject("i.project_key")+`
     and `+refs.VisibleKind("issue", "i.key", searchParam(seen))+
			searchRowFilters("i.status", "i.created_by", "i.updated_at", window)+`
     and (select not (`+unfiltered+`) from q)`, "e.embedding <=> $9::vector", "$7") +
		`meaning_issue as (
  select 'issue' as kind, 'meaning' as list, i.key as issue_key, null::uuid as owner_artifact_id, null::uuid as artifact_id, i.key as id, null::text as block_id,
         null::text as window_id, null::text[] as covers,
         i.title as issue_title, i.status as issue_status, null::text as owner_project, null::text as owner_slug, null::text as owner_name, i.updated_at,
         false as own, ` + searchMeaningSimilarity + ` as r
    from meaning_issue_candidates
    join issues i on i.key = meaning_issue_candidates.issue_key
   where ` + searchMeaningSimilarity + ` >= $10
  union all
  select 'issue', 'meaning', issue_key, null::uuid, null::uuid, issue_key, null::text,
         null::text, null::text[],
         issue_title, issue_status, null::text, null::text, null::text, updated_at,
         false, ` + searchMeaningSimilarity + `
    from meaning_issue_filtered_candidates where ` + searchMeaningSimilarity + ` >= $10
),
`
}

// searchUnfiltered is the test that q names none of its filters (searchRowFilters): no status,
// no author, and no date window's start, nor its end under searchUntil.
func searchUnfiltered(window searchWindow) string {
	test := `q.status_filter = '' and q.author_filter = '' and q.updated_since is null`
	if window == searchUntil {
		test += ` and q.updated_to is null`
	}
	return test
}

// searchMeaningIssueArmJoined is the issue arm that joins issues inside its candidate limit, where
// the joined scopes read the project off the issue and apply q's three filters.
func searchMeaningIssueArmJoined(scope meaningProjectScope, window searchWindow, seen int) string {
	return searchMeaningCandidates("meaning_issue", `
  select i.key as issue_key, i.key as id, i.title as issue_title, i.status as issue_status, i.updated_at,
         e.embedding <=> $9::vector as distance
    from embeddings e
    join issues i on i.key = e.id, q
   where e.kind = 'issue' and e.embedding is not null and e.model = $11`+scope.candidateProject("i.project_key")+`
     and `+refs.VisibleKind("issue", "i.key", searchParam(seen))+
		searchRowFilters("i.status", "i.created_by", "i.updated_at", window),
		"e.embedding <=> $9::vector", "$7") + searchMeaningIssueProjection
}

// searchMeaningCommentArm is searchQueryMeaningBody's comment arm. It is two arms, not one,
// and which of them is scope's: the arm this change buys, below, under meaningOneProject and
// meaningEveryProject, and the arm the release before it ran under meaningOneProjectJoined
// (searchMeaningCommentArmJoined). The two differ in where the comment's own tables are joined
// and therefore in nearly every line, so the second is written out rather than switched inside
// this one: a body that parameterised the join's place would read as neither arm.
//
// This arm is written apart from the three window arms beside it because its order differs
// from theirs and that order is the whole of it: it takes the nearest comment windows through
// the index first - under `embedding is not null`, which is embeddings_cosine's own partial
// predicate, and the kind, model and project filters, which the scan applies as it walks, so
// the ordering stays the index's to serve - and joins comments, issues, artifacts and projects
// above that limit, for the row's own fields alone.
//
// That join is a filter as well as a read: `join comments` drops a window whose comment row is
// gone, and above the limit it drops it after the window has taken a place in the candidate set,
// where main's arm drops it inside the ordered select. So 1,001 windows of comments that no longer
// exist, nearer than a project's three comments, would answer that project with none of them,
// where main answers all three (measured on such a corpus, INFRA-988). It loses no row today
// because no path deletes a comment row: a comment's delete (deleteCommentAs, dispatch://INFRA-1523)
// keeps the row and clears its body, and nothing outside the tests runs `delete from comments`.
// That delete drops the comment's windows in its own transaction (clearDeletedPostBody,
// refs.TombstoneItem), so no window of a deleted comment is left for this join to read; one
// left behind by some later defect would join here, and its hit carries the comment's delete
// mark (stampSearchPostMarks), which is the backstop for that case. A change that deletes comment rows must delete the comment's
// windows in the same transaction, or move this join back inside the limit.
//
// The three window arms beside it filter and join inside the ordered, limited select, and for
// comments that order costs the index. The item join is on an expression of the window's id
// (windowItemUUID), which carries no statistics, so the planner misreads it: measured on the
// load-test deployment (INFRA-988, EXPLAIN (ANALYZE, BUFFERS) of this route's own statement with
// the eleven arguments it took then), the join planned for 475 rows and got 120,519, its hash side
// planned 1,030 and got 158,727 per loop, and one hash batch became 32 spilled ones, 330 MB of
// temp I/O. With that join below the ordering, `order by embedding <=> $9` could not be served
// by embeddings_cosine at all: the arm read embeddings whole (1.27 M rows for the 117 K
// comment_block vectors it wanted), read comments whole, and top-N-sorted 120 K rows - 5,166 ms
// of the statement's 5,351 ms. The document arm, which does the same work the index can serve,
// read 1,060 rows in 146.8 ms.
//
// Searching first and filtering after is paid in candidate depth, and that is why this arm
// could not simply keep its project filter where the join is: with the filter above the limit,
// the windows of every project consume the candidate set a project-scoped search then filters,
// and a project holding 800 windows was answered with 2 of them while another project's were
// nearer, however deep the candidate set was made. The filter is a predicate on the candidate
// row itself here (scope.candidateProject, migration 20261109120000), inside the ordered,
// limited select where the other arms carry theirs: the limit is spent on the project that
// asked, and the planner chooses between embeddings_kind_project for a small project and the
// HNSW scan with the predicate inside it for a large one.
//
// The depth asked for is still ten times the items the arm keeps (searchWindowCandidates), for
// the reason that constant gives: one long thread's windows would otherwise fill the arm. What
// the index delivers against it is its own: searchMeaningScan sets hnsw.iterative_scan to
// relaxed_order, which lets an HNSW scan carry on past the first hnsw.ef_search = 400 vectors
// rather than stopping there, and that is the whole of what it promises. It does not fill the
// LIMIT - measured on the load-test corpus, this arm forced through embeddings_cosine over
// 1,104 qualifying rows took 245, unmoved by every scan setting tried (the list beside
// searchMeaningScan holds the numbers) - so the depth is a request, not a guarantee, and a
// project the index does not reach is as absent as one a predicate excluded.
//
// Everything else is as the other window arms have it, bar where q's filters run. The floor
// (searchMeaningFloor, $10) and the per-item window dedup - `distinct on` over the comment, its
// nearest window first, carrying that window's id and covers - run above the join rather than
// beside it, which is where the joined arm keeps them too, so neither of them moved. q's own
// three filters (searchRowFilters) did move: they run above the limit here, since status, author
// and written are columns of the comment and its issue, which only that select has joined, where
// the joined arm carries them inside it. A filter above the limit narrows the wrong rows - one
// author's searchWindowCandidates+1 nearer windows fill the candidate set, and a search for
// another author's comment is answered with none of them - so a request that names any of the
// three does not run this arm at all: it runs the joined statement, whose comment arm is main's
// (meaningStatementFor). The project predicate is the one filter that had to move the other
// way, down into the candidate CTE: it is the one a search names on nearly every request, so it
// is the one whose absence from the index scan spent the whole candidate set on other projects.
//
// seen is the parameter the acting credential is bound at: this arm binds the comment
// predicate inside its candidate CTE, over the comment the window belongs to
// (windowItemUUID), because the CTE cuts to its limit by distance before the join above it
// ever sees a row, so a comment the acting person may not see would otherwise take a place in
// that cut and hide one they may.
func searchMeaningCommentArm(scope meaningProjectScope, window searchWindow, seen int) string {
	if scope.joined() {
		return searchMeaningCommentArmJoined(scope, window, seen)
	}
	return `meaning_comment_candidates as (
  select e.id as window_id, e.covers, ` + windowItemUUID + ` as comment_id,
         e.embedding <=> $9::vector as distance
    from embeddings e
   where e.kind = 'comment_block' and e.embedding is not null and e.model = $11` +
		scope.candidateProject(searchMeaningCommentProject) + `
     and ` + refs.VisibleKind("comment", windowItemUUID+`::text`, searchParam(seen)) + `
   order by distance
   ` + searchWindowLimit + `
),
meaning_comment as (
  select distinct on (c.id) 'comment' as kind, 'meaning' as list, c.issue_key, c.artifact_id, coalesce(c.artifact_id, (c.anchor->>'artifact_id')::uuid), c.id::text, null::text,
         meaning_comment_candidates.window_id, meaning_comment_candidates.covers,
         i.title, i.status, p.key, a.slug, a.name,
         coalesce(i.updated_at, c.created_at),
         false, ` + searchMeaningSimilarity + ` as r
    from meaning_comment_candidates
    join comments c on c.id = meaning_comment_candidates.comment_id
    left join issues i on i.key = c.issue_key
    left join artifacts a on a.id = c.artifact_id
    left join projects p on p.key = a.project_key, q
   where ` + searchMeaningSimilarity + ` >= $10` + searchRowFilters("i.status", "c.author", "coalesce(c.edited_at, c.created_at)", window) + `
   order by c.id, r desc, meaning_comment_candidates.window_id
)`
}

// searchMeaningCommentProject is the project a comment belongs to read off the tables the arm
// joins: its issue's, or, for a comment anchored on a project document, that document's. It is
// the column embeddings_owner_project_key labels a comment window with (migration
// 20261109120000), so the joined arm and the labelled column answer the same project for the
// same row - which is what makes the switch between the two shapes a change of plan and not of
// answer. meaningOneProject and meaningEveryProject ignore it (candidateProject).
const searchMeaningCommentProject = `coalesce(i.project_key, p.key)`

// searchMeaningCommentArmJoined uses the comment's owner to check its project and
// filters before the candidate limit. This keeps windows whose project label has
// not been filled, and prevents windows outside the requested project, status,
// author, date range, or visibility from consuming the candidate budget.
func searchMeaningCommentArmJoined(scope meaningProjectScope, window searchWindow, seen int) string {
	return `meaning_comment_candidates as (
  select c.issue_key, c.artifact_id, c.anchor, c.id, e.id as window_id, e.covers, i.title as issue_title, i.status as issue_status, p.key as owner_project, a.slug as owner_slug, a.name as owner_name,
         coalesce(i.updated_at, c.created_at) as updated_at,
         e.embedding <=> $9::vector as distance
    from embeddings e
    join comments c on c.id = ` + windowItemUUID + `
    left join issues i on i.key = c.issue_key
    left join artifacts a on a.id = c.artifact_id
    left join projects p on p.key = a.project_key, q
   where e.kind = 'comment_block' and e.embedding is not null and e.model = $11` +
		scope.candidateProject(searchMeaningCommentProject) + `
     and ` + refs.VisibleKind("comment", "c.id::text", searchParam(seen)) +
		searchRowFilters("i.status", "c.author", "coalesce(c.edited_at, c.created_at)", window) + `
   order by distance
   ` + searchWindowLimit + `
),
` + searchMeaningCommentJoinedProjection
}

// searchMeaningCommentJoinedProjection is the comment arm over the candidates of
// searchMeaningCommentArmJoined, which carry their comment's columns: each comment at its nearest
// window, at or above the floor. searchAsOfMeaningBody shares it over candidates of its own.
const searchMeaningCommentJoinedProjection = `meaning_comment as (
  select distinct on (meaning_comment_candidates.id) 'comment' as kind, 'meaning' as list, issue_key, artifact_id, coalesce(artifact_id, (anchor->>'artifact_id')::uuid), id::text, null::text,
         window_id, covers,
         issue_title, issue_status, owner_project, owner_slug, owner_name, updated_at,
         false, ` + searchMeaningSimilarity + ` as r
    from meaning_comment_candidates where ` + searchMeaningSimilarity + ` >= $10
   order by meaning_comment_candidates.id, r desc, window_id
)`

// The shapes a search's request line names as search_shape (noteShape): the statement the search
// chose, noted before it runs, so a line that ends in 503 or 499 names it too: keyword is
// searchQuery for a request that asked for keywords alone, keyword-degraded is searchQuery because
// no embedder answered, and the three meaning shapes name meaningStatementFor's three statements.
// A search at a cut names the same two keyword shapes for the keyword statement at the cut
// (searchAsOfQuery), and for meaningStatementAtACut's two statements, which it runs in place of
// meaningStatementFor's three, meaning-as-of for searchAsOfMeaningQuery and meaning-as-of-scoped for
// searchAsOfMeaningScopedQuery. A broadened second run names its shape followed
// by searchShapeBroadened, which a search at a cut never runs, and a query of stop words alone,
// which runs no statement, names searchShapeNone.
// A request refused before taking a meaning slot names searchShapeBusy.
const (
	searchShapeKeyword           = "keyword"
	searchShapeKeywordDegraded   = "keyword-degraded"
	searchShapeMeaningEvery      = "meaning-every"
	searchShapeMeaningScoped     = "meaning-scoped"
	searchShapeMeaningJoined     = "meaning-joined"
	searchShapeMeaningAsOf       = "meaning-as-of"
	searchShapeMeaningAsOfScoped = "meaning-as-of-scoped"
	searchShapeNone              = "none"
	searchShapeBusy              = "busy"
	searchShapeBroadened         = "+broadened"
)

// The values a search's request line names as search_fallback (accesslog.NoteSearchFallback),
// beside the meaning statement's own search_shape. keyword is a keyword read whose answer decided
// a search whose meaning statement ran out: marked hits on a 200, or a 503 SEARCH_TIMEOUT where the
// read failed or found nothing (runMeaningSearchWithFallback, runHedgedMeaningSearch).
// keyword-cancelled is written where, after the hedge started the keyword read, the meaning
// statement answered or failed otherwise than at its bound, and the search discarded the read,
// cancelling it if it still ran; on a 200 that is a full answer (runHedgedMeaningSearch). A line
// naming neither ran no keyword read beside or after its meaning statement.
const (
	searchFallbackKeyword          = searchShapeKeyword
	searchFallbackKeywordCancelled = "keyword-cancelled"
)

// searchRequestKeyHex is how many hex characters of the HMAC a search's line keeps: 16, which is
// 64 bits, so two different searches share a key by chance only once a log holds billions of them.
const searchRequestKeyHex = 16

// searchRequestKey is the keyed hash a search's request line names as search_key: the first
// searchRequestKeyHex hex characters of HMAC-SHA256 under the server's searchLogKey over the
// normalized request: query text, project scope, filters and page options. Times are RFC 3339
// UTC with nanoseconds, or empty when absent. The log counts repeats without holding query text.
// The key omits the caller: the line already names the caller, and a shared key counts
// repeats across them. The key is the server's own and is written nowhere, so neither the hash
// of a guessed query nor any other hash a reader can make matches it.
func (s *server) searchRequestKey(parameters searchParameters) string {
	since := ""
	if parameters.since != nil {
		since = parameters.since.UTC().Format(time.RFC3339Nano)
	}
	until := ""
	if parameters.until != nil {
		until = parameters.until.UTC().Format(time.RFC3339Nano)
	}
	asOf := ""
	if parameters.versions != nil {
		asOf = parameters.versions.Cut.UTC().Format(time.RFC3339Nano)
	}
	normalized, _ := json.Marshal([]any{parameters.text, parameters.project, parameters.projects,
		parameters.numberProject, parameters.status, parameters.author, since, until, parameters.kinds,
		parameters.limit, parameters.offset, parameters.keywordsOnly, parameters.trees, asOf})
	mac := hmac.New(sha256.New, s.searchLogKey)
	mac.Write(normalized)
	return hex.EncodeToString(mac.Sum(nil)[:searchRequestKeyHex/2])
}

// noteShape names shape on the search's request line beside its key (accesslog.NoteSearch),
// followed by searchShapeBroadened on the second, broadened run, and records it on the search's
// trace for its record, first, since the answerer's own search (goingSearch) holds no key: its
// context is another request's, so its line names nothing, while its record names its shape like
// every other search's.
func (p searchParameters) noteShape(ctx context.Context, shape string) {
	if len(p.broaden) > 0 {
		shape += searchShapeBroadened
	}
	searchTraceOf(ctx).noteShape(shape)
	if p.logKey == "" {
		return
	}
	accesslog.NoteSearch(ctx, p.logKey, shape)
}

// search answers GET /api/v1/search and GET /api/v1/search/results. The search's record starts
// at its first statement (startSearchRecord), so the record's id exists before the search runs and
// its time is the handler's whole, and is stored once the handler has written its answer.
func (s *server) search(w http.ResponseWriter, r *http.Request) {
	record := s.startSearchRecord(w, r)
	defer record.finish()
	w, r = &record.writer, record.request
	who, ok := s.actingReader(w, r)
	if !ok {
		return
	}
	// Once the caller is resolved, since the origin names the caller the authentication layer
	// noted on the request's line (accesslog.Caller).
	origin := searchorigin.FromRoute(r, searchRouteOf(r))

	query := r.URL.Query()
	searchText := strings.TrimSpace(query.Get("q"))
	if problem := searchTextProblem(searchText); problem != nil {
		writeError(w, r, problem.code, problem.message)
		return
	}
	project := strings.TrimSpace(query.Get("project"))
	if project != "" && !projectKeyPattern.MatchString(project) {
		writeError(w, r, apicode.InvalidProject, projectKeyProblem("project", project))
		return
	}
	// number_project is the project of the page the search was made from, which a bare issue
	// number is read in and which nothing else reads: it is no filter, and a search carrying it
	// answers every project's rows as a search carrying nothing does. It is a key or empty, as
	// project is, and is refused under a code of its own.
	numberProject := strings.TrimSpace(query.Get("number_project"))
	if numberProject != "" && !projectKeyPattern.MatchString(numberProject) {
		writeError(w, r, apicode.InvalidNumberProject,
			projectKeyProblem("number_project", numberProject))
		return
	}
	// keywords_only is the bar's keystroke request: the search runs the keyword statement alone
	// and makes no embedding call, so a deployment whose embedder is live pays nothing for a
	// query a person is still typing. The route spells it as GET /api/v1/projects/{key}/related
	// does, true or false and nothing else (parseQueryBool), and refuses anything else - a blank
	// value, or the parameter repeated - under a code of its own, as every other parameter here
	// is refused. A request that leaves it out searches exactly as it always did.
	keywordsOnly := false
	if parsed, present, valid := parseQueryBool(query, "keywords_only", true, false); present {
		if !valid {
			writeError(w, r, apicode.InvalidKeywordsOnly, "keywords_only must be true or false")
			return
		}
		keywordsOnly = parsed
	}
	status, author, since, ok := parseSearchFilters(w, r, query)
	if !ok {
		return
	}

	limit := searchDefaultLimit
	if parsed, present, valid := parseQueryInt(query, "limit", 1, searchMaxLimit); present {
		if !valid {
			writeError(w, r, apicode.InvalidLimit, "limit must be an integer from 1 to 50")
			return
		}
		limit = parsed
	}
	offset := 0
	if parsed, present, valid := parseQueryInt(query, "offset", 0, math.MaxInt); present {
		if !valid {
			writeError(w, r, apicode.InvalidOffset, "offset must be a non-negative integer")
			return
		}
		offset = parsed
	}
	kinds, known := parseSearchKinds(query["kind"])
	if !known {
		writeError(w, r, apicode.InvalidQuery, "kind must be one of "+strings.Join(searchIndexedKinds[:], ", "))
		return
	}

	// The query is read once for the whole request - the words a person wrote, the words they
	// excluded and the operators around them - and every later reader of it takes that one
	// reading (searchParameters.queryReading) rather than walking the text again.
	reading := readSearchQuery(searchText)
	parameters := searchParameters{text: searchText, project: project, numberProject: numberProject,
		status: status, author: author, since: since, kinds: kinds, limit: limit, offset: offset,
		keywordsOnly: keywordsOnly, trees: wantsDisplayTrees(r), reading: &reading, who: who}
	// At a cut the search reads the keyword table at the cut, which the fill must have reached
	// (decision 7). The reach is read with no cut on the context: the fill's row and the open
	// transactions decide whether the cut can be answered, and are no content of it. A search at a
	// cut does not broaden, so the answer leaves query.broadened out (D2). Only this version's
	// route reads at a cut: GET /api/v2/search-results holds no history (its row's Read), so no cut
	// reaches its handler.
	if cut, atCut := asof.CutFrom(r.Context()); atCut {
		versions, err := s.deps.Store.TextVersionsAt(asof.WithoutCut(r.Context()), cut.Time())
		var notReached *store.TextVersionsNotReachedError
		switch {
		case errors.As(err, &notReached):
			writeSearchNotFilled(w, r, cut, notReached)
			return
		case err != nil:
			s.writeHandlerError(w, r, err)
			return
		}
		parameters.versions = &versions
		leaveOut(r.Context(), "/query/broadened")
	}
	// The key is made once the cut is read, since the cut is a member of the request it hashes
	// (searchRequestKey): a search at a cut and the same search of the present are two searches.
	parameters.logKey = s.searchRequestKey(parameters)
	response, err := s.searchAnswer(r, origin, parameters)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	response.Filters = searchAppliedFilters(parameters)
	WriteJSON(w, http.StatusOK, response)
}

// searchTextProblem validates trimmed q for both versions of search. A single ASCII digit
// can be an issue number. Other queries need at least two characters. The maximum is counted
// in UTF-16 units, as in the client. See SEARCH_QUERY_MAX in dispatch-tools-constants.ts
// for the URL budget.
func searchTextProblem(searchText string) *apiError {
	if utf8.RuneCountInString(searchText) < 2 && !searchIssueNumberPattern.MatchString(searchText) {
		return errorf(apicode.InvalidQuery, "q must be at least 2 characters")
	}
	if length := itemblocks.Units16(searchText); length > contracts.SearchQueryMax {
		tooLong := capExceededError("q", length, contracts.SearchQueryMax)
		tooLong.message += "; " + contracts.SearchQueryHint
		return tooLong
	}
	return nil
}

// searchAnswer is what both versions of the search route answer for parameters, once each has
// read its own query into them, for the search origin names (searchorigin.FromRoute).
// Each version writes it in its own shape, with the filters it narrowed by as
// that version names them. A statement its bound ended (errSearchTimedOut) is answered 503
// SEARCH_TIMEOUT in both. The answer carries the id of the search's record (search_id), which the
// route made at its handler's entry (startSearchRecord), and the reads it makes once runSearch has
// answered hits are steps of that record: asks_at_cut at a cut, and display. A page of no hit -
// a query of no lexeme among them - reads neither, and a step that did not run is not listed.
func (s *server) searchAnswer(r *http.Request, origin searchorigin.Origin, parameters searchParameters) (model.SearchResponse, error) {
	ctx := r.Context()
	response, err := s.runSearch(ctx, origin, parameters)
	// A statement its bound ended found nothing, and a later search, or a narrower one, may
	// answer: 503, naming the bound of the statement that ran out (endedSearchStatement) as its
	// statement_timeout held it (store.StatementTimeout), so a caller tells it from a failure and
	// does not send the same request again at once (the web app and the dispatch command do not).
	// A timeout that carries no bound of its own names the whole bound, and is still a 503.
	if errors.Is(err, errSearchTimedOut) {
		bound := searchStatementBound
		var ended *endedSearchStatement
		if errors.As(err, &ended) {
			bound = ended.bound
		}
		return model.SearchResponse{}, errorf(apicode.SearchTimeout,
			"the search statement ran past its %s bound, so nothing was found; try again later or narrow the query", store.StatementTimeout(bound))
	}
	if err != nil {
		return model.SearchResponse{}, err
	}
	trace := searchTraceOf(ctx)
	// What search made of the words, for a caller that shows a person what it did with them;
	// answered on every path, the empty answer of a query with no lexemes included. Whether
	// search broadened the query is no reading of the text: runSearch stamps that on the
	// response itself, true only where the fallback ran.
	response.Query.Operators = parameters.queryReading().operators()
	response.SearchID = trace.recordID()
	if len(response.Results) == 0 {
		return response, nil
	}
	if _, atCut := asof.CutFrom(ctx); atCut {
		step := trace.start(searchStepAsksAtCut)
		err := s.searchAsksAtTheCut(ctx, response.Results, parameters.trees)
		step.endWith(ctx, err)
		if err != nil {
			trace.fail(ctx, err)
			return model.SearchResponse{}, err
		}
	}
	// TookMS counts the reads for the search's reader.
	started := time.Now()
	step := trace.start(searchStepDisplay)
	err = s.readSearchDisplay(ctx, response.Results, parameters.trees)
	step.endWith(ctx, err)
	if err != nil {
		trace.fail(ctx, err)
		return model.SearchResponse{}, err
	}
	response.TookMS += time.Since(started).Milliseconds()
	return response, nil
}

// readSearchDisplay is what a route search reads for its reader once runSearch has answered
// results: where each ask hit stands, and who wrote each comment, message and ask hit
// (attachAskStates, attachItemAuthors), with the display trees of the texts they carry for a
// caller that reads them (trees). It is read for the search routes alone: the write-time
// suggestions (relatedSearch) rank the same bodies but never show either.
func (s *server) readSearchDisplay(ctx context.Context, results []model.SearchResult, trees bool) error {
	reader := s.readDisplayTrees(ctx, trees)
	if s.beforeSearchAskStates != nil {
		if err := s.beforeSearchAskStates(ctx); err != nil {
			return err
		}
	}
	if err := s.attachAskStates(ctx, s.deps.Store.Pool, results, reader); err != nil {
		return err
	}
	if err := attachItemAuthors(ctx, s.deps.Store.Pool, results); err != nil {
		return err
	}
	reader.resolve()
	return nil
}

// runSearch is the search handler's own entry point. parameters.kinds are the kinds it leaves
// out of the ranking, the count and the page (none for a request naming no kind). The keys a
// query names are resolved first and the numnode check runs behind them, both before anything
// else - including before the one
// model-service call this function ever makes - so a stopword-only or operator-only query never
// pays for an embedding it would throw away. At a cut the same round trip also reads whether any
// plain word of the query gives a lexeme (plainto_tsquery of each word, stopWordsOnly), which a
// search at a cut chooses its post pipeline by (ranksFirstAtACut); a search of the present reads
// no such value, so it sends numnode alone. A query that names an issue by key answers
// that issue even when it holds no lexeme any item matches, so numnode cannot refuse it and its
// round trip is not made: the key forms need no statement at all (searchOwnIssueKeys), and typing
// a key is what the bar does on every keystroke. Nor does such a query need the lexeme read: the
// plain word that holds its key's number gives a lexeme, so its words alone choose rightly. It
// tries meaning search first when an embedder is configured. It falls back to keywords if the
// embedding fails, or if PostgreSQL times out the meaning statement and a bounded keyword read
// finds results; at a cut the two statements share the bound (searchBoundsAtACut). An empty or
// failed timeout fallback answers 503 SEARCH_TIMEOUT.
// Each normal keyword or meaning statement, including a broadened statement, has its own
// server bound. Other errors keep their original classification (searchFailed).
// The key lookup, the numnode check, searchRarestWords and stampSearchPostMarks read by key or
// read no table, and run unbounded, as the handler's attachAskStates does after them.
//
// A request that asked for keywords only (?keywords_only=true) never reaches the embedder at
// all: it runs the keyword statement whatever the deployment configured, and its answer is not
// stamped degraded, because nothing about this deployment's meaning search is unavailable - the
// caller asked for the words alone. That is the bar's keystroke request, and an embedding per
// keystroke is the cost it exists to avoid.
//
// The query as typed is what it runs, however many words that query holds: one statement, and
// for every query matching anything the only search statement a search runs, so the common path
// costs what it cost before there was a fallback at all. A query that matches nothing - no row of
// any kind, which is what the answer's own total says - is run a second time over its rarest
// words (searchRarestWords, searchBroadenWords), and that second answer alone is stamped
// broadened. The query's embedding is taken once and both runs share it, so a broadened search
// still costs one model-service call. A search at a cut (parameters.versions) is never broadened:
// the fallback picks its words by counts of the present text (search_term_stats), which keep no
// history, so a query that matched nothing at the cut answers no results (D2). The page answered
// is then stamped with the edit times and the delete marks of its comments and messages
// (stampSearchPostMarks), one read by id of the page's own posts.
//
// origin is where the search came from (searchorigin.FromRoute, searchorigin.ForAnswerRun), a
// parameter of its own so a call that names none does not build. The zero origin names no source
// (searchorigin.Origin) and is refused (errSearchWithoutOrigin) before any statement, storing no
// record. Every search it takes is one record of search_records (search_record.go): it adds each
// step it runs, the shape it chose, why its meaning half fell back, the vector set it read and
// what it answered to
// the trace its context carries, which the route that serves it made at its handler's entry
// (startSearchRecord) and stores once it has answered. Where ctx carries none, as for the
// answerer's searches (goingSearch), it makes its own and stores the record when it returns, with
// its own time and status.
func (s *server) runSearch(ctx context.Context, origin searchorigin.Origin, parameters searchParameters) (response model.SearchResponse, err error) {
	if !origin.Valid() {
		return model.SearchResponse{}, errSearchWithoutOrigin
	}
	trace := searchTraceOf(ctx)
	if trace == nil {
		trace = newSearchTrace()
		ctx = withSearchTrace(ctx, trace)
		// Deferred first, so it runs after the settle below has recorded how the search ended.
		defer func() {
			trace.totalUS = time.Since(trace.started).Microseconds()
			s.storeSearchRecord(ctx, trace)
		}()
	}
	trace.take(origin, parameters)
	defer func() { trace.settle(ctx, response, err) }()
	step := trace.start(searchStepKeys)
	keys, err := s.searchOwnIssueKeys(ctx, parameters.text, parameters.numberScope())
	step.endWith(ctx, err)
	if err != nil {
		return model.SearchResponse{}, err
	}
	parameters.ownKeys = keys
	if len(keys) == 0 {
		const nodesSQL = "select numnode(websearch_to_tsquery('english', $1))"
		var nodes int
		step := trace.start(searchStepNumnode)
		if parameters.versions == nil {
			err = s.deps.Store.Pool.QueryRow(ctx, nodesSQL, parameters.text).Scan(&nodes)
		} else {
			var lexemes bool
			err = s.deps.Store.Pool.QueryRow(ctx,
				nodesSQL+", exists (select from unnest($2::text[]) w where numnode(plainto_tsquery('english', w)) > 0)",
				parameters.text, parameters.queryReading().words).Scan(&nodes, &lexemes)
			parameters.stopWordsOnly = !lexemes
		}
		step.endWith(ctx, err)
		if err != nil {
			return model.SearchResponse{}, err
		}
		if nodes == 0 {
			parameters.noteShape(ctx, searchShapeNone)
			return model.SearchResponse{Results: []model.SearchResult{}, Limit: parameters.limit, Offset: parameters.offset}, nil
		}
	}
	run := s.runKeywordOnlyDegraded
	switch {
	case parameters.keywordsOnly:
		run = s.runKeywordsOnly
	case s.deps.Embedder == nil:
		trace.noteNoEmbedder()
	default:
		// Reserve a slot before calling the embedder, so an overloaded request neither
		// waits for an embedding nor sends another expensive statement to the database.
		slots := s.meaningSearchSlots()
		if parameters.waitForMeaning {
			if err := slots.waitForAnswerer(ctx); err != nil {
				return model.SearchResponse{}, err
			}
		} else if refusal := slots.admitInteractive(); refusal != nil {
			parameters.noteShape(ctx, searchShapeBusy)
			return model.SearchResponse{}, refusal
		}
		defer slots.release()
		// embedQuery records its own step and why the search fell back where it did.
		vector, err := s.embedQuery(ctx, parameters.text)
		if err != nil {
			slog.Warn("dispatch search: query embedding unavailable, answering keyword-only", "error", err)
		} else {
			trace.noteVectorSet(s.deps.Embedder.Identity())
			run = func(ctx context.Context, parameters searchParameters) (model.SearchResponse, error) {
				return s.runMeaningSearchWithFallback(ctx, parameters, vector)
			}
		}
	}
	// statementStep runs one statement - the query as typed, and then a broadened run's - as the
	// step name: the trace holds the step open while run runs (searchTrace.startStatement), and
	// ends it once run returns, unless the meaning run's keyword fallback ended it already
	// (searchTrace.handOffStatement).
	statementStep := func(name string, parameters searchParameters) (model.SearchResponse, error) {
		trace.startStatement(name)
		response, err := run(ctx, parameters)
		if err != nil {
			err = searchFailed(ctx, err)
		}
		trace.endStatement(ctx, err)
		return response, err
	}
	started := time.Now()
	if response, err = statementStep(searchStepStatement, parameters); err != nil {
		return model.SearchResponse{}, err
	}
	if response.Total == 0 && parameters.versions == nil {
		step := trace.start(searchStepRarestWords)
		words, err := s.searchRarestWords(ctx, parameters)
		step.endWith(ctx, err)
		if err != nil {
			return model.SearchResponse{}, err
		}
		if len(words) > 0 {
			parameters.broaden = words
			parameters.excluded = parameters.queryReading().excludedWords()
			if response, err = statementStep(searchStepBroadenedStatement, parameters); err != nil {
				return model.SearchResponse{}, err
			}
			response.Query.Broadened = true
			// What the caller waited for is all three reads: the query as typed, its words' df,
			// and the fallback itself.
			response.TookMS = time.Since(started).Milliseconds()
		}
	}
	step = trace.start(searchStepPostMarks)
	err = s.stampSearchPostMarks(ctx, response.Results)
	step.endWith(ctx, err)
	if err != nil {
		return model.SearchResponse{}, err
	}
	return response, nil
}

// runMeaningSearchWithFallback tries one bounded keyword read after PostgreSQL cancels
// a meaning statement while the caller still waits. It returns the original error
// if the fallback cannot return a nonempty page. The read has the server's fallback allowance at
// the present (searchFallbackAllowance) and, at a cut, the keyword share of the bound the meaning
// statement left it (searchBounds), since the keyword statement at a cut takes seconds. A search
// of the present on a server that sets Deps.SearchHedgeAfter (DISPATCH_SEARCH_HEDGE_AFTER) runs
// its keyword read beside the meaning statement instead (runHedgedMeaningSearch); a search at a
// cut keeps its split whatever that setting is.
//
// runSearch holds the meaning statement's step open on the search's trace while this runs
// (searchTrace.startStatement). Once the keyword read is to run, the statement's step ends there,
// timed out, and the read is a step of its own after it, keyword_fallback, with the read's own
// outcome (searchTrace.handOffStatement, searchKeywordFallbackOutcome). Once it has run, whatever
// it found, the search's record names the fallback reason meaning_timeout and no vector set, since
// no vector answered it (noteMeaningTimeout): its hits, or the 503 SEARCH_TIMEOUT where it found
// none. A meaning statement that answered or failed otherwise, and one that ended with under a
// millisecond left for the read, which then runs none, leave the statement's step for runSearch to
// end and the record a meaning search's.
func (s *server) runMeaningSearchWithFallback(ctx context.Context, parameters searchParameters, vector []float32) (model.SearchResponse, error) {
	if _, atCut := asof.CutFrom(ctx); !atCut && s.deps.SearchHedgeAfter > 0 {
		return s.runHedgedMeaningSearch(ctx, parameters, vector)
	}
	started := time.Now()
	response, err := s.runMeaningSearch(ctx, parameters, vector)
	if !errors.Is(searchFailed(ctx, err), errSearchTimedOut) {
		return response, err
	}

	_, budget := s.searchBounds(ctx)
	fallbackCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	deadline, _ := fallbackCtx.Deadline()
	bound := time.Until(deadline)
	shape := logMeaningStatementEnded(ctx, parameters, err)
	if bound < time.Millisecond {
		return model.SearchResponse{}, err
	}
	if parameters.logKey != "" {
		accesslog.NoteSearchFallback(ctx, searchFallbackKeyword)
	}
	trace := searchTraceOf(ctx)
	fallback := trace.handOffStatement(searchOutcomeTimedOut, searchStepKeywordFallback)
	response, fallbackErr := s.runKeywordSearch(fallbackCtx, parameters, bound)
	fallback.end(searchKeywordFallbackOutcome(ctx, fallbackCtx, fallbackErr))
	trace.noteMeaningTimeout()
	if fallbackErr != nil && fallbackCtx.Err() == nil && !searchStatementEnded(fallbackErr) {
		slog.WarnContext(ctx, "dispatch search: keyword fallback failed", "error", fallbackErr, "search_key", parameters.logKey, "search_shape", shape)
	}
	if fallbackErr != nil || len(response.Results) == 0 || fallbackCtx.Err() != nil {
		return model.SearchResponse{}, err
	}
	response.Degraded = contracts.SearchDegradedMeaningTimeout
	response.TookMS = time.Since(started).Milliseconds()
	return response, nil
}

// logMeaningStatementEnded logs err, the meaning statement Postgres ended at its bound, with the
// search's key and the shape its request line names, and answers that shape for the lines that
// follow it.
func logMeaningStatementEnded(ctx context.Context, parameters searchParameters, err error) string {
	shape := ""
	if parameters.logKey != "" {
		shape = accesslog.SearchShape(ctx)
	}
	slog.WarnContext(ctx, "dispatch search: meaning statement ended", "error", err, "search_key", parameters.logKey, "search_shape", shape)
	return shape
}

// runHedgedMeaningSearch is runMeaningSearchWithFallback for a search of the present on a server
// that sets Deps.SearchHedgeAfter. It runs the meaning statement under searchStatementBound, as
// every search of the present does, and once that statement has run for Deps.SearchHedgeAfter it
// starts the keyword statement beside it on a second connection of the pool (runKeywordSearch, in
// a transaction of its own) under what is left of the bound, so the two end within the bound
// together. A meaning statement that answers before then runs no second statement, and one that
// Postgres ended before then (an operator's pg_cancel_backend) starts the keyword read at once,
// under what is left of the bound.
//
// The meaning answer wins whenever it comes: a meaning statement that answers, or that fails
// otherwise than at its bound, is answered as it came, and the keyword read the hedge started has
// lost and is discarded, and cancelled if it still runs: its context ends, pgx closes the
// connection the statement runs on, and Postgres ends the statement once it finds that connection
// closed (searchClientConnectionCheck). A meaning statement its bound ended (errSearchTimedOut) is
// answered once the keyword read has ended: by its hits, marked meaning_timeout, or, where it
// failed or found nothing, by the meaning statement's own error, the 503 SEARCH_TIMEOUT naming the
// meaning statement's bound, as runMeaningSearchWithFallback answers it. Keyword hits are served
// only once Postgres has ended the meaning statement, so the statement they beat has stopped
// before the search answers.
//
// The meaning statement and the keyword read run side by side, each in a read transaction of its
// own that takes no lock the other could wait on, so each takes its connection on a hold mark of
// its own (store.ForConcurrentRead): on the request's one mark the pool would refuse the second
// (store.ErrNestedAcquire). A search whose meaning statement runs past Deps.SearchHedgeAfter
// therefore holds two of the pool's connections until it answers.
//
// The request line names searchFallbackKeyword where the keyword read's answer decided the search,
// and searchFallbackKeywordCancelled where the hedge started the read and the meaning statement
// then decided the search.
//
// The search's record says what runMeaningSearchWithFallback's says. A meaning statement its bound
// ended, with a keyword read run, ends the statement's step there, timed out, and the step
// keyword_fallback follows it with the read's own outcome (searchKeywordFallbackOutcome), and the
// record names the fallback reason meaning_timeout and no vector set (noteMeaningTimeout). Steps
// never overlap, so that step counts from the meaning statement's end, which is the wait the read
// still made the search; a read the hedge started earlier ran beside the statement's step. A
// meaning statement that decided the search leaves the record a meaning search's, and the read
// it beat is no step of it.
func (s *server) runHedgedMeaningSearch(ctx context.Context, parameters searchParameters, vector []float32) (model.SearchResponse, error) {
	meaningCtx, err := store.ForConcurrentRead(ctx)
	if err != nil {
		return model.SearchResponse{}, err
	}
	keywordRead, err := store.ForConcurrentRead(ctx)
	if err != nil {
		return model.SearchResponse{}, err
	}
	started := time.Now()
	deadline := started.Add(searchStatementBound)
	read := make(chan hedgedKeywordRead, 1)
	// cancelKeyword is nil until a keyword read starts, and ends that read's context. It is
	// written once, under start, and read only after a call of start.Do has returned, which orders
	// the write before the read.
	var start sync.Once
	var cancelKeyword context.CancelFunc
	startKeyword := func() {
		start.Do(func() {
			bound := time.Until(deadline)
			if bound < time.Millisecond {
				return
			}
			keywordCtx, cancel := context.WithDeadline(keywordRead, deadline)
			cancelKeyword = cancel
			go func() {
				response, err := s.runKeywordSearch(keywordCtx, parameters, bound)
				read <- hedgedKeywordRead{response: response, err: err, outcome: searchKeywordFallbackOutcome(ctx, keywordCtx, err)}
			}()
		})
	}
	hedge := time.AfterFunc(s.deps.SearchHedgeAfter, startKeyword)
	response, err := s.runMeaningSearch(meaningCtx, parameters, vector)
	hedge.Stop()
	if !errors.Is(searchFailed(ctx, err), errSearchTimedOut) {
		// A start the hedge's timer began has ended once this returns, and none begins after it.
		start.Do(func() {})
		if cancelKeyword != nil {
			if parameters.logKey != "" {
				accesslog.NoteSearchFallback(ctx, searchFallbackKeywordCancelled)
			}
			if !s.keepLosingKeywordRead {
				cancelKeyword()
			}
		}
		return response, err
	}

	shape := logMeaningStatementEnded(ctx, parameters, err)
	startKeyword()
	if cancelKeyword == nil {
		return model.SearchResponse{}, err
	}
	defer cancelKeyword()
	if parameters.logKey != "" {
		accesslog.NoteSearchFallback(ctx, searchFallbackKeyword)
	}
	trace := searchTraceOf(ctx)
	fallback := trace.handOffStatement(searchOutcomeTimedOut, searchStepKeywordFallback)
	keyword := <-read
	fallback.end(keyword.outcome)
	trace.noteMeaningTimeout()
	if keyword.outcome == searchOutcomeFailed {
		slog.WarnContext(ctx, "dispatch search: keyword fallback failed", "error", keyword.err, "search_key", parameters.logKey, "search_shape", shape)
	}
	if keyword.err != nil || len(keyword.response.Results) == 0 {
		return model.SearchResponse{}, err
	}
	keyword.response.Degraded = contracts.SearchDegradedMeaningTimeout
	keyword.response.TookMS = time.Since(started).Milliseconds()
	return keyword.response, nil
}

// hedgedKeywordRead is what the keyword read a hedged search started answered
// (runHedgedMeaningSearch), and that read's outcome as it answered (searchKeywordFallbackOutcome):
// the search reads the answer only once the meaning statement has run out, past the read's
// deadline, so the outcome is read when the read returns, as runMeaningSearchWithFallback reads
// fallbackCtx then.
type hedgedKeywordRead struct {
	response model.SearchResponse
	err      error
	outcome  string
}

// stampSearchPostMarks sets the marks of each comment and message hit of results whose author
// edited or deleted it since it was written: EditedAt, and DeletedAt with DeletedBy as
// model.DeletedPostMark reads them, so every reader of a hit can say the post was edited or is
// deleted. It is one read by id of the page's own posts, made after the search statement rather
// than inside it: the search and meaning statements end in one column shape that the oracles of
// their arms compare row for row with earlier releases' (document_search_oracle_test.go), and the
// page is at most searchMaxLimit rows. A page with no comment or message reads nothing.
//
// A delete clears the post's body, so the keyword arm drops the post with it: its search vector
// follows the body. The meaning arm drops it too, since the delete drops the post's windows in
// its own transaction (clearDeletedPostBody, refs.TombstoneItem). This stamp is the backstop
// for a hit of a deleted post all the same, which no path of this build produces: it carries the
// empty snippet the cleared body gives, and the mark is what tells its reader the post is deleted.
func (s *server) stampSearchPostMarks(ctx context.Context, results []model.SearchResult) error {
	var comments, messages []string
	for _, result := range results {
		switch result.Kind {
		case "comment":
			comments = append(comments, result.ID)
		case "message":
			messages = append(messages, result.ID)
		}
	}
	if len(comments) == 0 && len(messages) == 0 {
		return nil
	}
	rows, err := s.deps.Store.Pool.Query(ctx, `
		select 'comment', c.id::text, c.edited_at, c.deleted_at, c.deleted_by from comments c
		where c.id = any($1::uuid[]) and (c.edited_at is not null or c.deleted_at is not null)
		union all
		select 'message', m.id::text, m.edited_at, m.deleted_at, m.deleted_by from messages m
		where m.id = any($2::uuid[]) and (m.edited_at is not null or m.deleted_at is not null)`, comments, messages)
	if err != nil {
		return fmt.Errorf("read the marks of the search's posts: %w", err)
	}
	defer rows.Close()
	type postMarks struct {
		editedAt, deletedAt *time.Time
		deletedBy           *model.Actor
	}
	marked := make(map[[2]string]postMarks)
	for rows.Next() {
		var kind, id string
		var editedAt, deletedAt *time.Time
		var deletedBy []byte
		if err := rows.Scan(&kind, &id, &editedAt, &deletedAt, &deletedBy); err != nil {
			return fmt.Errorf("scan the marks of a search's post: %w", err)
		}
		marks := postMarks{editedAt: editedAt}
		if marks.deletedAt, marks.deletedBy, err = model.DeletedPostMark(deletedAt, deletedBy); err != nil {
			return fmt.Errorf("the %s %s: %w", kind, id, err)
		}
		marked[[2]string{kind, id}] = marks
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the marks of the search's posts: %w", err)
	}
	for index := range results {
		if marks, found := marked[[2]string{results[index].Kind, results[index].ID}]; found {
			results[index].EditedAt = marks.editedAt
			results[index].DeletedAt, results[index].DeletedBy = marks.deletedAt, marks.deletedBy
		}
	}
	return nil
}

// runKeywordOnlyDegraded runs the keyword-only fallback and stamps the response Degraded on
// success: the one thing both of runSearch's fallback branches (no embedder configured, or the
// query's own embedding failing) do identically. runSearch has already run the numnode check
// before ever reaching here. It names its shape on the request line first (noteShape).
func (s *server) runKeywordOnlyDegraded(ctx context.Context, parameters searchParameters) (model.SearchResponse, error) {
	parameters.noteShape(ctx, searchShapeKeywordDegraded)
	response, err := s.runKeywordSearch(ctx, parameters, searchStatementBound)
	if err == nil {
		response.Degraded = contracts.SearchDegradedEmbedderUnavailable
	}
	return response, err
}

// runKeywordsOnly runs the keyword statement for a request that asked for keywords alone
// (keywords_only), naming that shape on the request line first (noteShape).
func (s *server) runKeywordsOnly(ctx context.Context, parameters searchParameters) (model.SearchResponse, error) {
	parameters.noteShape(ctx, searchShapeKeyword)
	return s.runKeywordSearch(ctx, parameters, searchStatementBound)
}

// runKeywordSearch runs the keyword statement for the requested kinds (searchKinds.statements).
// At a cut it uses searchAsOfQuery. The caller has already checked the query text or resolved
// its issue key. The text is trimmed and nonempty.
//
// The read transaction enforces bound and checks that its client is still connected.
// The caller receives the PostgreSQL error, with bound on it where Postgres ended the statement
// (searchEndedAt). A failed fallback keeps the original timeout.
// Rollback releases the connection even when the caller has left.
func (s *server) runKeywordSearch(ctx context.Context, parameters searchParameters, bound time.Duration) (model.SearchResponse, error) {
	started := time.Now()
	tx, err := s.beginKeywordScan(ctx, bound)
	if err != nil {
		return model.SearchResponse{}, searchEndedAt(err, bound)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	statements := parameters.kinds.statements()
	several, until := parameters.projectScope() == searchSeveralProjects, parameters.until != nil
	statement := statements.keyword
	switch {
	case parameters.versions != nil:
		statement = searchAsOfQuery(*parameters.versions, parameters.ranksFirstAtACut(), parameters.kinds)
	case several && until:
		statement = statements.keywordSeveralUntil
	case several:
		statement = statements.keywordSeveral
	case until:
		statement = statements.keywordUntil
	}
	rows, err := tx.Query(ctx, statement, searchQueryArguments(parameters)...)
	if err != nil {
		return model.SearchResponse{}, searchEndedAt(err, bound)
	}
	defer rows.Close()

	response, err := scanSearchRows(rows, parameters.text, parameters.limit, parameters.offset, parameters.trees)
	if err != nil {
		return model.SearchResponse{}, searchEndedAt(err, bound)
	}
	response.TookMS = time.Since(started).Milliseconds()
	return response, nil
}

// runMeaningSearch runs the combined statement once a validated search has a query embedding.
// Its result shape matches runKeywordSearch.
//
// Which of the three is meaningStatementFor's, over the project the caller named and the one
// row that says whether the fill has labelled the corpus (embeddingProjectKeysFilled), and
// meaningStatementForSeveral's for a search naming several projects; meaningProjectScope says
// why the choice is made here, in Go, rather than written as one "$2 is empty, or it matches"
// predicate the planner would have to serve all three ways. The arguments are the same seventeen
// whichever it is, $2 among them: the keyword legs read it in all three. A search naming the date
// window's end is filtered, and runs the joined shape's Until form with an eighteenth (searchWindow).
// Each of them is held to the kinds this search ranks, so the choice of scope and the kind
// parameter compose. A search at a cut runs meaningStatementAtACut's statement, of one shape for
// each answer of searchParameters.ranksFirstAtACut and held to those same kinds, with the same
// arguments.
//
// The meaning statement runs with searchMeaningScan's settings (beginMeaningScan), under the
// bound searchBounds gives it, which it carries where Postgres ended it (searchEndedAt). It
// returns a statement cancellation to its caller, which can serve marked keyword results for a
// statement timeout and otherwise leaves the error unchanged.
func (s *server) runMeaningSearch(ctx context.Context, parameters searchParameters, vector []float32) (model.SearchResponse, error) {
	started := time.Now()
	bound, _ := s.searchBounds(ctx)
	tx, err := s.beginMeaningScan(ctx)
	if err != nil {
		return model.SearchResponse{}, searchEndedAt(err, bound)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	var statement, shape string
	if parameters.versions != nil {
		// The flag is read only where it can change the statement, a search naming one project,
		// filtered or not (meaningStatementAtACut says why a filter changes nothing at a cut).
		filled := parameters.project != "" && embeddingProjectKeysFilled(ctx, tx)
		statement, shape = meaningStatementAtACut(parameters, filled)
	} else {
		// Each flag is read only where it can change the statement: a filtered search runs the
		// joined one whatever the fill has reached, and a search naming no project runs the
		// unscoped one, so neither pays for the progress row's savepoint. The choice is made over
		// this search's own kinds, so a request naming a kind runs the scope it would have run
		// anyway with that kind's rows left out, rather than one choice overriding the other.
		filtered := parameters.filtered()
		statements := parameters.kinds.statements()
		several := parameters.projectScope() == searchSeveralProjects
		filled := !filtered && (parameters.project != "" || several) && embeddingProjectKeysFilled(ctx, tx)
		statement, shape = meaningStatementFor(statements, parameters.project, filled, filtered)
		if several {
			statement, shape = meaningStatementForSeveral(statements, filled, filtered)
		}
		if parameters.until != nil {
			// The end of the date window is one of q's filters, so the statement is a joined one,
			// read in its form that binds the end (searchWindow).
			statement, shape = statements.meaningJoinedUntil, searchShapeMeaningJoined
			if several {
				statement = statements.meaningSeveralJoinedUntil
			}
		}
	}
	parameters.noteShape(ctx, shape)
	rows, err := tx.Query(ctx, statement,
		searchMeaningQueryArguments(parameters, vector, s.deps.Embedder.Identity())...)
	if err != nil {
		return model.SearchResponse{}, searchEndedAt(err, bound)
	}
	defer rows.Close()

	response, err := scanSearchRows(rows, parameters.text, parameters.limit, parameters.offset, parameters.trees)
	if err != nil {
		return model.SearchResponse{}, searchEndedAt(err, bound)
	}
	response.TookMS = time.Since(started).Milliseconds()
	return response, nil
}

// meaningStatementFor is the meaning statement a search of project runs, and the shape that
// names it on the search's request line (noteShape). filled is what embeddingProjectKeysFilled
// answered in that search's own transaction, and filtered whether the request narrows by any of
// q's three filters (searchParameters.filtered).
//
// A filtered search takes the joined statement, whatever project it names and whatever the fill
// has reached, because that is the only one of the three whose comment arm applies those filters
// inside its ordered, limited candidate select. The arm the other two take reads the nearest
// searchWindowCandidates comment windows first and filters above that limit, so one author's
// thousand nearer windows fill the candidate set and a search for another author's comment is
// answered with none of them, where the route says each of the three narrows every leg
// (GET /api/v1/search's route file) and the web client shows them as doing so
// (packages/dispatch/web/src/api/client.ts). What it costs that search is main's plan, the joins
// below the ordering that searchMeaningCommentArm measures, and that is the price of answering
// the contract the route states.
//
// One statement serves the filtered searches that name a project and those that do not: every
// joined arm's project predicate reads "$2 is empty, or the owner matches it"
// (meaningProjectScope.candidateProject), which a search naming no project answers by binding $2
// empty, exactly as the keyword legs it unions already do.
//
// Unfiltered, the choice is the project's and the fill's: a search naming no project takes the
// unscoped statement, a project on a database whose fill has finished takes the one reading
// `e.project_key = $2`, and a project on a database whose fill is still running takes the joined
// one, the only one of the three that can answer for a row the fill has not reached
// (meaningProjectScope). The related-item check chooses among its own three the same way and has
// no filtered case to choose for: its q binds all three filters empty (relatedQOpener), so no
// caller of it can narrow by them (relatedMeaningStatementFor).
//
// The three it chooses between are the kind set's own (searchStatements), so a request naming a
// kind runs the scope it would have run anyway with that kind's rows left out: the choice of
// scope and the kind parameter compose rather than one overriding the other.
func meaningStatementFor(statements *searchStatements, project string, filled, filtered bool) (statement, shape string) {
	switch {
	case filtered:
		return statements.meaningJoined, searchShapeMeaningJoined
	case project == "":
		return statements.meaningEvery, searchShapeMeaningEvery
	case filled:
		return statements.meaningScoped, searchShapeMeaningScoped
	default:
		return statements.meaningJoined, searchShapeMeaningJoined
	}
}

// meaningStatementForSeveral is meaningStatementFor for a search naming several projects (GET
// /api/v2/search-results), chosen as a search of one project chooses: the shape reading each
// candidate row's own column once the fill has labelled the corpus and the request narrows by
// none of q's filters, and the joined shape otherwise, each the kind set's own (searchStatements).
// Its shapes are the one-project shapes' names (noteShape).
func meaningStatementForSeveral(statements *searchStatements, filled, filtered bool) (statement, shape string) {
	if filled && !filtered {
		return statements.meaningSeveral, searchShapeMeaningScoped
	}
	return statements.meaningSeveralJoined, searchShapeMeaningJoined
}

// meaningStatementAtACut is the meaning statement a search at the cut of parameters.versions runs,
// and the shape that names it on the search's request line (noteShape), filled being what
// embeddingProjectKeysFilled answered in that search's own transaction. A search naming one
// project once the fill has labelled every window takes searchAsOfMeaningScopedQuery, whose walks
// read that project's windows alone by `x.project_key = $2`, as meaningStatementFor gives an
// unfiltered search of the present meaningScoped. A search naming no project, and one naming a
// project while the fill runs, take searchAsOfMeaningQuery, whose walks read every project's
// windows: until the fill is done, `null = $2` would leave out each window it has not labelled
// (meaningProjectScope).
//
// A filtered search takes the scoped statement as an unfiltered one does, where at the present it
// takes the joined statement whatever the fill has reached. The present takes the joined one
// because the comment arm of its other two statements applies q's three filters above its
// candidate limit (searchMeaningCommentArm), where one author's nearer windows can fill that
// limit. No arm at a cut does that: in both statements each walk's test applies the project and
// the three filters to each window before the arm's limit counts it (searchAsOfWindows), and the
// walk's project predicate leaves out only windows that test refuses. So the scoped statement
// keeps the windows, in the order, that searchAsOfMeaningQuery keeps for a filtered search too.
//
// A search of several projects (searchSeveralProjects) is not answered at a cut: only /api/v1's
// search routes (GET /api/v1/search and GET /api/v1/search/results) read at one, GET
// /api/v2/search-results holds no history (the search handler), and every statement at a cut
// reads $2 as one project or none. So neither statement has a several-projects form.
func meaningStatementAtACut(parameters searchParameters, filled bool) (statement, shape string) {
	versions, ranksFirst := *parameters.versions, parameters.ranksFirstAtACut()
	if parameters.project != "" && filled {
		return searchAsOfMeaningScopedQuery(versions, ranksFirst, parameters.kinds), searchShapeMeaningAsOfScoped
	}
	return searchAsOfMeaningQuery(versions, ranksFirst, parameters.kinds), searchShapeMeaningAsOf
}

// embeddingProjectKeysFilled answers whether store.FillEmbeddingProjectKeys has labelled every
// embeddings row stored before migration 20261109120000 added project_key: the done of the one
// row 20261109120100 creates for that pass to record its place in, read on the caller's own
// transaction, which is the connection the meaning statement is about to run on.
//
// Read per search, with no cache and no flag taken at boot. During a rolling deploy one process
// makes the pass and the other skips it (api.RunEmbeddingProjectKeyFill,
// cmd/dispatch/startup_store_loops.go), and the process that skipped it has no way of its own to learn that
// the other has finished: an in-memory flag would leave half the deployment searching the
// older way for as long as the release lived. This row is the one answer both of them read,
// and it costs one read of a one-row table on a connection the search already holds.
//
// A read that fails answers false, which serves the joined statement: that one finds a row
// whether it is labelled or not, so of the two answers it is the one that cannot drop rows
// from the page, where answering true over a half-labelled table would silently lose every
// row the pass has not reached. A worse plan is the right price for a complete answer, and the
// failure is logged rather than swallowed: a progress row this process cannot read is a fact
// about the deployment, not about this request.
//
// The read runs inside a savepoint of its own (pgx opens one per nested Begin) because a
// failure the server raises aborts the transaction it is raised in, and that is the
// transaction the meaning statement is about to run on: without the savepoint the promise
// above is not kept, and the search answers 500 rather than the joined statement's page. Both
// failures were measured that way at this change's head (INFRA-988) - the progress table
// missing, and a value this process cannot scan, whose first search on each pooled connection
// met `cached plan must not change result type` (SQLSTATE 0A000), which pgx does not retry
// inside a transaction. Rolling back to the savepoint leaves the transaction exactly as it was.
//
// A missing table is not a binary newer than its database: the boot migrates before it serves
// (cmd/dispatch/startup_database.go), so a process that serves a search has applied every migration it
// carries. What does reach that state is a database somebody repaired by hand, one restored
// from a dump taken before the migration, or one somebody is in the middle of moving - and each
// of them is a fact about the deployment, which is why the read says so and answers the
// complete page rather than failing the request.
//
// The savepoint also carries the bound on how long that read may wait. The row is one row of a
// one-row table, so the only wait it can take is a lock somebody else holds on the table, and
// behind an ACCESS EXCLUSIVE lock the read waited out searchStatementBound's whole 15
// seconds before it degraded - 15,002 ms measured at this change's head, against 202 ms with
// the setting below (INFRA-988). A search that is going to answer from the joined statement
// anyway must not spend a quarter of a minute learning that, so the savepoint sets
// embeddingProjectKeysFilledLockWait before the read and the deferred rollback takes it back
// off the transaction the meaning statement then runs on.
//
// What it costs is three round trips on a connection the caller already holds - the savepoint,
// the lock bound and the rollback - for every search that reads it: a project-scoped meaning
// search narrowing by none of q's filters, a project-scoped meaning search at a cut, filtered or
// not (meaningStatementAtACut), and the related-item check of one project, which
// narrows by none of them ever (relatedMeaningSearch). The other way out was to read the row
// before beginMeaningScan opens the transaction at all, which costs no savepoint
// but a second acquisition from the pool per search, and the pool is the resource a deployment
// under meaning-search load runs out of first (searchMeaningScan's own measurement of 219
// backends holding it full). This way also keeps the read where both callers already make it,
// on the transaction they pass in (runMeaningSearch, relatedMeaningSearch), rather than in two
// places that could drift apart.
func embeddingProjectKeysFilled(ctx context.Context, tx pgx.Tx) bool {
	degraded := func(err error) bool {
		slog.Warn("dispatch: a project-scoped meaning search could not read the embeddings project_key fill's progress, so it searched by each arm's own owner",
			"error", err)
		return false
	}
	read, err := tx.Begin(ctx)
	if err != nil {
		return degraded(err)
	}
	// Rolled back whether the read answered or failed: it wrote nothing either way, and the
	// rollback is what hands the transaction back usable when it failed.
	defer func() { _ = read.Rollback(ctx) }()
	// Inside the savepoint, so the rollback above restores whatever the transaction had: a
	// `set local` is undone by a rollback to the savepoint it was made in, exactly as the read's
	// own failure is.
	if _, err := read.Exec(ctx, embeddingProjectKeysFilledLockWait); err != nil {
		return degraded(err)
	}
	var done bool
	if err := read.QueryRow(ctx, embeddingProjectKeysFilledQuery).Scan(&done); err != nil {
		return degraded(err)
	}
	return done
}

// embeddingProjectKeysFilledLockWait bounds the progress read's wait for the one lock it can
// queue behind, set inside the savepoint that read runs in (embeddingProjectKeysFilled). 200 ms
// is far above what taking an uncontended lock on a one-row table costs and far below the 15
// seconds a search may not spend on a flag: a read that waits that long is behind a lock
// somebody holds on embeddings_project_key_backfill - a hand repair, a migration of a later
// release - and the answer it would give is the one a failed read already gives.
const embeddingProjectKeysFilledLockWait = `set local lock_timeout = '200ms'`

// embeddingProjectKeysFilledQuery reads that row's done and nothing else of it: the kind and id
// beside it are the pass's keyset cursor, which the pass alone reads
// (store.FillEmbeddingProjectKeys).
const embeddingProjectKeysFilledQuery = `select done from embeddings_project_key_backfill`

// scanSearchRows reads searchQuery's and searchQueryMeaning's shared column shape - every column
// through the headline, the text it was cut from and the row's sentinel pair - into a
// SearchResponse. q is the original query text, for each result's href (searchHref's own
// query-string echo).
func scanSearchRows(rows pgx.Rows, q string, limit, offset int, trees bool) (model.SearchResponse, error) {
	response := model.SearchResponse{Results: []model.SearchResult{}, Limit: limit, Offset: offset}
	for rows.Next() {
		var result model.SearchResult
		var kind, ownerKind, id, headline, source *string
		var start, stop string
		var pairFree bool
		var ownerKey, ownerTitle, ownerStatus, ownerProject, ownerSlug, ownerArtifactID, ownerName, slug, name *string
		var primary bool
		var blockID *string
		var matchBlockID *string
		var rank *float64
		if err := rows.Scan(
			&response.Total,
			&response.Reachable,
			&kind,
			&ownerKind,
			&ownerKey,
			&ownerTitle,
			&ownerStatus,
			&ownerProject,
			&ownerSlug,
			&ownerArtifactID,
			&ownerName,
			&slug,
			&name,
			&primary,
			&id,
			&blockID,
			&matchBlockID,
			&rank,
			&headline,
			&source,
			&start,
			&stop,
			&pairFree,
		); err != nil {
			return model.SearchResponse{}, err
		}
		// A page past the last reachable row is one row of totals and no hit.
		if kind == nil {
			continue
		}
		result.Kind, result.ID, result.Rank, result.BlockID = *kind, *id, *rank, matchBlockID
		if *ownerKind == "issue" {
			result.Owner = model.SearchOwner{Kind: *ownerKind, Key: *ownerKey, Title: *ownerTitle, Status: *ownerStatus}
			result.Issue = &model.SearchIssue{Key: *ownerKey, Title: *ownerTitle, Status: *ownerStatus}
		} else {
			result.Owner = model.SearchOwner{
				Kind:       *ownerKind,
				Project:    deref(ownerProject),
				Slug:       *ownerSlug,
				ArtifactID: *ownerArtifactID,
				Name:       *ownerName,
			}
		}
		if slug != nil {
			result.Artifact = &model.SearchArtifact{Slug: *slug, Name: *name}
		}
		// A null headline is an empty snippet, not a panic. ts_headline answers null when the
		// text it is given is null, and txt.text is null for a document hit whose latest
		// artifact_versions row carries no markdown while an earlier one holds the markdown the
		// search matched (searchPageAndTailSQL's document arm reads the latest version alone).
		// The write path never leaves that shape: a file or an image upload onto a document is
		// refused (ARTIFACT_ROLE_NAME, ARTIFACT_KIND_MISMATCH), and a document holds versions
		// without markdown only where an upload made a role document of a file or an image
		// (storeArtifact), before its first markdown version and never after it. So this is a
		// bound on the scan and not a path a caller drives: deref costs nothing per row, and
		// without it one row of a database somebody wrote by hand takes the process down for
		// every search.
		headlineText := deref(headline)
		// The snippet is the headline set back into the text ts_headline read and widened to the
		// constructs it cut into (pmdoc.SearchSnippet), read once for both the HTML snippet and its
		// tree, so the two show the same text, with the row's own sentinel pair. Where no pair was
		// free (pairFree is false, searchSentinelLateralSQL), the text holds a character of every
		// pair, or there is no text, so the headline is read alone, with no text to set it back
		// into. The hit is read in the mode of the text it was cut from (texttrees.ModeOfKind), by
		// the snippet's check of where it draws code as by its tree, so the check reads the tree
		// the reader is shown.
		mode := texttrees.ModeOfKind(result.Kind)
		setBackInto := deref(source)
		if !pairFree {
			setBackInto = ""
		}
		snippet := pmdoc.SearchSnippet(headlineText, setBackInto, start, stop, mode)
		result.Snippet = markSnippet(snippet, start, stop)
		// A snippet's tree is no stored tree and is never primed from the table or stored in it:
		// it is one query's own headline, cut and marked for this search alone
		// (pmdoc.DisplaySnippetJSON), so there is nothing two readers would share. A null
		// headline is the empty snippet here too, for the reason above: the tree of no text.
		if trees {
			result.SnippetTree = model.DisplayTree(pmdoc.DisplaySnippetJSON(snippet, start, stop, mode))
		}
		result.Href = searchHref(result.Kind, result.Owner, result.Artifact, primary, result.ID, blockID, matchBlockID, q)
		response.Results = append(response.Results, result)
	}
	if err := rows.Err(); err != nil {
		return model.SearchResponse{}, err
	}
	return response, nil
}

// embedQuery embeds q for meaning search (embed.InputQuery - Cohere's embed-v4 asymmetric mode
// embeds a query differently from a stored document), bounded by searchEmbedTimeout so one
// degraded request never holds the whole search handler open on a slow or wedged model service.
//
// For a search, whose context carries its trace, the embedding is a step of the search's record,
// and an embedding that failed names why the search fell back, read from ctx and the bounded
// context (searchFallbackReason) before the bound is let go. The related-item check embeds through
// here too, on a context that carries no trace, and records nothing.
func (s *server) embedQuery(ctx context.Context, q string) ([]float32, error) {
	step := searchTraceOf(ctx).start(searchStepEmbed)
	bounded, cancel := s.clock().WithTimeout(ctx, searchEmbedTimeout)
	defer cancel()
	vectors, err := s.deps.Embedder.Embed(bounded, []string{q}, embed.InputQuery)
	if err == nil && len(vectors) != 1 {
		// Not a timeout: the Embedder interface promises one vector per input text, and this is
		// a contract violation by whatever implementation answered, never something an actual
		// deadline produces. runSearch logs this exactly like a real timeout and falls back to
		// keyword-only, which is still the right behavior for callers - the distinct message
		// matters only to whoever reads the log.
		err = fmt.Errorf("embed: embedder returned %d vectors for 1 query text", len(vectors))
	}
	step.endEmbedding(searchFallbackReason(ctx, bounded, err))
	if err != nil {
		return nil, err
	}
	return vectors[0], nil
}

// firstTerm is the first plain word of a query text, the operators a person wrote around it
// skipped. A search binds the first term of the reading it has already taken
// (searchReading.firstTerm, searchQueryBase); this reads a text no reading was taken of, which
// is what the package's own tests of the snippet window hold.
func firstTerm(query string) string {
	return readSearchQuery(query).firstTerm()
}

func markSnippet(headline, start, stop string) string {
	return strings.NewReplacer(start, "<mark>", stop, "</mark>").Replace(html.EscapeString(headline))
}

// issueDocumentHref is the SPA route for one of an issue's documents: the primary document is
// the issue's Spec tab, every other artifact its own Artifacts route.
func issueDocumentHref(issueHref, slug string, primary bool) string {
	if primary {
		return issueHref + "/spec"
	}
	return issueHref + "/artifacts/" + url.PathEscape(slug)
}

// projectDocumentHref is the SPA route of a document of a project.
func projectDocumentHref(project, slug string) string {
	return "/projects/" + url.PathEscape(project) + "/documents/" + url.PathEscape(slug)
}

// searchHref is where a hit's reader should land. A comment or ask that carries a document —
// the document its anchor quotes, or the one holding its typed block — belongs beside that
// document, so its href opens the document itself and names the item in the query, exactly as
// the SPA's own thread links do. An ask whose typed block is a node of the reference graph
// (blockID, askBlockNodeSQL) names that block in the fragment instead, which a reader of the
// href reads as the block's node; one whose block is no node names the ask. An item with no
// document is a Conversation turn, named by its own route so the turn is focused.
//
// matchBlock is the block a meaning hit matched (INFRA-370), which a document hit names in its
// fragment so the reader lands on the passage rather than at the top of the document. A comment,
// a message and an ask keep the href they had: no item page reads a fragment, and the ask's own
// fragment names the document block it is typed on, which is another block than the part of the
// ask that matched.
func searchHref(kind string, owner model.SearchOwner, artifact *model.SearchArtifact, primary bool, id string, blockID, matchBlock *string, query string) string {
	issueHref := "/issues/" + owner.Key
	// The document a hit belongs beside: a project document's own route, or the issue document
	// its anchor names. An issue item with no document has none, and keeps its own route.
	documentHref := ""
	if owner.Kind == "document" {
		documentHref = projectDocumentHref(owner.Project, owner.Slug)
	} else if artifact != nil {
		documentHref = issueDocumentHref(issueHref, artifact.Slug, primary)
	}

	switch kind {
	case "issue":
		return issueHref
	case "document":
		// A document hit always has its artifact, so documentHref above is its document's.
		href := documentHref
		href += "?q=" + url.QueryEscape(query)
		if matchBlock != nil {
			href += "#b-" + text.EncodeBlockID(*matchBlock)
		}
		return href
	case "comment":
		if documentHref == "" {
			return issueHref + "/comments/" + id
		}
		return documentHref + "?comment=" + url.QueryEscape(id)
	case "ask":
		if documentHref == "" {
			return issueHref + "/asks/" + id
		}
		if blockID != nil {
			return documentHref + "#b-" + text.EncodeBlockID(*blockID)
		}
		return documentHref + "?ask=" + url.QueryEscape(id)
	case "message":
		return issueHref + "/messages/" + id
	default:
		return ""
	}
}

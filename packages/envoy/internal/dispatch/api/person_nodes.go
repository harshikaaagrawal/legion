package api

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// personNodeTitleRunes is how much of a row's text the page shows: its first line, cut here so
// the answer carries a title and not a whole comment, by refs.FirstLineWithin, which moves the cut
// back before a reference that crosses it, except where text.HeadRefs says the cut by length
// stands.
const personNodeTitleRunes = 240

// personNode is one thing on a person's page: a node they are tied to, which of the two ties it
// is, and where a reader opens it.
type personNode struct {
	// Kind is the node's kind, as the graph addresses it: the kind the store keys it by, but
	// lens_block for a finding of a lens, which the store keys as a block (graphstore.AddressKind).
	Kind string `json:"kind"`
	// ID is the node's id, as the store keys it.
	ID string `json:"id"`
	// Relations are the tuple kinds that put this node on the page, sorted: authored_by,
	// delivered_to, or both where the person wrote a thing that was delivered back to a
	// session of theirs.
	Relations []string `json:"relations"`
	// Title is the first line of the node's text, cut to personNodeTitleRunes. A comment its
	// author deleted keeps its row with the title "", the body the delete cleared.
	Title string `json:"title"`
	// CreatedAt is when the node was written, which is the order the page reads in.
	CreatedAt time.Time `json:"created_at"`
	// Href is the dashboard path the row opens, as askItemRefExpression answers one for an ask:
	// a comment's own place in its issue or its document, and for a lens, a finding, a risk or a
	// constraint, which the dashboard opens no page of, the page of the issue it stands under. A
	// run of the command bar stands under no issue and has no page, so its row opens nothing and
	// its href is empty.
	Href string `json:"href"`
	// State is the node state the store holds for the node (graphstore.NodeStates), live for a
	// node it holds no row of, as every read of a node answers it. A node that is gone is on no
	// page. Every row of this build carries it, and a server of the release before answers the
	// page without it during a roll, so the document marks it optional (`omitempty`, which drops it
	// from no row of this build, readPersonNodes filling every row's) and a reader takes a row that
	// carries none as live.
	State string `json:"state,omitempty" enum:"live,gone,proposed,settled,overtaken"`
	// Visibility is the visibility the store holds for the node, project for a node it holds no
	// row of: a node reserved for its author is on its author's page alone, which reads it as
	// author. It is optional in the document as State is, and a row that carries none is
	// project.
	Visibility string `json:"visibility,omitempty" enum:"project,author"`
	// EditedAt is when the comment's author last edited it, so the page marks it as edited;
	// absent on a comment nobody edited and on a row of every other kind.
	EditedAt *time.Time `json:"edited_at,omitempty"`
	// DeletedAt and DeletedBy mark a comment its author deleted, as every read of the post
	// carries them (model.DeletedPostMark), so the page draws the deleted line in its place.
	// Both are absent on a comment that stands and on a row of every other kind.
	DeletedAt *time.Time   `json:"deleted_at,omitempty"`
	DeletedBy *model.Actor `json:"deleted_by,omitempty"`
}

// personNodes is one page of a person's nodes, newest first.
type personNodes struct {
	Person string       `json:"person"`
	Rows   []personNode `json:"rows"`
	Total  int          `json:"total"`
	Limit  int          `json:"limit"`
	Offset int          `json:"offset"`
}

// personNodeTies is what both statements of the page read first: the ties of one person to the
// nodes they hold, one row a tie. $1 is the canonical login.
//
// Both arms read the tuples whose far end is the person's node or a session of theirs, which is
// the inbound read graph_tuples_as_of_in serves, and each keeps the newest tuple per far end
// while that newest one asserts - the current-tuple rule graphstore.CurrentIn and
// graphstore.CurrentOut read a node by, spliced here as graphstore.CurrentTupleRead.
//
//   - authored: the authored_by tuples into the person. A thing a session wrote stays that
//     session's, so it is on no person's page: a session is nobody's until a credential proves
//     it, and proving it says who received a delivery, not who wrote a comment.
//   - received: the delivered_to tuples into each session the server itself proved this
//     person's (the alias_of tuples into them, graphstore.TupleAliasOf). A delivery ends at a
//     session or a role and never at a person, so the alias is the one way a delivery reaches
//     a person at all.
var personNodeTies = `
	with authored as (
		select current.from_kind, current.from_id, '` + graphstore.TupleAuthoredBy + `'::text as relation
		from (
			` + graphstore.CurrentTupleRead(`t.from_kind, t.from_id`, `t.from_kind, t.from_id, t.asserted`,
	`t.to_kind = '`+graphstore.KindPerson+`' and t.to_id = $1
			  and t.kind = '`+graphstore.TupleAuthoredBy+`'`) + `
		) current
		where current.asserted
	), aliases as (
		select current.session
		from (
			` + graphstore.CurrentTupleRead(`t.from_id`, `t.from_id as session, t.asserted`,
	`t.to_kind = '`+graphstore.KindPerson+`' and t.to_id = $1
			  and t.kind = '`+graphstore.TupleAliasOf+`' and t.from_kind = '`+graphstore.KindSession+`'`) + `
		) current
		where current.asserted
	), received as (
		select current.from_kind, current.from_id, '` + graphstore.TupleDeliveredTo + `'::text as relation
		from (
			` + graphstore.CurrentTupleRead(`t.from_kind, t.from_id, t.to_id`, `t.from_kind, t.from_id, t.asserted`,
	`t.to_kind = '`+graphstore.KindSession+`' and t.to_id in (select session from aliases)
			  and t.kind = '`+graphstore.TupleDeliveredTo+`'`) + `
		) current
		where current.asserted
	)`

// personNodeNotGone is the test that the node whose stored state refs.StoredNodeJoin answers
// (refs.StoredState) is not gone, which a node the store holds no row of is not. Both statements
// hold each tied node to it, after the visibility predicate of the node's own kind, whatever kind
// that is (refs.VisibleNode, bound at the acting credential $2, refs.VisibilityArg): so a node
// reserved for its author counts for its author alone, a node of a kind the registry does not
// hold for nobody, and a node that is gone for nobody either.
const personNodeNotGone = refs.StoredState + ` is distinct from '` + graphstore.StateGone + `'`

// personNodesHeld is the nodes one person holds that the reader may see (personNodeNotGone), each
// once with every relation that ties it to them, and beside each the state and the visibility the
// store holds for it (refs.StoredNodeJoin), stored_state and stored_visibility, which its row
// answers.
var personNodesHeld = personNodeTies + `, related as (
		select from_kind, from_id, array_agg(distinct relation order by relation) as relations
		from (select * from authored union all select * from received) ties
		group by from_kind, from_id
	), held as (
		select r.from_kind, r.from_id, r.relations, ` + relatedStoredColumns + `
		from related r
		` + relatedStoredJoin + `
		where ` + refs.VisibleNode("r.from_kind", "r.from_id", "$2") + `
		  and ` + personNodeNotGone + `
	)`

// relatedStoredJoin and relatedStoredColumns are the stored state and visibility of each node
// personNodesHeld ties to the person, and tieStoredJoin the same of each tie personPageShownQuery
// reads.
var (
	relatedStoredJoin, relatedStoredColumns = refs.StoredNodeJoin("r.from_kind", "r.from_id")
	tieStoredJoin, _                        = refs.StoredNodeJoin("tie.from_kind", "tie.from_id")
)

// personPageShownQuery is whether the page of the person $1 names answers anyone but that
// person: the store holds the person, not gone and visible to the reader, and the person holds
// at least one node the reader may see. That second test is made over the ties one by one, not
// over the page's grouped rows (personNodesHeld), so it stops at the first tie the reader may see
// rather than grouping and probing every tie first.
var personPageShownQuery = personNodeTies + `
	select exists (
		select 1 from graph_nodes
		where kind = '` + graphstore.KindPerson + `' and id = $1 and state <> '` + graphstore.StateGone + `'
		  and ` + refs.VisibleRow("graph_nodes", "$2") + `
	) and exists (
		select 1 from (select from_kind, from_id from authored union all select from_kind, from_id from received) tie
		` + tieStoredJoin + `
		where ` + refs.VisibleNode("tie.from_kind", "tie.from_id", "$2") + `
		  and ` + personNodeNotGone + `
	)`

// personNodesQuery pages the nodes one person holds that the reader may see (personNodesHeld),
// $3 and $4 being the page, and $5 the projects a /api/v2 read keeps, empty for every project (GET
// /api/v1 binds it empty): a comment's project is its issue's or its document's, and a node of the
// store alone is in the project its row holds (graph_nodes.project_key).
//
// The items arm resolves each held node into the row a reader opens. A node of a kind this build
// cannot open is skipped rather than refused, exactly as refs.resolveNodes skips an end a newer
// build wrote: today the page opens comments, the lenses, findings, risks and constraints, and the
// runs of the command bar; a kind joins here when this build learns to open it, its predicate
// already bound by the arm above. A lens, a finding, a risk or a constraint is a row of
// the store alone: its title is its text (refs.StandingTextSQL), its time its row's made_at, and it
// opens the page of the issue it stands under (refs.StandingIssueSQL), so one that stands under no
// issue - a constraint of the lens catalogue - is skipped as a comment with no place is. A run of
// the command bar (an interaction) is a row of the store alone too, listed to the credential that
// asked it and to no other by its kind's whole-credential predicate, which the arm above binds, so
// a person's cookie lists none of what their personal token asked: its title is its words
// (graphstore.AttributeWords), its time its row's made_at, and it opens nothing, since a run stands
// under no issue and the dashboard has no page of one.
//
// The issue a lens, a finding, a risk or a constraint stands under is read once a row, behind
// `offset 0`, which keeps Postgres from copying the walk into both the test and the address that
// read it. Its text is read after the page is cut, for the rows on the page alone: such a row
// carries no text into the page, and its own graph_nodes row, by the kind the store keys it by,
// is read again for the rows the limit kept.
//
// Each comment row carries its comment's marks, as every read of a post does: edited_at where its
// author edited it, and deleted_at and deleted_by where its author deleted it; a row of every
// other kind carries none. A deleted comment keeps its row, and its text is the empty body the
// delete left. An edit or a delete of a comment delivers from the comment's own node (the
// outbox's deliveredItem), so the delivered_to tuples it writes fold into the comment's one row
// in related, and no correction is a row of its own.
var personNodesQuery = personNodesHeld + `, items as (
		select h.from_kind as kind, c.id::text as id, h.relations, c.body as text, c.created_at, h.stored_state, h.stored_visibility,
		       case
		         when i.key is not null then '/issues/' || i.key || '/comments/' || c.id::text
		         else '/projects/' || a.project_key || '/documents/' || a.slug || '?comment=' || c.id::text
		       end as href,
		       h.from_kind as stored_kind, c.edited_at, c.deleted_at, c.deleted_by,
		       coalesce(i.project_key, a.project_key) as project
		from held h
		join comments c on h.from_kind = '` + graphstore.KindComment + `' and h.from_id = c.id::text
		left join issues i on i.key = c.issue_key
		left join artifacts a on a.id = c.artifact_id
		where (i.key is not null or a.id is not null)
		union all
		select standing.kind, standing.id, standing.relations, null::text, standing.made_at, standing.stored_state,
		       standing.stored_visibility, '/issues/' || standing.issue_key, standing.stored_kind,
		       null::timestamptz, null::timestamptz, null::jsonb, standing.project
		from (
			select ` + graphstore.AddressKindSQL("h.from_kind", "h.from_id") + ` as kind, h.from_id as id, h.relations,
			       n.made_at, h.stored_state, h.stored_visibility, ` + refs.StandingIssueSQL("n.kind", "n.id") + ` as issue_key,
			       h.from_kind as stored_kind, n.project_key as project
			from held h
			join graph_nodes n on n.kind = h.from_kind and n.id = h.from_id
			where ` + graphstore.AddressKindSQL("h.from_kind", "h.from_id") + ` in (` + store.QuoteLiterals(refs.StandingKinds()) + `)
			offset 0
		) standing
		where standing.issue_key is not null
		union all
		select h.from_kind, h.from_id, h.relations, coalesce(n.attributes->>'` + graphstore.AttributeWords + `', ''), n.made_at,
		       h.stored_state, h.stored_visibility, '', h.from_kind, null::timestamptz, null::timestamptz, null::jsonb, n.project_key
		from held h
		join graph_nodes n on n.kind = h.from_kind and n.id = h.from_id
		where h.from_kind = '` + graphstore.KindInteraction + `'
	)
	select page.total, page.kind, page.id, page.relations, coalesce(page.text, ` + refs.StandingTextSQL("n", "$2") + `, ''),
	       page.created_at, page.href, page.stored_state, page.stored_visibility, page.edited_at, page.deleted_at, page.deleted_by
	from (
		select count(*) over () as total, kind, id, relations, text, created_at, href, stored_state, stored_visibility, stored_kind,
		       edited_at, deleted_at, deleted_by
		from items
		where cardinality($5::text[]) = 0 or project = any($5::text[])
		order by created_at desc, kind, id desc
		limit $3 offset $4
	) page
	left join graph_nodes n on page.text is null and n.kind = page.stored_kind and n.id = page.id
	order by page.created_at desc, page.kind, page.id desc`

// listPersonNodes answers GET /api/v1/people/{login}/nodes: what one person wrote and what
// reached them, newest first, as readPersonNodes reads it for both versions.
//
// It is a named read of the graph and no traversal: the route takes the person and a page, and
// takes no kind, no filter and no edge to walk, so no caller chooses what the store is asked.
// The whole route belongs to people - its declaration states model.ScopePerson, and gateRouteScopes
// refuses a credential the deployment configured with 403 OAUTH_SCOPE_REQUIRED before this
// handler runs - and every row it answers passes the visibility predicate of its own kind.
//
// The page answers 200 only where the person holds at least one node the reader may see, through
// each node's own kind's predicate, or where the reader is that person (personPageShownQuery).
// Any other login answers 404, with the body an address nobody holds answers, byte for byte: the
// read says nothing about whether that person exists, has signed in or wrote anything, and a
// person whose only node is reserved for their author has no page anybody else can open. The
// caller's own login is the one exception, answered 200 with what they may see, none at all
// where they hold nothing: a person who has written nothing and been reached by nothing opens
// their own page from the signed-in login, and telling them they are who they signed in as tells
// them nothing new.
//
// Each row's predicate is bound at the credential the request itself proved, not at the person
// actingPerson reads it as: a kind that compares the whole credential - a run of the command bar -
// is listed to the credential that wrote it and to no other, so a person's cookie lists none of
// what their personal token asked and their token none of what the cookie asked, while every other
// kind compares the author a credential proved (graphstore.AuthorIsSQL) and lists the same for both.
// The caller is the one gateRouteScopes resolved for
// the route's scope and handed on the request's context, which optionalActor and actingPerson
// both read, so it is resolved once.
//
// The decision and the list run in one read-only transaction at repeatable read, as
// schemanodes.Read's reads do, so the list reads the snapshot the decision read: a write that
// commits between the two - one that moves the person's only visible node gone, or reserves it
// for its author - is read by neither, and the reader is answered the page as it stood when the
// route decided, never 200 with no rows for a person the route decided holds a node they may see.
func (s *server) listPersonNodes(w http.ResponseWriter, r *http.Request) {
	credential, _, err := s.optionalActor(r)
	if err != nil {
		s.writeAuthenticationError(w, r, err)
		return
	}
	caller, ok := s.actingPerson(w, r)
	if !ok {
		return
	}
	limit, offset, err := parseMyAnswersPage(r)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	read, shown, err := s.readPersonNodes(r.Context(), caller, credential, r.PathValue("login"), nil, limit, offset)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if !shown {
		writeError(w, r, apicode.NotFound, "not found")
		return
	}
	WriteJSON(w, http.StatusOK, read)
}

// readPersonNodes is the page of the person rawLogin names as caller may read it, keeping the
// rows of projects alone where it names any, as listPersonNodes describes it: each row's predicate
// bound at credential, the credential the request itself proved. shown is false for a page the
// caller may not open, which reads no row: GET /api/v1/people/{login}/nodes answers it 404
// NOT_FOUND, and GET /api/v2/nodes, whose person is a filter, the empty page a filter value that
// names nothing answers.
func (s *server) readPersonNodes(ctx context.Context, caller, credential model.Actor, rawLogin string, projects []string, limit, offset int) (personNodes, bool, error) {
	login := model.CanonicalLogin(rawLogin)
	if projects == nil {
		projects = []string{}
	}
	// The acting credential is marshalled once and bound by both reads: it is one value for
	// the request, and the two statements name the same reader.
	seen := refs.VisibilityArg(credential)
	tx, err := s.deps.Store.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return personNodes{}, false, err
	}
	// The transaction reads only, so its end is a rollback whatever happened.
	defer tx.Rollback(ctx)
	response := personNodes{Person: login, Rows: []personNode{}, Limit: limit, Offset: offset}
	var shown bool
	if err := tx.QueryRow(ctx, personPageShownQuery, login, seen).Scan(&shown); err != nil {
		return personNodes{}, false, err
	}
	if !shown {
		// caller.ID is the acting person's canonical login (actingPerson), the form login takes
		// above, so a login spelled in another case is still the reader's own.
		return response, login == caller.ID, nil
	}
	// The test seam: a case commits a write here, between the decision and the list (server
	// betweenPersonPageReads). Nothing but a test sets it.
	if s.betweenPersonPageReads != nil {
		s.betweenPersonPageReads()
	}
	rows, err := tx.Query(ctx, personNodesQuery, login, seen, limit, offset, projects)
	if err != nil {
		return personNodes{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var row personNode
		var body string
		var stored refs.StoredNode
		var editedAt, deletedAt *time.Time
		var deletedBy []byte
		if err := rows.Scan(&response.Total, &row.Kind, &row.ID, &row.Relations, &body, &row.CreatedAt, &row.Href,
			&stored.State, &stored.Visibility, &editedAt, &deletedAt, &deletedBy); err != nil {
			return personNodes{}, false, err
		}
		row.State, row.Visibility = refs.StoredStateAndVisibility(stored)
		row.Title = refs.FirstLineWithin(body, s.deps.Origins, personNodeTitleRunes)
		row.CreatedAt = row.CreatedAt.UTC()
		if editedAt != nil {
			edited := editedAt.UTC()
			row.EditedAt = &edited
		}
		if row.DeletedAt, row.DeletedBy, err = model.DeletedPostMark(deletedAt, deletedBy); err != nil {
			return personNodes{}, false, err
		}
		response.Rows = append(response.Rows, row)
	}
	return response, true, rows.Err()
}

// personNodesV2Query is GET /api/v2/nodes's query: the page, the person whose nodes it lists,
// required, and the projects whose rows it keeps, repeatable, none keeping every project's (R1.3).
type personNodesV2Query struct {
	pageQuery
	// Person is the login of the person whose nodes the list holds: the nodes they wrote and
	// the nodes delivered to a session of theirs. It is required.
	Person *string `query:"person"`
	// Project keeps the nodes of these projects; none is every project.
	Project []string `query:"project"`
}

// listPersonNodesV2 answers GET /api/v2/nodes: the page GET /api/v1/people/{login}/nodes reads
// (readPersonNodes), of the person the person filter names, in the envelope, kept to the projects
// the query names. A person whose page the caller may not open, a login nobody holds among them,
// names no node the caller may see, so the list is empty, as GET /api/v2/issues answers a project
// or a ref that names nothing.
func (s *server) listPersonNodesV2(w http.ResponseWriter, r *http.Request) {
	credential, _, err := s.optionalActor(r)
	if err != nil {
		s.writeAuthenticationError(w, r, err)
		return
	}
	caller, ok := s.actingPerson(w, r)
	if !ok {
		return
	}
	query := v2Query[personNodesV2Query](r)
	if query.Person == nil || strings.TrimSpace(*query.Person) == "" {
		writeError(w, r, apicode.InvalidQuery, "person is required: the login of the person whose nodes this lists")
		return
	}
	projects := []string{}
	for _, value := range query.Project {
		project := strings.TrimSpace(value)
		if !projectKeyPattern.MatchString(project) {
			writeError(w, r, apicode.InvalidProject, projectKeyProblem("project", project))
			return
		}
		if !slices.Contains(projects, project) {
			projects = append(projects, project)
		}
	}
	read, _, err := s.readPersonNodes(r.Context(), caller, credential, *query.Person, projects, query.Limit, query.Offset)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	WriteJSON(w, http.StatusOK, newPage(read.Rows, read.Total, query.pageQuery))
}

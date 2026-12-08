package asof

import "strings"

// shadow is the definition of one table at a cut. Definition gives a statement that answers
// every column of Table, by name and type, as the table stood at the cut whose timestamptz
// literal it is given. Inside a definition every base table has its schema (public.events), so
// no shadow reads another shadow of the same WITH list by its name.
type shadow struct {
	Table      string
	Definition func(cut string) string
}

// shadows are the shadowed tables, in the order Shadows writes them. Each one is the plan's
// decision 2 for its table. No definition reads another shadow: each reads public.<table>, and
// what it needs of another table at the cut it reads from public.events itself. It is an array,
// so that Bind marks the tables a statement names in an array of its length, with no allocation.
var shadows = [...]shadow{
	// An event exists at the cut when the transaction that wrote it began at or before the cut:
	// created_at is that transaction's start. The index events_created_at (created_at, id) holds
	// the events at the cut in its first key. The outbox columns stay as the row holds them
	// now. No cut read uses refused_destinations. Session answers requires published_at at or
	// before the cut to count a topic in published_destinations.
	{Table: "events", Definition: createdByTheCut("events")},
	{Table: "issues", Definition: issuesShadow},
	{Table: "issue_links", Definition: issueLinksShadow},
	{Table: "issue_external_links", Definition: issueExternalLinksShadow},
	{Table: "issue_components", Definition: issueComponentsShadow},
	{Table: "priority_tuples", Definition: priorityTuplesShadow},
	{Table: "projects", Definition: projectsShadow},
	{Table: "project_rank_orders", Definition: projectRankOrdersShadow},
	{Table: "asks", Definition: asksShadow},
	{Table: "ask_followers", Definition: askFollowersShadow},
	{Table: "comments", Definition: commentsShadow},
	{Table: "messages", Definition: messagesShadow},
	{Table: "comment_deliveries", Definition: commentDeliveriesShadow},
	{Table: "message_deliveries", Definition: messageDeliveriesShadow},
	{Table: "artifacts", Definition: artifactsShadow},
	{Table: "artifact_retirements", Definition: artifactRetirementsShadow},
	{Table: "artifact_versions", Definition: createdByTheCut("artifact_versions")},
	{Table: "artifact_reviews", Definition: createdByTheCut("artifact_reviews")},
	{Table: "check_results", Definition: createdByTheCut("check_results")},
	{Table: "check_result_retractions", Definition: createdByTheCut("check_result_retractions")},
	{Table: "graph_tuples", Definition: graphTuplesShadow},
}

// ShadowedTables are the names of the shadowed tables, in the order Shadows writes them.
func ShadowedTables() []string {
	tables := make([]string, len(shadows))
	for index := range shadows {
		tables[index] = shadows[index].Table
	}
	return tables
}

// createdByTheCut is the shadow of an append-only table: each row whose insert began at or before
// the cut, as the row stands. created_at is the inserting transaction's now(), the clock events
// keep. Every column of the table is the row's own, so a column added later is answered with no
// change here. These writers change such a row after its insert, and the row as it stands is
// right at the cut too:
//   - artifact_reviews.event_seq: the transaction of the review's insert writes it (docs.QueueReview).
//   - artifact_reviews.carries_version: the back-fill 20261130181734 writes it, with no event, into
//     a review written before migration 20261130181700, which left it null. Every later review
//     holds it from its insert, which names it (docs.QueueReview) or, an insert of the release
//     before, which names none, takes it from that migration's insert trigger. Each writes the
//     version the review's carry followed, or nothing, and a carry was a carry from its insert,
//     so the row as it stands is right at every cut.
//   - artifact_versions.accepted_from: the transaction that inserts the version writes it, the
//     accept of a suggestion (api/comment_actions.go).
//   - artifact_versions.summary and renamed_by_delete: the delete of a comment renames the version
//     that its accepted suggestion named (renameAcceptedVersion, api/comment_delete.go). A post
//     deleted after the cut reads at the cut as deleted, with no part of its body (decision 14),
//     so the version reads renamed at the cut too, as the present read gives it.
//
// One writer changes a row with no record of when. The boot fill (docs.FillReviewContentHashes)
// writes artifact_reviews.content_sha256, and its source backfill, into a review written before
// reviews held them, appends no event, and no record gives the time it ran. So a review the fill
// pinned reads here with its pin at every cut, though it may have held none then. The shadow
// still gives the row as it stands, and a past-time answer leaves out the hash and the source of
// a review whose source is backfill and names both absent (reason E, the api package's
// approvalAtTheCut). The insert's own trigger writes every other pin, which the review held from
// its insert.
func createdByTheCut(table string) func(cut string) string {
	return func(cut string) string {
		return "select * from public." + table + " where created_at <= " + cut
	}
}

// graphTuplesShadow is the shadow of graph_tuples: no row, at every cut, since a read at a cut
// takes no fact off a tuple. It takes each ask's answer state off the asks shadow, which names no
// ask node (asksShadow's node_kind, which says why the tuples cannot give that state), so a
// statement that reads an ask's node behind its row's node_kind reads no tuple at a cut; and no
// other read at a cut reads the store. With no row here, that holds of every statement that names
// graph_tuples at a cut, a later one that reads a tuple included: it reads no tuple, never the
// present store. A statement that names public.graph_tuples reads the present store outside the
// shadows, which the relation inventory test of the shadows refuses, since neither
// MachineryTables nor CutReadTables lists the table.
func graphTuplesShadow(string) string {
	return "select * from public.graph_tuples where false"
}

// sqlList is values as a SQL list of string literals, such as ('a', 'b'). Each value is a
// constant of this package, never the text of a request.
func sqlList(values []string) string {
	quoted := make([]string, len(values))
	for index, value := range values {
		quoted[index] = "'" + strings.ReplaceAll(value, "'", "''") + "'"
	}
	return "(" + strings.Join(quoted, ", ") + ")"
}

// jsonArray is the JSON value expr when it is an array, else an empty array: a payload of an
// older shape that lacks the key, or holds null, reads as no element.
func jsonArray(expr string) string {
	return "(case jsonb_typeof(" + expr + ") when 'array' then " + expr + " else '[]'::jsonb end)"
}

// textArray is the JSON array expr holds as text[], '{}' when it holds none.
func textArray(expr string) string {
	return "array(select jsonb_array_elements_text(" + jsonArray(expr) + "))"
}

// jsonValue is the JSON value expr as SQL null when the key is absent or holds JSON null, which
// is what the column holds for a field the writer stored as null.
func jsonValue(expr string) string {
	return "nullif(" + expr + ", 'null'::jsonb)"
}

// ownedBy is true of an event row whose owner is the issue or the document that owns row: an
// event of a comment names its owner as the comment does (one of issue_key and artifact_id,
// events_one_owner). It lets a per-row read of a comment's events that no index of events keys by
// the comment take the owner's index: its delivery receipts, which name the comment as
// comment_id. A read of an ask's, a comment's or a message's own events reads them by the id in
// their payload alone, through the partial index of its types (events_ask_state,
// events_comment_state, events_message_state, events_ask_follower): the id is the item's, and
// with the owner beside it the planner reads every event of the owner to intersect them with the
// few events of the item.
func ownedBy(event, row string) string {
	return "(" + event + ".issue_key = " + row + ".issue_key or " + event + ".artifact_id = " + row + ".artifact_id)"
}

// postHistoryMigration is INFRA-1523's migration 20261110224508. From the time schema_migrations
// records for it, every edit and delete of a comment or a message writes a post_body_history row
// in its own transaction.
const postHistoryMigration = "20261110224508"

// postHistoryBegan is the time post_body_history began, as a SQL expression: the shadows pair a
// post's history rows with its edit and delete events from this time on.
const postHistoryBegan = `(select m.applied_at from public.schema_migrations m where m.version = ` + postHistoryMigration + `)`

// historyEventsCount is the number of the edit and delete events (rewrites, a SQL list) of the
// post whose row the alias post names that began at or after post_body_history began and at or
// before the cut cut (a timestamptz literal or parameter), read from public.events, the log as it
// is now, by the post's id in their payload. It reads the post's state events (states, a SQL list
// that holds rewrites) through postEvents, and tests the type and the times outside it, so only
// the post's own index serves the read. The time post_body_history began is a subquery's value,
// which the planner prices as a range of a fixed share of the log, so a comparison with it beside
// the post's id can read as the cheaper scan through events_created_at, every event between the
// history's start and the cut for each post, as a comparison with the cut can (ownEvents). The
// transaction of each such event wrote one history row, and the rows of a post in edited_at, id
// order are the rows of those events in their order. An edit's transaction begins before it takes
// the post's lock, so a row's edited_at does not pair it with its event: two edits can overlap,
// and the first then writes its row after the second began.
func historyEventsCount(post, states, rewrites, cut string) string {
	return `(select count(*) from (` + postEvents(post+".id", states) + `) r
		where r.type in ` + rewrites + ` and r.created_at >= ` + postHistoryBegan + ` and r.created_at <= ` + cut + `)`
}

// ownEvents is the select of the id, the type, the created_at, the payload and the actor of each
// event of the types that the SQL list types holds whose payload names, under key, the item whose
// id the expression id gives (id for a comment's, a message's or an ask's own events, ask_id for
// the follows of an ask), read from public.events in a subquery that OFFSET 0 keeps its own. A read
// of one item's events by that id whose where clause tests their time, or that orders or limits
// them, reads them through it and does that outside it, so the subquery names nothing but what
// the item's own index serves, keyed by the id, whose predicate the types imply:
// events_comment_state, events_message_state, events_ask_state or events_ask_follower. Where the
// index's predicate also holds created_at is not null (events_ask_state), dated is true and the
// subquery tests created_at > '-infinity', which every event passes: only a comparison of
// created_at in the where clause proves that predicate to the planner (migration
// 20261120004316). Written as created_at is not null, the test of a column that is not null,
// PostgreSQL 18.7 dropped it and read all of events for each ask. The range > '-infinity' is the
// whole log, which is no cheaper read through events_created_at than the item's own index. Two
// other indexes can serve a read that names more:
//   - The edit and delete types alone imply the predicate of events_post_text_changes, the index
//     of every post's text changes in event id order. A read that named them beside the order by
//     id and the limit could be planned on that index in id order, testing each event for the
//     post's id and expecting the limit to stop the scan early; for a post with no edit after the
//     cut, that read walks the whole index. So a read of a post's edits names its state types
//     here and tests the edit and delete types outside (rewriteAfterCut).
//   - events_created_at holds every event by its time. PostgreSQL keeps no statistics of an
//     expression of the payload (commentsShadow), so it takes an item to have hundreds of events,
//     and a comparison of created_at with the cut beside the item's id can read as the cheaper
//     scan through that index, every event on one side of the cut for each item: near the start
//     of the log, where few events are before the cut, a test of the events at the cut, and near
//     its end, where few are after it, a test of the events after it.
//
// The item's own index holds created_at, and a scan of it reads each event's row for its type or
// its payload anyway, so the tests outside the subquery read the rows a test inside it would. An
// order and a limit outside it do not stop that scan early: PostgreSQL pushes neither into a
// subquery it cannot flatten. So a read of the newest event at the cut or the first after it
// (commentsShadow, messagesShadow, asksShadow, anchorsAroundTheCut, AsksWordingUnknownStatement,
// CommentBodiesNotGivenStatement) fetches each of the item's state events, a few for each item,
// and sorts them, where with the tests inside, a scan of the index in id order could stop at the
// first event that passes the test of the cut.
func ownEvents(key, id, types string, dated bool) string {
	proof := ""
	if dated {
		proof = " and e.created_at > '-infinity'"
	}
	return `select e.id, e.type, e.created_at, e.payload, e.actor from public.events e
			where e.payload->>'` + key + `' = ` + id + `::text and e.type in ` + types + proof + `
			offset 0`
}

// postEvents is ownEvents of the comment or the message whose id the expression id gives, by the
// id in their payload, of the types that the SQL list types holds (its state types, or some of
// them), through events_comment_state or events_message_state.
func postEvents(id, types string) string { return ownEvents("id", id, types, false) }

// rewriteAfterCut is the select of the id and the created_at of the first edit or delete event
// (rewrites, a SQL list) after the cut (cut, a timestamptz literal or parameter) of the post whose
// row the alias post names; it answers no row where the post has none. It reads the post's state
// events (states, a SQL list that holds rewrites) through postEvents, and tests the type and the
// time, orders and limits outside it.
func rewriteAfterCut(post, states, rewrites, cut string) string {
	return `select r.id, r.created_at from (` + postEvents(post+".id", states) + `) r
		where r.type in ` + rewrites + ` and r.created_at > ` + cut + `
		order by r.id limit 1`
}

// postBodyAtCut is the body a comment or a message had at the cut, by decision 2's one clock,
// the events'. post is the row's alias and column post_body_history's column that names it;
// newest is the alias of its newest state event at the cut and later the alias of its first
// edit or delete event after the cut (rewriteAfterCut; each with no row when there is none);
// states and rewrites are the post's state types and its edit and delete types (SQL lists). A
// post deleted at any time reads with no body (decision 14), as the present read gives it.
//
//   - No edit or delete after the cut: the row's body.
//   - The first such event began at or after post_body_history did: the body that event
//     replaced, the history row its transaction wrote. The post's edits and deletes at the cut
//     since the history began wrote the rows before it (historyEventsCount), so it is the row
//     after as many rows as those events.
//   - An edit made before that history began (no row holds what it replaced): the body of the
//     newest event at the cut, unless that event cut it at 32,000 UTF-16 units
//     (body_truncated), which the answer names absent (reason T).
func postBodyAtCut(post, column, newest, later, states, rewrites, cut string) string {
	return `case
			when ` + post + `.deleted_at is not null then ''
			when ` + later + `.id is null then ` + post + `.body
			when ` + later + `.created_at >= ` + postHistoryBegan + ` then coalesce((
				select h.body from public.post_body_history h
				where h.` + column + ` = ` + post + `.id
				order by h.edited_at, h.id
				offset ` + historyEventsCount(post, states, rewrites, cut) + ` limit 1), '')
			when coalesce((` + newest + `.payload->>'body_truncated')::boolean, false) then ''
			else coalesce(` + newest + `.payload->>'body', '')
		end`
}

// Shadows is the body of a WITH list that holds one member for each shadowed table that tables
// names, `<table> as not materialized (<definition>)`, in the order of shadows, the cut written in
// each as a timestamptz literal. A name that is not a shadowed table adds no member, so with no
// shadowed table named the body is empty. Bind puts the shadows of the tables a statement names
// in front of it. NOT MATERIALIZED lets PostgreSQL push the statement's own filters into each
// definition, as it does for the table, and drop each column of a definition that the statement
// does not read. It stays so where a statement names a table many times (the issue listing names
// issues in eleven places): a materialized shadow is read once, but for every row of the table
// and with every column, a search vector and a claim included. On a copy of production's event
// log the issues shadow materialized made each statement measured slower: the issue listing 6.7 s
// against 8.5 s, the issue read's row 0.15 s against 7.5 s, an issue's asks 0.4 s against 11 s.
func Shadows(cut Cut, tables ...string) string {
	var named [len(shadows)]bool
	for _, table := range tables {
		if index := shadowNamed(table, true); index >= 0 {
			named[index] = true
		}
	}
	return shadowList(cut, &named)
}

// shadowList is the body of a WITH list that holds the shadow of each table that named marks, by
// its place in shadows.
func shadowList(cut Cut, named *[len(shadows)]bool) string {
	literal := cut.Literal()
	var list strings.Builder
	for index := range shadows {
		if !named[index] {
			continue
		}
		if list.Len() > 0 {
			list.WriteString(",\n")
		}
		list.WriteString(shadows[index].Table)
		list.WriteString(" as not materialized (")
		list.WriteString(shadows[index].Definition(literal))
		list.WriteString(")")
	}
	return list.String()
}

// shadowNamed is the place in shadows of the table that identifier names, or -1 when it names no
// shadowed table. PostgreSQL folds a word that is not quoted to lower case, so such a word names a
// table in any case of its ASCII letters. A quoted identifier names a table only in the table's
// own case.
func shadowNamed(identifier string, quoted bool) int {
	for index := range shadows {
		table := shadows[index].Table
		if quoted && identifier == table || !quoted && equalFoldASCII(identifier, table) {
			return index
		}
	}
	return -1
}

// equalFoldASCII reports whether word is name with any of name's lower-case ASCII letters in
// upper case, which is how PostgreSQL folds a word that is not quoted.
func equalFoldASCII(word, name string) bool {
	if len(word) != len(name) {
		return false
	}
	for index := range len(word) {
		c := word[index]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != name[index] {
			return false
		}
	}
	return true
}

// MachineryTables are the tables that a past-time read reads as they are now, each with its
// reason. Such a table holds no Dispatch content. It holds only the state of Dispatch's own
// machinery, which decides how a read runs. The relation inventory test of the shadows admits
// these tables with no shadow.
var MachineryTables = map[string]string{
	"embeddings_project_key_backfill": "It records how far the fill of embeddings.project_key went. " +
		"That progress selects the statement of a meaning search, at the present and at a cut " +
		"(api/search.go, meaningStatementFor and meaningStatementAtACut). " +
		"It holds no Dispatch content.",
	"search_text_versions_fill": "It holds the cursor of the keyword table's fill, the time the fill reached and the token its pass's marks carry. " +
		"That reach decides whether a search at a cut is answered or refused (store.TextVersionsAt), " +
		"and that token which marks the keyword relation counts (store.TextVersions.SQL). " +
		"It holds no Dispatch content.",
}

// CutReadTables are the tables that a past-time read reads with no shadow, under a predicate of
// its own that holds the read to the cut. Each value is that predicate. The relation inventory
// test of the shadows admits these tables with no shadow; each read of one of them at a cut
// must apply its predicate.
var CutReadTables = map[string]string{
	"ask_block_texts": "Only the texts of the parts that a meaning hit covers, of an ask whose text did not change after the cut.",
	"ask_blocks": "Only the node and the id of the part that a reply names, which the reply's own row names: " +
		"an answer leaves out the part ids of every ask (reason P, api's leaveOutAskParts), " +
		"and the text of each part that a reply names, and whether it is removed.",
	"comment_block_texts": "Only the texts of the blocks that a meaning hit covers, of a comment whose text did not change after the cut.",
	"comment_blocks": "Only the node and the id of the block that a reply names, which the reply's own row names, " +
		"and the blocks of a comment deleted at any time, whose blocks read removed with no text as the comment reads deleted at the cut: " +
		"the block index rewrites a comment's blocks with no event, so an answer leaves out the text of every other block that a reply names, and whether it is removed.",
	"comment_mentions": "Only the mentions of a comment that the comments shadow gives at the cut: " +
		"the transaction that creates a comment writes its mentions, and no write changes them after it.",
	"message_blocks": "Only the node and the id of the block that a reply names, which the reply's own row names, " +
		"and the blocks of a message deleted at any time, whose blocks read removed with no text as the message reads deleted at the cut: " +
		"the block index rewrites a message's blocks with no event, so an answer leaves out the text of every other block that a reply names, and whether it is removed.",
	"message_send_request_keys": "Only the key of a message that the messages shadow gives at the cut, joined to it by the message's id: " +
		"the transaction that stores a direct Send writes its key, and no write changes or deletes it after it.",
	"document_blocks": "Only the nodes of a document whose newest version at the cut is its present newest version: " +
		"a search at a cut leaves out the href of an ask hit whose typed block is in a document that changed after the cut.",
	"document_block_texts": "Only the rows of the document's version at the cut, " +
		"for a version that document_indexed_versions holds.",
	"document_indexed_versions": "Only the rows of the document's version at the cut.",
	"document_search":           "Only the documents whose newest version at the cut is their present newest version.",
	"embeddings": "Only the windows of items that did not change after the cut, " +
		"embedded at or before the cut.",
	"graph_nodes": "Only a node's visibility, through the predicate refs.VisibleKind and refs.VisibleEnd bind: " +
		"which nodes the acting person may see is read as it stands now, so an answer at a cut gives no node " +
		"that person may not see today. The node and tuple store keeps no history of a node's visibility.",
	"post_body_history": "Only the body that the first comment.edited, comment.deleted, message.edited or message.deleted event " +
		"of the post after the cut replaced, for an event at or after the time schema_migrations records for 20261110224508: " +
		"the row of the post, in edited_at and id order, after as many rows as the post has such events at the cut at or after that time. " +
		"In the history read of one post, only the rows that the post's edit and delete events at the cut wrote: " +
		"the first rows in edited_at and id order, as many as the post has such events at or after that time " +
		"(CommentHistoryRowsAtCut, MessageHistoryRowsAtCut).",
	"search_text_versions": "Only the version of each item that held at the cut, which store.TextVersionsAt gives only for a cut " +
		"the keyword table's fill has reached: through store.TextVersions.SQL(), or, in a meaning arm at a cut, " +
		"as the version of the highest event_seq of those that started at or before the cut, the same version " +
		"(api's searchAsOfVersionThen).",
	"search_text_versions_spec": "Only through store.TextVersions.SQL(), for the rows of search_text_versions it names.",
}

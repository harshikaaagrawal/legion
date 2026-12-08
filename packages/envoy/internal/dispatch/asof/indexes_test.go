package asof_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// The reads at a cut each have an index of their own on events (decision 15 of the plan, each
// measured on a copy of production's event log): the issue listing reads each
// issue's newest state through events_issue_state, its claim through events_issue_claim and when
// it last changed through events_issue_activity; the asks read each ask's newest state through
// events_ask_state and its follows through events_ask_follower; the comments and the messages
// read their own events through events_comment_state and events_message_state; the documents read
// their renames through events_artifact_renamed, and the role of one retired after the cut and
// its retirement at the cut from its owner's events, by the owner's key; the projects and their
// delivery-rank settings (project_rank_orders) read their settings through events_project_setting.
// An issue's children and the issues it blocks take their candidates at the cut through
// events_issue_parent and events_issue_blocked_by (asof.IssuesNamingParent,
// asof.IssuesNamingBlocker). The bound of an event log's page reads the ids at the cut through
// events_created_at. A partial index applies only when the planner can prove that the read's
// condition implies the index's predicate. If a shadow's type list or expression drifts from its
// index, the shadow still answers right, but reads each event of each issue or ask again. On the
// copy, the issue listing took 1,215 ms without events_issue_state and 33 ms with it, and an
// issue's asks with their threads 19 s without events_comment_state. A bound written as `order by
// id desc limit 1` reads each event after the cut. The plan of each read, bound to a cut amid the
// seeded events, is what this test holds.
func TestTheShadowsUseTheirIndexes(t *testing.T) {
	w := newWorld(t)
	seedIndexedReads(t, w)
	cut := mustCut(t, "2026-11-01T01:40:00Z")
	keys := explaintest.NewIndexKeys(w.database.Pool)

	for _, read := range []struct {
		name, statement string
		arguments       []any
		// index is the index the read must search. explaintest.AnyIndex names none: it holds each
		// index scan of the read to its own index's first key, so a scan of events_pkey under no
		// index condition, which walks the event log from its first event, fails, and the read
		// fails on a sequential scan of events as well.
		index string
		// whole allows a read to scan its index without an index condition. The project settings
		// index holds only three event types, none among the seeded events.
		whole bool
	}{
		{
			// The listing's own filters and order (api/issue_queries.go, issueListFilters and
			// issueListOrder), reduced to the ones this seed decides.
			name: "the issue listing",
			statement: `select i.key, i.status, i.rank from issues i
				where ($1 = '' or i.project_key = $1) and (not $2::boolean or i.closed_at is null)
				order by i.rank asc, i.created_at asc, i.key asc`,
			arguments: []any{"IDX", false},
			index:     "events_issue_state",
		},
		{
			// Every open ask of every project, as the inbox and the open asks read them.
			name:      "the open asks",
			statement: `select a.id, a.issue_key, a.question from asks a where a.state = 'open' order by a.created_at, a.id`,
			index:     "events_ask_state",
		},
		{
			name:      "the claim of each issue",
			statement: `select i.key, i.claimed_by from issues i where ($1 = '' or i.project_key = $1) order by i.key`,
			arguments: []any{"IDX"},
			index:     "events_issue_claim",
		},
		{
			name:      "when each issue last changed",
			statement: `select i.key, i.updated_at from issues i where ($1 = '' or i.project_key = $1) order by i.key`,
			arguments: []any{"IDX"},
			index:     "events_issue_activity",
		},
		{
			name:      "the comments of an issue",
			statement: `select c.id, c.body, c.resolved from comments c where c.issue_key = $1 order by c.created_at`,
			arguments: []any{"IDX-7"},
			index:     "events_comment_state",
		},
		{
			name:      "the messages of an issue",
			statement: `select m.id, m.body, m.edited_at from messages m where m.issue_key = $1 order by m.created_at`,
			arguments: []any{"IDX-7"},
			index:     "events_message_state",
		},
		{
			name:      "the followers of an ask",
			statement: `select f.session_id, f.since from ask_followers f where f.ask_id = md5('ask-7')::uuid`,
			index:     "events_ask_follower",
		},
		{
			name:      "the names of an issue's documents",
			statement: `select a.id, a.name from artifacts a where a.issue_key = $1 order by a.slug`,
			arguments: []any{"IDX-7"},
			index:     "events_artifact_renamed",
		},
		{
			name:      "the default assignee of each project",
			statement: `select p.key, p.default_assignee, p.gated_steps from projects p order by p.key`,
			index:     "events_project_setting",
			whole:     true,
		},
		{
			name:      "the delivery-rank setting of each project",
			statement: `select r.project_key, r.rank_order from project_rank_orders r order by r.project_key`,
			index:     "events_project_setting",
			whole:     true,
		},
		{
			name:      "the bound of an event log's page",
			statement: asof.NewestEventIDStatement,
			index:     "events_created_at",
		},
		{
			// Which asks hold a wording no record gives at the cut (api's askFieldsAtTheCut):
			// each ask's events through the index of its types.
			name:      "the asks whose wording no record gives, read alone",
			statement: asof.AsksWordingUnknownStatement,
			arguments: []any{[]string{"ask-7"}, cut.Time()},
			index:     "events_ask_state",
		},
		{
			// Which comments' anchors no record dates at the cut (api's commentsAtTheCut).
			name:      "the comment anchors orphaned with no event",
			statement: asof.CommentAnchorsOrphanedNotGivenStatement,
			arguments: []any{[]string{"00000000-0000-4000-8000-000000000007"}, cut.Time()},
			index:     "events_comment_state",
		},
		{
			// Which comments' and asks' anchors name at the cut no block that the record after it
			// names (api's commentsAtTheCut and askFieldsAtTheCut): each item's events through
			// the index of its own types.
			name:      "the comment anchor blocks pinned with no event",
			statement: asof.CommentAnchorBlocksNotGivenStatement,
			arguments: []any{[]string{"00000000-0000-4000-8000-000000000007"}, cut.Time()},
			index:     "events_comment_state",
		},
		{
			name:      "the ask anchor blocks pinned with no event",
			statement: asof.AskAnchorBlocksNotGivenStatement,
			arguments: []any{[]string{"00000000-0000-4000-8000-000000000007"}, cut.Time()},
			index:     "events_ask_state",
		},
		{
			// The candidates of an issue's children at the cut (api's issueChildrenStatementAtCut
			// and issueProgressLateralAtCut): the issues whose whole-issue events name the
			// parent, before the shadow builds their state.
			name:      "the children of an issue",
			statement: `select c.key from issues c where c.parent_key = $1 and c.key in (` + asof.IssuesNamingParent("$1") + `)`,
			arguments: []any{"IDX-1"},
			index:     "events_issue_parent",
		},
		{
			// The candidates of the issues an issue blocks at the cut (api's
			// issueBlocksStatementAtCut): the issues whose whole-issue events name the target in
			// blocked_by, before the shadow builds their state.
			name:      "the issues an issue blocks",
			statement: `select l.issue_key from issue_links l where l.target_key = $1 and l.kind = 'blocked_by' and l.issue_key in (` + asof.IssuesNamingBlocker("$1") + `)`,
			arguments: []any{"IDX-6"},
			index:     "events_issue_blocked_by",
		},
		{
			// The role at the cut of a document retired after it: the first document.retired event
			// its owner holds for it. An issue's document's is read through an index of the issue's
			// events the planner costs lowest (events_issue_key_seq_key, or events_issue_activity,
			// whose predicate the type implies), so the case names none.
			name:      "the role of an issue's document retired after the cut",
			statement: `select a.id, a.role from artifacts a where a.issue_key = $1`,
			arguments: []any{"IDX-10"},
			index:     explaintest.AnyIndex,
		},
		{
			// A project document's is read through events_artifact_id_seq_key.
			name:      "the role of a project document retired after the cut",
			statement: `select a.id, a.role from artifacts a where a.id = md5('handbook-1')::uuid`,
			index:     explaintest.AnyIndex,
		},
	} {
		t.Run(read.name, func(t *testing.T) {
			bound, err := asof.Bind(read.statement, cut)
			if err != nil {
				t.Fatalf("Bind(%q): %v", read.statement, err)
			}
			plan := planWithoutSequentialScans(t, w, bound, read.arguments...)
			rule := explaintest.CondRequired
			if read.whole {
				rule = explaintest.CondOptional
			}
			keys.RequireIndexKeyed(t, plan, read.index, read.name+" at a cut", rule)
			if read.index == explaintest.AnyIndex && explaintest.SeqScansRelation(t, plan, "events") {
				t.Errorf("%s at a cut scans events whole:\n%s", read.name, plan)
			}
		})
	}

	// The retirement at the cut of a document retired before the cut and again after it: the
	// shadow answers the first retirement's time and version mark, which it reads from that
	// retirement's document.retired event, and that read runs, keyed by the document's owner: an
	// issue's document's events by issue_key, a project document's by artifact_id.
	eventIndexes := indexesOf(t, w, "events")
	for _, retired := range []struct {
		name, document string
		// first is the first retirement's time, and owner the first key column of the events
		// index the read probes.
		first time.Time
		owner string
	}{
		{"an issue's document", "notes-20", when(t, "2026-11-01T00:40:01Z"), "issue_key"},
		{"a project document", "handbook-2", when(t, "2026-11-01T00:31:01Z"), "artifact_id"},
	} {
		name := "the retirement at the cut of " + retired.name + " retired again after it"
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			statement := `select r.last_retired_at, coalesce(r.versions_through::text, 'null') from artifact_retirements r where r.artifact_id = md5($1)::uuid`
			bound, err := asof.Bind(statement, cut)
			if err != nil {
				t.Fatalf("Bind(%q): %v", statement, err)
			}
			var last time.Time
			var mark string
			if err := w.database.Pool.QueryRow(ctx, bound, retired.document).Scan(&last, &mark); err != nil {
				t.Fatalf("read %s at the cut: %v", name, err)
			}
			if !last.Equal(retired.first) || mark != "1" {
				t.Errorf("%s answers last_retired_at %v and versions_through %s, want the first retirement's, %v and 1", name, last, mark, retired.first)
			}
			plan, text := explaintest.AnalyzedPlan(t, ctx, w.database.Pool, bound, retired.document)
			keys.RequireIndexKeyed(t, plan, explaintest.AnyIndex, name, explaintest.CondRequired)
			if _, probed := ownerEventsRead(t, keys, eventIndexes, plan, retired.owner); !probed {
				t.Errorf("%s runs no probe of an index of events keyed by %s:\n%s", name, retired.owner, text)
			}
		})
	}

	// The role at the cut of a document retired after it, whose owner holds 500 events after the
	// retirement (seedLongHistory): the role read takes the owner's first document.retired event
	// by seq, and stops there, so it reads at most roleReadBound rows of the owner's events: the
	// owner's first event and the retirement, and none of the 500 after it.
	for _, long := range []struct{ name, document, owner string }{
		{"an issue's document", "long-notes", "issue_key"},
		{"a project document", "long-handbook", "artifact_id"},
	} {
		name := "the role at the cut of " + long.name + " whose owner holds 500 events after its retirement"
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			statement := `select coalesce(a.role, 'null') from artifacts a where a.id = md5($1)::uuid`
			bound, err := asof.Bind(statement, cut)
			if err != nil {
				t.Fatalf("Bind(%q): %v", statement, err)
			}
			var role string
			if err := w.database.Pool.QueryRow(ctx, bound, long.document).Scan(&role); err != nil {
				t.Fatalf("read %s: %v", name, err)
			}
			if role != "plan" {
				t.Errorf("%s answers %s, want plan, the role its retirement recorded", name, role)
			}
			plan, text := explaintest.AnalyzedPlan(t, ctx, w.database.Pool, bound, long.document)
			keys.RequireIndexKeyed(t, plan, explaintest.AnyIndex, name, explaintest.CondRequired)
			read, probed := ownerEventsRead(t, keys, eventIndexes, plan, long.owner)
			switch {
			case !probed:
				t.Errorf("%s runs no probe of an index of events keyed by %s:\n%s", name, long.owner, text)
			case read > roleReadBound:
				t.Errorf("%s reads %v rows of events through indexes keyed by %s, want at most %d: the read stops at the first retirement:\n%s",
					name, read, long.owner, roleReadBound, text)
			default:
				t.Logf("%s reads %v rows of events through indexes keyed by %s, at most %d", name, read, long.owner, roleReadBound)
			}
		})
	}
}

// roleReadBound is the most rows the role read at a cut takes from the owner's events index for a
// document whose owner's first events are a creation and the document's retirement: the creation,
// which its filter removes, and the retirement, where it stops. A read whose order and limit stand
// above the owner's arms reads every keyed event of the owner instead.
const roleReadBound = 2

// ownerEventsRead is how many rows plan, an analyzed plan, read through its executed scans of an
// index of events (eventIndexes) keyed by owner: the rows they answered and the rows their filter
// removed, over every loop; probed is whether such a scan ran.
func ownerEventsRead(t *testing.T, keys *explaintest.IndexKeys, eventIndexes map[string]bool, plan json.RawMessage, owner string) (read float64, probed bool) {
	t.Helper()
	for _, node := range explaintest.Nodes(t, plan) {
		if node.Loops > 0 && eventIndexes[node.Index] && keys.FirstKey(t, node.Index) == owner &&
			explaintest.CondNamesFirstKey(node.IndexCond, owner) {
			probed = true
			read += (node.Rows + node.RowsRemovedByFilter) * node.Loops
		}
	}
	return read, probed
}

// Each read of one item's events by the item's id goes through the item's own index, keyed by
// that id: a comment's through events_comment_state, a message's through events_message_state, an
// ask's state, its edits, its answers, its opening event and its history through events_ask_state
// and its follows through events_ask_follower. Every scan of events in a plan is such a read; a
// statement that reads several items' events (an ask's followers, which reads its thread's
// comments) names the index of each. Other indexes of events can serve such a read, and each
// reads far more of the log than the item's events:
//   - events_post_text_changes (20261121160853) holds the text changes of every post, keyed by
//     event id alone. A read of a post's first edit after the cut, in id order and limited to one
//     row, can take that index in id order and filter each event by the post's id, expecting the
//     limit to stop the walk early; for a post with no edit after the cut it walks the whole
//     index and fetches each event.
//   - events_created_at holds every event by its time. PostgreSQL keeps no statistics of
//     payload->>'id' or payload->>'ask_id', so it takes an item to have hundreds of events, and a
//     comparison of created_at beside the item's id can read as the cheaper scan through that
//     index: with the cut near the start of the log, where few events are before it, or near its
//     end, where few are after it, and with the time post_body_history began, a subquery's value,
//     which it prices as a fixed share of the log. That scan reads every event of the range for
//     each item.
//   - events_ask_answered_by_user holds every person's answers by the person and their time, and
//     events_person_words_with_declines every person's answers, declines and posts by their time.
//     A read of an ask's answers with a comparison of created_at beside the ask's id can read
//     through one of them every answer on one side of the cut.
//
// Each read is bound to a cut where it names a shadowed table, and planned at six cuts: four near
// the start of the seeded events, where 1, 5, 43 and 162 of them are at or before the cut, one
// amid them, and one near their end, where 36 of them are after the cut. Each runs on the
// statistics of a log of production's size (postEditStatistics).
func TestAReadOfOneItemsEventsGoesThroughItsOwnIndex(t *testing.T) {
	w := newWorld(t)
	seedIndexedReads(t, w)
	for _, statement := range postEditStatistics {
		w.exec(statement)
	}
	keys := explaintest.NewIndexKeys(w.database.Pool)
	const post = "00000000-0000-4000-8000-000000000007"
	const otherAsk = "00000000-0000-4000-8000-000000000008"

	for _, at := range []string{
		"2026-11-01T00:00:31Z", "2026-11-01T00:00:35Z", "2026-11-01T00:01:10Z",
		"2026-11-01T00:03:00Z", "2026-11-01T01:40:00Z", "2026-11-01T03:20:00Z",
	} {
		cut := mustCut(t, at)
		// The reads at the cut of the events of the asks whose ids $1 holds, each a copy of the
		// text its code sends at a cut: api's of their edits and their answers (askEventsSource),
		// events' of their opening events (OpenedEventIDs), docs' of what each copied ask asked
		// and decided (copiedAskHistoryStatement), and sessionanswers' of the answers to each ask
		// whose answer a session received (cutQuery's answer_events). Each reads the asks' events
		// from asof.AskEventsAtCut and tests the type, and for api's answers the actor, outside it;
		// the edits and api's answers order outside it, and the opening events group outside it.
		askEvents := asof.AskEventsAtCut("$1::text[]", cut.Literal())
		askEdits := `select e.payload->>'id', e.payload->'previous', e.payload->'edited_by', e.created_at
			from ` + askEvents + `
			where e.type = 'ask.edited' and true
			order by e.payload->>'id', e.id`
		t.Run("at "+at, func(t *testing.T) {
			for _, read := range []struct {
				name, statement string
				arguments       []any
				indexes         []string
			}{
				{
					// The page's read of a comment hit (api's searchAsOfShown), which reads no
					// body: the shadow joins the comment's first edit after the cut all the same.
					name:      "the page's read of one comment hit",
					statement: `select coalesce(c.artifact_id, (c.anchor->>'artifact_id')::uuid) from comments c where c.id = $1`,
					arguments: []any{post},
					indexes:   []string{"events_comment_state"},
				},
				{
					name:      "a comment's body",
					statement: `select c.body from comments c where c.id = $1`,
					arguments: []any{post},
					indexes:   []string{"events_comment_state"},
				},
				{
					name:      "a message's body",
					statement: `select m.body from messages m where m.id = $1`,
					arguments: []any{post},
					indexes:   []string{"events_message_state"},
				},
				{
					// Which comments' bodies no record holds at the cut (api's commentsAtTheCut).
					name:      "the comment bodies no record holds",
					statement: asof.CommentBodiesNotGivenStatement,
					arguments: []any{[]string{post}, cut.Time()},
					indexes:   []string{"events_comment_state"},
				},
				{
					// Which comments' anchors no record dates at the cut (api's commentsAtTheCut).
					name:      "the comment anchors orphaned with no event",
					statement: asof.CommentAnchorsOrphanedNotGivenStatement,
					arguments: []any{[]string{post}, cut.Time()},
					indexes:   []string{"events_comment_state"},
				},
				{
					name:      "the comment anchor blocks pinned with no event",
					statement: asof.CommentAnchorBlocksNotGivenStatement,
					arguments: []any{[]string{post}, cut.Time()},
					indexes:   []string{"events_comment_state"},
				},
				{
					// The history rows of a post at the cut (api's postHistory).
					name:      "a comment's history rows",
					statement: `select ` + asof.CommentHistoryRowsAtCut(cut.Literal()) + ` from comments p where p.id = $1`,
					arguments: []any{post},
					indexes:   []string{"events_comment_state"},
				},
				{
					name:      "a message's history rows",
					statement: `select ` + asof.MessageHistoryRowsAtCut(cut.Literal()) + ` from messages p where p.id = $1`,
					arguments: []any{post},
					indexes:   []string{"events_message_state"},
				},
				{
					// An ask as it stood at the cut, which reads no hand-back.
					name:      "an ask",
					statement: `select a.question, a.state from asks a where a.id = $1`,
					arguments: []any{post},
					indexes:   []string{"events_ask_state"},
				},
				{
					// The reply that an approval ask's newest hand-back at the cut names: the
					// hand-back through the ask's own index, the creating event of each reply of
					// its thread through the reply's.
					name:      "an ask's hand-back reply",
					statement: `select a.handed_back_reply_id from asks a where a.id = $1`,
					arguments: []any{post},
					indexes:   []string{"events_ask_state", "events_comment_state"},
				},
				{
					// Which asks' wording no record gives at the cut (api's askFieldsAtTheCut).
					name:      "the asks whose wording no record gives",
					statement: asof.AsksWordingUnknownStatement,
					arguments: []any{[]string{post}, cut.Time()},
					indexes:   []string{"events_ask_state"},
				},
				{
					name:      "the ask anchor blocks pinned with no event",
					statement: asof.AskAnchorBlocksNotGivenStatement,
					arguments: []any{[]string{post}, cut.Time()},
					indexes:   []string{"events_ask_state"},
				},
				{
					// An ask's followers at the cut: its opening through its own index, the
					// creating event of each reply of its thread through the reply's, and its
					// follows through events_ask_follower.
					name:      "an ask's followers",
					statement: `select f.session_id, f.since from ask_followers f where f.ask_id = $1`,
					arguments: []any{post},
					indexes:   []string{"events_ask_state", "events_comment_state", "events_ask_follower"},
				},
				{
					// An ask's edits (api's loadAskEditsByAsk for the one ask, for GET
					// /api/v1/asks/{id}).
					name:      "an ask's edits",
					statement: askEdits,
					arguments: []any{[]string{post}},
					indexes:   []string{"events_ask_state"},
				},
				{
					// The edits of each ask of an inbox page, or of an issue's ask list asked for
					// its threads (api's loadAskEditsByAsk).
					name:      "the inbox's ask edits",
					statement: askEdits,
					arguments: []any{[]string{post, otherAsk}},
					indexes:   []string{"events_ask_state"},
				},
				{
					// The real answers of each listed ask, one for each answer time (api's
					// loadAskAnswersByAsk, through answerEventsQuery).
					name: "an ask's answers",
					statement: `select distinct on (e.payload->>'id', e.payload->'answer'->>'at') e.payload->>'id', e.payload->'answer', e.id
						from ` + askEvents + `
						where e.type = 'ask.answered' and e.actor->>'kind' = 'user'
						  and e.actor->>'id' = e.payload->'answer'->>'user' and true
						order by e.payload->>'id', e.payload->'answer'->>'at', e.id asc`,
					arguments: []any{[]string{post}},
					indexes:   []string{"events_ask_state"},
				},
				{
					// The opening event of each listed ask, for every read of an ask but api's
					// loadAsk, which resolves its one ask's in its own row statement (events'
					// AskOpenedEventIDSQL): events' OpenedEventIDs, through api's
					// attachOpenedEventIDs and queueAskDetails.
					name: "the asks' opening events",
					statement: `select e.payload->>'id', min(e.id)
						from ` + askEvents + `
						where e.type in ('ask.opened', 'ask.answered', 'ask.resolved', 'ask.edited')
						group by e.payload->>'id'`,
					arguments: []any{[]string{post, otherAsk}},
					indexes:   []string{"events_ask_state"},
				},
				{
					// What each ask a document's blocks copy asked and decided, for GET
					// /api/v1/artifacts/{id}/text (docs' copiedAskHistoryStatement, through
					// textAsks).
					name: "the copied asks' histories",
					statement: `select e.id, e.payload->>'id', e.type, e.payload
						from ` + askEvents + `
						where e.type in ('ask.opened', 'ask.edited', 'ask.answered', 'ask.resolved')`,
					arguments: []any{[]string{post, otherAsk}},
					indexes:   []string{"events_ask_state"},
				},
				{
					// The answers to each ask whose answer a session received, for GET
					// /api/v1/agents/{session_id}/answers (sessionanswers' cutQuery): its
					// answer_events as it is sent, with the cut its parameter. answer_ids, which
					// cutQuery reads from the session's events, is the list $1 here.
					name: "a session's answers' events",
					statement: `with answer_ids as (
						select unnest($1::text[]) as id
					), answer_events as materialized (
						select e.payload->>'id' as id, e.actor, e.payload->'answer' as answer
						from ` + asof.AskEventsAtCut(`array(select id from answer_ids)`, `$2::timestamptz`) + `
						where e.type = 'ask.answered'
					)
					select id, actor, answer from answer_events`,
					arguments: []any{[]string{post, otherAsk}, cut.Time()},
					indexes:   []string{"events_ask_state"},
				},
			} {
				t.Run(read.name, func(t *testing.T) {
					bound, err := asof.Bind(read.statement, cut)
					if err != nil {
						t.Fatalf("Bind(%q): %v", read.statement, err)
					}
					plan := planWithoutSequentialScans(t, w, bound, read.arguments...)
					requireEventsReadThrough(t, keys, plan, read.name+" at "+at, read.indexes...)
				})
			}
		})
	}
}

// requireEventsReadThrough holds every scan of events in plan to one of indexes, keyed by its
// first key column: each index scan of events reads one of them under a condition on that column,
// and each bitmap heap scan of events builds its bitmap from such scans alone. Any other read of
// events, through another index or none, fails t naming subject, the read under test, and so does
// an index of indexes that no scan of the plan reads.
func requireEventsReadThrough(t *testing.T, keys *explaintest.IndexKeys, plan json.RawMessage, subject string, indexes ...string) {
	t.Helper()
	read := map[string]bool{}
	keyed := func(scan explaintest.Node) bool {
		if !slices.Contains(indexes, scan.Index) || !explaintest.CondNamesFirstKey(scan.IndexCond, keys.FirstKey(t, scan.Index)) {
			return false
		}
		read[scan.Index] = true
		return true
	}
	want := strings.Join(indexes, " or ")
	for _, node := range explaintest.Nodes(t, plan) {
		if node.Relation != "events" || node.Type == "Bitmap Heap Scan" {
			continue
		}
		if !keyed(node) {
			t.Errorf("%s reads events by %s on `%s`, not by %s keyed by its first key column:\n%s", subject, node, node.IndexCond, want, plan)
		}
	}
	for _, scan := range explaintest.BitmapHeapScans(t, plan, "events") {
		if len(scan.BitmapIndexScans) == 0 {
			t.Errorf("%s reads events by %s through no Bitmap Index Scan:\n%s", subject, scan.Scan, plan)
		}
		for _, bitmap := range scan.BitmapIndexScans {
			if !keyed(bitmap) {
				t.Errorf("%s reads events by a bitmap of %s on `%s`, not by %s keyed by its first key column:\n%s",
					subject, bitmap, bitmap.IndexCond, want, plan)
			}
		}
	}
	for _, index := range indexes {
		if !read[index] {
			t.Errorf("%s reads no events through %s:\n%s", subject, index, plan)
		}
	}
}

// postEditStatistics states, over seedIndexedReads's events, the statistics ANALYZE leaves on a
// log of production's size: 1,300,000 events, all of them in events_created_at, of which 3,250
// change a post's text (events_post_text_changes), 54,730 are a comment's state events
// (events_comment_state), 39,520 a message's (events_message_state), 18,200 an ask's
// (events_ask_state) and 13,000 an ask's follows (events_ask_follower). The seed's own counts,
// where a quarter of the events change a post's text, make a probe of the post's own index the
// cheaper read of its first edit after the cut whatever the statement's shape, and left at the
// seed's, events_created_at is priced on the seed's 13,200 events. The planner reads a relation's
// rows as its reltuples over its relpages times the pages it holds on disk, so each relpages is
// the pages the seed takes, as textversions' rereadLogStatistics states them. The most common
// values of events.type are the seed's eleven types, among 120 types, at the frequencies that give
// those counts.
//
// The counts of the two ask indexes are an estimate; no production count was read for them. Each
// is chosen as the counts of the other partial indexes match: the log's 1,300,000 events times
// the frequencies below of the seeded types that the index holds, ask.opened and ask.answered
// (0.008 + 0.006) for events_ask_state and ask.follower_added (0.01) for events_ask_follower.
var postEditStatistics = []string{`
	select pg_restore_relation_stats('schemaname', 'public', 'relname', 'events',
	       'relpages', greatest(pg_relation_size('public.events') / current_setting('block_size')::bigint, 1)::integer,
	       'reltuples', 1300000::real, 'relallvisible', 0::integer)`, `
	select pg_restore_relation_stats('schemaname', 'public', 'relname', 'events_post_text_changes',
	       'relpages', greatest(pg_relation_size('public.events_post_text_changes') / current_setting('block_size')::bigint, 2)::integer,
	       'reltuples', 3250::real, 'relallvisible', 0::integer)`, `
	select pg_restore_relation_stats('schemaname', 'public', 'relname', 'events_created_at',
	       'relpages', greatest(pg_relation_size('public.events_created_at') / current_setting('block_size')::bigint, 2)::integer,
	       'reltuples', 1300000::real, 'relallvisible', 0::integer)`, `
	select pg_restore_relation_stats('schemaname', 'public', 'relname', 'events_comment_state',
	       'relpages', greatest(pg_relation_size('public.events_comment_state') / current_setting('block_size')::bigint, 2)::integer,
	       'reltuples', 54730::real, 'relallvisible', 0::integer)`, `
	select pg_restore_relation_stats('schemaname', 'public', 'relname', 'events_message_state',
	       'relpages', greatest(pg_relation_size('public.events_message_state') / current_setting('block_size')::bigint, 2)::integer,
	       'reltuples', 39520::real, 'relallvisible', 0::integer)`, `
	select pg_restore_relation_stats('schemaname', 'public', 'relname', 'events_ask_state',
	       'relpages', greatest(pg_relation_size('public.events_ask_state') / current_setting('block_size')::bigint, 2)::integer,
	       'reltuples', 18200::real, 'relallvisible', 0::integer)`, `
	select pg_restore_relation_stats('schemaname', 'public', 'relname', 'events_ask_follower',
	       'relpages', greatest(pg_relation_size('public.events_ask_follower') / current_setting('block_size')::bigint, 2)::integer,
	       'reltuples', 13000::real, 'relallvisible', 0::integer)`, `
	select pg_restore_attribute_stats('schemaname', 'public', 'relname', 'events', 'attname', 'type', 'inherited', false,
	       'null_frac', 0::real, 'avg_width', 15::integer, 'n_distinct', 120::real,
	       'most_common_vals', '{issue.updated,comment.created,message.created,issue.claimed,issue.created,ask.follower_added,ask.opened,ask.answered,comment.edited,message.edited,comment.deleted}'::text,
	       'most_common_freqs', '{0.05,0.04,0.03,0.02,0.011,0.01,0.008,0.006,0.0018,0.0004,0.0003}'::real[])`,
}

// Each partial index that a shadow reads names, in its predicate, the event types that its shadow
// reads, in its order, and so does each that a candidate read in front of a shadow reads
// (events_issue_parent and events_issue_blocked_by, asof.IssuesNamingParent and
// asof.IssuesNamingBlocker), whose read names the same list. A migration writes the list by hand,
// since a migration is SQL that never changes once applied: a type the shadow reads later would
// leave the index unused, and a type the shadow no longer reads would keep its events in the index
// for nothing. The activity index names the whole-issue types as `type not in`, which its read
// names the same way.
func TestEachEventIndexNamesTheTypesItsShadowReads(t *testing.T) {
	for _, index := range []struct {
		name  string
		types []string
	}{
		{"events_issue_claim", asof.IssueClaimTypes()},
		{"events_issue_state", asof.IssueStateTypes()},
		{"events_issue_parent", asof.IssueStateTypes()},
		{"events_issue_blocked_by", asof.IssueStateTypes()},
		{"events_ask_state", asof.AskStateTypes()},
		{"events_issue_activity", asof.IssueStateTypes()},
		{"events_project_setting", asof.ProjectSettingTypes()},
		{"events_comment_state", asof.CommentStateTypes()},
		{"events_message_state", asof.MessageStateTypes()},
		{"events_ask_follower", asof.AskFollowerTypes()},
	} {
		if types := indexedTypes(t, index.name); !slices.Equal(types, index.types) {
			t.Errorf("%s indexes the types %v, want its shadow's %v", index.name, types, index.types)
		}
	}
}

// indexedTypes are the types that the predicate `where type in (...)`, or `where type not in
// (...)`, of the one migration that builds index names, in its order.
func indexedTypes(t *testing.T, index string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "store", "migrations", "*_"+index+".up.sql"))
	if err != nil || len(files) != 1 {
		t.Fatalf("the migrations of %s: %v, %v; want one file", index, files, err)
	}
	content, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	var statement []string
	for _, line := range strings.Split(string(content), "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "--") {
			statement = append(statement, line)
		}
	}
	predicate := regexp.MustCompile(`(?s)\bwhere\s+type\s+(?:not\s+)?in\s+\(([^)]*)\)`).FindStringSubmatch(strings.Join(statement, "\n"))
	if predicate == nil {
		t.Fatalf("%s holds no `where type in (...)`:\n%s", files[0], content)
	}
	var types []string
	for _, literal := range regexp.MustCompile(`'([^']*)'`).FindAllStringSubmatch(predicate[1], -1) {
		types = append(types, literal[1])
	}
	return types
}

// seedIndexedReads writes 400 issues of project IDX, each with one ask, a message, 18 comments
// and a document, and the events their writers append: per issue an issue.created, a
// message.created, 18 comment.created, an issue.claimed, an issue.updated, an ask.opened, an
// ask.answered and an ask.follower_added, one a second from n × 30 seconds after
// 2026-11-01T00:00Z for issue n, then six comment.edited, a comment.deleted and a message.edited.
// Most of an issue's events do not record its state, as in production. The issue.updated of
// every tenth issue names a parent, IDX-1 for issues 10 to 90 and one more for each next hundred,
// and blocked_by names IDX-6 for those issues and one more for each next hundred, for the
// candidate reads of events_issue_parent and events_issue_blocked_by. The project holds four
// documents of its own too. The document of every tenth issue and each of the project's own is
// retired 3 h 30 min after it was made, with version mark 0 and the document.retired event the
// retirement appends on its owner: the issue, else the document (docs.RetireDocument). The
// document of issue 20 and the project's second document were first retired 30 min after they
// were made, with version mark 1 and an event of their own, so a cut between the two retirements
// reads the first one's event; their latest retirement has version mark 2. The issues' events run
// to 03:20 and the retirements to 06:50, past the test's cut. The edits and deletes fill
// events_post_text_changes (20261121160853), the index of every post's text change, keyed by
// event id, as production's holds every edit and delete of every post; no read of a post's edits
// may take it (TestAReadOfOneItemsEventsGoesThroughItsOwnIndex). It also writes
// seedLongHistory's two documents, whose owners hold 500 events after the retirement. The seed
// vacuums and analyzes the tables, so the planner uses these counts.
func seedIndexedReads(t *testing.T, w world) {
	t.Helper()
	w.exec(`insert into projects (key, name, default_assignee, created_at) values ('IDX', 'IDX', 'carol', '2026-11-01T00:00:00Z')`)
	w.exec(`
		insert into issues (key, project_key, number, title, rank, created_by, created_at, updated_at)
		select 'IDX-' || n, 'IDX', n, 'Issue ' || n, lpad(n::text, 4, '0'), '{"kind":"user","id":"alice"}',
			timestamptz '2026-11-01T00:00:00Z' + make_interval(secs => n * 30),
			timestamptz '2026-11-01T00:00:00Z' + make_interval(secs => n * 30)
		from generate_series(1, 400) n`)
	w.exec(`
		insert into asks (id, issue_key, author, question, options, created_at)
		select md5('ask-' || n)::uuid, 'IDX-' || n, '{"kind":"user","id":"alice"}', 'Ship it?', '[]',
			timestamptz '2026-11-01T00:00:00Z' + make_interval(secs => n * 30 + 23)
		from generate_series(1, 400) n`)
	w.exec(`
		insert into messages (id, issue_key, author, body, created_at)
		select md5('message-' || n)::uuid, 'IDX-' || n, '{"kind":"user","id":"alice"}', 'Hello',
			timestamptz '2026-11-01T00:00:00Z' + make_interval(secs => n * 30 + 2)
		from generate_series(1, 400) n`)
	w.exec(`
		insert into artifacts (id, issue_key, project_key, slug, name, kind, created_by, created_at)
		select md5('notes-' || n)::uuid, 'IDX-' || n, 'IDX', 'notes', 'notes.md', 'doc', '{"kind":"user","id":"alice"}',
			timestamptz '2026-11-01T00:00:00Z' + make_interval(secs => n * 30 + 1)
		from generate_series(1, 400) n`)
	w.exec(`
		insert into comments (id, issue_key, author, body, created_at)
		select md5('comment-' || n || '-' || s)::uuid, 'IDX-' || n, '{"kind":"user","id":"alice"}', 'Looks right',
			timestamptz '2026-11-01T00:00:00Z' + make_interval(secs => n * 30 + s)
		from generate_series(1, 400) n, generate_series(3, 20) s`)
	w.exec(`
		insert into events (issue_key, seq, type, actor, payload, notify, created_at)
		select 'IDX-' || n, s,
			case s when 1 then 'issue.created' when 2 then 'message.created' when 21 then 'issue.claimed'
				when 22 then 'issue.updated' when 23 then 'ask.opened' when 24 then 'ask.answered'
				when 25 then 'ask.follower_added' else 'comment.created' end,
			'{"kind":"user","id":"alice"}',
			case when s = 2 then jsonb_build_object('id', md5('message-' || n)::uuid)
				when s between 3 and 20 then jsonb_build_object('id', md5('comment-' || n || '-' || s)::uuid)
				when s = 21 then jsonb_build_object('claim', jsonb_build_object('actor', '{"kind":"user","id":"alice"}'::jsonb, 'at', '2026-11-01T00:00:00Z'))
				when s in (23, 24) then jsonb_build_object('id', md5('ask-' || n)::uuid)
				when s = 25 then jsonb_build_object('ask_id', md5('ask-' || n)::uuid, 'session_id', 'session-' || n)
				when s = 22 and n % 10 = 0 then jsonb_build_object('parent', 'IDX-' || (n / 100 + 1),
					'blocked_by', jsonb_build_array('IDX-' || (n / 100 + 6)))
				else '{}'::jsonb end,
			false,
			timestamptz '2026-11-01T00:00:00Z' + make_interval(secs => n * 30 + s)
		from generate_series(1, 400) n, generate_series(1, 25) s`)
	w.exec(`
		insert into events (issue_key, seq, type, actor, payload, notify, created_at)
		select 'IDX-' || n, s,
			case when s <= 31 then 'comment.edited' when s = 32 then 'comment.deleted' else 'message.edited' end,
			'{"kind":"user","id":"alice"}',
			case when s <= 32 then jsonb_build_object('id', md5('comment-' || n || '-' || (s - 23))::uuid)
				else jsonb_build_object('id', md5('message-' || n)::uuid) end,
			false,
			timestamptz '2026-11-01T00:00:00Z' + make_interval(secs => n * 30 + s)
		from generate_series(1, 400) n, generate_series(26, 33) s`)
	w.exec(`
		insert into artifacts (id, project_key, slug, name, kind, created_by, created_at)
		select md5('handbook-' || n)::uuid, 'IDX', 'handbook-' || n, 'handbook-' || n || '.md', 'doc', '{"kind":"user","id":"alice"}',
			timestamptz '2026-11-01T00:00:00Z' + make_interval(secs => n * 30 + 1)
		from generate_series(1, 4) n`)
	w.exec(`
		with planned as (
			select a.id, a.issue_key, a.ref_key, a.name, t.twice,
				a.created_at + case when t.twice then interval '30 minutes' else interval '3 hours 30 minutes' end as retired_at,
				a.created_at + interval '3 hours 30 minutes' as last_retired_at,
				case when t.twice then 2 else 0 end as mark
			from artifacts a
			cross join lateral (select a.id in (md5('notes-20')::uuid, md5('handbook-2')::uuid) as twice) t
			where a.issue_key is null or split_part(a.issue_key, '-', 2)::int % 10 = 0),
		retired as (
			insert into artifact_retirements (artifact_id, retired_at, last_retired_at, versions_through)
			select id, retired_at, last_retired_at, mark from planned)
		insert into events (issue_key, artifact_id, seq, type, actor, payload, notify, created_at)
		select p.issue_key, case when p.issue_key is null then p.id end,
			case when p.issue_key is null then 0 else 33 end + retirement.n,
			'document.retired', '{"kind":"user","id":"alice"}',
			jsonb_build_object('artifact_id', p.id, 'ref_key', p.ref_key, 'name', p.name, 'role', '', 'reason', 'Folded into the spec.',
				'versions_through', retirement.mark),
			false, retirement.at
		from planned p
		cross join lateral (
			select 1 as n, p.retired_at as at, 1 as mark where p.twice
			union all
			select case when p.twice then 2 else 1 end, p.last_retired_at, p.mark
		) retirement`)
	seedLongHistory(t, w)
	w.exec(`update issues set last_seq = (select max(e.seq) from events e where e.issue_key = issues.key)`)
	w.exec(`update artifacts set last_seq = (select max(e.seq) from events e where e.artifact_id = artifacts.id) where issue_key is null`)
	w.exec(`vacuum analyze events, issues, asks, comments, messages, artifacts, artifact_retirements`)
}

// seedLongHistory writes two documents whose owner's first events are a creation and the
// document's one retirement, at 02:00, after the test's cut, followed by 500 events of the owner:
// the plan of issue IDX-401, made at 00:30 with its issue.created, and 500 comment.created on the
// issue; and the project's own long-handbook, made at 00:30 with its artifact.created, and 500
// artifact.version of it. Each retirement records the role the document played, plan.
func seedLongHistory(t *testing.T, w world) {
	t.Helper()
	w.exec(`
		insert into issues (key, project_key, number, title, rank, created_by, created_at, updated_at)
		values ('IDX-401', 'IDX', 401, 'A long history', '0401', '{"kind":"user","id":"alice"}',
			'2026-11-01T00:30:00Z', '2026-11-01T00:30:00Z')`)
	w.exec(`
		insert into artifacts (id, issue_key, project_key, slug, name, kind, created_by, created_at)
		values (md5('long-notes')::uuid, 'IDX-401', 'IDX', 'plan', 'plan.md', 'doc', '{"kind":"user","id":"alice"}', '2026-11-01T00:30:00Z'),
			(md5('long-handbook')::uuid, null, 'IDX', 'long-handbook', 'long-handbook.md', 'doc', '{"kind":"user","id":"alice"}', '2026-11-01T00:30:00Z')`)
	w.exec(`
		insert into artifact_retirements (artifact_id, retired_at, last_retired_at)
		values (md5('long-notes')::uuid, '2026-11-01T02:00:00Z', '2026-11-01T02:00:00Z'),
			(md5('long-handbook')::uuid, '2026-11-01T02:00:00Z', '2026-11-01T02:00:00Z')`)
	w.exec(`
		insert into events (issue_key, artifact_id, seq, type, actor, payload, notify, created_at)
		select a.issue_key, case when a.issue_key is null then a.id end, s,
			case when s = 1 then (case when owned.issue then 'issue.created' else 'artifact.created' end)
				when s = 2 then 'document.retired'
				when owned.issue then 'comment.created' else 'artifact.version' end,
			'{"kind":"user","id":"alice"}',
			case when s = 2 then jsonb_build_object('artifact_id', a.id, 'ref_key', a.ref_key, 'name', a.name, 'role', 'plan',
					'reason', 'Folded into the spec.', 'versions_through', 0)
				else jsonb_build_object('artifact_id', a.id) end,
			false,
			timestamptz '2026-11-01T00:30:00Z' + case when s = 1 then interval '0' else interval '90 minutes' + make_interval(secs => s - 2) end
		from artifacts a
		cross join lateral (select a.issue_key is not null as issue) owned
		cross join generate_series(1, 502) s
		where a.id in (md5('long-notes')::uuid, md5('long-handbook')::uuid)`)
}

// planWithoutSequentialScans is the plan PostgreSQL makes for statement in a transaction of its
// own with sequential scans off. The seed is far smaller than production's event log, and a
// table this small is read fastest whole however a statement is written; with sequential scans
// off, the plan shows which index the statement's shape lets the planner read.
func planWithoutSequentialScans(t *testing.T, w world, statement string, arguments ...any) json.RawMessage {
	t.Helper()
	ctx := context.Background()
	tx, err := w.database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the plan's transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "set local enable_seqscan = off"); err != nil {
		t.Fatalf("disable sequential scans: %v", err)
	}
	var raw []byte
	if err := tx.QueryRow(ctx, "explain (format json) "+statement, arguments...).Scan(&raw); err != nil {
		t.Fatalf("explain %q: %v", statement, err)
	}
	return explaintest.OnePlan(t, raw)
}

// indexesOf is the set of the names of table's indexes, as the catalog holds them.
func indexesOf(t *testing.T, w world, table string) map[string]bool {
	t.Helper()
	rows, err := w.database.Pool.Query(context.Background(),
		`select indexname from pg_indexes where schemaname = 'public' and tablename = $1`, table)
	if err != nil {
		t.Fatalf("read the indexes of %s: %v", table, err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("read the indexes of %s: %v", table, err)
	}
	indexes := make(map[string]bool, len(names))
	for _, name := range names {
		indexes[name] = true
	}
	return indexes
}

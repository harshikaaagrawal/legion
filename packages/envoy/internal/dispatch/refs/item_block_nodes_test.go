package refs

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

// insertIndexedItem inserts a comment or an issue message of issueKey with body and indexes it
// as a write of this build does (indexItemAsAWriteDoes), returning its id.
func insertIndexedItem(t *testing.T, tx pgx.Tx, kind ItemKind, issueKey, body string) string {
	t.Helper()
	ctx := context.Background()
	table := "comments"
	if kind == ItemMessage {
		table = "messages"
	}
	var id string
	var createdAt time.Time
	if err := tx.QueryRow(ctx, `insert into `+table+` (issue_key, author, body) values ($1, '{"kind":"user","id":"alice"}', $2) returning id::text, created_at`, issueKey, body).Scan(&id, &createdAt); err != nil {
		t.Fatalf("insert %s: %v", kind, err)
	}
	indexItemAsAWriteDoes(t, tx, kind, id, body, testOrigins, createdAt)
	return id
}

// edgeSummary is one edge as <direction> <kind> <node kind>:<node id>[@<block id>][^<parent kind>:<parent id>].
func edgeSummary(edge model.GraphEdge) string {
	summary := edge.Direction + " " + edge.Kind + " " + edge.Node.Kind + ":" + edge.Node.ID
	if edge.Block != nil {
		summary += "@" + edge.Block.BlockID
	}
	if edge.Node.Kind == "block" && edge.Node.Parent != nil {
		summary += "^" + edge.Node.Parent.Kind + ":" + edge.Node.Parent.ID
	}
	return summary
}

func edgeSummaries(t *testing.T, tx pgx.Tx, query Query) []string {
	t.Helper()
	edges, err := Edges(context.Background(), tx, model.Actor{}, query)
	if err != nil {
		t.Fatalf("read %s edges of %s %s: %v", query.Direction, query.Kind, query.ID, err)
	}
	summaries := make([]string, len(edges))
	for i, edge := range edges {
		summaries[i] = edgeSummary(edge)
	}
	slices.Sort(summaries)
	return summaries
}

// previousReleaseNodeKinds is every node kind the release before item blocks resolves: the
// keys its registry carried a loader for, written out so a change here cannot move them.
var previousReleaseNodeKinds = []string{"artifact", "ask", "block", "comment", "component", "issue", "message", "session"}

// A build that predates item blocks knows none of comment_block, message_block and ask_block:
// during the rolling deploy, and after a rollback, it skips every item-block row as a node kind it
// does not know (resolveNodes), and lists and counts each item's own mention once, rather than
// doubling a count or failing a read. It sees exactly this because every row an item block writes
// is stored under comment_block, message_block or ask_block, never block, which it would resolve
// through document_blocks. This build lists each block's edge in place of its item's, an ask's
// question part in place of the ask's own row.
func TestAnOlderBuildSkipsItemBlockRows(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin fixture transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	createReferenceProject(t, tx, "CORE")
	createReferenceIssue(t, tx, "CORE-1", "CORE")
	if _, err := tx.Exec(ctx, `insert into issues (key, project_key, number, title, created_by, rank) values ('CORE-2', 'CORE', 2, 'Cited', '{"kind":"user","id":"alice"}', 'V')`); err != nil {
		t.Fatalf("create CORE-2: %v", err)
	}
	comment := insertIndexedItem(t, tx, ItemComment, "CORE-1", "First cites dispatch://CORE-2.\n\nSecond cites dispatch://CORE-2 again.")
	message := insertIndexedItem(t, tx, ItemMessage, "CORE-1", "Hello.\n\nSee dispatch://CORE-2.")
	commentBlock := func(block string) string { return itemBlockNodeID(ItemComment, comment, block) }
	messageBlock := itemBlockNodeID(ItemMessage, message, "b2")
	citer := insertIndexedItem(t, tx, ItemComment, "CORE-1", "See dispatch://CORE-1/comment/"+comment+"#b-b2.")
	ask := insertAsk(t, tx, "CORE-1", "Ship dispatch://CORE-2 first?", model.AskOption{Label: "Yes"})
	askMentions := NewReader(ctx, tx, ask.Author, "ask", ask.ID, testOrigins).Mentions(ask.Question)
	if _, err := replaceRefs(ctx, tx, "ask", ask.ID, text.Refs(askMentions), nil, false); err != nil {
		t.Fatalf("index the ask's own references: %v", err)
	}
	indexAskPartsAt(t, tx, ask, 1)
	askBlock := itemBlockNodeID(ItemAsk, ask.ID, "b1")
	insertIndexedItem(t, tx, ItemComment, "CORE-1", "See dispatch://CORE-1/ask/"+ask.ID+"#b-b1.")

	incoming := Query{Direction: "in", Kind: "issue", ID: "CORE-2", Kinds: []string{"mentions"}}
	if got, want := edgeSummaries(t, tx, incoming), []string{
		"in mentions block:" + askBlock + "^ask:" + ask.ID,
		"in mentions block:" + commentBlock("b1") + "^comment:" + comment,
		"in mentions block:" + commentBlock("b2") + "^comment:" + comment,
		"in mentions block:" + messageBlock + "^message:" + message,
	}; !slices.Equal(got, want) {
		t.Errorf("this build's CORE-2 backlinks = %v; want %v", got, want)
	}
	if got := edgeSummaries(t, tx, Query{Direction: "out", Kind: "comment", ID: comment}); !slices.Equal(got, []string{"out mentions issue:CORE-2@b1", "out mentions issue:CORE-2@b2"}) {
		t.Errorf("this build's comment links = %v; want the mention from b1 and from b2", got)
	}
	if got := edgeSummaries(t, tx, Query{Direction: "out", Kind: "ask", ID: ask.ID, Kinds: []string{"mentions"}}); !slices.Equal(got, []string{"out mentions issue:CORE-2@b1"}) {
		t.Errorf("this build's ask links = %v; want the mention from its question part", got)
	}
	counts, err := BacklinkCounts(ctx, tx, model.Actor{}, "issue", []string{"CORE-2"}, nil)
	if err != nil {
		t.Fatalf("count CORE-2 backlinks: %v", err)
	}
	if want := map[string]int{"CORE-2": 4}; !reflect.DeepEqual(counts, want) {
		t.Errorf("this build's CORE-2 backlink count = %v; want %v", counts, want)
	}

	// Every end of an edge an item block wrote, and the refs row of the comment citing a block,
	// is stored under comment_block, message_block or ask_block, never block.
	var stored []string
	if err := tx.QueryRow(ctx, `
		select coalesce(array_agg(distinct kind order by kind), '{}') from (
			select from_kind as kind from graph_edges where from_id like 'comment/%' or from_id like 'message/%' or from_id like 'ask/%'
			union all select to_kind from graph_edges where to_id like 'comment/%' or to_id like 'message/%' or to_id like 'ask/%'
			union all select to_kind from refs where to_id like 'comment/%' or to_id like 'message/%' or to_id like 'ask/%'
		) ends`).Scan(&stored); err != nil {
		t.Fatalf("read the kinds item blocks are stored under: %v", err)
	}
	if want := []string{ItemAsk.BlockKind(), ItemComment.BlockKind(), ItemMessage.BlockKind()}; !slices.Equal(stored, want) {
		t.Errorf("item blocks are stored under the kinds %v; want %v", stored, want)
	}
	var cited string
	if err := tx.QueryRow(ctx, `select to_kind from refs where from_kind = 'comment' and from_id = $1`, citer).Scan(&cited); err != nil || cited != ItemComment.BlockKind() {
		t.Errorf("the citing comment's refs row is stored under %q (%v); want %q", cited, err, ItemComment.BlockKind())
	}

	// The previous release's resolveNodes, which skips a kind its registry resolves no node of,
	// every other end of those edges and no item block; this build resolves the blocks.
	rows, err := tx.Query(ctx, `
		select from_kind, from_id from graph_edges where from_kind in ('comment', 'message', 'ask', 'comment_block', 'message_block', 'ask_block')
		union select to_kind, to_id from graph_edges where to_kind in ('issue', 'comment_block', 'message_block', 'ask_block')`)
	if err != nil {
		t.Fatalf("read the edges' ends: %v", err)
	}
	ends, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (edgeRow, error) {
		var end edgeRow
		return end, row.Scan(&end.otherKind, &end.otherID)
	})
	if err != nil {
		t.Fatalf("scan the edges' ends: %v", err)
	}
	resolved := func(nodes map[[2]string]resolvedNode) []string {
		var kinds []string
		for _, end := range ends {
			if _, found := nodes[[2]string{end.otherKind, end.otherID}]; found && !slices.Contains(kinds, end.otherKind) {
				kinds = append(kinds, end.otherKind)
			}
		}
		slices.Sort(kinds)
		return kinds
	}
	current, err := resolveNodes(ctx, tx, model.Actor{}, false, ends)
	if err != nil {
		t.Fatalf("resolve the ends: %v", err)
	}
	if got, want := resolved(current), []string{"ask", "ask_block", "comment", "comment_block", "issue", "message", "message_block"}; !slices.Equal(got, want) {
		t.Errorf("this build resolves the kinds %v; want %v", got, want)
	}
	previous := maps.Clone(nodeRegistry)
	for kind, entry := range previous {
		if slices.Contains(previousReleaseNodeKinds, kind) {
			continue
		}
		// That release resolves no node of the kind. Its key stays, and with it the predicate
		// VisibleKind binds: the registry answered for every kind then as it does now, and only
		// the loader is the newer build's.
		entry.load = nil
		previous[kind] = entry
	}
	older, err := resolveNodesWith(ctx, tx, model.Actor{}, false, ends, previous)
	if err != nil {
		t.Fatalf("resolve the ends as the previous release: %v", err)
	}
	if got, want := resolved(older), []string{"ask", "comment", "issue", "message"}; !slices.Equal(got, want) {
		t.Errorf("the previous release resolves the kinds %v; want %v", got, want)
	}
}

// A block node of a comment or of an issue message carries its post's edit time and delete mark,
// as the post's own node does. A delete takes every block out of the post's current revision (the
// index of its empty body, api's planEditedItem; TombstoneItem then clears their text), so no
// current block node of a deleted post resolves after it. RemovedItemBlockNode, a comment's,
// builds a node of such a block with the comment's mark when called; no API read reaches it for a
// deleted post, whose pinned block read answers 404 first. The message's current block is read
// with the mark stamped on its row and no tombstone, the one state in which loadMessageBlockNodes
// can be seen to carry it.
func TestAPostsBlockNodesCarryThePostsMarks(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin fixture transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	createReferenceProject(t, tx, "CORE")
	createReferenceIssue(t, tx, "CORE-1", "CORE")
	const body = "One.\n\nTwo."
	comment := insertIndexedItem(t, tx, ItemComment, "CORE-1", body)
	message := insertIndexedItem(t, tx, ItemMessage, "CORE-1", body)
	editedAt := time.Date(2026, 11, 1, 9, 30, 0, 0, time.UTC)
	deletedAt := time.Date(2026, 11, 2, 10, 45, 0, 0, time.UTC)
	byAlice := func(actor *model.Actor) bool { return actor != nil && actor.Kind == "user" && actor.ID == "alice" }
	node := func(step, kind, id string) model.GraphNode {
		t.Helper()
		found, ok, err := Node(ctx, tx, model.Actor{}, kind, id, false)
		if err != nil || !ok {
			t.Fatalf("%s: the node %s %s = %v, %v; want it", step, kind, id, ok, err)
		}
		return found
	}
	mark := func(table, id, set string, args ...any) {
		t.Helper()
		if _, err := tx.Exec(ctx, `update `+table+` set `+set+` where id = $1`, append([]any{id}, args...)...); err != nil {
			t.Fatalf("mark %s %s: %v", table, id, err)
		}
	}
	commentBlock, messageBlock := "comment/"+comment+"#b1", "message/"+message+"#b1"
	for _, block := range [][2]string{{"comment_block", commentBlock}, {"message_block", messageBlock}} {
		if got := node("as written", block[0], block[1]); got.EditedAt != nil || got.DeletedAt != nil || got.DeletedBy != nil {
			t.Fatalf("as written: the block %s = %#v, want no mark", block[1], got)
		}
	}

	mark("comments", comment, `edited_at = $2`, editedAt)
	mark("messages", message, `edited_at = $2`, editedAt)
	for _, block := range [][2]string{{"comment_block", commentBlock}, {"message_block", messageBlock}} {
		if got := node("after the edit", block[0], block[1]); got.EditedAt == nil || !got.EditedAt.Equal(editedAt) || got.DeletedAt != nil {
			t.Fatalf("after the edit: the block %s = %#v, want the edit at %s alone", block[1], got, editedAt)
		}
	}

	mark("messages", message, `deleted_at = $2, deleted_by = '{"kind":"user","id":"alice"}'`, deletedAt)
	if got := node("the message's mark", "message_block", messageBlock); got.DeletedAt == nil || !got.DeletedAt.Equal(deletedAt) || !byAlice(got.DeletedBy) {
		t.Fatalf("the message's block = %#v, want alice's delete at %s", got, deletedAt)
	}

	mark("comments", comment, `body = '', deleted_at = $2, deleted_by = '{"kind":"user","id":"alice"}'`, deletedAt)
	// The delete's own writes, as api's clearDeletedPostBody makes them: the index of the empty
	// body, then the tombstone of what the index leaves of the old one.
	if _, err := IndexItem(ctx, tx, ItemComment, comment, "", text.Origins{}, deletedAt, nil, nil); err != nil {
		t.Fatalf("index the comment's cleared body: %v", err)
	}
	if err := store.RunWrite(ctx, tx, func(b *store.WriteBatch) error {
		return TombstoneItem(b, ItemComment, comment)
	}); err != nil {
		t.Fatalf("tombstone the comment: %v", err)
	}
	if _, current, err := Node(ctx, tx, model.Actor{}, "comment_block", commentBlock, false); err != nil || current {
		t.Fatalf("the deleted comment's block resolves = %v, %v; want no current node", current, err)
	}
	removed, held, err := RemovedItemBlockNode(ctx, tx, model.Actor{}, ItemComment, commentBlock, 2)
	if err != nil || !held {
		t.Fatalf("the deleted comment's removed block = %v, %v; want its node", held, err)
	}
	if removed.EditedAt == nil || !removed.EditedAt.Equal(editedAt) ||
		removed.DeletedAt == nil || !removed.DeletedAt.Equal(deletedAt) || !byAlice(removed.DeletedBy) {
		t.Fatalf("the deleted comment's removed block = %#v, want the edit at %s and alice's delete at %s", removed, editedAt, deletedAt)
	}
}

// A block of a comment reaches its item: a document a comment's paragraph cites joins the
// issue's closure through the comment, and the document's referenced-by lists the comment once,
// not the block holding the link. A document an item block's reference names reaches nothing:
// the item is no document.
func TestAnItemBlocksLinkReachesItsItem(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin fixture transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	createReferenceProject(t, tx, "CORE")
	createReferenceIssue(t, tx, "CORE-1", "CORE")
	_, handbook := createReferenceArtifact(t, tx, "", "CORE", "handbook-md")
	comment := insertIndexedItem(t, tx, ItemComment, "CORE-1", "Intro.\n\nSee dispatch://CORE/artifact/handbook-md.")
	insertIndexedItem(t, tx, ItemComment, "CORE-1", "Cites dispatch://CORE-1/comment/"+comment+"#b-b2.")

	references, err := Closure(ctx, tx, model.Actor{}, "CORE-1", text.Origins{})
	if err != nil {
		t.Fatalf("read closure: %v", err)
	}
	if want := []Member{documentMember(t, tx, handbook, model.ReferenceVia{Kind: "comment", ID: comment})}; !reflect.DeepEqual(references.Members, want) {
		t.Errorf("closure = %#v; want %#v", references.Members, want)
	}
	citers, err := ReferencedBy(ctx, tx, model.Actor{}, handbook, text.Origins{})
	if err != nil {
		t.Fatalf("read referenced-by: %v", err)
	}
	if len(citers) != 1 || citers[0].Kind != "comment" || citers[0].ID != comment {
		t.Errorf("referenced-by = %#v; want the comment alone", citers)
	}
}

// An ask's own refs rows are its question's alone, so a document linked only from one of its
// options is an edge of ask_block_refs and of nothing else. The closure reads that table too, so
// the document joins its issue's closure at the depth an item's own link has, with the ask as its
// via - the rule every item's blocks follow.
func TestAnAskOptionsLinkJoinsItsIssuesClosure(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin fixture transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	createReferenceProject(t, tx, "CORE")
	createReferenceIssue(t, tx, "CORE-1", "CORE")
	_, handbook := createReferenceArtifact(t, tx, "", "CORE", "handbook-md")
	ask := insertAsk(t, tx, "CORE-1", "Which rollout do we take?",
		model.AskOption{Label: "Staged", Description: "As dispatch://CORE/artifact/handbook-md lays out."})
	indexAskPartsAt(t, tx, ask, 1)

	var own int
	if err := tx.QueryRow(ctx, `select count(*) from refs where from_kind = 'ask' and from_id = $1`, ask.ID).Scan(&own); err != nil {
		t.Fatalf("count the ask's own refs rows: %v", err)
	}
	if own != 0 {
		t.Fatalf("the ask holds %d refs rows of its own; the link is meant to be its option's alone", own)
	}

	references, err := Closure(ctx, tx, model.Actor{}, "CORE-1", text.Origins{})
	if err != nil {
		t.Fatalf("read closure: %v", err)
	}
	if want := []Member{documentMember(t, tx, handbook, model.ReferenceVia{Kind: "ask", ID: ask.ID})}; !reflect.DeepEqual(references.Members, want) {
		t.Errorf("closure = %#v; want %#v", references.Members, want)
	}
}

// BlockTexts reads each block as the one-item read of it does. GET /api/v1/references?to= gives a
// block node its text through CurrentBlockText, for a document's block, and through
// CurrentItemBlockText, for a block of a comment, of a message or of an ask; GET
// /api/v1/reference-targets gives the same blocks theirs through BlockTexts, the batched copy of
// both, so a fix made to one copy alone would have the two answer one block with two texts.
// Asked once for the blocks of a document whose second version reworded one, of a comment whose
// edit reworded one, of an ask whose edit reworded an option, and of a message, one of them past
// its stored excerpt, it holds an entry for every block, and each is the text the one-item read
// gives: the reworded blocks' later text, which their first is recorded beside, so a copy that
// read the oldest text, or a message block's excerpt, fails here. It places each block of the
// document, and no other, at the document's id and the block's own id.
func TestBlockTextsReadsEachBlockAsTheOneItemReadsDo(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin fixture transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	createReferenceProject(t, tx, "CORE")
	createReferenceIssue(t, tx, "CORE-1", "CORE")

	artifact, document := createReferenceArtifact(t, tx, "CORE-1", "CORE", "spec")
	parts := []part{{"intro", "heading", "# Rollout"}, {"plan", "paragraph", "Ship it on Monday."}}
	markdown, blocks := documentOf(parts)
	if _, _, _, err := IndexBlocks(ctx, tx, artifact, 1, time.Now(), markdown, blocks, nil, nil, text.Origins{}, TypedFacts{}); err != nil {
		t.Fatalf("index version 1 of the document: %v", err)
	}
	parts[1].text = "Ship it on Tuesday, after the freeze."
	markdown, blocks = documentOf(parts)
	if _, _, _, err := IndexBlocks(ctx, tx, artifact, 2, time.Now(), markdown, blocks, nil, nil, text.Origins{}, TypedFacts{}); err != nil {
		t.Fatalf("index version 2 of the document: %v", err)
	}

	written := "First, the plan.\n\nShip it on Monday.\n\nThen tell support."
	comment := insertIndexedItem(t, tx, ItemComment, "CORE-1", written)
	edited := "First, the plan.\n\nShip it on Tuesday, after the freeze.\n\nThen tell support."
	var editedAt time.Time
	if err := tx.QueryRow(ctx, `update comments set body = $2, edited_at = now() where id = $1::uuid returning edited_at`, comment, edited).Scan(&editedAt); err != nil {
		t.Fatalf("edit the comment: %v", err)
	}
	indexItemAsAWriteDoes(t, tx, ItemComment, comment, edited, testOrigins, editedAt)

	ask := insertAsk(t, tx, "CORE-1", "Which day do we ship?",
		model.AskOption{Label: "Monday"}, model.AskOption{Label: "Tuesday", Description: "before the freeze"})
	indexAskPartsAt(t, tx, ask, 1)
	writeAskOptions(t, tx, &ask, model.AskOption{Label: "Monday"}, model.AskOption{Label: "Tuesday", Description: "after the freeze"})
	indexAskPartsAt(t, tx, ask, 2)

	long := strings.TrimSpace(strings.Repeat("The rollout waits on the freeze. ", 20))
	if runes := len([]rune(long)); runes <= BlockExcerptRunes {
		t.Fatalf("the long message block has %d runes; want more than the %d its stored excerpt holds", runes, BlockExcerptRunes)
	}
	message := insertIndexedItem(t, tx, ItemMessage, "CORE-1", "Heads up.\n\n"+long)

	// Each reworded block's first text is on record beside its later one.
	if at, err := BlockTextAt(ctx, tx, artifact, "plan", 1); err != nil || at.Text == nil || *at.Text != "Ship it on Monday." {
		t.Fatalf("block plan of the document at version 1 = %+v, %v; want its first text on record", at, err)
	}
	for _, first := range []struct {
		kind               ItemKind
		id, blockID, wants string
	}{
		{ItemComment, comment, "b2", "Ship it on Monday."},
		{ItemAsk, ask.ID, "b3", "Tuesday — before the freeze"},
	} {
		if at, err := ItemBlockAt(ctx, tx, first.kind, first.id, first.blockID, 1); err != nil || at.Current != 2 || at.Text == nil || *at.Text != first.wants {
			t.Fatalf("block %s of %s %s at revision 1 = %+v, %v; want its first text on record and revision 2 current", first.blockID, first.kind, first.id, at, err)
		}
	}

	// Each block's target, the text its latest version or revision holds, and its one-item read.
	type blockRead struct {
		target Target
		want   string
		alone  func() (string, error)
	}
	documentBlock := func(blockID, want string) blockRead {
		return blockRead{Target{Kind: "block", ID: document + "#" + blockID}, want, func() (string, error) {
			return CurrentBlockText(ctx, tx, artifact, blockID)
		}}
	}
	itemBlock := func(kind ItemKind, itemID, blockID, want string) blockRead {
		node := itemBlockNodeID(kind, itemID, blockID)
		return blockRead{Target{Kind: kind.BlockKind(), ID: node}, want, func() (string, error) {
			return CurrentItemBlockText(ctx, tx, kind, node)
		}}
	}
	reads := []blockRead{
		documentBlock("intro", "# Rollout"),
		documentBlock("plan", "Ship it on Tuesday, after the freeze."),
		itemBlock(ItemComment, comment, "b1", "First, the plan."),
		itemBlock(ItemComment, comment, "b2", "Ship it on Tuesday, after the freeze."),
		itemBlock(ItemComment, comment, "b3", "Then tell support."),
		itemBlock(ItemAsk, ask.ID, "b1", "Which day do we ship?"),
		itemBlock(ItemAsk, ask.ID, "b2", "Monday"),
		itemBlock(ItemAsk, ask.ID, "b3", "Tuesday — after the freeze"),
		itemBlock(ItemMessage, message, "b1", "Heads up."),
		itemBlock(ItemMessage, message, "b2", long),
	}
	targets := make([]Target, len(reads))
	for i, read := range reads {
		targets[i] = read.target
	}
	texts, documents, err := BlockTexts(ctx, tx, model.Actor{Kind: "user", ID: "alice"}, targets)
	if err != nil {
		t.Fatalf("read the blocks' texts in one batch: %v", err)
	}
	placed := map[Target]DocumentBlock{
		reads[0].target: {ArtifactID: artifact, BlockID: "intro"},
		reads[1].target: {ArtifactID: artifact, BlockID: "plan"},
	}
	if !maps.Equal(documents, placed) {
		t.Errorf("BlockTexts places the document's blocks at %v; want %v", documents, placed)
	}
	for _, read := range reads {
		one, err := read.alone()
		if err != nil {
			t.Fatalf("read the text of %s %s alone: %v", read.target.Kind, read.target.ID, err)
		}
		if one != read.want {
			t.Errorf("the one-item read of %s %s = %q; want %q, the text its latest version or revision holds", read.target.Kind, read.target.ID, one, read.want)
		}
		batched, held := texts[read.target]
		if !held {
			t.Errorf("BlockTexts holds no entry for %s %s; the one-item read gives %q", read.target.Kind, read.target.ID, one)
			continue
		}
		if batched != one {
			t.Errorf("BlockTexts reads %s %s as %q; the one-item read gives %q", read.target.Kind, read.target.ID, batched, one)
		}
	}
	if len(texts) != len(reads) {
		t.Errorf("BlockTexts holds %d entries for the %d blocks asked: %v", len(texts), len(reads), texts)
	}
}

package refs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/itemblocks"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

func loadCommentBlockNodes(ctx context.Context, q Queryer, who model.Actor, kind string, _ bool, ids []string, nodes map[[2]string]resolvedNode) error {
	return loadItemBlockNodes(ctx, q, who, ItemComment, kind, ids, nodes)
}

// loadItemBlockNodes resolves the block nodes of items of kind item, stored under that kind's
// storage kind (ItemKind.BlockKind) and addressed '<item kind>/<item uuid>#<block id>', from the
// current blocks of their items. A block no current revision holds resolves to nothing, so every
// edge at it is omitted until a revision holds its id again. The node's kind is block, as a
// document block's is; its parent is its item. It carries no Text: only the node a reference read
// names does (CurrentItemBlockText), as a document block's. Beside its node, a part of an ask
// carries its type, and a block of an item a project document owns that document's name
// (itemBlockNode).
func loadItemBlockNodes(ctx context.Context, q Queryer, who model.Actor, item ItemKind, kind string, ids []string, nodes map[[2]string]resolvedNode) error {
	blocks, err := itemBlockNodes(ctx, q, who, item, ids, false)
	if err != nil {
		return err
	}
	for _, block := range blocks {
		nodes[[2]string{kind, block.node.ID}] = resolvedNode{
			GraphNode: block.node, text: block.excerpt, askPart: block.askPart, documentName: block.documentName,
		}
	}
	return nil
}

type itemBlockNode struct {
	node         model.GraphNode
	excerpt      string
	removedAt    *time.Time
	askPart      string
	documentName string
}

// itemBlockNodes reads the blocks of the item kind whose node ids are ids: current ones, and
// removed ones too when includeRemoved. Only a comment's author edits it, so each of its blocks
// is made and last changed by that author; a block that records its own maker (ask_blocks.made_by,
// which an answer part carries, since whoever answered is not the ask's author) is made and last
// changed by that one, and every other part of an ask by the ask's author. A block is made at the
// time of the revision that first held it (null for one found at the first indexing of an item
// edited before blocks were recorded) and changed at its changed revision's time. It belongs to
// its item at that revision. A block of a comment carries its comment's EditedAt and delete mark
// (ItemKind.postMarkColumns), as the comment's own node does; a part of an ask carries neither.
// A part of an ask carries its type (ask_blocks.type), and a block of an item a project document
// owns that document's name, both read by the same statement (itemBlockNode).
//
// Its predicate and its stored state and visibility are read in one probe of its `graph_nodes`
// row rather than two (visibleStoredKind), as the block loader reads a document's blocks: the
// graph read hands it every block of the kind at the ends of the edges it answers at once.
//
// Only a kind that records its revisions is read here: a message records none, since it keeps no
// per-revision block text and has no document of its own, and its blocks are resolved by
// loadMessageBlockNodes.
func itemBlockNodes(ctx context.Context, q Queryer, who model.Actor, kind ItemKind, ids []string, includeRemoved bool) ([]itemBlockNode, error) {
	tables, err := kind.tables()
	if err != nil {
		return nil, err
	}
	if !tables.revisions() {
		return nil, fmt.Errorf("read the block nodes of a %q: its revisions are not recorded", string(kind))
	}
	maker := "t.author"
	if tables.makers {
		maker = "coalesce(b.made_by, t.author)"
	}
	storedJoin, storedColumns, seen := visibleStoredKind(kind.BlockKind(), "b.node_id", "$3")
	part := "''"
	if kind == ItemAsk {
		part = "b.type"
	}
	rows, err := q.Query(ctx, `
		select b.node_id, b.block_id, b.excerpt, b.made_at, b.changed_revision, b.changed_at, b.removed_at,
		       t.id::text, t.issue_key, coalesce(i.project_key, a.project_key, ''), coalesce(a.slug, ''), coalesce(a.name, ''), `+maker+`,
		       `+part+`, `+storedColumns+`, `+kind.postMarkColumns("t")+`
		from `+tables.blocks+` b
		join `+tables.items+` t on t.id = b.`+tables.item+`
		left join issues i on i.key = t.issue_key
		left join artifacts a on a.id = t.artifact_id
		`+storedJoin+`
		where b.node_id = any($1) and ($2 or b.position is not null)
		and `+seen, ids, includeRemoved, VisibilityArg(who))
	if err != nil {
		return nil, fmt.Errorf("load %s block nodes: %w", string(kind), err)
	}
	defer rows.Close()
	blocks := []itemBlockNode{}
	for rows.Next() {
		var block itemBlockNode
		var nodeID, blockID, itemID, project, slug, name string
		var issueKey *string
		var madeAt *time.Time
		var changedAt time.Time
		var changedRevision int
		var author []byte
		var stored StoredNode
		var marks postMarks
		if err := rows.Scan(append([]any{&nodeID, &blockID, &block.excerpt, &madeAt, &changedRevision, &changedAt, &block.removedAt,
			&itemID, &issueKey, &project, &slug, &name, &author, &block.askPart, &stored.State, &stored.Visibility}, marks.targets()...)...); err != nil {
			return nil, fmt.Errorf("scan %s block node: %w", string(kind), err)
		}
		block.documentName = projectDocumentName(issueKey, project, slug, name)
		authors, err := storedActor(author)
		if err != nil {
			return nil, fmt.Errorf("decode the author of block %s: %w", nodeID, err)
		}
		block.node = model.GraphNode{
			Kind:           "block",
			ID:             nodeID,
			BlockID:        blockID,
			IssueKey:       issueKey,
			Project:        project,
			Ref:            BlockRef(itemRef(string(kind), issueKey, project, slug, itemID), blockID),
			ChangedVersion: changedRevision,
			MadeBy:         authors,
			MadeAt:         madeAt,
			ChangedBy:      authors,
			ChangedAt:      &changedAt,
			Parent:         itemParent(string(kind), issueKey, project, slug, itemID),
			ParentVersion:  &changedRevision,
			EditedAt:       marks.editedAt,
		}
		if block.node.DeletedAt, block.node.DeletedBy, err = marks.deleted(); err != nil {
			return nil, fmt.Errorf("block node %s: %w", nodeID, err)
		}
		setStored(&block.node, stored)
		blocks = append(blocks, block)
	}
	return blocks, rows.Err()
}

// loadMessageBlockNodes resolves the block nodes of messages, stored under kind message_block and
// addressed 'message/<message uuid>#<block id>', from the current blocks of their messages, as
// loadItemBlockNodes resolves a comment's. Only a message's author edits it
// (PATCH /api/v1/messages/{id}), so each of its blocks is made and last changed by that author,
// at the times message_blocks records: made_at, the edit that added the block or the moment the
// message was sent, and changed_at, the edit that last rewrote it or that same moment (as
// loadMessageNodes reads the message's own edited_at). A message stored before blocks existed and
// edited before its first index was never indexed at the moment it was sent, and the edit is what
// indexes it (api's `planItemWrite`, run by `editMessage` at `edited_at`), so every block of
// that first index is made at the edit, where a comment's are made at no time at all. A message
// records no revisions, so a block has no changed revision; it belongs to its message, which has
// no versions, and carries no Text (CurrentItemBlockText). It carries its message's EditedAt and
// delete mark, as the message's own node does. A direct message has no address, so its
// blocks resolve to no node: no reference names one, and an edge at one is omitted as at any
// node that does not exist;
// GET /api/v1/messages/{id}/blocks reads them under the conversation's read rule.
//
// Its predicate and its stored state and visibility are read in one probe of its `graph_nodes`
// row rather than two (visibleStoredKind), as itemBlockNodes reads a comment's blocks.
func loadMessageBlockNodes(ctx context.Context, q Queryer, who model.Actor, kind string, _ bool, ids []string, nodes map[[2]string]resolvedNode) error {
	storedJoin, storedColumns, seen := visibleStoredKind("message_block", "b.node_id", "$2")
	rows, err := q.Query(ctx, `
		select b.node_id, b.block_id, b.excerpt, b.made_at, b.changed_at,
		       m.id::text, m.issue_key, coalesce(i.project_key, ''), m.author, `+storedColumns+`,
		       `+ItemMessage.postMarkColumns("m")+`
		from message_blocks b
		join messages m on m.id = b.message_id
		left join issues i on i.key = m.issue_key
		`+storedJoin+`
		where b.node_id = any($1) and b.position is not null and m.issue_key is not null
		and `+seen, ids, VisibilityArg(who))
	if err != nil {
		return fmt.Errorf("load message block nodes: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var nodeID, blockID, excerpt, messageID, project string
		var issueKey *string
		var author []byte
		var madeAt, changedAt time.Time
		var stored StoredNode
		var marks postMarks
		if err := rows.Scan(append([]any{&nodeID, &blockID, &excerpt, &madeAt, &changedAt, &messageID, &issueKey, &project, &author,
			&stored.State, &stored.Visibility}, marks.targets()...)...); err != nil {
			return fmt.Errorf("scan message block node: %w", err)
		}
		authors, err := storedActor(author)
		if err != nil {
			return fmt.Errorf("decode the author of message block %s: %w", nodeID, err)
		}
		node := model.GraphNode{
			Kind:      "block",
			ID:        nodeID,
			BlockID:   blockID,
			IssueKey:  issueKey,
			Project:   project,
			Ref:       BlockRef(itemRef("message", issueKey, project, "", messageID), blockID),
			MadeBy:    authors,
			MadeAt:    &madeAt,
			ChangedBy: authors,
			ChangedAt: &changedAt,
			Parent:    itemParent("message", issueKey, project, "", messageID),
			EditedAt:  marks.editedAt,
		}
		if node.DeletedAt, node.DeletedBy, err = marks.deleted(); err != nil {
			return fmt.Errorf("message block node %s: %w", nodeID, err)
		}
		setStored(&node, stored)
		nodes[[2]string{kind, nodeID}] = resolvedNode{GraphNode: node, text: excerpt}
	}
	return rows.Err()
}

// CurrentItemBlockText is the whole current text of block nodeID of an item of kind, the text a
// reference read's node carries. A comment block's and an ask part's is the latest text the
// kind's texts table records for it, "" once removed. A message block's is re-read from the
// message body: an edit re-indexes a message's blocks in the transaction that writes the new body
// (PATCH /api/v1/messages/{id}), so the body split as the index split it (itemblocks.Split) holds
// the block at its position, which its identity hash confirms; were the parser to read the body
// otherwise since, the block is the first of equal hash, else its stored excerpt stands in. A
// block the item does not hold has "".
func CurrentItemBlockText(ctx context.Context, q Queryer, kind ItemKind, nodeID string) (string, error) {
	tables, err := kind.tables()
	if err != nil {
		return "", err
	}
	if tables.revisions() {
		var current string
		if err := q.QueryRow(ctx, `
			select coalesce((select t.text from `+tables.blocks+` b
			                 join `+tables.texts+` t on t.`+tables.item+` = b.`+tables.item+` and t.block_id = b.block_id
			                 where b.node_id = $1 order by t.revision desc limit 1), '')`, nodeID).Scan(&current); err != nil {
			return "", fmt.Errorf("read the text of %s block %s: %w", string(kind), nodeID, err)
		}
		return current, nil
	}
	var position int
	var sum, excerpt, body string
	err = q.QueryRow(ctx, `
		select b.position, b.text_sha256, b.excerpt, m.body
		from message_blocks b join messages m on m.id = b.message_id
		where b.node_id = $1 and b.position is not null`, nodeID).Scan(&position, &sum, &excerpt, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read the text of message block %s: %w", nodeID, err)
	}
	return messageBlockText(itemblocks.Split(body), position, sum, excerpt), nil
}

func messageBlockText(blocks []itemblocks.Block, position int, sum, excerpt string) string {
	if position >= 0 && position < len(blocks) && blocks[position].Hash == sum {
		return blocks[position].Text
	}
	for _, block := range blocks {
		if block.Hash == sum {
			return block.Text
		}
	}
	return excerpt
}

// itemBlockParent is the block node nodeID, a reply's replies_to_block ('<item kind>/<item
// id>#<block id>', read by ParseItemBlockNode), as the reply's parent: a block of an item in the
// reply's own thread, so addressed under the reply's owner.
func itemBlockParent(issueKey *string, project, slug, nodeID string) *model.NodeParent {
	kind, itemID, blockID, _ := ParseItemBlockNode(nodeID)
	return &model.NodeParent{Kind: "block", ID: nodeID, Ref: BlockRef(itemRef(string(kind), issueKey, project, slug, itemID), blockID)}
}

type ItemBlockRevision struct {
	// Current is the item's current revision, 0 while no block-aware build indexed it.
	Current int
	// Text is the block's whole text at the revision: the latest text recorded at or before it.
	// It is nil when the revision does not hold the block.
	Text *string
	// RemovedRevision is the latest revision that recorded the block removed, or 0.
	RemovedRevision int
}

// ItemBlockAt reads block blockID of the item of kind whose uuid is itemID as revision records
// it: a block of a comment as that revision of the comment records it, a part of an ask as that
// revision of the ask's parts does, over the kind's state and texts tables, where the text at
// revision N is the latest row with revision <= N. A revision past Current is one the item has
// not reached; its Text is still the block's latest, which the caller does not read. A deleted
// comment records no text at any revision, since the delete clears every text its rows hold
// (api/comment_delete.go), so each revision reads as one that does not hold the block and no
// pinned read serves the withdrawn body.
func ItemBlockAt(ctx context.Context, q Queryer, kind ItemKind, itemID, blockID string, revision int) (ItemBlockRevision, error) {
	tables, err := kind.tables()
	if err != nil {
		return ItemBlockRevision{}, err
	}
	var read ItemBlockRevision
	var removed *int
	if err := q.QueryRow(ctx, `
		select coalesce((select s.revision from `+tables.state+` s where s.`+tables.item+` = $1::uuid), 0),
		       (select t.text from `+tables.texts+` t where t.`+tables.item+` = $1::uuid and t.block_id = $2 and t.revision <= $3::bigint
		        order by t.revision desc limit 1),
		       `+itemRemovedAtSQL(tables, "$1::uuid", "$2")+`
	`, itemID, blockID, revision).Scan(&read.Current, &read.Text, &removed); err != nil {
		return ItemBlockRevision{}, fmt.Errorf("read block %q of %s %s at revision %d: %w", blockID, string(kind), itemID, revision, err)
	}
	if removed != nil {
		read.RemovedRevision = *removed
	}
	return read, nil
}

// itemRemovedAtSQL is the latest revision of the item whose uuid is the SQL item that recorded its
// block block removed, over the kind's tables, as a scalar expression over the SQL item and block,
// null where none did: ItemBlockRevision's RemovedRevision, and the revision above the one a lens on
// a block no current revision holds names it at (pinnedParentSQL), as removedAtSQL is a document's.
func itemRemovedAtSQL(tables itemTables, item, block string) string {
	return `(select max(removal.revision) from ` + tables.texts + ` removal
		where removal.` + tables.item + ` = ` + item + ` and removal.block_id = ` + block + ` and removal.text is null)`
}

// RemovedItemBlockNode is the node of block nodeID of an item of kind — a block of a comment, a
// part of an ask — which no current revision holds since revision removedRevision removed it,
// built as a current block's but with no changed revision: made as it was made, last changed by
// that removal (by the block's maker, at the block's removed_at), and part of the item at the
// revision before it, the last one to hold it. found is false when the item has no such block.
// The caller adds its pin.
func RemovedItemBlockNode(ctx context.Context, q Queryer, who model.Actor, kind ItemKind, nodeID string, removedRevision int) (model.GraphNode, bool, error) {
	blocks, err := itemBlockNodes(ctx, q, who, kind, []string{nodeID}, true)
	if err != nil || len(blocks) == 0 {
		return model.GraphNode{}, false, err
	}
	node := blocks[0].node
	node.ChangedVersion, node.ChangedAt, node.ParentVersion = 0, blocks[0].removedAt, nil
	if held := removedRevision - 1; held > 0 {
		node.ParentVersion = &held
	}
	return node, true, nil
}

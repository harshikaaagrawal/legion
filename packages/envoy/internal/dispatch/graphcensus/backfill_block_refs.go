package graphcensus

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

type blockRefRow struct {
	artifactID, blockID string
	address             string
	kind, toKind, toID  string
	createdAt           time.Time
	sourceSeq           *int64
	event               int64
	blockNodeStands     bool
}

// backfillBlockRefs states one tuple per block reference written before the store existed. A
// block_refs row is one link out of a block and its node is that block's, so this writes no
// node of its own: it runs after the blocks, and a row whose block has no node in the store, or
// one the store holds gone, is skipped and counted. A row whose far end is past the address bound
// is no tuple the store can key beside the block's own address, as the live writer leaves it out
// too (refs' planBlockRefs), so this reads none of those and the row keeps its null node
// columns for the old arm. A row a version write deleted or wrote after its batch was read is not
// written (writeBlockRefBatch), and is counted nowhere.
//
// The guard reads the store and no document_blocks row (blockNodeStands), because the backfill
// reads no row its marker marks, and the block's row is marked once the block pass has run: the
// pass walks only the rows still owed, so it can run again at any time over what a rollback left
// unmarked. The node is what the pointer row's foreign key needs, and its state is graph_edges'
// own test of the tuple arm (migration 20261109215947): after this release drops a block, a build
// of the release before it can restore the block with no node on its rows, and a pointer stamped
// against the gone node would answer from neither arm, since the old arm skips a marked row and
// the tuple arm skips a gone node.
//
// The row's own source_seq is the event that stamped it, which is both the cause of its tuple
// and that tuple's legacy_source_seq; a row with none takes the store's sentinel as its cause
// and keeps no legacy sequence, exactly as the graph_edges arm over block_refs answers null
// for it.
//
// A row of a document retired before the walk selects it (refs.DocumentRetired) is neither
// written nor counted, as skipped or as remaining: a retired document takes no new version (docs'
// retiredWriteRefusal) and keeps its rows as they stood when it was retired, so a run that leaves
// them naming no node reads complete. The walk's selection leaves them out
// (BlockRefRowsStatement), and the batch's read again under the owner locks decides what is
// written (HeldBlockRefRowsStatement), so the batch writes nothing of a document retired while the
// run walks either; a row of such a document the selection read may still be counted skipped,
// where its block's node does not stand.
func backfillBlockRefs(ctx context.Context, database *store.Store) (KindBackfill, error) {
	done := KindBackfill{Kind: "block_ref"}
	after := []any{"", "", "", ""}
	for {
		batch, err := readBlockRefRows(ctx, database, after)
		if err != nil {
			return done, err
		}
		if len(batch) == 0 {
			break
		}
		last := batch[len(batch)-1]
		after = []any{last.address, last.kind, last.toKind, last.toID}
		writable := make([]blockRefRow, 0, len(batch))
		for _, row := range batch {
			if !row.blockNodeStands {
				done.Skipped++
				continue
			}
			writable = append(writable, row)
		}
		if len(writable) > 0 {
			written, err := writeBlockRefBatch(ctx, database, writable)
			if err != nil {
				return done, err
			}
			done.Rows += written
			done.Tuples += written
		}
		if len(batch) < backfillBatch {
			break
		}
	}
	if err := database.Pool.QueryRow(ctx, `
		select count(*) from block_refs r
		where r.node_kind is null and octet_length(r.from_node) <= `+addressBound+`
		  and octet_length(r.to_id) <= `+addressBound+`
		  and not `+refs.DocumentRetired(`r.artifact_id`)).Scan(&done.Remaining); err != nil {
		return done, fmt.Errorf("count the block references still naming no node: %w", err)
	}
	done.Complete = done.Remaining == 0
	return done, nil
}

func readBlockRefRows(ctx context.Context, database *store.Store, after []any) ([]blockRefRow, error) {
	rows, err := database.Pool.Query(ctx, BlockRefRowsStatement, after[0], after[1], after[2], after[3], backfillBatch, graphstore.NoEvent)
	if err != nil {
		return nil, fmt.Errorf("read the block references naming no node: %w", err)
	}
	defer rows.Close()
	var batch []blockRefRow
	for rows.Next() {
		var row blockRefRow
		if err := rows.Scan(&row.artifactID, &row.blockID, &row.address, &row.kind, &row.toKind,
			&row.toID, &row.createdAt, &row.sourceSeq, &row.event, &row.blockNodeStands); err != nil {
			return nil, fmt.Errorf("read a block reference naming no node: %w", err)
		}
		batch = append(batch, row)
	}
	return batch, rows.Err()
}

// BlockRefRowsStatement is readBlockRefRows' selection: at most $5 of the block references naming
// no node whose two ends fit the store's bound and whose document is not retired
// (refs.DocumentRetired), past the key ($1, $2, $3, $4), in key order, each with its source_seq, or
// $6, the store's sentinel, where it has none, and whether its block's node stands.
//
// It leaves a retired document's rows out because the batch writes nothing of them: a walk that
// listed them would take their documents' owner locks on every run only to read them retired, or
// count them skipped where their blocks name no node. The filter only spares the walk those rows
// and decides nothing: the selection reads before the batch holds any owner lock, so a retirement
// can commit after it, and the batch's read again under the locks (HeldBlockRefRowsStatement) is
// the one that leaves out a document retired meanwhile. The clause probes artifact_retirements'
// primary key by each row's document, so each batch still reads block_refs_naming_no_node in its
// order, from the key on (TestTheBackfillsWalksReadOnlyTheirBatch).
//
// Each batch reads block_refs_naming_no_node (migration 20261119021000) from the key on: that
// index holds the rows this walk reads, keyed in its order, and its predicate is the walk's own
// three clauses. With no index to serve both its clauses and its order, each batch read every row
// still naming no node and sorted them, so a run took time growing with the square of the rows
// (TestTheBackfillsWalksReadOnlyTheirBatch).
var BlockRefRowsStatement = `
		select r.artifact_id::text, r.block_id, r.from_node, r.kind, r.to_kind, r.to_id,
		       r.created_at, r.source_seq, coalesce(r.source_seq, $6),
		       ` + blockNodeStands(`r`) + `
		from block_refs r
		where r.node_kind is null and octet_length(r.from_node) <= ` + addressBound + `
		  and octet_length(r.to_id) <= ` + addressBound + `
		  and (r.from_node, r.kind, r.to_kind, r.to_id) > ($1, $2, $3, $4)
		  and not ` + refs.DocumentRetired(`r.artifact_id`) + `
		order by r.from_node, r.kind, r.to_kind, r.to_id
		limit $5
	`

// blockNodeStands is the pointer pass's guard over the block_refs row at alias: the store holds
// the node of the block the row is a link out of, in a state other than gone. It is the test
// graph_edges' tuple arm makes of that node, read off graph_nodes alone, so the pass stamps a
// pointer only where the tuple arm will answer it (backfillBlockRefs).
//
// It is a scalar subquery with a limit, which Postgres runs for each row by its key rather than
// pulling it up into a join, so it reads graph_nodes by the row's node alone whatever the
// statistics say. As an `exists`, which the planner makes a semi-join, the read again under the
// locks (HeldBlockRefRowsStatement) was driven from graph_nodes by `kind = 'block'`, every block
// node, once per batch: right after the block pass the statistics still count the few block nodes
// there were before it, and on a seeded database of 270,564 blocks the pass took 1.5 ms a
// reference, 76 s for 51,066 (TestTheHeldBlockRefReadProbesEachRowsBlockNode).
func blockNodeStands(alias string) string {
	return `coalesce((select true from graph_nodes block
		where block.kind = '` + refs.BlockNodeKind + `' and block.id = ` + alias + `.from_node
			and block.state <> '` + graphstore.StateGone + `' limit 1), false)`
}

// writeBlockRefBatch appends the tuples of the rows of one batch that are still there, still
// name no node and are rows of a document that is not retired, and names the block's node on each
// of them, in one transaction, and answers how many rows it wrote, each of which is one tuple. The
// nodes are already there - the blocks ran first - so this writes none, and the call still goes
// through the store's own writer, which is what holds the two sides of a projection in one
// transaction.
//
// The batch was read outside this transaction, so a version write may have deleted one of its
// references since, and a version write that deletes a reference states its tuple retracted
// (refs' planBlockRefs). A tuple asserted for that row would be appended after the retraction
// and so be the newest word on the link: the store would answer a mention no row holds. The
// batch is therefore held to the revision fence as writeBlockBatch is: before it writes anything
// it takes the locks a version write holds while it writes a document's references
// (lockBlockDocuments), reads the batch's rows again under them (heldBlockRefRows), and writes
// only the rows left.
//
// The same read again leaves out every row of a document that is retired by then
// (HeldBlockRefRowsStatement), and that read is the one that decides: a retired document keeps
// its rows as they stood, and the batch appends no tuple and names no node for any of them.
// docs' RetireDocument takes the document's owner lock too (lockArtifactOwner), the lock
// lockBlockDocuments holds by then, so a retirement that committed while the batch waited for that
// lock is read there, and none commits until this transaction ends. The batch's own read, before
// the locks, decides nothing (BlockRefRowsStatement).
func writeBlockRefBatch(ctx context.Context, database *store.Store, batch []blockRefRow) (int64, error) {
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin the block reference batch: %w", err)
	}
	defer tx.Rollback(ctx)
	documents := make([]string, 0, len(batch))
	for _, row := range batch {
		documents = append(documents, row.artifactID)
	}
	if err := lockBlockDocuments(ctx, tx, documents); err != nil {
		return 0, err
	}
	held, err := heldBlockRefRows(ctx, tx, batch)
	if err != nil {
		return 0, err
	}
	if len(held) == 0 {
		return 0, nil
	}
	tuples := make([]graphstore.Tuple, 0, len(held))
	artifacts := make([]string, 0, len(held))
	blockIDs := make([]string, 0, len(held))
	kinds := make([]string, 0, len(held))
	toKinds := make([]string, 0, len(held))
	toIDs := make([]string, 0, len(held))
	addresses := make([]string, 0, len(held))
	for _, row := range held {
		tuples = append(tuples, graphstore.Tuple{
			FromKind: refs.BlockNodeKind, FromID: row.address, Kind: row.kind,
			ToKind: row.toKind, ToID: row.toID,
			At: row.createdAt, Who: backfillActor, SourceEvent: row.event,
			LegacySourceSeq: row.sourceSeq, Asserted: true,
		})
		artifacts = append(artifacts, row.artifactID)
		blockIDs = append(blockIDs, row.blockID)
		kinds = append(kinds, row.kind)
		toKinds = append(toKinds, row.toKind)
		toIDs = append(toIDs, row.toID)
		addresses = append(addresses, row.address)
	}
	if err := graphstore.Write(ctx, tx, nil, tuples); err != nil {
		return 0, fmt.Errorf("append the tuples of a block reference batch: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		update block_refs r
		set node_kind = $7, node_address = p.address
		from unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[])
			as p (artifact_id, block_id, kind, to_kind, to_id, address)
		where r.artifact_id = p.artifact_id::uuid and r.block_id = p.block_id
		  and r.kind = p.kind and r.to_kind = p.to_kind and r.to_id = p.to_id
	`, artifacts, blockIDs, kinds, toKinds, toIDs, addresses, refs.BlockNodeKind); err != nil {
		return 0, fmt.Errorf("name the nodes of a block reference batch on their rows: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit a block reference batch: %w", err)
	}
	return int64(len(held)), nil
}

// heldBlockRefRows reads again, under the locks lockBlockDocuments took, which rows of the batch
// are still there, still name no node, are still links out of a block whose node stands
// (blockNodeStands) and are rows of a document that is not retired, locks each of them `for
// update` in key order, and answers them in the batch's own order (HeldBlockRefRowsStatement). The
// rest of a row is what the batch read: a version write keeps a surviving row's dates and
// source_seq, and a row it inserts names its node (refs' queueBlockRefs), so a row that still
// names no node is one no version has written since.
func heldBlockRefRows(ctx context.Context, tx pgx.Tx, batch []blockRefRow) ([]blockRefRow, error) {
	artifacts := make([]string, 0, len(batch))
	blockIDs := make([]string, 0, len(batch))
	kinds := make([]string, 0, len(batch))
	toKinds := make([]string, 0, len(batch))
	toIDs := make([]string, 0, len(batch))
	for _, row := range batch {
		artifacts = append(artifacts, row.artifactID)
		blockIDs = append(blockIDs, row.blockID)
		kinds = append(kinds, row.kind)
		toKinds = append(toKinds, row.toKind)
		toIDs = append(toIDs, row.toID)
	}
	rows, err := tx.Query(ctx, HeldBlockRefRowsStatement, artifacts, blockIDs, kinds, toKinds, toIDs)
	if err != nil {
		return nil, fmt.Errorf("read the block references of a batch again under their documents' locks: %w", err)
	}
	keys, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) ([5]string, error) {
		var key [5]string
		err := row.Scan(&key[0], &key[1], &key[2], &key[3], &key[4])
		return key, err
	})
	if err != nil {
		return nil, fmt.Errorf("scan the block references of a batch read again: %w", err)
	}
	still := make(map[[5]string]struct{}, len(keys))
	for _, key := range keys {
		still[key] = struct{}{}
	}
	held := make([]blockRefRow, 0, len(keys))
	for _, row := range batch {
		if _, ok := still[[5]string{row.artifactID, row.blockID, row.kind, row.toKind, row.toID}]; ok {
			held = append(held, row)
		}
	}
	return held, nil
}

// HeldBlockRefRowsStatement is heldBlockRefRows' read of the rows of a batch, the document of $1
// and the block, kind, far kind and far id of $2 to $5 beside it, that still name no node, are
// still links out of a block whose node stands (blockNodeStands) and whose document is not retired
// (refs.DocumentRetired), each locked `for update`, in key order.
//
// It is the read that decides whether the batch writes a retired document's rows, and it writes
// none of them: a retired document keeps its rows as they stood when it was retired. It runs after
// lockBlockDocuments took the documents' owner locks, the lock docs' RetireDocument takes
// (lockArtifactOwner), in a statement of its own, whose snapshot is taken once those locks are
// held: a retirement that committed before it is read, and one that has not waits for the batch's
// transaction to end. The selection's own filter (BlockRefRowsStatement) was read before the
// locks, so a document retired since passes it, and this read is what leaves it out.
var HeldBlockRefRowsStatement = `
		select r.artifact_id::text, r.block_id, r.kind, r.to_kind, r.to_id
		from block_refs r
		join unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[])
			as p (artifact_id, block_id, kind, to_kind, to_id)
			on r.artifact_id = p.artifact_id::uuid and r.block_id = p.block_id
			and r.kind = p.kind and r.to_kind = p.to_kind and r.to_id = p.to_id
		where r.node_kind is null and ` + blockNodeStands(`r`) + `
		  and not ` + refs.DocumentRetired(`r.artifact_id`) + `
		order by r.artifact_id, r.block_id, r.to_kind, r.to_id, r.kind
		for update of r
	`

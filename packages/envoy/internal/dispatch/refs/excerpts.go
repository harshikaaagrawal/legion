package refs

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// MentionExcerpts is, for each target the mentions located in markdown name, the innermost of
// blocks holding its first mention that lies inside a block - the block with the tightest byte
// range - as the references route shows it: the block's id and its markdown as BlockExcerpt cuts
// it. A target none of whose mentions lies inside a block has none. The block is
// any of blocks, not only a graph node: PlanBlocks makes no node of a block whose id is past
// text.MaxBlockIDBytes, empty or unstorable, nor of a later holder of a repeated id
// (uniqueBlocks), and writes the mention from the innermost node holding it, if any. Such a block
// still gives the excerpt, so its excerpt_block_id can name a block the graph does not hold.
// located is Mentions of markdown, the one reading a version's index takes, and origins the
// server's, whose dashboard URLs the excerpt is cut around (BlockExcerpt).
func MentionExcerpts(markdown string, blocks []model.ArtifactBlock, located []text.Located, origins text.Origins) map[Target]model.GraphExcerpt {
	starts := make([]int, len(located))
	for i, mention := range located {
		starts[i] = mention.Offset
	}
	holders := innermostBlocks(blocks, starts)
	excerpts := make(map[Target]model.GraphExcerpt)
	for i, mention := range located {
		if holders[i] < 0 {
			continue
		}
		target, ok := TargetOf(mention.Ref)
		if !ok {
			continue
		}
		if _, found := excerpts[target]; found {
			continue
		}
		block := blocks[holders[i]]
		excerpts[target] = model.GraphExcerpt{
			BlockID: block.ID,
			Text:    BlockExcerpt(markdown[block.From:block.To], origins),
		}
	}
	return excerpts
}

// RecordExcerpts stores, on the mentions the document fromID writes, the excerpt excerpts holds
// for each target, or none, as of the document's version: the excerpt GET /api/v1/references
// answers that mention with. It reads the document's mention rows, its latest version
// (artifact_versions) and its freshness (reference_excerpt_freshness), and writes, in one
// statement, by the record rule every recorder of this build keeps:
//
//  1. Where the document's latest version is above version, it writes nothing and answers no
//     target. The reconciliation calls it under the document owner's lock with the version it
//     listed, so it then read an older version than the latest, and its next pass lists the
//     document at the newer one. A version write, the block-index pass and the forms drain record
//     the latest version under that lock by construction, and queue rules 2 to 6 alone
//     (QueueRecordExcerpts).
//  2. It writes each row that is owed (excerpt_version null): the block and the text excerpts
//     holds for the target, null where it holds none, stamped version.
//  3. Where the document's freshness is missing or below version, it also writes, the same way,
//     each row stamped below version whose block and text differ from excerpts'.
//  4. It writes no column of any other row. A row stamped below version whose cut is unchanged
//     holds version's cut already. A row stamped at version or above keeps what that version's
//     write stored: a re-index of a version already indexed - the block index of a document owed
//     one, the forms drain (docs.Service.drainFormsDocument) - reads the same text and the same
//     blocks, and the excerpt that version's write stored was cut as the block's own row was
//     (PlanBlocks writes a block's excerpt only when its text changed), where a cut that moved
//     since (BlockExcerpt) would rewrite the mention's excerpt and leave the block's own as it
//     was.
//  5. It sets the document's freshness to version where it is missing or below it, and writes no
//     freshness row otherwise.
//  6. It deletes the document's owed row (reference_excerpt_owed, OweExcerpts) where version is at
//     or above the version that row owes. Rule 5 has moved the freshness to version by then, which
//     ends the owed state by itself; the delete keeps the table to the documents still owed.
//
// So the pass that records a version too large to cut, or an unrendered one, which owed its
// document in one row and wrote none of its mention rows (OweExcerpts), writes each mention row
// once where its cut changed or it is owed, and leaves every other row as it was: the version
// moved no freshness, so rule 3 applies, and every row is stamped below version.
//
// Each row keeps the contract of the release before this one, which reads and writes the same
// rows during a roll and after a rollback: a null excerpt_version is owed, and a set one, s, says
// that the row holds, for every version of its document from s to the latest that a writer of
// either build recorded, the cut that version's write made, or the cut of the text a
// reconciliation read at s (it cuts the document's live text, which can hold an edit not yet
// saved as a version). A document owed whole (OweExcerpts) is the one exception: its latest
// version has been recorded by no writer, its rows hold the cuts of the versions before it, and
// no reader of this build serves them (StoredExcerpts) until its pass records it. That build
// reads no owed row, so while a process of it lives the version write sets each row null as well
// (ClearExcerpts), and a process of it that starts later owes the document's rows in the first
// pass its MarkStaleExcerpts makes, the document's freshness being below its latest version. The
// freshness is the stamp that build puts on every row, kept once for the document. Where it is
// version, this build checked every row at version, and a row stamped below it is one this build
// left as it was, which that build alone would have stamped version and its guard
// (excerpt_version null or below version) would skip; so a replay of a version this build
// checked, and a reconciliation whose live text holds an unsaved edit, write only owed rows, as
// that guard does. Where it is behind - a new version, or the block-index pass after a version too
// large to cut, which checks no cut and moves no freshness - a row that build's reconciliation
// wrote from an older or a live text differs, and is written at the step that build writes it.
//
// A reconciliation of the previous build takes no owner lock and reads no latest version, and the
// record needs no lock of its own against it. Its write of a row this build's version write left as
// it was lands stamped at the older version it listed, with the cut of the text it read: the row's
// cut of this build's version is its cut of that older one (rule 4 left it), so the write stores
// that same cut, or the cut of an edit not yet saved, which the next version write of the document
// compares under rule 3 and rewrites, as that build's own next version would. A row this build
// writes takes its row lock in its own update, and that build's guard then skips it, as on that
// build alone. Its guard also admits a row that a version too large to cut, written while a
// process of that build lives, set null (ClearExcerpts) while it read an older version, and stores
// the older read's cut there until the recorder of the latest version - the block-index pass the
// large version owes, or the reconciliation - writes the latest cut (rule 3 here, its guard
// there): no writer of this build moves the document's freshness to that version before that
// recorder, since neither OweExcerpts nor ClearExcerpts writes one, and MarkStaleExcerpts writes
// none while the document owes an excerpt, by a mention row or whole (markStaleDocumentStatement).
// It does the same over a row MarkStaleExcerpts owed. Where the marking owed that row after that
// read, so that it fell between that read and that record, that order needs a pass that outlived
// the session holding its lease, as when its lease connection broke while the pass went on: both
// builds run each reconciliation pass - its read, its record, and in a process's first pass the
// marking - under one lease (docs.ReferenceExcerptLease), which a pass holds on a connection of
// its own until it returns. Rule 1 under the owner lock keeps this build's own reconciliation out
// of that race. A document owed whole that holds no null row, which a version leaves only while no
// process of that build lives, is listed by no reconciliation of that build.
//
// It returns the targets whose excerpt the route answers differently after the write, in kind and
// id order: the route serves a row's stored block and text only once its version is set and its
// text is not null (StoredExcerpts), and the document's name otherwise, so a row moves when what it
// served before differs from what it serves now. It judges what a row served before by the row's
// own stamp, so for a document owed whole, whose rows the route answered with the document's name
// until this record, it names only the rows it writes, as though their stored excerpts had been
// served; the reconciliation, its one caller in the server, appends no event and names what it
// moves nowhere. A version write names the targets on its event; one that writes in a write phase
// works them out first (ExcerptsMoved), which reads the owed state, and queues the statement alone
// (QueueRecordExcerpts).
func RecordExcerpts(ctx context.Context, q Queryer, fromID string, version int, excerpts map[Target]model.GraphExcerpt) ([]Target, error) {
	kinds, ids, blockIDs, texts := ExcerptColumns(excerpts)
	moved, err := scanTargets(q.Query(ctx, recordExcerptsStatement, fromID, version, kinds, ids, blockIDs, texts))
	if err != nil {
		return nil, fmt.Errorf("record reference excerpts of %s: %w", fromID, err)
	}
	return moved, nil
}

// QueueRecordExcerpts queues, on a write phase's batch, the record rule's writes (RecordExcerpts'
// rules 2 to 6) for the document fromID's version, without the targets they move, which the writer
// worked out in its read phase (ExcerptsMoved): each owed row written, each row stamped below
// version whose cut differs written where the document's freshness is missing or below version,
// no other row written, the freshness moved to version, and the document's owed row deleted where
// version is at or above it. It reads no version (rule 1), so its caller must record the
// document's latest version, and no other recorder of this build may write the document before the
// caller commits; a reconciliation of the previous build needs no lock against it
// (RecordExcerpts). A version write, the block-index pass and the forms drain meet both under the
// document owner's lock, which every recorder of this build but the seed takes before it writes a
// document that exists: a version write numbers its version under it; the block-index pass, which
// the forms drain runs too (docs' indexOwedDocument), reads again under it that the version it
// listed is still the latest; and the reconciliation records under it (docs'
// recordReconciledExcerpts). A version write that creates the document needs no lock for it, since
// no other transaction sees the document until it commits. The seed takes no owner lock: it writes
// the database alone, filling an empty one that no server serves while it runs (cmd/dispatch-seed).
// Its statement reads the mention rows and the freshness as they stand when it runs, after the
// reconciliation of the references queued before it.
func QueueRecordExcerpts(b *store.WriteBatch, fromID string, version int, excerpts map[Target]model.GraphExcerpt) {
	kinds, ids, blockIDs, texts := ExcerptColumns(excerpts)
	b.Queue("record reference excerpts of "+fromID, queueRecordExcerptsStatement, fromID, version, kinds, ids, blockIDs, texts)
}

// unnestedExcerpts is e, the excerpts $3 to $6 hold as the four parallel arrays ExcerptColumns
// makes of them, one row a target: the opening of both recorders' statements.
const unnestedExcerpts = `with e(kind, id, block_id, text) as (select * from unnest($3::text[], $4::text[], $5::text[], $6::text[]))`

// freshnessBelowVersion is rule 3's test (RecordExcerpts): whether the freshness of the document
// $1 is missing or below the version $2, read through reference_excerpt_freshness's key. Both
// recorders' statements and ExcerptsMoved read it.
const freshnessBelowVersion = `not exists (select 1 from reference_excerpt_freshness f where f.artifact_id = $1::text::uuid and f.version >= $2)`

// raiseFreshness ends an insert into reference_excerpt_freshness, aliased f, of a document's
// version: a row of a lower version is moved to it, and one at that version or above is left as
// it is, so no write moves a document's freshness back. The record rule's rule 5 and
// markStaleDocumentStatement write the freshness with it.
const raiseFreshness = `on conflict (artifact_id) do update set version = excluded.version where f.version < excluded.version`

// documentOwedWhole is whether the document whose uuid the SQL expression id names is owed its
// excerpts whole (OweExcerpts): it has an owed row (reference_excerpt_owed) whose version is above
// its freshness (reference_excerpt_freshness), a missing freshness read as 0, each read through its
// key. A record that moves the freshness to the owed version, of this build or of the release
// before, which deletes no owed row, so ends the state.
func documentOwedWhole(id string) string {
	return `exists (select 1 from reference_excerpt_owed o where o.artifact_id = ` + id + `
		and o.version > coalesce((select f.version from reference_excerpt_freshness f where f.artifact_id = o.artifact_id), 0))`
}

// documentHoldsMention is whether the document whose uuid the SQL expression id names writes a
// mention row of refs: a probe of refs_pkey that stops at its first row. It is a scalar subquery
// so that it stays a keyed probe of each document, which an exists can be planned out of as a
// hashed read of every row of refs (staleExcerptDocumentsQuery's lateral probe says the same).
func documentHoldsMention(id string) string {
	return `(select 1 from refs m where m.from_kind = 'artifact' and m.from_id = ` + id + `::text limit 1) is not null`
}

// recordRuleWrites is the record rule's writes (RecordExcerpts), the tail of both recorders'
// statements, which open with e, the excerpts as $3 to $6 unnest them, and document, one row
// holding recorded (rule 1 passes: the latest version of the document $1 is not above $2) and
// unchecked (rule 3 applies: its freshness is missing or below $2). cut is each mention row with
// the target's cut, null where e holds none, and what the row serves now. written's guard is in
// the update's own condition, so a row another transaction wrote meanwhile is judged as it
// stands once its lock is granted; every other part of the statement reads the one snapshot, so
// the freshness rule 3 reads is the one before rule 5's write. settled is rule 6, the delete of
// the document's owed row (OweExcerpts) through its key where $2 is at or above the version it
// owes. The statement answers the targets whose served answer the write moved.
const recordRuleWrites = `
	cut as (
		select r.to_kind, r.to_id, e.block_id, e.text,
		       case when r.excerpt_version is not null then r.excerpt_text end as served_text,
		       case when r.excerpt_version is not null and r.excerpt_text is not null then coalesce(r.excerpt_block_id, '') end as served_block
		from refs r left join e on e.kind = r.to_kind and e.id = r.to_id
		where r.from_kind = 'artifact' and r.from_id = $1::text and (select recorded from document)
	),
	written as (
		update refs r
		set excerpt_version = $2, excerpt_block_id = c.block_id, excerpt_text = c.text
		from cut c
		where r.from_kind = 'artifact' and r.from_id = $1::text and r.to_kind = c.to_kind and r.to_id = c.to_id
		  and (r.excerpt_version is null
		       or (r.excerpt_version < $2 and (select unchecked from document)
		           and (r.excerpt_block_id, r.excerpt_text) is distinct from (c.block_id, c.text)))
		returning r.to_kind, r.to_id, c.served_block, c.served_text, r.excerpt_text as text_after,
		          case when r.excerpt_text is not null then coalesce(r.excerpt_block_id, '') end as block_after
	),
	checked as (
		insert into reference_excerpt_freshness as f (artifact_id, version)
		select $1::text::uuid, $2 from document where recorded and unchecked
		` + raiseFreshness + `
	),
	settled as (
		delete from reference_excerpt_owed o
		where o.artifact_id = $1::text::uuid and o.version <= $2 and (select recorded from document)
	)
	select w.to_kind, w.to_id from written w
	where (w.served_block, w.served_text) is distinct from (w.block_after, w.text_after)
	order by w.to_kind, w.to_id`

// recordExcerptsStatement is RecordExcerpts' statement: the record rule with rule 1, which reads
// the document's latest version through artifact_versions' (artifact_id, number) key.
const recordExcerptsStatement = `
	` + unnestedExcerpts + `,
	document as (
		select (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = $1::text::uuid) <= $2 as recorded,
		       ` + freshnessBelowVersion + ` as unchecked
	),` + recordRuleWrites

// queueRecordExcerptsStatement is QueueRecordExcerpts' statement: the record rule's rules 2 to 6,
// whose callers record the latest version by construction.
const queueRecordExcerptsStatement = `
	` + unnestedExcerpts + `,
	document as (
		select true as recorded,
		       ` + freshnessBelowVersion + ` as unchecked
	),` + recordRuleWrites

// ExcerptsMoved is the targets whose served answer the record of the document fromID's version
// moves, worked out in a writer's read phase for the record it queues in its write phase right
// after its reconciliation of the document's references (QueueRecordExcerpts): what
// RecordExcerpts would return, and, for a document owed whole, each row the record leaves that
// serves an excerpt after it as well. held is the targets the document cites once that
// reconciliation is written (Replacement.Held), so a new edge, which holds no excerpt yet, is
// judged as an owed row. It reads, in one statement, the excerpts q holds on the document's edges,
// whether the document's freshness (reference_excerpt_freshness) is missing or below version, and
// whether the document is owed whole (documentOwedWhole), and applies the record rule's rules 2 to
// 4 to them: a row owed, or stamped below version where the freshness is missing or below it,
// serves excerpts' cut after the write, whether the record writes it or finds it holding that cut
// already, and every other row serves what it holds now. A document owed whole serves no row
// before the write (StoredExcerpts), and the record ends that state (rule 6), so each of its rows
// that serves an excerpt after the write moves, the rows the record leaves among them. It names
// each target whose served answer after the write differs from the one the rows it read serve, and
// writes nothing.
//
// Nothing in the writer's transaction writes those rows before the record, and the owner lock the
// writer holds keeps every other recorder of this build, and so every write of the freshness and
// of the owed row, out until it commits. A reconciliation of the previous build takes no lock and
// can record a row between the two phases; the answer still holds, since it is a statement about
// served answers: the record then writes excerpts' cut over that row, or finds it holding that cut
// already. The previous build alone has the same window between its own version write's phases
// and its own reconciliation.
func ExcerptsMoved(ctx context.Context, q Queryer, fromID string, version int, held []Target, excerpts map[Target]model.GraphExcerpt) ([]Target, error) {
	type storedExcerpt struct {
		version     *int
		block, text *string
	}
	rows, err := q.Query(ctx, excerptsMovedQuery, fromID, version)
	if err != nil {
		return nil, fmt.Errorf("read the reference excerpts of %s: %w", fromID, err)
	}
	defer rows.Close()
	stored := make(map[Target]storedExcerpt)
	// unchecked is whether rule 3 applies, and owedWhole whether the document is owed whole; a
	// document with no row reads neither, and then holds no stamped row either would apply to.
	unchecked, owedWhole := false, false
	for rows.Next() {
		var target Target
		var row storedExcerpt
		if err := rows.Scan(&target.Kind, &target.ID, &row.version, &row.block, &row.text, &unchecked, &owedWhole); err != nil {
			return nil, fmt.Errorf("scan a reference excerpt of %s: %w", fromID, err)
		}
		stored[target] = row
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the reference excerpts of %s: %w", fromID, err)
	}
	// servedFrom is the excerpt row serves from what it stores, and whether it serves one: its
	// block and text where its version is set and its text is not null, as StoredExcerpts serves
	// a row of a document not owed whole.
	servedFrom := func(row storedExcerpt) (model.GraphExcerpt, bool) {
		if row.version == nil || row.text == nil {
			return model.GraphExcerpt{}, false
		}
		excerpt := model.GraphExcerpt{Text: *row.text}
		if row.block != nil {
			excerpt.BlockID = *row.block
		}
		return excerpt, true
	}
	moved := []Target{}
	seen := make(map[Target]struct{}, len(held))
	for _, target := range held {
		if _, dup := seen[target]; dup {
			continue
		}
		seen[target] = struct{}{}
		row := stored[target]
		after, servedAfter := excerpts[target]
		// Rule 4: a row stamped at version or above, or below it where the freshness is version
		// or above, is left as it is and serves what it holds now: what it served before, unless
		// the document was owed whole.
		if row.version != nil && (*row.version >= version || !unchecked) {
			if !owedWhole {
				continue
			}
			after, servedAfter = servedFrom(row)
		}
		var before model.GraphExcerpt
		servedBefore := false
		if !owedWhole {
			before, servedBefore = servedFrom(row)
		}
		if servedBefore != servedAfter || (servedAfter && before != after) {
			moved = append(moved, target)
		}
	}
	slices.SortFunc(moved, func(a, b Target) int {
		return cmp.Or(strings.Compare(a.Kind, b.Kind), strings.Compare(a.ID, b.ID))
	})
	return moved, nil
}

// excerptsMovedQuery is ExcerptsMoved's read: each mention row of the document $1 with its
// excerpt, whether rule 3 applies at the version $2 (freshnessBelowVersion), and whether the
// document is owed whole (documentOwedWhole), the last two read once for the statement through
// their keys.
var excerptsMovedQuery = `
	select r.to_kind, r.to_id, r.excerpt_version, r.excerpt_block_id, r.excerpt_text,
	       ` + freshnessBelowVersion + `,
	       ` + documentOwedWhole("$1::text::uuid") + `
	from refs r
	where r.from_kind = 'artifact' and r.from_id = $1::text`

// ExcerptColumns is excerpts as the four parallel arrays a record statement unnests ($3 to $6 of
// RecordExcerpts' and QueueRecordExcerpts' statements): each target's kind, id, block id and
// text, at one index. The seed binds with it too the record statements of the releases before
// reference_excerpt_freshness and before reference_excerpt_owed, on a schema migrated without them.
func ExcerptColumns(excerpts map[Target]model.GraphExcerpt) (kinds, ids, blockIDs, texts []string) {
	kinds = make([]string, 0, len(excerpts))
	ids = make([]string, 0, len(excerpts))
	blockIDs = make([]string, 0, len(excerpts))
	texts = make([]string, 0, len(excerpts))
	for target, excerpt := range excerpts {
		kinds = append(kinds, target.Kind)
		ids = append(ids, target.ID)
		blockIDs = append(blockIDs, excerpt.BlockID)
		texts = append(texts, excerpt.Text)
	}
	return kinds, ids, blockIDs, texts
}

// StoredExcerpts is, by citing document, the excerpt stored on each mention of (toKind, toID) a
// document writes; a mention with none stored, one the reconciliation owes (excerpt_version null),
// and every mention of a document owed whole (documentOwedWhole: a version too large to cut, or an
// unrendered one, which OweExcerpts owed in one row and whose pass has not recorded it) is
// absent, so the route shows the document's name for each until the pass stores the latest
// excerpt, as it does for a null row. It reads the owed state from each row's own stamp and from
// the document's owed row, which it compares with the document's freshness
// (reference_excerpt_freshness), each read through its key; a row stamped below the freshness is
// no reason to leave a mention out. Every writer of this build keeps the contract of the release
// before on each row (RecordExcerpts: a set stamp s says the row holds the cut of every version of
// its document from s to the latest, but for a document owed whole), so a set excerpt_version
// behind its document's latest version is served: where this build left the row as it was, its
// cut is the latest version's, and a version written with no record, which no writer of either
// build makes, is owed by MarkStaleExcerpts in the first pass each process runs. It reads refs
// through refs_to alone.
//
// The release before reads the same rows with this statement less the owed row, which it does not
// know. While a process of it lives, a version that owes its document whole also sets each of its
// rows null (ClearExcerpts), so both builds hide them alike. A rollback to that release needs no
// code: the first pass each of its processes makes runs its MarkStaleExcerpts, which owes the rows
// of every document whose freshness is below its latest version, and every document owed whole is
// one, since its owed version is its latest and above its freshness; until that pass, that build
// serves the rows' stamped excerpts, of the version before.
//
// It answers for who: a citing document who may not see stores no excerpt here, and nor does a
// mention whose excerpt is a block who may not see, so its text is never answered and the route
// shows the document's name as it does for a mention with no excerpt. The citing document is
// read by its uuid through artifacts' primary key, since the store keys it by ref_key.
//
// The node is compared as values Postgres reads once, before the read, `(select $1::text)` and
// `(select $2::text)`, for the reason an inbound read of the graph compares its far end so
// (readEdgeRows): the plan made for the node in hand is then the plan made for any node, and
// Postgres keeps it from the sixth execution on. Bound as $1 and $2, the plan made for a node
// outside the most common values of refs.to_id was costed below the generic plan, whose estimate
// is the average over every node, so the read of such a node was planned again on every
// execution: 0.9 to 1.6 ms of planning against 0.3 ms to run, over the read-cost corpus, for a node
// that missed that list by the luck of the sample (check c-read-cost).
func StoredExcerpts(ctx context.Context, q Queryer, who model.Actor, toKind, toID string) (map[string]model.GraphExcerpt, error) {
	rows, err := q.Query(ctx, `
		select r.from_id, coalesce(r.excerpt_block_id, ''), r.excerpt_text from refs r
		join artifacts a on a.id = r.from_id::uuid
		where r.to_kind = (select $1::text) and r.to_id = (select $2::text) and r.from_kind = 'artifact'
		  and r.excerpt_text is not null and r.excerpt_version is not null
		  and `+citingDocumentNotOwedWhole+`
		  and `+VisibleKind("artifact", "a.ref_key", "$3")+`
		  and `+VisibleKind("block", `a.ref_key || '#' || r.excerpt_block_id`, "$3")+`
	`, toKind, toID, VisibilityArg(who))
	if err != nil {
		return nil, fmt.Errorf("read reference excerpts: %w", err)
	}
	defer rows.Close()
	excerpts := make(map[string]model.GraphExcerpt)
	for rows.Next() {
		var fromID string
		var excerpt model.GraphExcerpt
		if err := rows.Scan(&fromID, &excerpt.BlockID, &excerpt.Text); err != nil {
			return nil, fmt.Errorf("scan reference excerpt: %w", err)
		}
		excerpts[fromID] = excerpt
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read reference excerpts: %w", err)
	}
	return excerpts, nil
}

// citingDocumentNotOwedWhole is StoredExcerpts' test that the citing document a, a row of
// artifacts, is not owed whole (documentOwedWhole), its owed row and freshness read through their
// keys by its uuid.
var citingDocumentNotOwedWhole = `not ` + documentOwedWhole("a.id")

// ExcerptDrift is a document some of whose mentions are owed an excerpt, with its latest version's
// number when it was listed, and whether a backoff row (reference_excerpt_backoff) stands for it,
// of that version or an older one: the row the reconciliation deletes once it records the
// document.
type ExcerptDrift struct {
	FromID    string
	Version   int
	BackedOff bool
}

// driftedExcerptsAtQuery lists, in id order, the documents that owe excerpts: those some of whose
// mentions hold no excerpt version (excerpt_version is null), through the partial index
// refs_excerpt_drift, which holds exactly those rows, and those owed whole (OweExcerpts) that hold
// a mention, through a read of reference_excerpt_owed whole, each owed row's freshness read
// through its key and its mention through a probe of refs_pkey (documentHoldsMention). The owed
// table holds a row only while its document waits for its pass, beside the rows the release
// before's records leave behind at or below the freshness they wrote, so once the reconciliation
// has caught up, the index is empty, the owed table holds only those rows, and the query reads
// nothing else. A document owed whole that holds no mention has nothing to record, and one the
// release before removed, whose ForgetDocument knows no owed row, holds no mention either, so
// neither is listed. A document whose backoff row names its latest version and is not yet due by
// the moment the caller passes ($2, the database's now() where null) is left out, so the limit is
// spent on documents a batch can still record; a row naming an older version is a failure of a
// version the document has since replaced, and holds nothing back. The exclusion is an anti-join
// inside the limited distinct, so it is judged only for the documents the two arms list, and a
// plan that merges the ordered walk of refs_excerpt_drift with the owed rows, sorted once read,
// stops after limit documents, whatever the visibility map says; the backoff table holds only
// failing documents and is read whole once.
var driftedExcerptsAtQuery = `
	select d.from_id,
	       (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = d.from_id::uuid),
	       exists (select 1 from reference_excerpt_backoff b where b.artifact_id = d.from_id::uuid)
	from (
		select distinct owing.from_id
		from (
			select r.from_id from refs r
			where r.from_kind = 'artifact' and r.excerpt_version is null
			union all
			select o.artifact_id::text from reference_excerpt_owed o
			where o.version > coalesce((select f.version from reference_excerpt_freshness f where f.artifact_id = o.artifact_id), 0)
			  and ` + documentHoldsMention("o.artifact_id") + `
		) owing
		where not exists (
			select 1 from reference_excerpt_backoff b
			where b.artifact_id = owing.from_id::uuid and b.next_attempt_at > coalesce($2::timestamptz, now())
			  and b.version = (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = b.artifact_id)
		)
		order by owing.from_id
		limit $1
	) d
	order by d.from_id`

// DriftedExcerptsAt lists, in id order and at most limit, the documents that owe excerpts and
// that are not waiting out a backoff (DeferExcerptsAt): every mention indexed before migration
// 0092, each one rebuild-refs inserts, one a version write of a process beside a build that reads
// no owed row set null (ClearExcerpts), one MarkStaleExcerpts found behind, and each document a
// version too large to cut, or an unrendered one, owed whole (OweExcerpts).
//
// at is the moment a backoff is judged due by: nil, as the reference-excerpt reconciliation passes
// in production, is the database's own now(), the clock DeferExcerptsAt stamps a retry by where it
// is given no moment, so every next_attempt_at is written and judged on one clock and no process's
// clock, however far it is off the database's, moves a retry. A test passes a fake's reading,
// which it also defers with, so a row written base ahead of a moment is due exactly base later.
func DriftedExcerptsAt(ctx context.Context, q Queryer, limit int, at *time.Time) ([]ExcerptDrift, error) {
	rows, err := q.Query(ctx, driftedExcerptsAtQuery, limit, at)
	if err != nil {
		return nil, fmt.Errorf("list drifted reference excerpts: %w", err)
	}
	defer rows.Close()
	drifted := []ExcerptDrift{}
	for rows.Next() {
		var document ExcerptDrift
		if err := rows.Scan(&document.FromID, &document.Version, &document.BackedOff); err != nil {
			return nil, fmt.Errorf("scan drifted reference excerpt: %w", err)
		}
		drifted = append(drifted, document)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list drifted reference excerpts: %w", err)
	}
	return drifted, nil
}

// DeferExcerptsAt records that the reconciliation could not read or record the document fromID at
// version, so DriftedExcerptsAt leaves it out until its next attempt: base after its first failure
// at that version, doubling with each failure after, never more than ceiling, plus up to a fifth
// again of random jitter so documents that failed together are not retried together. A row of an
// older version is replaced and counts from one again: the document has a version that has not
// failed yet. The exponent is held at 30, past which every delay a caller passes is the ceiling,
// so the doubling never leaves double precision.
//
// at is the moment the wait counts from, the deferral's own: nil, as the reconciliation passes in
// production, is the database's now() of the statement that defers, so a document deferred late
// in a long pass still waits its whole backoff, and the retry is on the clock DriftedExcerptsAt
// and NextExcerptRetryAt judge it by. A test passes a fake's reading, so that it moves its clock
// past a backoff instead of waiting out a minute of the database's.
func DeferExcerptsAt(ctx context.Context, q Execer, fromID string, version int, base, ceiling time.Duration, at *time.Time) error {
	if _, err := q.Exec(ctx, `
		insert into reference_excerpt_backoff as b (artifact_id, version, attempts, next_attempt_at)
		values ($1::uuid, $2, 1, coalesce($5::timestamptz, now()) + make_interval(secs => least($3::float8, $4::float8) * (1 + 0.2 * random())))
		on conflict (artifact_id) do update set
			version = excluded.version,
			attempts = case when b.version = excluded.version then b.attempts + 1 else 1 end,
			next_attempt_at = coalesce($5::timestamptz, now()) + make_interval(secs => least(
				$3::float8 * power(2, case when b.version = excluded.version then least(b.attempts, 30) else 0 end),
				$4::float8
			) * (1 + 0.2 * random()))
	`, fromID, version, base.Seconds(), ceiling.Seconds(), at); err != nil {
		return fmt.Errorf("defer the reference excerpts of %s: %w", fromID, err)
	}
	return nil
}

// ClearExcerptBackoff deletes the backoff row of the document fromID, once the reconciliation has
// recorded its excerpts.
func ClearExcerptBackoff(ctx context.Context, q Execer, fromID string) error {
	if _, err := q.Exec(ctx, `delete from reference_excerpt_backoff where artifact_id = $1::uuid`, fromID); err != nil {
		return fmt.Errorf("clear the reference excerpt backoff of %s: %w", fromID, err)
	}
	return nil
}

// documentOwes is whether the document whose uuid the SQL expression id names owes excerpts, as
// the drift lists it (driftedExcerptsAtQuery): a mention row of it holds no excerpt version, read
// through refs_excerpt_drift, or it is owed whole (documentOwedWhole) and holds a mention
// (documentHoldsMention). The retry reads count a backoff row by it.
func documentOwes(id string) string {
	return `(exists (select 1 from refs r where r.from_kind = 'artifact' and r.excerpt_version is null and r.from_id = ` + id + `::text)
		or (` + documentOwedWhole(id) + ` and ` + documentHoldsMention(id) + `))`
}

// settledExcerptBackoff opens both retry reads with settled, the delete of every backoff row whose
// document owes nothing (documentOwes), and countedExcerptBackoff ends both with the backoff rows
// that still count, aliased b: those of a document that owes, of its latest version.
var (
	settledExcerptBackoff = `
		with settled as (
			delete from reference_excerpt_backoff b
			where not ` + documentOwes("b.artifact_id") + `
		)`
	countedExcerptBackoff = `
		from reference_excerpt_backoff b
		where b.version = (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = b.artifact_id)
		  and ` + documentOwes("b.artifact_id")
)

// nextExcerptRetryQuery is NextExcerptRetry's statement, and nextExcerptRetryAtQuery
// NextExcerptRetryAt's, the wait from $1.
var (
	nextExcerptRetryQuery   = settledExcerptBackoff + ` select min(b.next_attempt_at) ` + countedExcerptBackoff
	nextExcerptRetryAtQuery = settledExcerptBackoff + `
		select round(extract(epoch from min(b.next_attempt_at) - coalesce($1::timestamptz, now())) * 1000000)::bigint ` + countedExcerptBackoff
)

// NextExcerptRetry is when the earliest document the reconciliation deferred (DeferExcerptsAt)
// and still owes (documentOwes) falls due, and the zero time when none does: the one timer the
// reconciliation holds while it waits for no write. A backoff row of an older version than the
// document's latest does not count: that document is listed now, and the batch that just ran
// either took it or was full. It first deletes the rows of documents that owe nothing any more - a
// later version write cut their excerpts, or the document is gone - which no success of the
// reconciliation's own would reach, and keeps the row of a document owed whole; the table holds
// only documents that failed, so both statements read a few rows. The reconciliation reads it
// where it stamps and judges every retry on the database's now(), as in production; where it
// judges by a moment of its own, a test's fake's, it reads NextExcerptRetryAt, which answers the
// wait from that moment rather than a time.
func NextExcerptRetry(ctx context.Context, q Queryer) (time.Time, error) {
	var next *time.Time
	if err := q.QueryRow(ctx, nextExcerptRetryQuery).Scan(&next); err != nil {
		return time.Time{}, fmt.Errorf("read the next reference excerpt retry: %w", err)
	}
	if next == nil {
		return time.Time{}, nil
	}
	return *next, nil
}

// NextExcerptRetryAt is how long from at until the earliest document the reconciliation deferred
// (DeferExcerptsAt) and still owes (documentOwes) falls due, and whether one does: the one timer
// the reconciliation holds while it waits for no write. The wait is measured on the clock the
// retry was stamped by, at, or the database's now() where at is nil, so the caller adds it to its
// own clock and no skew between the two moves the timer; a retry already due is a wait of zero or
// less. A backoff row of an older version than the document's latest does not count: that
// document is listed now, and the batch that just ran either took it or was full. It first
// deletes the rows of documents that owe nothing any more - a later version write cut their
// excerpts, or the document is gone - which no success of the reconciliation's own would reach,
// and keeps the row of a document owed whole; the table holds only documents that failed, so both
// statements read a few rows.
func NextExcerptRetryAt(ctx context.Context, q Queryer, at *time.Time) (wait time.Duration, owed bool, err error) {
	var micros *int64
	if err := q.QueryRow(ctx, nextExcerptRetryAtQuery, at).Scan(&micros); err != nil {
		return 0, false, fmt.Errorf("read the next reference excerpt retry: %w", err)
	}
	if micros == nil {
		return 0, false, nil
	}
	return time.Duration(*micros) * time.Microsecond, true, nil
}

// OweExcerpts queues, on a write phase's batch, the owe of every excerpt the document fromID's
// version owes, in one row keyed by the document rather than on each mention row: what a version
// write that cannot cut its excerpts leaves, one too large to cut in its request or an upload
// whose replacement left the document as it was (docs' replaceVersionRefs). It raises the
// document's owed row (reference_excerpt_owed) to version, and never lowers it, so the document is
// owed whole (documentOwedWhole) until a record of version or above moves its freshness there
// (RecordExcerpts' rules 5 and 6). It writes no row of refs. StoredExcerpts serves no mention of an
// owed document, so the route uses the document's name until the reconciliation or the block-index
// pass records the latest excerpt; the drift lists the document (DriftedExcerptsAt); and that pass
// writes each mention row once where its cut changed, and leaves every other row as it was. It
// checks no cut, so it leaves the document's freshness as it is.
//
// In the same statement it calls pg_notify on dispatch_excerpts_owed where the document holds a
// mention row (documentHoldsMention), as ClearExcerpts does, which wakes the reconciliation in
// every process at commit; no row of refs announces this owe (refs_excerpts_owed_notify, migration
// 0153, fires on a null excerpt_version alone), and a document with no mention row has nothing to
// record. The release before reads no owed row: while a process of it lives the caller queues
// ClearExcerpts as well (processes.ExcerptsOwedByRow), and what a rollback to it does is
// StoredExcerpts' to say.
func OweExcerpts(b *store.WriteBatch, fromID string, version int) {
	b.Queue("owe the reference excerpts of "+fromID, `
		with owed as (
			insert into reference_excerpt_owed as o (artifact_id, version) values ($1::text::uuid, $2)
			on conflict (artifact_id) do update set version = excluded.version where o.version < excluded.version
		)
		select pg_notify('dispatch_excerpts_owed', '')
		where `+documentHoldsMention("$1")+`
	`, fromID, version)
}

// ClearExcerpts queues, on a write phase's batch, the mark of every mention the document fromID
// writes as owed an excerpt, keeping the payload each holds for the reconciliation to overwrite:
// the owe of the release before, which reads the owed state from each mention row alone. A version
// write that cannot cut its excerpts queues it beside OweExcerpts while a process of that release
// lives (processes.ExcerptsOwedByRow, docs' replaceVersionRefs), so that build serves no excerpt of
// an older version and its reconciliation lists the document. StoredExcerpts does not serve a row
// while excerpt_version is null, so the route uses the document's name until the reconciliation or
// the block-index pass records the latest excerpt. It checks no cut, so it leaves the document's
// freshness (reference_excerpt_freshness) as it is.
//
// It queues two statements. The first takes `for no key update` every mention row of the document
// in key order, the order a writer of the previous build takes them in: its reconciliation, which
// takes no owner lock, when its one update, of the owed rows and the rows stamped below its
// version, runs the generic Index Scan of refs_pkey. Two writers that take their rows in one order
// never each hold a row that the other waits for, the cycle that Postgres ends by killing one of
// them, so the owe waits for such a reconciliation at the first row both take. A lock of the owed
// rows alone leaves that cycle open: the owe holds an owed row while its update waits on a stamped
// row before it that the reconciliation writes, and the reconciliation then waits on the owed row.
// The lock in key order closes the cycle only for the rows the owe has not locked before it:
// Replacement.Queue deletes the document's dropped edges earlier in the same batch
// (replaceVersionRefs), so the owe already holds those rows' locks when the first statement runs,
// and a cycle through one of them stays open (the first case below). The second, a statement of
// its own so that it reads what that reconciliation committed, sets null only the rows not owed
// already, so a second version too large to cut before any drain writes no row, and calls
// pg_notify on dispatch_excerpts_owed where the document holds a mention row (a probe of
// refs_pkey), which wakes the reconciliation in every process at commit; a document with no
// mention row wakes nothing, as that build's update of no row wakes nothing. A row it sets null
// announces itself there too (refs_excerpts_owed_notify, migration 0153), and Postgres folds the
// two into one notification; the call is what wakes the reconciliation where every row was owed
// already and the statement writes none.
//
// Two writers of the previous build can still meet the owe in a deadlock (SQLSTATE 40P01, which
// ends one of the two; a version write so ended answers 500), a cost of a roll and of a rollback:
//
//   - The previous build's reconciliation on a custom plan, or through a dropped edge. For a
//     document among from_id's most common values, Postgres can choose a Bitmap Heap Scan in the
//     first five runs of the statement on a connection, which takes the rows in heap order. On the
//     generic Index Scan, where the version drops an edge that the reconciliation's update writes,
//     the reconciliation can hold a row A while the owe already holds the dropped edge C, after A
//     in key order: the reconciliation then waits on C and the first statement here on A. The
//     previous build alone has the same deadlocks, between its own ClearExcerpts and its
//     reconciliation when the two take different plans, and through a dropped edge, since its own
//     version write deletes the dropped edges before its ClearExcerpts. After the roll, this
//     build's reconciliation holds the document owner's lock, as ClearExcerpts' caller does, so
//     the case ends with the roll.
//   - The previous build's MarkStaleExcerpts at a process start: a restart of that build during the
//     roll, or a rollback. It is one update over every artifact mention stamped below its
//     document's latest version, which after this build has run includes every row this build left
//     as it was, and it holds each row's lock until it ends. A version write of such a document
//     waits for it. A writer of this build that locks two rows of one document in key order (the
//     first statement here, or a rendered version that writes two rows) can meet it in a cycle,
//     depending on the order its scan takes. Where the marking is the one ended, its next pass
//     tries again, and the rows it did not owe still hold their current cut.
func ClearExcerpts(b *store.WriteBatch, fromID string) {
	b.Queue("lock the reference excerpts of "+fromID, `
		select 1 from refs where from_kind = 'artifact' and from_id = $1
		order by to_kind, to_id
		for no key update
	`, fromID)
	b.Queue("mark the reference excerpts of "+fromID+" owed", `
		with owed as (
			update refs set excerpt_version = null
			where from_kind = 'artifact' and from_id = $1 and excerpt_version is not null
		)
		select pg_notify('dispatch_excerpts_owed', '')
		where exists (select 1 from refs where from_kind = 'artifact' and from_id = $1)
	`, fromID)
}

// staleExcerptsBatch is how many documents one transaction of MarkStaleExcerpts takes. A batch
// then holds at most that many owner locks, and a version write of one of its documents waits for
// one batch at most: for each document a read of its latest version, freshness and owed row through
// their keys, one update and one read of its rows through refs_pkey, and at most one freshness
// write.
const staleExcerptsBatch = 100

// staleExcerptsWalkStart is where MarkStaleExcerpts' walk of artifacts' primary key starts: the
// nil uuid, which no artifact has, since gen_random_uuid never makes it, so the walk starts before
// every document.
const staleExcerptsWalkStart = "00000000-0000-0000-0000-000000000000"

// staleExcerptsSeams is a test's hold on one call of MarkStaleExcerpts, carried in the call's
// context (withStaleExcerptsSeams) so that tests running beside each other each hold their own
// call; production carries none. batch, where above zero, is how many documents a batch takes in
// place of staleExcerptsBatch. locked, where set, runs inside each batch's transaction once the
// batch holds its documents' owner locks and before it reads them again, with that transaction and
// the batch's documents in id order. between, where set, runs after each batch commits and before
// the next one reads, with the documents of the batch that committed.
type staleExcerptsSeams struct {
	batch   int
	locked  func(tx pgx.Tx, documents []string)
	between func(documents []string)
}

// staleExcerptsSeamsKey is the context key withStaleExcerptsSeams stores seams under.
type staleExcerptsSeamsKey struct{}

// StaleExcerptsReport records what one call of MarkStaleExcerpts did across its batches: how many
// non-empty batches it committed and how long the longest of them took.
type StaleExcerptsReport struct {
	Batches      int
	LongestBatch time.Duration
}

// staleExcerptsReportKey is the context key WithStaleExcerptsReport stores a report under.
type staleExcerptsReportKey struct{}

// WithStaleExcerptsReport is ctx carrying report for the MarkStaleExcerpts called with it to
// record its non-empty batch count and longest batch duration into.
func WithStaleExcerptsReport(ctx context.Context, report *StaleExcerptsReport) context.Context {
	return context.WithValue(ctx, staleExcerptsReportKey{}, report)
}

// withStaleExcerptsSeams is ctx carrying seams for the MarkStaleExcerpts called with it.
func withStaleExcerptsSeams(ctx context.Context, seams staleExcerptsSeams) context.Context {
	return context.WithValue(ctx, staleExcerptsSeamsKey{}, seams)
}

// MarkStaleExcerpts owes again each mention whose excerpt is stamped below its document's latest
// version, where that document's freshness (reference_excerpt_freshness) is missing or below that
// version too, and returns how many mentions it owed. A document whose freshness is its latest
// version was checked at that version by a recorder of this build, so each of its rows stamped
// below it holds that version's cut (RecordExcerpts), and none of them is owed. A document whose
// owed row (reference_excerpt_owed, OweExcerpts) holds its latest version is owed whole already:
// its pass records that version, and no reader of this build serves its rows meanwhile
// (StoredExcerpts), so it is left as it is, its rows unwritten and its freshness unmoved, which
// would end the owed state with nothing recorded. It moves the freshness of a document it lists to
// that document's latest version only where the document owes no excerpt once its statement has
// run, by a mention row or whole (markStaleDocumentStatement states the rule and why). The first
// call after the deploy owes the stale rows of every document holding a mention, since none has a
// freshness row yet, and gives a freshness row to each document that owes no excerpt after it: a
// document the previous build wrote is stamped on each row at its latest version, so nothing of it
// is owed again. A later call lists the documents the previous build wrote since, whose rows that
// build stamped at their latest version so that it owes none of them and moves their freshness
// alone where they are not owed whole; the documents of a version written with no record, whose
// stale rows it owes; new documents; and each document whose latest version, too large to cut or
// unrendered, a process of the previous build wrote and no recorder has recorded yet. That build's
// ClearExcerpts left the document's rows owed, its freshness behind and no owed row, so each call
// lists it, owes again only a row stamped below that version since, a write of the previous
// build's reconciliation that read an older one, and leaves its freshness behind.
//
// A document that owes an excerpt after the marking keeps its freshness behind its latest version,
// and a later process start's marking lists it again, where its owed row does not hold that
// version, until a recorder records it. The reconciliation runs it once per process, in its first
// pass.
//
// It walks, in id order and staleExcerptsBatch documents to a transaction, the documents that hold
// a mention and whose freshness and owed row are both missing or below their latest version
// (staleExcerptDocumentsQuery), reading each through keys alone: artifacts' primary key, the
// freshness row's, the owed row's, artifact_versions' (artifact_id, number) and a probe of
// refs_pkey. No statement of it reads refs whole. Each batch first takes its documents' owner
// locks (store.LockOwners: a document's owner is its issue where it has one, else the document, as
// docs' lockArtifactOwner takes it), which orders the batch against every version write,
// reconciliation and block-index pass of those documents. Under the locks it reads each document's
// latest version, freshness and owed row again and, where the freshness and the owed row are both
// missing or below that version, sets null each of the document's rows stamped below it
// (markStaleDocumentStatement). So each document's rows become owed in one commit, and a read
// between two batches finds each document as the previous build's single update leaves it before
// that update or after it. It runs every batch before it returns. Where a version write commits
// between two batches, its count is the one that update returns for another order of the same
// commits: a document a batch owed and a version then recorded counts, and one a version recorded
// before its batch does not.
func MarkStaleExcerpts(ctx context.Context, pool Pool) (int64, error) {
	seams, _ := ctx.Value(staleExcerptsSeamsKey{}).(staleExcerptsSeams)
	report, _ := ctx.Value(staleExcerptsReportKey{}).(*StaleExcerptsReport)
	size := staleExcerptsBatch
	if seams.batch > 0 {
		size = seams.batch
	}
	var owed int64
	after := staleExcerptsWalkStart
	for {
		started := time.Now()
		documents, marked, err := markStaleExcerptsBatch(ctx, pool, after, size, seams.locked)
		if err != nil {
			return 0, fmt.Errorf("mark stale reference excerpts: %w", err)
		}
		owed += marked
		if report != nil && len(documents) > 0 {
			report.Batches++
			if elapsed := time.Since(started); elapsed > report.LongestBatch {
				report.LongestBatch = elapsed
			}
		}
		if len(documents) > 0 && seams.between != nil {
			seams.between(documents)
		}
		if len(documents) < size {
			return owed, nil
		}
		after = documents[len(documents)-1]
	}
}

// staleExcerptDocumentsQuery lists, in id order after $1 and at most $2, the documents that hold a
// mention and whose freshness and owed row are both missing or below their latest version, with
// the issue each belongs to, null for a project document: the walk of artifacts' primary key, each
// document's freshness, owed row and latest version read through their keys, and its mention
// through a probe of refs_pkey that stops at the first row. The probe is a lateral join so that it
// stays a keyed probe of each document, which an exists in the predicate can be planned out of as
// a hashed read of every row of refs.
const staleExcerptDocumentsQuery = `
	select a.id::text, a.issue_key
	from artifacts a
	cross join lateral (select 1 from refs r where r.from_kind = 'artifact' and r.from_id = a.id::text limit 1) mention
	where a.id > $1::uuid
	  and greatest(coalesce((select f.version from reference_excerpt_freshness f where f.artifact_id = a.id), 0),
	               coalesce((select o.version from reference_excerpt_owed o where o.artifact_id = a.id), 0))
	      < (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = a.id)
	order by a.id
	limit $2`

// markStaleDocumentStatement owes the rows of the document $1 stamped below its latest version,
// where its freshness and its owed row (reference_excerpt_owed) are both missing or below that
// version, and answers how many rows it owed, reading the latest version, the freshness, the owed
// row and the rows each through its key. It moves the freshness to that version (checked) only
// where the document owes no excerpt, by a mention row or whole, once its update has run: where
// all three of these hold.
//
//   - No mention row of the document was owed (excerpt_version null) before the statement. Every
//     part of one statement reads the snapshot from before its update, and it reads those rows
//     among all the document's rows, through refs_pkey's key, as every read of refs the marking
//     makes: a probe of the owed rows alone would be planned through refs_excerpt_drift, the
//     partial index that holds exactly those rows.
//   - The document is not owed whole: its owed row's version is not above its freshness, a missing
//     freshness read as 0, the test documentOwedWhole makes, here on the two values the document
//     step read (stale's owed_whole), so no row is read twice.
//   - Its update owed no row (owed returns one row for each row it sets null).
//
// Where the document owes an excerpt by a mention row, the freshness stays behind, so rule 3
// (RecordExcerpts) stays on for the block-index pass or the reconciliation that records the
// document at its latest version, and that recorder's rule 5 moves it: a row the previous build's
// reconciliation writes in between with the cut of a read older than the version this statement
// finds latest, over a row a version too large to cut owed (ClearExcerpts) or this statement owed,
// is then rewritten with the latest cut, as the previous build's own block-index pass, whose guard
// writes every row stamped below its version, rewrites it. Such a reconciliation read before that
// version was written, so before this statement, and records after it, which needs a pass that
// outlived the session holding its lease, as when its lease connection broke while the pass went
// on: both builds run each reconciliation pass - its read, its record, and in a process's first
// pass this marking - under one lease (docs.ReferenceExcerptLease), which a pass holds on a
// connection of its own until it returns. A freshness moved to the latest version over that owed
// row would turn rule 3 off for the recorder, which would write only the rows still owed and leave
// that row serving the older cut until the next version write. Where the document is owed whole, a
// freshness moved to its latest version would end the owed state (documentOwedWhole) with nothing
// recorded, the end the stale step avoids for a document whose owed row holds that version; the
// recorder's rules 5 and 6 end it instead. The cost is that the marking at a later process start
// lists the document again, until a recorder records it. A document whose latest version its
// freshness or its owed row holds, or that is gone, is left as it is. Each row it sets null
// announces itself on dispatch_excerpts_owed at commit (refs_excerpts_owed_notify, migration 0153).
const markStaleDocumentStatement = `
	with document as (
		select (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = $1::text::uuid) as latest,
		       (select f.version from reference_excerpt_freshness f where f.artifact_id = $1::text::uuid) as freshness,
		       (select o.version from reference_excerpt_owed o where o.artifact_id = $1::text::uuid) as owed_version
	),
	stale as (
		select latest, coalesce(owed_version, 0) > coalesce(freshness, 0) as owed_whole from document
		where latest > greatest(coalesce(freshness, 0), coalesce(owed_version, 0))
	),
	owed as (
		update refs r set excerpt_version = null
		where r.from_kind = 'artifact' and r.from_id = $1::text and r.excerpt_version < (select latest from stale)
		returning 1
	),
	checked as (
		insert into reference_excerpt_freshness as f (artifact_id, version)
		select $1::text::uuid, latest from stale
		where not owed_whole
		  and not exists (select 1 from owed)
		  and not (select coalesce(bool_or(r.excerpt_version is null), false) from refs r where r.from_kind = 'artifact' and r.from_id = $1::text)
		` + raiseFreshness + `
	)
	select count(*) from owed`

// markStaleExcerptsBatch is one batch of MarkStaleExcerpts, in a transaction of its own: the
// documents after after, at most size, that staleExcerptDocumentsQuery lists, their owner locks,
// then, after locked where it is set, markStaleDocumentStatement for each of them in one write
// phase. It answers the documents it took, in id order, and how many rows it owed, and takes no
// lock where it lists none.
func markStaleExcerptsBatch(ctx context.Context, pool Pool, after string, size int, locked func(pgx.Tx, []string)) ([]string, int64, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, staleExcerptDocumentsQuery, after, size)
	if err != nil {
		return nil, 0, fmt.Errorf("list the documents whose excerpts are behind: %w", err)
	}
	var documents []string
	var owners []store.Owner
	for rows.Next() {
		var document string
		var issueKey *string
		if err := rows.Scan(&document, &issueKey); err != nil {
			rows.Close()
			return nil, 0, fmt.Errorf("scan a document whose excerpts are behind: %w", err)
		}
		documents = append(documents, document)
		owners = append(owners, *store.OwnerOf(issueKey, &document))
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("list the documents whose excerpts are behind: %w", err)
	}
	if len(documents) == 0 {
		return nil, 0, nil
	}
	if err := store.LockOwners(ctx, tx, owners...); err != nil {
		return nil, 0, err
	}
	if locked != nil {
		locked(tx, documents)
	}
	var owed int64
	if err := store.RunWrite(ctx, tx, func(b *store.WriteBatch) error {
		for _, document := range documents {
			b.Queue("owe the stale reference excerpts of "+document, markStaleDocumentStatement, document).QueryRow(func(row pgx.Row) error {
				var marked int64
				if err := row.Scan(&marked); err != nil {
					return err
				}
				owed += marked
				return nil
			})
		}
		return nil
	}); err != nil {
		return nil, 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, 0, err
	}
	return documents, owed, nil
}

package refs

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

// This file keeps main's excerpt statements, the writes and reads of the excerpt columns of refs
// (excerpt_version, excerpt_block_id, excerpt_text) as refs/excerpts.go held them at commit
// 6fe28d84be4f4a4ccd6f4fb80383bc728cd6e6c1, the base of this build's change: RecordExcerpts,
// QueueRecordExcerpts, ExcerptsMoved, StoredExcerpts, driftedExcerptsAtQuery with the
// DriftedExcerptsAt that runs it, ClearExcerpts and MarkStaleExcerpts, each under the name main
// plus its own, with excerptColumns, which they bind their excerpts with. The bodies are copied as
// they were, so a twin document or database written through these alone is what the previous
// build alone writes and answers: the oracle this build's excerpt writers are held to, during a
// roll in which both builds write one database and after a rollback. Change none of them with
// this build's writers: they are main's, and an oracle that moved with the code it judges would
// judge nothing. They read no table this build added (reference_excerpt_freshness), as main reads
// none.

// mainRecordExcerpts is main's RecordExcerpts: it writes every mention of fromID whose excerpt is
// owed (excerpt_version null) or older than version, the reconciliation's guard, and returns the
// targets whose served answer it moved.
func mainRecordExcerpts(ctx context.Context, q Queryer, fromID string, version int, excerpts map[Target]model.GraphExcerpt) ([]Target, error) {
	kinds, ids, blockIDs, texts := mainExcerptColumns(excerpts)
	// The target's excerpt is one row-valued subquery, so a mention whose target excerpts lacks
	// (no block holds it) is still updated, with no excerpt, and leaves the drift index. Every
	// part of the statement reads the one snapshot, so prior holds each row as it was.
	moved, err := scanTargets(q.Query(ctx, `
		with e(kind, id, block_id, text) as (select * from unnest($3::text[], $4::text[], $5::text[], $6::text[])),
		prior as (
			select to_kind, to_id,
			       case when excerpt_version is not null then excerpt_text end as served_text,
			       case when excerpt_version is not null and excerpt_text is not null then coalesce(excerpt_block_id, '') end as served_block
			from refs
			where from_kind = 'artifact' and from_id = $1 and (excerpt_version is null or excerpt_version < $2)
		),
		written as (
			update refs r
			set excerpt_version = $2,
			    (excerpt_block_id, excerpt_text) = (select e.block_id, e.text from e where e.kind = r.to_kind and e.id = r.to_id)
			where r.from_kind = 'artifact' and r.from_id = $1
			  and (r.excerpt_version is null or r.excerpt_version < $2)
			returning r.to_kind, r.to_id, r.excerpt_text as served_text,
			          case when r.excerpt_text is not null then coalesce(r.excerpt_block_id, '') end as served_block
		)
		select w.to_kind, w.to_id from written w join prior p on p.to_kind = w.to_kind and p.to_id = w.to_id
		where (p.served_block, p.served_text) is distinct from (w.served_block, w.served_text)
		order by w.to_kind, w.to_id
	`, fromID, version, kinds, ids, blockIDs, texts))
	if err != nil {
		return nil, fmt.Errorf("record reference excerpts of %s: %w", fromID, err)
	}
	return moved, nil
}

// mainQueueRecordExcerpts is main's QueueRecordExcerpts: mainRecordExcerpts' update on a write
// phase's batch, every owed row and every row older than version written, whatever it holds.
func mainQueueRecordExcerpts(b *store.WriteBatch, fromID string, version int, excerpts map[Target]model.GraphExcerpt) {
	kinds, ids, blockIDs, texts := mainExcerptColumns(excerpts)
	b.Queue("record reference excerpts of "+fromID, `
		with e(kind, id, block_id, text) as (select * from unnest($3::text[], $4::text[], $5::text[], $6::text[]))
		update refs r
		set excerpt_version = $2,
		    (excerpt_block_id, excerpt_text) = (select e.block_id, e.text from e where e.kind = r.to_kind and e.id = r.to_id)
		where r.from_kind = 'artifact' and r.from_id = $1
		  and (r.excerpt_version is null or r.excerpt_version < $2)
	`, fromID, version, kinds, ids, blockIDs, texts)
}

// mainExcerptsMoved is main's ExcerptsMoved: what mainRecordExcerpts would return, worked out in
// a writer's read phase from the rows q holds and held, the targets the document cites once its
// reconciliation is written.
func mainExcerptsMoved(ctx context.Context, q Queryer, fromID string, version int, held []Target, excerpts map[Target]model.GraphExcerpt) ([]Target, error) {
	type storedExcerpt struct {
		version     *int
		block, text *string
	}
	rows, err := q.Query(ctx, `
		select to_kind, to_id, excerpt_version, excerpt_block_id, excerpt_text
		from refs
		where from_kind = 'artifact' and from_id = $1
	`, fromID)
	if err != nil {
		return nil, fmt.Errorf("read the reference excerpts of %s: %w", fromID, err)
	}
	defer rows.Close()
	stored := make(map[Target]storedExcerpt)
	for rows.Next() {
		var target Target
		var row storedExcerpt
		if err := rows.Scan(&target.Kind, &target.ID, &row.version, &row.block, &row.text); err != nil {
			return nil, fmt.Errorf("scan a reference excerpt of %s: %w", fromID, err)
		}
		stored[target] = row
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the reference excerpts of %s: %w", fromID, err)
	}
	moved := []Target{}
	seen := make(map[Target]struct{}, len(held))
	for _, target := range held {
		if _, dup := seen[target]; dup {
			continue
		}
		seen[target] = struct{}{}
		row := stored[target]
		if row.version != nil && *row.version >= version {
			continue
		}
		servedBefore := row.version != nil && row.text != nil
		var blockBefore, textBefore string
		if servedBefore {
			textBefore = *row.text
			if row.block != nil {
				blockBefore = *row.block
			}
		}
		after, servedAfter := excerpts[target]
		if servedBefore != servedAfter || (servedAfter && (blockBefore != after.BlockID || textBefore != after.Text)) {
			moved = append(moved, target)
		}
	}
	slices.SortFunc(moved, func(a, b Target) int {
		return cmp.Or(strings.Compare(a.Kind, b.Kind), strings.Compare(a.ID, b.ID))
	})
	return moved, nil
}

// mainExcerptColumns is main's excerptColumns: excerpts as the four parallel arrays the record
// statements unnest.
func mainExcerptColumns(excerpts map[Target]model.GraphExcerpt) (kinds, ids, blockIDs, texts []string) {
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

// mainStoredExcerpts is main's StoredExcerpts: by citing document, the excerpt each mention of
// (toKind, toID) serves who, a mention that is owed or holds no text being absent.
func mainStoredExcerpts(ctx context.Context, q Queryer, who model.Actor, toKind, toID string) (map[string]model.GraphExcerpt, error) {
	rows, err := q.Query(ctx, `
		select r.from_id, coalesce(r.excerpt_block_id, ''), r.excerpt_text from refs r
		join artifacts a on a.id = r.from_id::uuid
		where r.to_kind = $1 and r.to_id = $2 and r.from_kind = 'artifact'
		  and r.excerpt_text is not null and r.excerpt_version is not null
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

// mainDriftedExcerptsAtQuery is main's driftedExcerptsAtQuery: in id order and at most $1, the
// documents some of whose mentions are owed, through refs_excerpt_drift, less those waiting out a
// backoff of their latest version that is not due by $2 (the database's now() where null).
const mainDriftedExcerptsAtQuery = `
	select d.from_id,
	       (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = d.from_id::uuid),
	       exists (select 1 from reference_excerpt_backoff b where b.artifact_id = d.from_id::uuid)
	from (
		select distinct r.from_id from refs r
		where r.from_kind = 'artifact' and r.excerpt_version is null
		  and not exists (
			select 1 from reference_excerpt_backoff b
			where b.artifact_id = r.from_id::uuid and b.next_attempt_at > coalesce($2::timestamptz, now())
			  and b.version = (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = b.artifact_id)
		  )
		order by r.from_id
		limit $1
	) d
	order by d.from_id`

// mainDriftedExcerptsAt is main's DriftedExcerptsAt, which runs mainDriftedExcerptsAtQuery.
func mainDriftedExcerptsAt(ctx context.Context, q Queryer, limit int, at *time.Time) ([]ExcerptDrift, error) {
	rows, err := q.Query(ctx, mainDriftedExcerptsAtQuery, limit, at)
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

// mainClearExcerpts is main's ClearExcerpts: on a write phase's batch, every mention of fromID set
// owed, those owed already among them, its payload kept.
func mainClearExcerpts(b *store.WriteBatch, fromID string) {
	b.Queue("mark the reference excerpts of "+fromID+" owed", `
		update refs set excerpt_version = null where from_kind = 'artifact' and from_id = $1
	`, fromID)
}

// mainMarkStaleExcerpts is main's MarkStaleExcerpts: every artifact mention whose excerpt is older
// than its document's latest version set owed, in one statement over every mention holding one,
// and how many it set.
func mainMarkStaleExcerpts(ctx context.Context, q Execer) (int64, error) {
	tag, err := q.Exec(ctx, `
		update refs r set excerpt_version = null
		where r.from_kind = 'artifact' and r.excerpt_version is not null
		  and r.excerpt_version < (
		    select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = r.from_id::uuid
		  )
	`)
	if err != nil {
		return 0, fmt.Errorf("mark stale reference excerpts: %w", err)
	}
	return tag.RowsAffected(), nil
}

// The statement oracle. The helpers below write and read databases through one build's excerpt
// statements each, this build's (excerpts.go) or main's above, and hold this build to one rule:
// each read of excerpts answers as main answers it, except in two classes of history in which the
// previous build writes the one database both builds share, during the roll or after a rollback -
// class (a), where main's answer depends on the timing of its unlocked reconciliation or marking,
// and class (b), where a write of main's stores the cut of the text that writer read. A test holds
// two databases that took the same writes, one through main's statements alone and one through
// this build's, to the same answers after every step: the excerpts StoredExcerpts serves, for a
// reader who sees all and for one who may not see one document and one block, the owed mentions,
// the documents, versions and backoff the drift lists, and the targets each write names
// (requireAlike). A test of one database that both builds write, as during a roll, holds every
// stamped row of it to invariant I (requireInvariant). Where a history of class (a) or (b) lets an
// answer of this build differ from main's, the test asserts that one difference
// (requireDifference).

// excerptBuild is one build's excerpt statements: those its version writes, block-index pass,
// forms drain and reconciliation record and owe with, and those its route and reconciliation read
// with. previous is true of main's, the build production runs, whose reconciliation records on the
// pool, with no owner lock and no read of the document's latest version.
type excerptBuild struct {
	previous    bool
	record      func(context.Context, Queryer, string, int, map[Target]model.GraphExcerpt) ([]Target, error)
	queueRecord func(*store.WriteBatch, string, int, map[Target]model.GraphExcerpt)
	moved       func(context.Context, Queryer, string, int, []Target, map[Target]model.GraphExcerpt) ([]Target, error)
	clear       func(*store.WriteBatch, string)
	stored      func(context.Context, Queryer, model.Actor, string, string) (map[string]model.GraphExcerpt, error)
	drifted     func(context.Context, Queryer, int, *time.Time) ([]ExcerptDrift, error)
	mark        func(context.Context, Pool) (int64, error)
}

// thisBuild and mainBuild are the two builds of a roll: this build's statements (excerpts.go), and
// main's, kept above.
var (
	thisBuild = excerptBuild{
		record: RecordExcerpts, queueRecord: QueueRecordExcerpts, moved: ExcerptsMoved,
		clear: ClearExcerpts, stored: StoredExcerpts, drifted: DriftedExcerptsAt, mark: MarkStaleExcerpts,
	}
	mainBuild = excerptBuild{
		previous: true, record: mainRecordExcerpts, queueRecord: mainQueueRecordExcerpts,
		moved: mainExcerptsMoved, clear: mainClearExcerpts, stored: mainStoredExcerpts, drifted: mainDriftedExcerptsAt,
		mark: func(ctx context.Context, pool Pool) (int64, error) { return mainMarkStaleExcerpts(ctx, pool) },
	}
)

// excerptSide is one database and the build whose statements a step writes or reads it through.
// Two sides over one database are the two builds of a roll writing it.
type excerptSide struct {
	name     string
	build    excerptBuild
	database *store.Store
}

// excerptPassBatch is how many documents one pass of the excerpt reconciliation lists (docs'
// referenceExcerptBatch).
const excerptPassBatch = 20

// oracleDriftLimit is the limit the oracle reads the drift with: above the number of documents any
// of its tests holds, so that it reads the whole set of documents the reconciliation owes, not the
// schedule of its passes, which depends on how many documents sort before each one and owe too and
// is no answer the oracle holds alike.
const oracleDriftLimit = 1000

// oracleReaders are the readers the oracle reads every excerpt as: the author of the document and
// of the block a test reserves for their author (reserveForAuthor), who sees all, and another
// person, who may see neither.
var oracleReaders = []struct {
	name string
	who  model.Actor
}{{"its author", privateAuthor}, {"another person", privateReader}}

// issueTarget is the target of a mention of the issue key.
func issueTarget(key string) Target {
	return Target{Kind: "issue", ID: key}
}

// compareTargets orders targets by kind, then by id.
func compareTargets(a, b Target) int {
	return cmp.Or(strings.Compare(a.Kind, b.Kind), strings.Compare(a.ID, b.ID))
}

// oracleText is the text of one version of a document as the oracle writes it: its blocks, each a
// part (documentOf), and then outside, a paragraph no block holds, where it is not empty.
type oracleText struct {
	parts   []part
	outside string
}

// rendered is the text's markdown and the blocks a renderer hands its index.
func (o oracleText) rendered() (string, []model.ArtifactBlock) {
	markdown, blocks := documentOf(o.parts)
	if o.outside != "" {
		markdown += "\n\n" + o.outside
	}
	return markdown, blocks
}

// large is the text with paragraphs that cite nothing after its parts, 2,001 blocks in all
// (largeParts): past docs' block bound, so an upload of it cannot cut its excerpts in its request.
func (o oracleText) large() oracleText {
	return oracleText{parts: largeParts(o.parts, 2001), outside: o.outside}
}

// excerptHistory is what the oracle wrote of one document on one database, which invariant I is
// read against: the cut each version's write made (MentionExcerpts of the version's stored
// markdown, under the resolution at that write); the versions a writer recorded - a rendered
// version write, a block-index pass or forms drain, or a reconciliation at that version, and not a
// version too large to cut, or an unrendered one, that no pass reached; and the rows main's raced
// record wrote (record), the first exception to I, with whether a block-index pass has run since.
type excerptHistory struct {
	cuts     map[int]cutText
	recorded map[int]bool
	raced    map[Target]bool
	repaired bool
}

// settle drops from the raced rows each one a write at version wrote (rows, read after the write,
// stamp it version): it holds that writer's cut, and I holds of it again.
func (h *excerptHistory) settle(rows map[Target]stampedExcerpt, version int) {
	for target := range h.raced {
		if rows[target].version == version {
			delete(h.raced, target)
		}
	}
}

// oracleDatabase is what the oracle holds of one database: each document's latest saved text; its
// live text, where an edit not saved as a version moved it; the cut the live text of a document
// written straight into the tables reads as (writeStates); the documents whose live text the
// reconciliation cannot read; and each document's history.
type oracleDatabase struct {
	texts      map[string]oracleText
	live       map[string]oracleText
	liveCuts   map[string]map[Target]model.GraphExcerpt
	unreadable map[string]bool
	histories  map[string]*excerptHistory
}

// excerptOracle is the databases one test writes, through the sides it names, with what it wrote of
// them: the documents, each under one fixed id and one name in every database, whether a
// document's rendered versions and replays index its blocks, the targets they cite, and what each
// database holds. at is the moment the drift is read and a document is deferred at, nil for the
// database's now().
type excerptOracle struct {
	t         *testing.T
	sides     []excerptSide
	names     map[string]string
	indexed   map[string]bool
	targets   map[Target]bool
	databases map[*store.Store]*oracleDatabase
	order     []*store.Store
	at        *time.Time
}

// newExcerptOracle is the oracle over sides, each of whose databases holds project CORE and its
// issue CORE-50 (createMarkingProject).
func newExcerptOracle(t *testing.T, sides ...excerptSide) *excerptOracle {
	t.Helper()
	o := &excerptOracle{
		t: t, sides: sides, names: map[string]string{}, indexed: map[string]bool{}, targets: map[Target]bool{},
		databases: map[*store.Store]*oracleDatabase{},
	}
	for _, side := range sides {
		if _, held := o.databases[side.database]; held {
			continue
		}
		o.databases[side.database] = &oracleDatabase{
			texts: map[string]oracleText{}, live: map[string]oracleText{}, liveCuts: map[string]map[Target]model.GraphExcerpt{},
			unreadable: map[string]bool{}, histories: map[string]*excerptHistory{},
		}
		o.order = append(o.order, side.database)
		createMarkingProject(t, side.database)
	}
	return o
}

// in is the oracle reporting to t, a subtest of the test it was made in, over the same databases
// and what was written of them.
func (o *excerptOracle) in(t *testing.T) *excerptOracle {
	in := *o
	in.t = t
	return &in
}

// name is the name the oracle gave the document id, or id where it gave none.
func (o *excerptOracle) name(id string) string {
	if name, named := o.names[id]; named {
		return name
	}
	return id
}

// create commits, into every database, the project document name under the fixed id markedID(n),
// and answers that id. indexed says its rendered versions and its replays index its blocks
// (IndexBlocks), as a version write and the block-index pass do; the tests that read no block edge
// leave its block index out.
func (o *excerptOracle) create(name string, n int, indexed bool) string {
	o.t.Helper()
	id := markedID(n)
	for _, database := range o.order {
		writeInTx(o.t, context.Background(), database.Pool, func(tx pgx.Tx) {
			if _, err := tx.Exec(context.Background(), `
				insert into artifacts (id, project_key, slug, name, kind, created_by)
				values ($1::uuid, 'CORE', $2, $2, 'doc', '{"kind":"user","id":"alice"}')
			`, id, name); err != nil {
				o.t.Fatalf("create the document %s: %v", name, err)
			}
		})
	}
	o.names[id] = name
	o.indexed[id] = indexed
	return id
}

// createIssue commits issue key of project CORE, numbered number, into every database.
func (o *excerptOracle) createIssue(key string, number int) {
	o.t.Helper()
	for _, database := range o.order {
		writeInTx(o.t, context.Background(), database.Pool, func(tx pgx.Tx) {
			if _, err := tx.Exec(context.Background(), `
				insert into issues (key, project_key, number, title, created_by, rank)
				values ($1, 'CORE', $2, 'An issue the documents cite', '{"kind":"user","id":"alice"}', $3)
			`, key, number, fmt.Sprintf("V%04d", number)); err != nil {
				o.t.Fatalf("create issue %s: %v", key, err)
			}
		})
	}
}

// createComment commits the comment id of issue into every database (insertPrefixComment).
func (o *excerptOracle) createComment(id, issue string) {
	o.t.Helper()
	for _, database := range o.order {
		writeInTx(o.t, context.Background(), database.Pool, func(tx pgx.Tx) {
			insertPrefixComment(o.t, tx, id, issue, "A comment the documents cite.")
		})
	}
}

// reserve reserves the node kind id for its author (reserveForAuthor) in every database.
func (o *excerptOracle) reserve(kind, id string) {
	o.t.Helper()
	for _, database := range o.order {
		writeInTx(o.t, context.Background(), database.Pool, func(tx pgx.Tx) { reserveForAuthor(o.t, tx, kind, id) })
	}
}

// edit moves the live text of document to live in every database, an edit not saved as a version,
// which the reconciliation reads (docs' TextWithBlocks) until the next version is saved.
func (o *excerptOracle) edit(document string, live oracleText) {
	for _, db := range o.databases {
		db.live[document] = live
	}
}

// history is what the oracle wrote of document on database.
func (o *excerptOracle) history(database *store.Store, document string) *excerptHistory {
	db := o.databases[database]
	h, held := db.histories[document]
	if !held {
		h = &excerptHistory{cuts: map[int]cutText{}, recorded: map[int]bool{}, raced: map[Target]bool{}}
		db.histories[document] = h
	}
	return h
}

// cut is txt of document as a writer reads it on database now: its mentions read with the whole
// grammar, short ids and bare keys resolved against what database holds now, for the version's
// writer, who is nobody (a version row recording no author, NewReader), and the excerpt each target
// is cut from its blocks (MentionExcerpts).
func (o *excerptOracle) cut(database *store.Store, document string, txt oracleText) cutText {
	markdown, blocks := txt.rendered()
	located := NewReader(context.Background(), database.Pool, model.Actor{}, "artifact", document, testOrigins).Mentions(markdown)
	for _, ref := range text.Refs(located) {
		if target, ok := TargetOf(ref); ok {
			o.targets[target] = true
		}
	}
	return cutText{markdown: markdown, located: located, excerpts: MentionExcerpts(markdown, blocks, located, testOrigins), blocks: len(blocks)}
}

// latest is the number of document's latest version on database.
func (o *excerptOracle) latest(database *store.Store, document string) int {
	o.t.Helper()
	var latest int
	if err := database.Pool.QueryRow(context.Background(), `
		select coalesce(max(number), 0) from artifact_versions where artifact_id = $1::uuid
	`, document).Scan(&latest); err != nil {
		o.t.Fatalf("read the latest version of %s: %v", o.name(document), err)
	}
	return latest
}

// indexBlocks indexes the blocks of version number of document in tx, as a version write that
// renders it and the block-index pass do (IndexBlocks), where the document indexes its blocks, and
// states in the node and tuple store what that index states, the links the graph lists among them,
// under no event (graphstore.NoEvent), since the oracle appends none.
func (o *excerptOracle) indexBlocks(tx pgx.Tx, document string, number int, txt oracleText, read cutText) {
	o.t.Helper()
	if !o.indexed[document] {
		return
	}
	ctx := context.Background()
	markdown, blocks := txt.rendered()
	_, _, write, err := IndexBlocks(ctx, tx, document, number, time.Now(), markdown, blocks, read.located, nil, testOrigins, TypedFacts{})
	if err != nil {
		o.t.Fatalf("index the blocks of version %d of %s: %v", number, o.name(document), err)
	}
	if err := graphstore.Caused(ctx, tx, write, graphstore.NoEvent); err != nil {
		o.t.Fatalf("state the block index of version %d of %s: %v", number, o.name(document), err)
	}
}

// version writes version number of document, holding txt, on s, as s's build writes a version, and
// answers the targets its read phase names (ExcerptsMoved). With cut, it is a version cut in its
// request - an edit, a settlement, an upload under the block bound, whatever its size for each but
// the upload: the version's row, its block index, the targets its record moves, and one write
// phase holding the reconciliation of its references (Replacement.Queue) and the record of its cut.
// Without, it is an upload past the block bound or one whose replacement left the document as it
// was (docs' IndexDocumentReferences): the version's row and one write phase holding that
// reconciliation and the owe of every mention (ClearExcerpts), its block index left to the pass.
func (o *excerptOracle) version(s excerptSide, document string, number int, txt oracleText, cut bool) []Target {
	o.t.Helper()
	ctx := context.Background()
	read := o.cut(s.database, document, txt)
	step := fmt.Sprintf("%s's version %d of %s", s.name, number, o.name(document))
	var moved []Target
	writeInTx(o.t, ctx, s.database.Pool, func(tx pgx.Tx) {
		if _, err := tx.Exec(ctx, `
			insert into artifact_versions (artifact_id, number, markdown, authors) values ($1, $2, $3, '[]')
		`, document, number, read.markdown); err != nil {
			o.t.Fatalf("%s: %v", step, err)
		}
		if cut {
			o.indexBlocks(tx, document, number, txt, read)
		}
		replacement, err := PlanReplace(ctx, tx, "artifact", document, text.Refs(read.located), nil)
		if err != nil {
			o.t.Fatalf("%s: plan its references: %v", step, err)
		}
		if cut {
			if moved, err = s.build.moved(ctx, tx, document, number, replacement.Held(), read.excerpts); err != nil {
				o.t.Fatalf("%s: work out what its record moves: %v", step, err)
			}
		}
		writePhase(o.t, tx, step, func(b *store.WriteBatch) {
			replacement.Queue(b)
			if cut {
				s.build.queueRecord(b, document, number, read.excerpts)
			} else {
				s.build.clear(b, document)
			}
		})
	})
	db := o.databases[s.database]
	db.texts[document] = txt
	delete(db.live, document)
	h := o.history(s.database, document)
	h.cuts[number] = read
	if cut {
		h.recorded[number] = true
		h.settle(stampedRows(o.t, s.database.Pool, document), number)
	}
	return moved
}

// unrecordedVersion writes version number of document, holding txt, into every database with no
// record (unrecordedVersionIn): the version's row alone, which no writer of either build writes,
// since each records in its own transaction, and which MarkStaleExcerpts owes.
func (o *excerptOracle) unrecordedVersion(document string, number int, txt oracleText) {
	o.t.Helper()
	for _, database := range o.order {
		o.unrecordedVersionIn(database, document, number, txt)
	}
}

// writeStates commits documents into every database straight into the tables
// (writeMarkedDocuments), as main's writers leave them, each under the name names holds at its
// index. The live text of each cuts as its rows hold: its reconciliation records what they held.
func (o *excerptOracle) writeStates(names []string, documents ...markedDocument) {
	o.t.Helper()
	for _, database := range o.order {
		writeMarkedDocuments(o.t, database, documents...)
	}
	for index, document := range documents {
		o.names[document.id] = names[index]
		live := map[Target]model.GraphExcerpt{}
		for _, row := range document.state.rows {
			target := issueTarget(row.target)
			o.targets[target] = true
			live[target] = model.GraphExcerpt{BlockID: row.block, Text: row.text}
		}
		for _, db := range o.databases {
			db.liveCuts[document.id] = live
		}
	}
}

// replay is the block-index pass, or the forms drain, at document's latest version on s, which
// both reach refs through (docs' replaceVersionRefs): the version's block index, then the
// reconciliation of its references, the targets its record moves (ExcerptsMoved), which it
// answers, and the record of the version's cut as the document's text reads now.
func (o *excerptOracle) replay(s excerptSide, document string) []Target {
	o.t.Helper()
	ctx := context.Background()
	latest := o.latest(s.database, document)
	txt := o.databases[s.database].texts[document]
	read := o.cut(s.database, document, txt)
	step := fmt.Sprintf("%s's replay of version %d of %s", s.name, latest, o.name(document))
	var moved []Target
	writeInTx(o.t, ctx, s.database.Pool, func(tx pgx.Tx) {
		o.indexBlocks(tx, document, latest, txt, read)
		replacement, err := PlanReplace(ctx, tx, "artifact", document, text.Refs(read.located), nil)
		if err != nil {
			o.t.Fatalf("%s: plan its references: %v", step, err)
		}
		if moved, err = s.build.moved(ctx, tx, document, latest, replacement.Held(), read.excerpts); err != nil {
			o.t.Fatalf("%s: work out what its record moves: %v", step, err)
		}
		writePhase(o.t, tx, step, func(b *store.WriteBatch) {
			replacement.Queue(b)
			s.build.queueRecord(b, document, latest, read.excerpts)
		})
	})
	h := o.history(s.database, document)
	h.recorded[latest] = true
	if len(h.raced) > 0 {
		h.repaired = true
		h.settle(stampedRows(o.t, s.database.Pool, document), latest)
	}
	return moved
}

// excerptRead is one read of the excerpt reconciliation: the drift's row that listed the document,
// on the side that read it, and the excerpts it cut from the document's live text.
type excerptRead struct {
	side     excerptSide
	drift    ExcerptDrift
	excerpts map[Target]model.GraphExcerpt
}

// liveCut is the cut of document's live text on database as the reconciliation reads it now.
func (o *excerptOracle) liveCut(database *store.Store, document string) map[Target]model.GraphExcerpt {
	db := o.databases[database]
	if cut, held := db.liveCuts[document]; held {
		return cut
	}
	txt, edited := db.live[document]
	if !edited {
		txt = db.texts[document]
	}
	return o.cut(database, document, txt).excerpts
}

// read is s's reconciliation listing document, which its drift must list, and reading its live
// text, as a pass does before it records (record).
func (o *excerptOracle) read(s excerptSide, document string) excerptRead {
	o.t.Helper()
	drifted, err := s.build.drifted(context.Background(), s.database.Pool, oracleDriftLimit, o.at)
	if err != nil {
		o.t.Fatalf("%s's drift: %v", s.name, err)
	}
	for _, listed := range drifted {
		if listed.FromID == document {
			return excerptRead{side: s, drift: listed, excerpts: o.liveCut(s.database, document)}
		}
	}
	o.t.Fatalf("%s's excerpt reconciliation does not list %s; its drift lists %v", s.name, o.name(document), o.drift(s))
	return excerptRead{}
}

// record is the record of read, on the side that read it, as each build's reconciliation records:
// this build's in a transaction that first takes the document owner's lock (docs'
// recordReconciledExcerpts), whose RecordExcerpts writes nothing for a read a newer version passed
// (rule 1); main's on the pool, with no lock (mainRecordExcerpts). A record that writes deletes the
// document's backoff row where the drift listed one. It answers the targets the record names as
// moved. A record of main whose rows a newer version owed since its read is main's race: each row
// it records that was owed is a raced row of the document's history.
func (o *excerptOracle) record(read excerptRead) []Target {
	o.t.Helper()
	ctx := context.Background()
	s, document, version := read.side, read.drift.FromID, read.drift.Version
	step := fmt.Sprintf("%s's record of its read of version %d of %s", s.name, version, o.name(document))
	before := stampedRows(o.t, s.database.Pool, document)
	latest := o.latest(s.database, document)
	var moved []Target
	var err error
	if s.build.previous {
		if moved, err = s.build.record(ctx, s.database.Pool, document, version, read.excerpts); err != nil {
			o.t.Fatalf("%s: %v", step, err)
		}
	} else {
		writeInTx(o.t, ctx, s.database.Pool, func(tx pgx.Tx) {
			owner, found, err := sourceOwner(ctx, tx, "artifact", document)
			if err != nil || !found {
				o.t.Fatalf("%s: read the document's owner: found %t, %v", step, found, err)
			}
			if err := store.LockOwners(ctx, tx, *owner); err != nil {
				o.t.Fatalf("%s: take the document owner's lock: %v", step, err)
			}
			if moved, err = s.build.record(ctx, tx, document, version, read.excerpts); err != nil {
				o.t.Fatalf("%s: %v", step, err)
			}
		})
	}
	if !s.build.previous && latest > version {
		return moved
	}
	h := o.history(s.database, document)
	h.recorded[version] = true
	after := stampedRows(o.t, s.database.Pool, document)
	if s.build.previous && latest > version {
		for target, was := range before {
			if was.version == 0 && after[target].version != 0 {
				h.raced[target], h.repaired = true, false
			}
		}
	} else {
		h.settle(after, version)
	}
	if read.drift.BackedOff {
		if err := ClearExcerptBackoff(ctx, s.database.Pool, document); err != nil {
			o.t.Fatalf("%s: clear the document's backoff: %v", step, err)
		}
	}
	return moved
}

// pass is one pass of s's excerpt reconciliation: each document its drift lists at the oracle's
// moment, read from its live text and recorded (record), or, where its reconciliation cannot read
// the document, deferred (DeferExcerptsAt) at the version listed, as docs'
// reconcileReferenceExcerpts defers it. It answers, by document name, the targets each record names
// as moved, or "deferred".
func (o *excerptOracle) pass(s excerptSide) map[string]string {
	o.t.Helper()
	ctx := context.Background()
	drifted, err := s.build.drifted(ctx, s.database.Pool, excerptPassBatch, o.at)
	if err != nil {
		o.t.Fatalf("%s's drift: %v", s.name, err)
	}
	answered := map[string]string{}
	for _, listed := range drifted {
		if o.databases[s.database].unreadable[listed.FromID] {
			if err := DeferExcerptsAt(ctx, s.database.Pool, listed.FromID, listed.Version, time.Minute, time.Hour, o.at); err != nil {
				o.t.Fatalf("%s defers %s: %v", s.name, o.name(listed.FromID), err)
			}
			answered[o.name(listed.FromID)] = "deferred"
			continue
		}
		read := excerptRead{side: s, drift: listed, excerpts: o.liveCut(s.database, listed.FromID)}
		answered[o.name(listed.FromID)] = fmt.Sprint(o.record(read))
	}
	return answered
}

// mark is s's MarkStaleExcerpts, the first pass of a process that starts, and what it counts:
// this build's in batches of two documents, calling between, where set, after each batch commits;
// main's in its one statement.
func (o *excerptOracle) mark(s excerptSide, between func(batch []string)) int64 {
	o.t.Helper()
	ctx := context.Background()
	if !s.build.previous {
		ctx = withStaleExcerptsSeams(ctx, staleExcerptsSeams{batch: 2, between: between})
	}
	count, err := s.build.mark(ctx, s.database.Pool)
	if err != nil {
		o.t.Fatalf("%s's MarkStaleExcerpts: %v", s.name, err)
	}
	return count
}

// rebuild is rebuild-refs over document in every database: its re-read of the document's latest
// version with the whole grammar (replaceInTx), and its mark of every document owed a block index
// (RebuildMarkStatement). The document's version names target by a bare key or a `#id` that did not
// resolve when it was written and does now, so rebuild-refs inserts its mention owed: the mention
// is absent before it and owed right after.
func (o *excerptOracle) rebuild(document string, target Target) {
	o.t.Helper()
	ctx := context.Background()
	for _, database := range o.order {
		mention := func() (rows int, owed bool) {
			o.t.Helper()
			if err := database.Pool.QueryRow(ctx, `
				select count(*), coalesce(bool_and(excerpt_version is null), false) from refs
				where from_kind = 'artifact' and from_id = $1 and to_kind = $2 and to_id = $3
			`, document, target.Kind, target.ID).Scan(&rows, &owed); err != nil {
				o.t.Fatalf("read the mention of %s/%s in %s: %v", target.Kind, target.ID, o.name(document), err)
			}
			return rows, owed
		}
		if rows, _ := mention(); rows != 0 {
			o.t.Fatalf("before rebuild-refs, %s holds a mention of %s/%s; want none, so that rebuild-refs adds it", o.name(document), target.Kind, target.ID)
		}
		if _, err := replaceInTx(ctx, database.Pool, "artifact", document, testOrigins); err != nil {
			o.t.Fatalf("rebuild the references of %s: %v", o.name(document), err)
		}
		if _, err := database.Pool.Exec(ctx, RebuildMarkStatement, BlockIndexMarkingRule); err != nil {
			o.t.Fatalf("mark every document owed a block index: %v", err)
		}
		if rows, owed := mention(); rows != 1 || !owed {
			o.t.Fatalf("right after rebuild-refs, %s holds %d mentions of %s/%s, owed %t; want one, owed", o.name(document), rows, target.Kind, target.ID, owed)
		}
	}
	o.targets[target] = true
}

// stampedRows is every mention row of document, by target, as stampedExcerpt reads it.
func stampedRows(t *testing.T, q Queryer, document string) map[Target]stampedExcerpt {
	t.Helper()
	rows, err := q.Query(context.Background(), `
		select to_kind, to_id, coalesce(excerpt_version, 0), coalesce(excerpt_block_id, ''), coalesce(excerpt_text, '')
		from refs where from_kind = 'artifact' and from_id = $1
	`, document)
	if err != nil {
		t.Fatalf("read the mentions of %s: %v", document, err)
	}
	defer rows.Close()
	read := map[Target]stampedExcerpt{}
	for rows.Next() {
		var target Target
		var row stampedExcerpt
		if err := rows.Scan(&target.Kind, &target.ID, &row.version, &row.block, &row.text); err != nil {
			t.Fatalf("scan a mention of %s: %v", document, err)
		}
		read[target] = row
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the mentions of %s: %v", document, err)
	}
	return read
}

// servedLine is how the oracle writes that a document's mention of target serves excerpt to
// reader, every line of a reading opening with the document's name.
func servedLine(document string, target Target, reader string, excerpt model.GraphExcerpt) string {
	return fmt.Sprintf("%s: serves %s/%s to %s: block %q, %q", document, target.Kind, target.ID, reader, excerpt.BlockID, excerpt.Text)
}

// servedLines is the lines of a reading that say document's mention of target serves excerpt to
// every reader of the oracle.
func (o *excerptOracle) servedLines(document string, target Target, excerpt model.GraphExcerpt) []string {
	lines := []string{}
	for _, reader := range oracleReaders {
		lines = append(lines, servedLine(o.name(document), target, reader.name, excerpt))
	}
	return lines
}

// served is what s's StoredExcerpts serves of every target the oracle's documents cite, to each of
// its readers.
func (o *excerptOracle) served(s excerptSide) []string {
	o.t.Helper()
	lines := []string{}
	for _, target := range slices.SortedFunc(maps.Keys(o.targets), compareTargets) {
		for _, reader := range oracleReaders {
			stored, err := s.build.stored(context.Background(), s.database.Pool, reader.who, target.Kind, target.ID)
			if err != nil {
				o.t.Fatalf("%s's stored excerpts of %s/%s: %v", s.name, target.Kind, target.ID, err)
			}
			for document, excerpt := range stored {
				lines = append(lines, servedLine(o.name(document), target, reader.name, excerpt))
			}
		}
	}
	slices.Sort(lines)
	return lines
}

// excerptOf is what s's StoredExcerpts serves of document's mention of target to a reader who sees
// all, and whether it serves one.
func (o *excerptOracle) excerptOf(s excerptSide, target Target, document string) (model.GraphExcerpt, bool) {
	o.t.Helper()
	stored, err := s.build.stored(context.Background(), s.database.Pool, privateAuthor, target.Kind, target.ID)
	if err != nil {
		o.t.Fatalf("%s's stored excerpts of %s/%s: %v", s.name, target.Kind, target.ID, err)
	}
	excerpt, found := stored[document]
	return excerpt, found
}

// owed is the owed mentions of database as (document, target) keys (owedMentions), each line
// opening with the document's name.
func (o *excerptOracle) owed(database *store.Store) []string {
	o.t.Helper()
	lines := []string{}
	for _, mention := range owedMentions(o.t, database.Pool) {
		document, target, _ := strings.Cut(mention, " -> ")
		lines = append(lines, fmt.Sprintf("%s: owes %s", o.name(document), target))
	}
	slices.Sort(lines)
	return lines
}

// drift is the documents, versions and backoff s's drift lists at the oracle's moment, read with a
// limit above the number of documents the database holds.
func (o *excerptOracle) drift(s excerptSide) []string {
	o.t.Helper()
	drifted, err := s.build.drifted(context.Background(), s.database.Pool, oracleDriftLimit, o.at)
	if err != nil {
		o.t.Fatalf("%s's drift: %v", s.name, err)
	}
	lines := []string{}
	for _, listed := range drifted {
		lines = append(lines, fmt.Sprintf("%s: listed at version %d, backed off %t", o.name(listed.FromID), listed.Version, listed.BackedOff))
	}
	slices.Sort(lines)
	return lines
}

// reading is every answer of s that the oracle holds alike: what its StoredExcerpts serves, the owed
// mentions, and what its drift lists, each a line opening with its document's name.
func (o *excerptOracle) reading(s excerptSide) []string {
	o.t.Helper()
	lines := slices.Concat(o.served(s), o.owed(s.database), o.drift(s))
	slices.Sort(lines)
	return lines
}

// linesOf is the lines of a reading about the document name.
func linesOf(reading []string, name string) []string {
	lines := []string{}
	for _, line := range reading {
		if strings.HasPrefix(line, name+": ") {
			lines = append(lines, line)
		}
	}
	return lines
}

// linesOnly is the lines of reading that other does not hold.
func linesOnly(reading, other []string) []string {
	lines := []string{}
	for _, line := range reading {
		if !slices.Contains(other, line) {
			lines = append(lines, line)
		}
	}
	return lines
}

// listed writes lines as the oracle's failures quote them.
func listed(lines []string) string {
	if len(lines) == 0 {
		return "nothing"
	}
	return "\n\t\t" + strings.Join(lines, "\n\t\t")
}

// requireDifference fails the test unless, after step, a's reading and b's differ in exactly the
// lines onlyA, which a alone answers, and onlyB, which b alone answers.
func (o *excerptOracle) requireDifference(step string, a, b excerptSide, onlyA, onlyB []string) {
	o.t.Helper()
	readA, readB := o.reading(a), o.reading(b)
	gotA, gotB := linesOnly(readA, readB), linesOnly(readB, readA)
	wantA, wantB := slices.Sorted(slices.Values(onlyA)), slices.Sorted(slices.Values(onlyB))
	if !slices.Equal(gotA, wantA) || !slices.Equal(gotB, wantB) {
		o.t.Errorf("after %s, %s and %s answer apart in\n\t%s alone: %s\n\t%s alone: %s\nwant\n\t%s alone: %s\n\t%s alone: %s",
			step, a.name, b.name, a.name, listed(gotA), b.name, listed(gotB), a.name, listed(wantA), b.name, listed(wantB))
	}
}

// requireAlike fails the test unless, after step, every side of sides, or of the oracle where none
// is named, answers as the first one does.
func (o *excerptOracle) requireAlike(step string, sides ...excerptSide) {
	o.t.Helper()
	if len(sides) == 0 {
		sides = o.sides
	}
	for _, other := range sides[1:] {
		o.requireDifference(step, sides[0], other, nil, nil)
	}
}

// each runs write on every side of the oracle in turn, and fails the test unless every side
// answers it as the first does - the targets its record names, or what it counts - and then reads
// alike (requireAlike).
func (o *excerptOracle) each(step string, write func(excerptSide) any) {
	o.t.Helper()
	answers := make([]string, len(o.sides))
	for index, side := range o.sides {
		answers[index] = fmt.Sprint(write(side))
	}
	for index, side := range o.sides[1:] {
		if answers[index+1] != answers[0] {
			o.t.Errorf("%s: %s answers %s, and %s answers %s", step, o.sides[0].name, answers[0], side.name, answers[index+1])
		}
	}
	o.requireAlike(step)
}

// routeEdges is GET /api/v1/references' inbound read of target on s, as a reader who sees all reads
// it: the edges refs.Edges lists, and, where answered, each artifact mention's excerpt replaced by
// the one s's build stores for it (StoredExcerpts), the document's name staying where it stores
// none, as api's documentMentionExcerpts replaces it.
func (o *excerptOracle) routeEdges(s excerptSide, target Target, answered bool) []model.GraphEdge {
	o.t.Helper()
	ctx := context.Background()
	edges, err := Edges(ctx, s.database.Pool, privateAuthor, Query{Origins: testOrigins, Direction: "in", Kind: target.Kind, ID: target.ID})
	if err != nil {
		o.t.Fatalf("%s's edges into %s/%s: %v", s.name, target.Kind, target.ID, err)
	}
	if !answered {
		return edges
	}
	stored, err := s.build.stored(ctx, s.database.Pool, privateAuthor, target.Kind, target.ID)
	if err != nil {
		o.t.Fatalf("%s's stored excerpts of %s/%s: %v", s.name, target.Kind, target.ID, err)
	}
	for index := range edges {
		edge := &edges[index]
		if edge.Kind != "mentions" || edge.Node.Kind != "artifact" {
			continue
		}
		if excerpt, found := stored[edge.Node.ID]; found {
			edge.Excerpt = &excerpt
		}
	}
	return edges
}

// routeLines is edges as the oracle compares a route's answers: each edge's kind, the node it
// comes from, a document by its name, and its excerpt.
func (o *excerptOracle) routeLines(edges []model.GraphEdge) []string {
	lines := []string{}
	for _, edge := range edges {
		from := edge.Node.Kind + " " + edge.Node.ID
		if edge.Node.Kind == "artifact" {
			from = o.name(edge.Node.ID)
		}
		answer := "no excerpt"
		if edge.Excerpt != nil {
			answer = fmt.Sprintf("block %q, %q", edge.Excerpt.BlockID, edge.Excerpt.Text)
		}
		lines = append(lines, fmt.Sprintf("%s from %s: %s", edge.Kind, from, answer))
	}
	slices.Sort(lines)
	return lines
}

// route is the route's answer for target on s (routeEdges), and namedRoute the answer it gives where
// every artifact mention shows its document's name, as it does for a mention that stores no
// excerpt.
func (o *excerptOracle) route(s excerptSide, target Target) []string {
	return o.routeLines(o.routeEdges(s, target, true))
}

func (o *excerptOracle) namedRoute(s excerptSide, target Target) []string {
	return o.routeLines(o.routeEdges(s, target, false))
}

// requireRoute fails the test unless, after step, the route answers target on s with want.
func (o *excerptOracle) requireRoute(step string, s excerptSide, target Target, want []string) {
	o.t.Helper()
	if got := o.route(s, target); !slices.Equal(got, want) {
		o.t.Errorf("after %s, the route answers %s/%s on %s with %s; want %s", step, target.Kind, target.ID, s.name, listed(got), listed(want))
	}
}

// requireInvariant fails the test where, after step, a mention row of a document the oracle wrote
// on database breaks invariant I. A row stamped s holds, for each version from s to the latest one
// a writer recorded, the cut that version's write made, each cut read from MentionExcerpts of the
// version's stored markdown; and both builds' StoredExcerpts serve it as that latest cut. An owed
// row claims nothing. A row main's raced record wrote is held only to what both builds serve, which
// is what main's statements stored, until the block-index pass after it, and from that pass on to
// serving the latest cut and owing nothing; a row a writer rewrites at its own version is held to
// I again (settle).
func (o *excerptOracle) requireInvariant(step string, database *store.Store) {
	o.t.Helper()
	ctx := context.Background()
	ours, mains := excerptSide{"this build", thisBuild, database}, excerptSide{"main", mainBuild, database}
	histories := o.databases[database].histories
	for _, document := range slices.Sorted(maps.Keys(histories)) {
		h := histories[document]
		versions := slices.Sorted(maps.Keys(h.recorded))
		if len(versions) == 0 {
			continue
		}
		latest := versions[len(versions)-1]
		for _, version := range versions {
			var markdown string
			if err := database.Pool.QueryRow(ctx, `
				select markdown from artifact_versions where artifact_id = $1::uuid and number = $2
			`, document, version).Scan(&markdown); err != nil {
				o.t.Fatalf("after %s, read version %d of %s: %v", step, version, o.name(document), err)
			}
			if markdown != h.cuts[version].markdown {
				o.t.Fatalf("after %s, version %d of %s stores other markdown than the text its cut was read from", step, version, o.name(document))
			}
		}
		rows := stampedRows(o.t, database.Pool, document)
		for _, target := range slices.SortedFunc(maps.Keys(rows), compareTargets) {
			row := rows[target]
			served, isServed := o.excerptOf(ours, target, document)
			mainServed, mainIsServed := o.excerptOf(mains, target, document)
			if served != mainServed || isServed != mainIsServed {
				o.t.Errorf("after %s, this build serves %s's mention of %s/%s as %+v (%t) and main as %+v (%t)",
					step, o.name(document), target.Kind, target.ID, served, isServed, mainServed, mainIsServed)
			}
			want := h.cuts[latest].excerpts[target]
			wantServed := want.Text != ""
			servesLatest := isServed == wantServed && (!wantServed || served == want)
			if h.raced[target] {
				if h.repaired && (row.version == 0 || !servesLatest) {
					o.t.Errorf("after %s, %s's mention of %s/%s, which main's raced record wrote, holds %+v and is served as %+v (%t) after the block-index pass; want it to serve version %d's cut %+v and owe nothing",
						step, o.name(document), target.Kind, target.ID, row, served, isServed, latest, want)
				}
				continue
			}
			if row.version == 0 {
				continue
			}
			for _, version := range versions {
				if version < row.version {
					continue
				}
				if cut := h.cuts[version].excerpts[target]; row.block != cut.BlockID || row.text != cut.Text {
					o.t.Errorf("after %s, %s's mention of %s/%s, stamped %d, holds block %q, %q; version %d cut block %q, %q",
						step, o.name(document), target.Kind, target.ID, row.version, row.block, row.text, version, cut.BlockID, cut.Text)
				}
			}
			if !servesLatest {
				o.t.Errorf("after %s, %s's mention of %s/%s is served as %+v (%t); want version %d's cut %+v",
					step, o.name(document), target.Kind, target.ID, served, isServed, latest, want)
			}
		}
	}
}

// The oracle's rule over every state listed below: two databases holding the same documents under
// the same ids, one written through main's statements alone and the other through this build's,
// each version's edges through Replacement.Queue on both, answer alike after every step (each):
// what StoredExcerpts serves of every target, to the author of a document and of a block reserved
// for them and to another person, who may see neither; the owed mentions; the documents, versions
// and backoff the drift lists; the targets each write's ExcerptsMoved or RecordExcerpts names; and
// what MarkStaleExcerpts counts. Each mention is a document's own `mentions` edge, the one the
// route lists wherever no block of the document holds the link, and one is recorded with no
// excerpt, its reference sitting in no block.
//
// The states are these: a document with mentions, and one without; a version that changes no
// excerpt, and one that changes one; an upload of more than 2,000 blocks, before its pass, after it
// and after a replay; an edit of that size, which records in its request and owes nothing; an
// upload whose replacement changes nothing, before and after its pass, and a document whose next
// version drops a mention while it is owed; a block another document cites, deleted from its
// document; documents behind their latest version - a version written with no record, documents
// with no freshness row as main's writers leave them, one partly behind, three citing one target,
// the last two past the marking's first batches - read before MarkStaleExcerpts, between two of its
// batches (each document as main's single update leaves it before that update or after it), right
// after it and after the reconciliation records them, and a document whose version 2, written with
// no record, changed a cut its rendered version 3 restores, served at every read, never owed and
// counted by neither marking; and a mention rebuild-refs inserts owed into a recorded document,
// before its record and after it.
func TestTheExcerptStatementsAnswerAsMainOverEveryState(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ours := excerptSide{"this build", thisBuild, storetest.Open(t)}
	mains := excerptSide{"main", mainBuild, storetest.Open(t)}
	o := newExcerptOracle(t, ours, mains)
	version := func(document string, number int, txt oracleText, cut bool) func(excerptSide) any {
		return func(s excerptSide) any { return o.version(s, document, number, txt, cut) }
	}
	record := func(document string) func(excerptSide) any {
		return func(s excerptSide) any { return o.record(o.read(s, document)) }
	}
	pass := func(s excerptSide) any { return o.pass(s) }
	rowOf := func(s excerptSide, document string, target Target) stampedExcerpt {
		t.Helper()
		return stampedRows(t, s.database.Pool, document)[target]
	}
	paragraph := func(id, body string) oracleText {
		return oracleText{parts: []part{{id, "paragraph", body}}}
	}

	// A document with mentions, CORE-4's in no block, and one without. A third document, which
	// another person may not see, cites CORE-1, as the first does in a block another person may
	// not see.
	const uncited = "A paragraph that cites nothing."
	const outside = "And dispatch://CORE-4, which sits in no block."
	cited := o.create("cited", 1, false)
	plain := o.create("plain", 2, false)
	private := o.create("private", 3, false)
	o.reserve("artifact", "CORE/private")
	o.reserve("block", "CORE/cited#cite-1")
	o.each("version 1 of cited", version(cited, 1, oracleText{parts: citingParts(3, nil, uncited), outside: outside}, true))
	o.each("version 1 of plain", version(plain, 1, paragraph("plain", "A document that cites nothing at all."), true))
	o.each("version 1 of private", version(private, 1, paragraph("private", "The private document cites dispatch://CORE-1."), true))
	for _, s := range o.sides {
		if row := rowOf(s, cited, issueTarget("CORE-4")); row != (stampedExcerpt{version: 1}) {
			t.Errorf("on %s, cited's mention of CORE-4, in no block, holds %+v; want it recorded at version 1 with no excerpt", s.name, row)
		}
		for index, reader := range oracleReaders {
			stored, err := s.build.stored(ctx, s.database.Pool, reader.who, "issue", "CORE-1")
			if err != nil {
				t.Fatalf("%s's stored excerpts of CORE-1: %v", s.name, err)
			}
			if want := []int{2, 0}[index]; len(stored) != want {
				t.Errorf("%s serves %d excerpts of CORE-1 to %s; want %d, the private document and cited's private block being visible to their author alone", s.name, len(stored), reader.name, want)
			}
		}
	}

	// A version that changes no excerpt, then one that changes CORE-2's.
	rewritten := map[int]string{}
	cuts := func() oracleText {
		return oracleText{parts: citingParts(3, rewritten, uncited+" It was edited."), outside: outside}
	}
	o.each("version 2 of cited, which changes no excerpt", version(cited, 2, cuts(), true))
	rewritten[2] = "Paragraph 2, rewritten, cites dispatch://CORE-2."
	o.each("version 3 of cited, which changes CORE-2's excerpt", version(cited, 3, cuts(), true))
	if row := rowOf(ours, cited, issueTarget("CORE-1")); row.version != 1 {
		t.Errorf("this build rewrote cited's mention of CORE-1, whose excerpt no version changed: it holds %+v", row)
	}

	// An upload of more than 2,000 blocks: owed, then recorded by the reconciliation, then
	// replayed by the block-index pass.
	rewritten[3] = "Paragraph 3, rewritten by the upload, cites dispatch://CORE-3."
	o.each("version 4 of cited, an upload of more than 2,000 blocks", version(cited, 4, cuts().large(), false))
	if owed := linesOf(o.owed(ours.database), "cited"); len(owed) != 4 {
		t.Errorf("before its pass, the upload too large to cut owes %v of cited; want each of its four mentions", owed)
	}
	o.each("the reconciliation's record of version 4 of cited", record(cited))
	o.each("the block-index pass's replay of version 4 of cited", func(s excerptSide) any { return o.replay(s, cited) })

	// An edit of that size records in its request and owes nothing.
	rewritten[1] = "Paragraph 1, rewritten by an edit of the large document, cites dispatch://CORE-1."
	edited := cuts().large()
	o.each("version 5 of cited, an edit of more than 2,000 blocks", version(cited, 5, edited, true))
	for _, s := range o.sides {
		if owed, drift := o.owed(s.database), o.drift(s); len(owed) != 0 || len(drift) != 0 {
			t.Errorf("right after an edit of more than 2,000 blocks, %s owes %v and its drift lists %v; want nothing", s.name, owed, drift)
		}
	}

	// An upload whose replacement changes nothing, before and after its pass; and a document whose
	// next version drops its one mention while it is owed.
	o.each("version 6 of cited, an upload whose replacement changes nothing", version(cited, 6, edited, false))
	o.each("the reconciliation's record of version 6 of cited", record(cited))
	dropped := o.create("dropped", 4, false)
	citesFive := paragraph("dropped", "The dropped document cites dispatch://CORE-5.")
	o.each("version 1 of dropped", version(dropped, 1, citesFive, true))
	o.each("version 2 of dropped, an upload whose replacement changes nothing", version(dropped, 2, citesFive, false))
	o.each("version 3 of dropped, which drops its owed mention", version(dropped, 3, paragraph("dropped", "The dropped document cites nothing now."), true))
	o.each("the reconciliation pass after version 3 of dropped", pass)
	for _, s := range o.sides {
		if rows := stampedRows(t, s.database.Pool, dropped); len(rows) != 0 {
			t.Errorf("on %s, dropped holds %v after a version that cites nothing; want no mention", s.name, rows)
		}
	}

	// A block another document cites, deleted from its document, the citing document unchanged:
	// the stored lookup of the block and the owed keys, each on its own.
	targetDocument := o.create("target", 5, true)
	citer := o.create("citer", 6, false)
	other := part{"tother", "paragraph", "Another block of the target."}
	o.each("version 1 of target", version(targetDocument, 1, oracleText{parts: []part{{"tblock", "paragraph", "The block another document cites."}, other}}, true))
	o.each("version 1 of citer", version(citer, 1, paragraph("cites-block", "This cites dispatch://CORE/artifact/target#b-tblock."), true))
	block := Target{Kind: "block", ID: "CORE/target#tblock"}
	if !o.targets[block] {
		t.Fatalf("citer's text names no mention of the block %s; its documents cite %v", block.ID, slices.SortedFunc(maps.Keys(o.targets), compareTargets))
	}
	o.each("version 2 of target, which deletes the cited block", version(targetDocument, 2, oracleText{parts: []part{other}}, true))
	for _, reader := range oracleReaders {
		got, err := ours.build.stored(ctx, ours.database.Pool, reader.who, block.Kind, block.ID)
		if err != nil {
			t.Fatalf("this build's stored excerpts of the deleted block: %v", err)
		}
		want, err := mains.build.stored(ctx, mains.database.Pool, reader.who, block.Kind, block.ID)
		if err != nil {
			t.Fatalf("main's stored excerpts of the deleted block: %v", err)
		}
		if !maps.Equal(got, want) || len(got) != 1 {
			t.Errorf("after its block is deleted, this build serves the mention of %s to %s as %v and main as %v; want citer's one excerpt on both", block.ID, reader.name, got, want)
		}
	}
	if got, want := o.owed(ours.database), o.owed(mains.database); !slices.Equal(got, want) {
		t.Errorf("after the cited block is deleted, this build owes %v and main %v", got, want)
	}

	// Documents behind their latest version. restored's version 2, written with no record, changed
	// a cut its rendered version 3 restores: this build leaves its row at stamp 1, its cut
	// unchanged at 3, and main stamps it 3; both serve it at every read and neither marking owes it.
	restored := o.create("restored", 8, false)
	restoredCut := paragraph("restored", "The restored paragraph cites dispatch://CORE-30.")
	o.each("version 1 of restored", version(restored, 1, restoredCut, true))
	o.unrecordedVersion(restored, 2, paragraph("restored", "The restored paragraph, changed, cites dispatch://CORE-30."))
	o.requireAlike("version 2 of restored, written with no record")
	o.each("version 3 of restored, which restores version 1's cut", version(restored, 3, restoredCut, true))
	if row := rowOf(ours, restored, issueTarget("CORE-30")); row.version != 1 {
		t.Errorf("this build rewrote restored's mention, whose cut version 3 restores: it holds %+v", row)
	}
	requireFreshness(t, ours.database.Pool, "version 3 of restored", restored, 3)
	requireRestoredServed := func(step string) {
		t.Helper()
		for _, s := range o.sides {
			if served, owed := linesOf(o.served(s), "restored"), linesOf(o.owed(s.database), "restored"); len(served) != len(oracleReaders) || len(owed) != 0 {
				t.Errorf("after %s, %s serves restored's mention as %v and owes %v; want it served to each reader and owed nothing", step, s.name, served, owed)
			}
		}
	}
	unrecorded := o.create("unrecorded", 9, false)
	unrecordedText := func(first string) oracleText {
		return oracleText{parts: []part{{"u-31", "paragraph", first}, {"u-32", "paragraph", "The second paragraph cites dispatch://CORE-32."}}}
	}
	o.each("version 1 of unrecorded", version(unrecorded, 1, unrecordedText("The first paragraph cites dispatch://CORE-31."), true))
	o.unrecordedVersion(unrecorded, 2, unrecordedText("The first paragraph, changed, cites dispatch://CORE-31."))
	o.requireAlike("version 2 of unrecorded, written with no record")
	row := func(version int, target string) excerptRow {
		return excerptRow{target, stampedExcerpt{version: version, block: "b-" + target, text: "the cut of " + target}}
	}
	citing := []string{"citing-one", "citing-two", "citing-three"}
	o.writeStates(append([]string{"behind", "partly"}, citing...),
		markedDocument{id: markedID(21), state: excerptState{latest: 2, rows: []excerptRow{row(1, "CORE-33"), row(1, "CORE-34")}}},
		markedDocument{id: markedID(22), issue: "CORE-50", state: excerptState{latest: 3, rows: []excerptRow{row(3, "CORE-35"), row(2, "CORE-36")}}},
		markedDocument{id: markedID(23), state: excerptState{latest: 2, rows: []excerptRow{row(1, "CORE-40")}}},
		markedDocument{id: markedID(24), issue: "CORE-50", state: excerptState{latest: 2, rows: []excerptRow{row(1, "CORE-40")}}},
		markedDocument{id: markedID(25), state: excerptState{latest: 2, rows: []excerptRow{row(1, "CORE-40")}}},
	)
	o.requireAlike("before MarkStaleExcerpts")
	requireRestoredServed("before MarkStaleExcerpts")
	mainsBefore := o.reading(mains)
	mainsCount := o.mark(mains, nil)
	mainsAfter := o.reading(mains)
	marked := map[string]bool{}
	batches, mixed := 0, false
	count := o.mark(ours, func(batch []string) {
		batches++
		for _, document := range batch {
			marked[o.name(document)] = true
		}
		read := o.reading(ours)
		for _, name := range slices.Sorted(maps.Values(o.names)) {
			mainsRead, when := mainsBefore, "before"
			if marked[name] {
				mainsRead, when = mainsAfter, "after"
			}
			if got, want := linesOf(read, name), linesOf(mainsRead, name); !slices.Equal(got, want) {
				t.Errorf("after batch %d of the marking, this build answers %s with %s; want main's answer %s its marking, %s", batches, name, listed(got), when, listed(want))
			}
		}
		owedCiting := 0
		for _, name := range citing {
			if marked[name] {
				owedCiting++
			}
		}
		mixed = mixed || owedCiting > 0 && owedCiting < len(citing)
		requireRestoredServed(fmt.Sprintf("batch %d of the marking", batches))
	})
	if count != mainsCount {
		t.Errorf("this build's MarkStaleExcerpts owed %d mentions; main's owed %d", count, mainsCount)
	}
	if batches != 3 || !mixed {
		t.Errorf("the marking ran %d batches, and a read between two of them found some of %v owed and others served: %t; want 3 batches and such a read", batches, citing, mixed)
	}
	o.requireAlike("MarkStaleExcerpts")
	requireRestoredServed("MarkStaleExcerpts")
	o.each("the reconciliation pass after the marking", pass)
	requireRestoredServed("the reconciliation pass after the marking")

	// One owed edge among current ones: rebuild-refs inserts it into a recorded document.
	rebuilt := o.create("rebuilt", 7, false)
	o.each("version 1 of rebuilt", version(rebuilt, 1, oracleText{parts: []part{
		{"r-20", "paragraph", "This paragraph cites dispatch://CORE-20."},
		{"r-21", "paragraph", "This one names CORE-21, an issue not yet made, by its bare key."},
	}}, true))
	o.createIssue("CORE-21", 21)
	o.rebuild(rebuilt, issueTarget("CORE-21"))
	o.requireAlike("rebuild-refs, which inserts rebuilt's mention of CORE-21 owed")
	o.each("the reconciliation pass that records it", pass)
	for _, s := range o.sides {
		if row := rowOf(s, rebuilt, issueTarget("CORE-21")); row.version != 1 || row.block != "r-21" {
			t.Errorf("after its pass, %s holds rebuilt's mention of CORE-21 as %+v; want it recorded at version 1 from its block r-21", s.name, row)
		}
	}
}

// invariantSequence is one sequence of writes of TestEachStampedRowHoldsTheCutOfEveryVersionSinceItsStamp
// over a document of its own, in the one database both builds write (ours and mains over it), each
// write followed by the check of invariant I over every document of the database (requireInvariant).
type invariantSequence struct {
	o           *excerptOracle
	document    string
	ours, mains excerptSide
}

func (s *invariantSequence) check(write string) {
	s.o.t.Helper()
	s.o.requireInvariant(write, s.ours.database)
}

// rendered is side's version number, holding txt, cut in its request; uncut is side's upload of
// it, too large to cut or changing nothing (excerptOracle.version).
func (s *invariantSequence) rendered(side excerptSide, number int, txt oracleText) {
	s.o.t.Helper()
	s.o.version(side, s.document, number, txt, true)
	s.check(fmt.Sprintf("%s's rendered version %d", side.name, number))
}

func (s *invariantSequence) uncut(side excerptSide, number int, txt oracleText) {
	s.o.t.Helper()
	s.o.version(side, s.document, number, txt, false)
	s.check(fmt.Sprintf("%s's version %d, which it cannot cut", side.name, number))
}

// pass is this build's block-index pass at the document's latest version.
func (s *invariantSequence) pass() {
	s.o.t.Helper()
	s.o.replay(s.ours, s.document)
	s.check("this build's block-index pass")
}

// read is side's reconciliation listing the document and reading its live text, the latest
// version's markdown; record is the record of that read.
func (s *invariantSequence) read(side excerptSide) excerptRead {
	s.o.t.Helper()
	return s.o.read(side, s.document)
}

func (s *invariantSequence) record(read excerptRead) []Target {
	s.o.t.Helper()
	moved := s.o.record(read)
	s.check(fmt.Sprintf("%s's record of its read of version %d", read.side.name, read.drift.Version))
	return moved
}

// mark is side's MarkStaleExcerpts.
func (s *invariantSequence) mark(side excerptSide) {
	s.o.t.Helper()
	s.o.mark(side, nil)
	s.check(side.name + "'s MarkStaleExcerpts")
}

// rows is the document's mention rows.
func (s *invariantSequence) rows() map[Target]stampedExcerpt {
	s.o.t.Helper()
	return stampedRows(s.o.t, s.ours.database.Pool, s.document)
}

// Invariant I under every writer of both builds over one database, as during a roll: each sequence
// writes a document of five mentions whose cuts change and change back across its versions, through
// this build's rendered versions, uploads too large to cut and unrendered uploads, main's rendered
// versions and ClearExcerpts, this build's reconciliation and block-index pass, main's
// reconciliation at the version it listed, and either build's MarkStaleExcerpts. After each write,
// every stamped row of every document the test wrote holds the cut of every version from its stamp
// to the latest one a writer recorded, each version's cut read from its stored markdown, and both
// builds' StoredExcerpts serve its latest cut (requireInvariant). Each target's resolution, and the
// live text, stay the latest version's.
//
// The sequences hold each interleaving of the invariant table that needs no change of resolution:
// main's reconciliation lists a version, this build commits a rendered version above it, and main
// then records, writing no row whose value it changes; this build's reconciliation reads a version,
// main commits a rendered version above it, and this build then records nothing (rule 1); main's
// race in both orders - main reads a cut at version 1, an upload of version 2 too large to cut owes
// the row, main records the older cut, and the block-index pass then writes version 2's, or the
// pass runs first and main's guard skips the row; and its race across two such uploads, whose
// second restores version 1's cut, where either no pass reaches version 2 or the pass records it,
// and the pass at version 3 then leaves main's row, its cut being version 3's. The row main's raced
// record writes is the first exception to I: right after the record both builds serve what main's
// statements stored, and from the block-index pass after it on, it serves the latest cut and owes
// nothing (requireInvariant).
func TestEachStampedRowHoldsTheCutOfEveryVersionSinceItsStamp(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ours, mains := excerptSide{"this build", thisBuild, database}, excerptSide{"main", mainBuild, database}
	o := newExcerptOracle(t, ours, mains)
	const uncited = "A paragraph that cites nothing."
	first := oracleText{parts: citingParts(5, nil, uncited)}
	second := oracleText{parts: citingParts(5, map[int]string{
		1: "Paragraph 1, in its second form, cites dispatch://CORE-1.",
		3: "Paragraph 3, in its second form, cites dispatch://CORE-3.",
	}, uncited)}
	third := oracleText{parts: citingParts(5, map[int]string{2: "Paragraph 2, in its third form, cites dispatch://CORE-2."}, uncited)}
	edited := oracleText{parts: citingParts(5, nil, uncited+" It was edited.")}
	// requireStampedOne fails the sequence unless every row of its document is the one main's raced
	// record of version 1 wrote, which the block-index pass at version 3, whose cut is version 1's,
	// leaves as it is.
	requireStampedOne := func(s *invariantSequence) {
		s.o.t.Helper()
		for target, row := range s.rows() {
			if row.version != 1 {
				s.o.t.Errorf("after the block-index pass at version 3, the mention of %s holds %+v; want main's raced record of version 1 left at stamp 1, its cut being version 3's", target.ID, row)
			}
		}
	}
	sequences := []struct {
		name   string
		writes func(s *invariantSequence)
	}{
		{"this build's rendered versions, whose cuts change and change back", func(s *invariantSequence) {
			s.rendered(s.ours, 1, first)
			s.rendered(s.ours, 2, second)
			s.rendered(s.ours, 3, first)
			s.rendered(s.ours, 4, edited)
			s.rendered(s.ours, 5, third)
		}},
		{"this build's uploads, drained by its reconciliation and its block-index pass, then both builds' markings", func(s *invariantSequence) {
			s.rendered(s.ours, 1, first)
			s.uncut(s.ours, 2, second.large())
			s.record(s.read(s.ours))
			s.uncut(s.ours, 3, second.large())
			s.pass()
			s.rendered(s.ours, 4, first.large())
			s.mark(s.ours)
			s.mark(s.mains)
			s.record(s.read(s.ours))
		}},
		{"main's rendered versions and ClearExcerpts among this build's versions", func(s *invariantSequence) {
			s.rendered(s.ours, 1, first)
			s.rendered(s.mains, 2, second)
			s.rendered(s.ours, 3, first)
			s.uncut(s.mains, 4, third.large())
			s.pass()
			s.rendered(s.mains, 5, first)
			s.rendered(s.ours, 6, second)
			s.mark(s.mains)
			s.record(s.read(s.ours))
		}},
		{"main's reconciliation lists version 2, this build commits a rendered version 3, then main records", func(s *invariantSequence) {
			s.rendered(s.ours, 1, first)
			s.uncut(s.ours, 2, second.large())
			read := s.read(s.mains)
			s.rendered(s.ours, 3, third)
			before := s.rows()
			s.record(read)
			for target, row := range s.rows() {
				if was := before[target]; row.block != was.block || row.text != was.text {
					s.o.t.Errorf("main's record of version 2 after version 3 wrote the mention of %s from %+v to %+v; want only the values rows hold", target.ID, was, row)
				}
			}
		}},
		{"this build's reconciliation reads version 2, main commits a rendered version 3, then this build records", func(s *invariantSequence) {
			s.rendered(s.ours, 1, first)
			s.uncut(s.ours, 2, second.large())
			read := s.read(s.ours)
			s.rendered(s.mains, 3, third)
			before := documentRows(s.o.t, database.Pool, s.document)
			if moved := s.record(read); len(moved) != 0 {
				s.o.t.Errorf("this build's record of a read version 3 passed names %v as moved; want nothing (rule 1)", moved)
			}
			requireUntouched(s.o.t, "this build's record of a read version 3 passed", before, documentRows(s.o.t, database.Pool, s.document))
		}},
		{"main's race, recorded before the block-index pass", func(s *invariantSequence) {
			s.uncut(s.ours, 1, first.large())
			read := s.read(s.mains)
			s.uncut(s.ours, 2, second.large())
			s.record(read)
			s.pass()
		}},
		{"main's race, the block-index pass before main's record", func(s *invariantSequence) {
			s.uncut(s.ours, 1, first.large())
			read := s.read(s.mains)
			s.uncut(s.ours, 2, second.large())
			s.pass()
			s.record(read)
		}},
		{"main's race across two uploads, no pass reaching version 2", func(s *invariantSequence) {
			s.uncut(s.ours, 1, first.large())
			read := s.read(s.mains)
			s.uncut(s.ours, 2, second.large())
			s.uncut(s.ours, 3, first.large())
			s.record(read)
			s.pass()
			requireStampedOne(s)
		}},
		{"main's race across two uploads, the block-index pass recording version 2 before version 3", func(s *invariantSequence) {
			s.uncut(s.ours, 1, first.large())
			read := s.read(s.mains)
			s.uncut(s.ours, 2, second.large())
			s.pass()
			s.uncut(s.ours, 3, first.large())
			s.record(read)
			s.pass()
			requireStampedOne(s)
		}},
	}
	for index, sequence := range sequences {
		t.Run(sequence.name, func(t *testing.T) {
			in := o.in(t)
			s := &invariantSequence{o: in, document: in.create(fmt.Sprintf("sequence-%d", index+1), 100+index, false), ours: ours, mains: mains}
			sequence.writes(s)
		})
	}
}

// This build's reconciliation, like main's, records the cut of the live text it reads, which can
// hold an edit not saved as a version: an upload of version 2 too large to cut owes a mention whose
// saved cut is A; the live text is edited to B and not saved; this build's reconciliation records B
// at version 2, as main's statements record it on a twin database written by them alone. Version 3,
// saved with B, is rendered: this build leaves the row as it is, its cut being B, where main stamps
// it 3; a second document, whose version 3 is saved with C, is written with C on both.
func TestTheReconciliationRecordsTheCutOfTheTextItReadAsMainDoes(t *testing.T) {
	t.Parallel()
	ours := excerptSide{"this build", thisBuild, storetest.Open(t)}
	mains := excerptSide{"main", mainBuild, storetest.Open(t)}
	o := newExcerptOracle(t, ours, mains)
	core1 := issueTarget("CORE-1")
	textOf := func(mention string) oracleText {
		return oracleText{parts: []part{{"mention", "paragraph", mention}, {"uncited", "paragraph", "A paragraph that cites nothing."}}}.large()
	}
	saved := oracleText{parts: []part{{"mention", "paragraph", "The mention cites dispatch://CORE-1."}}}
	live := textOf("The mention, edited and not saved, cites dispatch://CORE-1.")
	another := textOf("The mention, saved another way, cites dispatch://CORE-1.")
	keeps, rewrites := o.create("saved-as-read", 1, false), o.create("saved-otherwise", 2, false)
	for _, document := range []string{keeps, rewrites} {
		o.each("version 1 of "+o.name(document), func(s excerptSide) any { return o.version(s, document, 1, saved, true) })
		o.each("version 2 of "+o.name(document)+", an upload too large to cut", func(s excerptSide) any {
			return o.version(s, document, 2, textOf("The mention cites dispatch://CORE-1."), false)
		})
		o.edit(document, live)
	}
	o.each("the reconciliation pass, which reads the edit not saved", func(s excerptSide) any { return o.pass(s) })
	liveCut := o.cut(ours.database, keeps, live).excerpts[core1]
	for _, s := range o.sides {
		for _, document := range []string{keeps, rewrites} {
			if row := stampedRows(t, s.database.Pool, document)[core1]; row != stamped(2, liveCut) {
				t.Errorf("%s's reconciliation recorded %s's mention as %+v; want the cut of the live text it read, %+v", s.name, o.name(document), row, stamped(2, liveCut))
			}
		}
	}

	before := documentRows(t, ours.database.Pool, keeps)
	o.each("version 3 of saved-as-read, saved with the text the reconciliation read", func(s excerptSide) any { return o.version(s, keeps, 3, live, true) })
	requireUntouched(t, "this build's version 3 of saved-as-read", before, documentRows(t, ours.database.Pool, keeps))
	if row := stampedRows(t, mains.database.Pool, keeps)[core1]; row != stamped(3, liveCut) {
		t.Errorf("main's version 3 of saved-as-read holds its mention as %+v; want %+v", row, stamped(3, liveCut))
	}
	o.each("version 3 of saved-otherwise, saved with another text", func(s excerptSide) any { return o.version(s, rewrites, 3, another, true) })
	anotherCut := o.cut(ours.database, rewrites, another).excerpts[core1]
	for _, s := range o.sides {
		if row := stampedRows(t, s.database.Pool, rewrites)[core1]; row != stamped(3, anotherCut) {
			t.Errorf("%s's version 3 of saved-otherwise holds its mention as %+v; want %+v", s.name, row, stamped(3, anotherCut))
		}
	}
}

// This build's reconciliation leaves a row it checked at its version as main alone leaves it.
// Version 2 of checked leaves its mention's cut A unchanged, so the row keeps stamp 1 and the
// freshness is 2, where main stamps it 2; rebuild-refs adds an owed sibling, which lists the
// document; an edit not saved makes the live cut of the mention B. This build's reconciliation
// records the sibling from the live text and leaves the mention serving A, as main's reconciliation
// skips the row it stamped 2 on a twin written by its statements alone. control, whose version 2 was
// written with no record (freshness 1), has its mention written with B, stamped 2, as main's
// statement writes it on the twin.
func TestThisBuildsReconciliationLeavesTheRowsItCheckedAsMainAloneDoes(t *testing.T) {
	t.Parallel()
	ours := excerptSide{"this build", thisBuild, storetest.Open(t)}
	mains := excerptSide{"main", mainBuild, storetest.Open(t)}
	o := newExcerptOracle(t, ours, mains)
	core1, sibling := issueTarget("CORE-1"), issueTarget("CORE-7")
	first, second := siblingText(savedMention, "A paragraph that cites nothing."), siblingText(savedMention, "A paragraph that cites nothing, edited.")
	live := siblingText("The mention, edited and not saved, cites dispatch://CORE-1.", "A paragraph that cites nothing, edited.")
	checked, control := o.create("checked", 1, false), o.create("control", 2, false)
	for _, document := range []string{checked, control} {
		o.each("version 1 of "+o.name(document), func(s excerptSide) any { return o.version(s, document, 1, first, true) })
	}
	o.each("version 2 of checked, which leaves its mention's cut", func(s excerptSide) any { return o.version(s, checked, 2, second, true) })
	o.unrecordedVersion(control, 2, second)
	o.requireAlike("version 2 of control, written with no record")
	savedCut := o.cut(ours.database, checked, second).excerpts[core1]
	if row := stampedRows(t, ours.database.Pool, checked)[core1]; row != stamped(1, savedCut) {
		t.Fatalf("this build's version 2 of checked holds its mention as %+v; want it left at stamp 1, %+v", row, stamped(1, savedCut))
	}
	requireFreshness(t, ours.database.Pool, "version 2 of checked", checked, 2)
	requireFreshness(t, ours.database.Pool, "version 2 of control", control, 1)

	o.createIssue("CORE-7", 7)
	for _, document := range []string{checked, control} {
		o.rebuild(document, sibling)
		o.edit(document, live)
	}
	o.requireAlike("rebuild-refs, which inserts the siblings owed")
	o.each("the reconciliation pass, which reads the edit not saved", func(s excerptSide) any { return o.pass(s) })
	liveCut := o.cut(ours.database, checked, live).excerpts[core1]
	for _, want := range []struct {
		side     excerptSide
		document string
		row      stampedExcerpt
	}{
		{ours, checked, stamped(1, savedCut)},
		{mains, checked, stamped(2, savedCut)},
		{ours, control, stamped(2, liveCut)},
		{mains, control, stamped(2, liveCut)},
	} {
		rows := stampedRows(t, want.side.database.Pool, want.document)
		if rows[core1] != want.row {
			t.Errorf("after the reconciliation pass, %s holds %s's mention as %+v; want %+v", want.side.name, o.name(want.document), rows[core1], want.row)
		}
		if rows[sibling].version != 2 {
			t.Errorf("after the reconciliation pass, %s holds %s's rebuilt sibling as %+v; want it recorded at version 2", want.side.name, o.name(want.document), rows[sibling])
		}
	}
}

// rebuiltMentionTexts is the versions of the document of the tests of a mention rebuild-refs adds:
// version 1, an upload too large to cut, whose key paragraph is cites; version 2, which names
// CORE-7 by its bare key before that issue exists, so that no edge of it is written then; and
// version 3, which edits that paragraph.
func rebuiltMentionTexts(cites string) (first, second, third oracleText) {
	intro := part{"intro", "paragraph", "The intro cites dispatch://CORE-1."}
	first = oracleText{parts: []part{intro, {"key", "paragraph", cites}}}.large()
	second = oracleText{parts: []part{intro, {"key", "paragraph", "This paragraph names CORE-7 by its bare key."}}}
	third = oracleText{parts: []part{intro, {"key", "paragraph", "This paragraph, edited, names CORE-7 by its bare key."}}}
	return first, second, third
}

// citesTheKey is version 1's key paragraph where it cites CORE-7 in a form that makes an edge
// before the issue exists, and doesNotCiteTheKey where it names no issue.
const (
	citesTheKey       = "This paragraph cites dispatch://CORE-7."
	doesNotCiteTheKey = "This paragraph names no issue yet."
)

// The first exception's rebuild case, class (a), this build alone: the reconciliation reads the
// document at version 1, an upload too large to cut; version 2 names CORE-7 by its bare key before
// the issue exists; the issue is created, and rebuild-refs inserts the mention owed; this build's
// record of its read writes nothing (rule 1), so the mention is owed and the drift lists the
// document, where main's statements alone, on a twin, record the mention at version 1 with the cut
// its read made. Where version 1 does not cite CORE-7, that cut is none, and the route answers the
// document's name on both; where it cites it as dispatch://CORE-7, the twin serves version 1's
// excerpt while this build's route answers the name. The next reconciliation pass records version
// 2's cut here and lists nothing on the twin, whose row is stamped 1: both owe nothing, and
// StoredExcerpts differs. The twin's block-index pass at version 2 writes that version's cut, after
// which both answer alike; it also writes the block edge of the bare key, which the route lists in
// place of the document's mention (heldByABlock), so the routes are compared once this build's
// pass, which it owes too, has run. In a third run a rendered version 3, written on both after
// the records, makes both answer alike.
//
// The route is modelled as GET /api/v1/references reads it (routeEdges): refs.Edges, then each
// artifact mention's excerpt from the build's StoredExcerpts, the document's name where it stores
// none.
func TestARebuiltMentionAfterANewerVersionStaysOwedForOnePass(t *testing.T) {
	t.Parallel()
	key := issueTarget("CORE-7")
	for _, run := range []struct {
		name         string
		cites        string
		thirdVersion bool
	}{
		{"version 1 does not cite CORE-7", doesNotCiteTheKey, false},
		{"version 1 cites CORE-7 as dispatch://CORE-7", citesTheKey, false},
		{"a rendered version 3 after the records of version 1's reads", citesTheKey, true},
	} {
		t.Run(run.name, func(t *testing.T) {
			ours := excerptSide{"this build", thisBuild, storetest.Open(t)}
			twin := excerptSide{"main", mainBuild, storetest.Open(t)}
			o := newExcerptOracle(t, ours, twin)
			document := o.create("rebuilt", 1, true)
			first, second, third := rebuiltMentionTexts(run.cites)
			o.each("version 1, an upload too large to cut", func(s excerptSide) any { return o.version(s, document, 1, first, false) })
			oursRead, twinRead := o.read(ours, document), o.read(twin, document)
			o.each("version 2, which names CORE-7 by its bare key before the issue exists", func(s excerptSide) any {
				return o.version(s, document, 2, second, true)
			})
			o.createIssue("CORE-7", 7)
			o.rebuild(document, key)
			o.requireAlike("rebuild-refs, which inserts the mention of CORE-7 owed")

			if moved := o.record(oursRead); len(moved) != 0 {
				t.Errorf("this build's record of its read of version 1 names %v as moved; want nothing (rule 1)", moved)
			}
			o.record(twinRead)
			readCut, cited := twinRead.excerpts[key]
			if cited != (run.cites == citesTheKey) {
				t.Fatalf("the read of version 1 cut %+v of CORE-7 (cut %t) from the paragraph %q", readCut, cited, run.cites)
			}
			if row := stampedRows(t, ours.database.Pool, document)[key]; row.version != 0 {
				t.Errorf("after the record of a read version 2 passed, this build holds the rebuilt mention as %+v; want it owed", row)
			}
			if row := stampedRows(t, twin.database.Pool, document)[key]; row != stamped(1, readCut) {
				t.Errorf("main's record of its read of version 1 holds the rebuilt mention as %+v; want %+v", row, stamped(1, readCut))
			}
			var twinServes []string
			named := o.namedRoute(ours, key)
			twinRoute := named
			if cited {
				twinServes = o.servedLines(document, key, readCut)
				twinRoute = []string{fmt.Sprintf("mentions from rebuilt: block %q, %q", readCut.BlockID, readCut.Text)}
			}
			const recorded = "the records of the reads of version 1"
			o.requireDifference(recorded, ours, twin, []string{"rebuilt: owes issue/CORE-7", "rebuilt: listed at version 2, backed off false"}, twinServes)
			o.requireRoute(recorded, ours, key, named)
			o.requireRoute(recorded, twin, key, twinRoute)

			if run.thirdVersion {
				o.each("version 3", func(s excerptSide) any { return o.version(s, document, 3, third, true) })
				o.requireRoute("version 3", twin, key, o.route(ours, key))
				return
			}

			if got, want := fmt.Sprint(o.pass(ours)), fmt.Sprint(map[string]string{"rebuilt": fmt.Sprint([]Target{key})}); got != want {
				t.Errorf("this build's next reconciliation pass answers %s; want %s, its record of version 2", got, want)
			}
			if got := o.pass(twin); len(got) != 0 {
				t.Errorf("main's next reconciliation pass answers %v; want nothing listed, the rebuilt mention being stamped 1", got)
			}
			secondCut := o.cut(ours.database, document, second).excerpts[key]
			o.requireDifference("the next reconciliation pass", ours, twin, o.servedLines(document, key, secondCut), twinServes)

			o.replay(twin, document)
			o.requireAlike("main's block-index pass at version 2")
			o.replay(ours, document)
			o.requireAlike("this build's block-index pass at version 2")
			o.requireRoute("both block-index passes at version 2", twin, key, o.route(ours, key))
			if edges := o.routeEdges(ours, key, true); len(edges) != 1 || edges[0].Node.Kind != "block" || edges[0].Node.BlockID != "key" {
				t.Errorf("after the block-index pass the route lists %s for CORE-7; want the edge of the key paragraph's block in place of the document's mention", listed(o.routeLines(edges)))
			}
		})
	}
}

// Class (a): the history of TestADelayedOlderRecordOfAMentionAddedAfterTheCheckIsRepairedAsOnMainAlone
// up to main's delayed record, in both its runs. During the roll, main's reconciliation lists the
// document at version 1, an upload too large to cut, and reads it; this build records version 2
// (freshness 2), which names CORE-7 by its bare key before the issue exists; the issue is created,
// rebuild-refs inserts the mention owed, and main's reconciliation records it at version 1 with its
// read's cut, as on a twin run of main's statements alone. This build's MarkStaleExcerpts, at a
// restart, then owes nothing of the document, whose freshness is current, while main's marking on
// the twin owes the mention, stamped below the latest version: the owed keys and the whole drift
// differ by it. Where the read's cut is none, both routes answer the document's name; where version
// 1 cited CORE-7 as dispatch://CORE-7, this build serves that excerpt while the twin answers the
// name. A second twin, whose marking runs before main's delayed record, owes nothing and serves
// what this build serves. A rendered version 3 on all three makes them answer alike.
func TestARestartOfThisBuildAfterADelayedRecordOfARebuiltMentionOwesNothingOfIt(t *testing.T) {
	t.Parallel()
	key := issueTarget("CORE-7")
	for _, run := range []struct{ name, cites string }{
		{"version 1 does not cite CORE-7", doesNotCiteTheKey},
		{"version 1 cites CORE-7 as dispatch://CORE-7", citesTheKey},
	} {
		t.Run(run.name, func(t *testing.T) {
			first := storetest.Open(t)
			ours := excerptSide{"this build", thisBuild, first}
			mainsOnFirst := excerptSide{"main during the roll", mainBuild, first}
			twin := excerptSide{"main alone", mainBuild, storetest.Open(t)}
			early := excerptSide{"main alone, its marking before the delayed record", mainBuild, storetest.Open(t)}
			o := newExcerptOracle(t, ours, twin, early)
			writers := []excerptSide{ours, twin, early}
			document := o.create("rebuilt", 1, true)
			firstText, second, third := rebuiltMentionTexts(run.cites)
			for _, s := range writers {
				o.version(s, document, 1, firstText, false)
			}
			reads := []excerptRead{o.read(mainsOnFirst, document), o.read(twin, document), o.read(early, document)}
			for _, s := range writers {
				o.version(s, document, 2, second, true)
			}
			requireFreshness(t, first.Pool, "this build's version 2", document, 2)
			o.createIssue("CORE-7", 7)
			o.rebuild(document, key)
			if count := o.mark(early, nil); count != 0 {
				t.Errorf("main's marking before the delayed record owed %d mentions; want none, every recorded row being at the latest version", count)
			}
			for _, read := range reads {
				o.record(read)
			}
			readCut, cited := reads[1].excerpts[key]
			if cited != (run.cites == citesTheKey) {
				t.Fatalf("the read of version 1 cut %+v of CORE-7 (cut %t) from the paragraph %q", readCut, cited, run.cites)
			}
			for _, s := range writers {
				if row := stampedRows(t, s.database.Pool, document)[key]; row != stamped(1, readCut) {
					t.Errorf("after main's delayed record, %s holds the rebuilt mention as %+v; want %+v", s.name, row, stamped(1, readCut))
				}
			}
			o.requireAlike("main's delayed records of its reads of version 1", ours, twin, early)

			if count := o.mark(ours, nil); count != 0 {
				t.Errorf("this build's marking at a restart owed %d mentions; want none, the document's freshness being current", count)
			}
			if count := o.mark(twin, nil); count != 1 {
				t.Errorf("main's marking at a restart owed %d mentions; want the rebuilt mention, stamped below the latest version", count)
			}
			var oursServes []string
			named := o.namedRoute(twin, key)
			oursRoute := named
			if cited {
				oursServes = o.servedLines(document, key, readCut)
				oursRoute = []string{fmt.Sprintf("mentions from rebuilt: block %q, %q", readCut.BlockID, readCut.Text)}
			}
			const restarted = "each build's marking at a restart"
			o.requireDifference(restarted, ours, twin, oursServes, []string{"rebuilt: owes issue/CORE-7", "rebuilt: listed at version 2, backed off false"})
			o.requireRoute(restarted, ours, key, oursRoute)
			o.requireRoute(restarted, twin, key, named)
			o.requireAlike("main's marking before the delayed record", ours, early)
			o.requireRoute("main's marking before the delayed record", early, key, oursRoute)

			for _, s := range writers {
				o.version(s, document, 3, third, true)
			}
			o.requireAlike("version 3", ours, twin, early)
			for _, s := range []excerptSide{twin, early} {
				o.requireRoute("version 3", s, key, o.route(ours, key))
			}
		})
	}
}

// The comments of issue CORE-50 a text cites by a short id: citedComment, and sharingComment,
// whose id shares citedComment's first eight digits, so that once it exists that short id names
// two comments and the resolver keeps it as written (refs/prefix.go's readPrefixCandidates,
// Reader.Items).
const (
	citedComment   = "0c1d2e3f-0000-4000-8000-000000000001"
	sharingComment = "0c1d2e3f-0000-4000-8000-000000000002"
)

// shortIDText is a text whose block-a cites citedComment by its short id and block-b by its whole
// id, then more: while the short id names that comment alone, the comment's excerpt is block-a's,
// its first mention; once sharingComment exists, block-b's.
func shortIDText(more ...part) oracleText {
	return oracleText{parts: append([]part{
		{"block-a", "paragraph", "Block A cites dispatch://CORE-50/comment/" + citedComment[:8] + "."},
		{"block-b", "paragraph", "Block B cites dispatch://CORE-50/comment/" + citedComment + "."},
	}, more...)}
}

// A replay at a version this build checked writes only owed rows, as main's guard does. In version
// 2, block A cites a comment by its short id and block B by its whole id, and version 2 leaves the
// comment's excerpt at block A's, so its row keeps stamp 1 and the freshness is 2, where main stamps
// it 2. A second comment of the issue then shares the short id's prefix, so the resolver keeps it as
// written and the comment's cut of version 2 is block B's. The block-index pass replays version 2
// of one document, and the forms drain, in a run of its own, of another: each leaves the row with
// block A's cut, as main's guard skips it on a twin written by main's statements alone, and both
// record the owed sibling rebuild-refs added. control, whose version 2 was written with no record
// (freshness 1), has the row written with block B's cut, stamped 2, as main's statement writes it.
func TestAReplayAtACheckedVersionLeavesTheRowsItCheckedAsMainAloneDoes(t *testing.T) {
	t.Parallel()
	ours := excerptSide{"this build", thisBuild, storetest.Open(t)}
	mains := excerptSide{"main", mainBuild, storetest.Open(t)}
	o := newExcerptOracle(t, ours, mains)
	comment, sibling := Target{Kind: "comment", ID: citedComment}, issueTarget("CORE-7")
	o.createComment(citedComment, "CORE-50")
	textOf := func(uncited string) oracleText {
		return shortIDText(part{"sibling", "paragraph", "The sibling names CORE-7, an issue not yet made, by its bare key."}, part{"uncited", "paragraph", uncited})
	}
	first, second := textOf("A paragraph that cites nothing."), textOf("A paragraph that cites nothing, edited.")
	blockIndex, formsDrain, control := o.create("block-index", 1, false), o.create("forms-drain", 2, false), o.create("control", 3, false)
	documents := []string{blockIndex, formsDrain, control}
	for _, document := range documents {
		o.each("version 1 of "+o.name(document), func(s excerptSide) any { return o.version(s, document, 1, first, true) })
	}
	for _, document := range []string{blockIndex, formsDrain} {
		o.each("version 2 of "+o.name(document)+", which leaves the comment's cut", func(s excerptSide) any { return o.version(s, document, 2, second, true) })
	}
	o.unrecordedVersion(control, 2, second)
	o.requireAlike("version 2 of control, written with no record")
	cutA := o.cut(ours.database, blockIndex, second).excerpts[comment]
	if cutA.BlockID != "block-a" {
		t.Fatalf("while its short id names it alone, the comment's cut of version 2 is %+v; want block-a's", cutA)
	}
	for _, document := range []string{blockIndex, formsDrain} {
		if row := stampedRows(t, ours.database.Pool, document)[comment]; row != stamped(1, cutA) {
			t.Fatalf("this build's version 2 of %s holds the comment's mention as %+v; want it left at stamp 1, %+v", o.name(document), row, stamped(1, cutA))
		}
		requireFreshness(t, ours.database.Pool, "version 2 of "+o.name(document), document, 2)
	}

	o.createComment(sharingComment, "CORE-50")
	cutB := o.cut(ours.database, blockIndex, second).excerpts[comment]
	if cutB.BlockID != "block-b" {
		t.Fatalf("once a second comment shares the short id's prefix, the comment's cut of version 2 is %+v; want block-b's", cutB)
	}
	o.createIssue("CORE-7", 7)
	for _, document := range documents {
		o.rebuild(document, sibling)
	}
	o.requireAlike("rebuild-refs, which inserts the siblings owed")
	replay := func(document string) func(excerptSide) any {
		return func(s excerptSide) any { return o.replay(s, document) }
	}
	o.each("the block-index pass's replay of version 2 of block-index", replay(blockIndex))
	o.each("the forms drain's replay of version 2 of forms-drain", replay(formsDrain))
	o.each("the block-index pass's replay of version 2 of control", replay(control))
	for _, want := range []struct {
		side     excerptSide
		document string
		row      stampedExcerpt
	}{
		{ours, blockIndex, stamped(1, cutA)},
		{mains, blockIndex, stamped(2, cutA)},
		{ours, formsDrain, stamped(1, cutA)},
		{mains, formsDrain, stamped(2, cutA)},
		{ours, control, stamped(2, cutB)},
		{mains, control, stamped(2, cutB)},
	} {
		rows := stampedRows(t, want.side.database.Pool, want.document)
		if rows[comment] != want.row {
			t.Errorf("after its replay, %s holds %s's mention of the comment as %+v; want %+v", want.side.name, o.name(want.document), rows[comment], want.row)
		}
		if rows[sibling].version != 2 {
			t.Errorf("after its replay, %s holds %s's rebuilt sibling as %+v; want it recorded at version 2", want.side.name, o.name(want.document), rows[sibling])
		}
	}
}

// The first exception, main's own race, in both orders, against a twin database written by main's
// statements alone. main's reconciliation reads a mention's cut A at version 1, an upload too large
// to cut; an upload of version 2, written once by this build and once by main, changes the cut to B
// and owes the row. In the first order main records A at version 1, its race, and this build's
// block-index pass at version 2 then writes B stamped 2 (rule 3: an upload moves no freshness, so it
// is below 2); in the second the pass runs first, and main's guard then skips the row stamped 2.
// After each step of each order, what StoredExcerpts, the owed mentions and the drift answer equals
// what the twin answers; right after main's record in the first order both serve A, the exception
// to I; and after the pass the row holds B and every stamped row meets I (requireInvariant).
func TestMainsOwnRaceAnswersAsMainAloneAndTheBlockIndexPassRepairsIt(t *testing.T) {
	t.Parallel()
	mention := issueTarget("CORE-1")
	textOf := func(body string) oracleText {
		return oracleText{parts: []part{{"mention", "paragraph", body}}}.large()
	}
	first := textOf("The mention, as version 1 has it, cites dispatch://CORE-1.")
	second := textOf("The mention, as version 2 has it, cites dispatch://CORE-1.")
	for _, run := range []struct {
		name                   string
		passFirst, mainUploads bool
	}{
		{"main records before the block-index pass, this build uploading version 2", false, false},
		{"main records before the block-index pass, main uploading version 2", false, true},
		{"the block-index pass before main's record, this build uploading version 2", true, false},
		{"the block-index pass before main's record, main uploading version 2", true, true},
	} {
		t.Run(run.name, func(t *testing.T) {
			database := storetest.Open(t)
			ours := excerptSide{"this build", thisBuild, database}
			mainsOnFirst := excerptSide{"main during the roll", mainBuild, database}
			twin := excerptSide{"main alone", mainBuild, storetest.Open(t)}
			o := newExcerptOracle(t, ours, twin)
			document := o.create("raced", 1, false)
			step := func(name string) {
				t.Helper()
				o.requireAlike(name)
				o.requireInvariant(name, database)
			}
			o.version(ours, document, 1, first, false)
			o.version(twin, document, 1, first, false)
			step("version 1, an upload too large to cut")
			read, twinRead := o.read(mainsOnFirst, document), o.read(twin, document)
			uploader := ours
			if run.mainUploads {
				uploader = mainsOnFirst
			}
			o.version(uploader, document, 2, second, false)
			o.version(twin, document, 2, second, false)
			step("version 2, an upload too large to cut that changes the mention's cut")
			cutA, cutB := read.excerpts[mention], o.cut(database, document, second).excerpts[mention]
			record := func() {
				t.Helper()
				o.record(read)
				o.record(twinRead)
				step("main's record of its read of version 1")
			}
			pass := func() {
				t.Helper()
				o.replay(ours, document)
				o.replay(twin, document)
				step("the block-index pass at version 2")
			}
			if run.passFirst {
				pass()
				record()
			} else {
				record()
				for _, s := range o.sides {
					if got, served := o.excerptOf(s, mention, document); !served || got != cutA {
						t.Errorf("right after main's raced record, %s serves %+v (%t); want version 1's cut %+v, main's own race", s.name, got, served, cutA)
					}
				}
				pass()
			}
			if row := stampedRows(t, database.Pool, document)[mention]; row != stamped(2, cutB) {
				t.Errorf("after the block-index pass at version 2, the mention holds %+v; want version 2's cut %+v", row, stamped(2, cutB))
			}
		})
	}
}

// A restart of this build during main's own race, in two orders, against a twin database written
// by main's statements alone. A process of main, the previous build, writes two uploads too large
// to cut during the roll: version 1, whose cut of a mention main's reconciliation reads as A, and
// version 2, which changes the cut to B. Main's write of each sets every mention row null and
// writes no owed row (reference_excerpt_owed), a table main does not know, so the document is owed
// by its mention rows alone and holds no freshness row. A process of this build starts - in the
// first order after the upload of version 2, in the second before it, while version 1 is the
// latest - and its MarkStaleExcerpts lists the document and owes no row, the mention being owed
// already, as main's marking on the twin owes none. main then records A at version 1, its race,
// and this build's block-index pass at version 2 writes B stamped 2, as main's pass does on the
// twin, whose guard writes every row stamped below its version. The pass writes that row by rule 3
// alone, which the freshness keeps on while it is below 2: a marking that moved a document's
// freshness to its latest version while a mention row of the document was owed would, in the first
// order, leave the pass writing only the rows still owed, and the row serving A until the next
// version write, where the twin serves B. After each step, what StoredExcerpts, the owed mentions
// and the drift answer equals what the twin answers, and every stamped row meets I
// (requireInvariant); right after main's record both serve A, the exception to I; after the pass
// each mention row holds B stamped 2 on both databases.
//
// The uploads are main's because an upload too large to cut that this build writes owes its
// document whole at its version (OweExcerpts), and the marking leaves such a document as it is,
// whatever its mention rows hold. In both orders the marking falls between main's read and main's
// record, which a roll reaches only where a pass outlived the session holding its lease, as when
// its lease connection broke while the pass went on: both builds run each reconciliation pass - its
// read, its record, and in a process's first pass the marking - under one lease
// (docs.ReferenceExcerptLease), which a pass holds on a connection of its own until it returns.
// The test's statements take no lease, so it drives the history such a pass makes.
func TestARestartDuringMainsRaceLeavesTheBlockIndexPassToRepairIt(t *testing.T) {
	t.Parallel()
	mention := issueTarget("CORE-1")
	textOf := func(body string) oracleText {
		return oracleText{parts: []part{{"mention", "paragraph", body}}}.large()
	}
	first := textOf("The mention, as version 1 has it, cites dispatch://CORE-1.")
	second := textOf("The mention, as version 2 has it, cites dispatch://CORE-1.")
	for _, run := range []struct {
		name             string
		startBeforeLarge bool
	}{
		{"this build starts between main's upload of version 2 and main's record", false},
		{"this build starts between main's read and main's upload of version 2", true},
	} {
		t.Run(run.name, func(t *testing.T) {
			database := storetest.Open(t)
			ours := excerptSide{"this build", thisBuild, database}
			mainsOnFirst := excerptSide{"main during the roll", mainBuild, database}
			twin := excerptSide{"main alone", mainBuild, storetest.Open(t)}
			o := newExcerptOracle(t, ours, twin)
			document := o.create("raced", 1, false)
			step := func(name string) {
				t.Helper()
				o.requireAlike(name)
				o.requireInvariant(name, database)
			}
			o.version(mainsOnFirst, document, 1, first, false)
			o.version(twin, document, 1, first, false)
			step("version 1, main's upload too large to cut")
			read, twinRead := o.read(mainsOnFirst, document), o.read(twin, document)
			start := func() {
				t.Helper()
				if counts := []int64{o.mark(ours, nil), o.mark(twin, nil)}; !slices.Equal(counts, []int64{0, 0}) {
					t.Errorf("the markings at the process start owed %v mentions on this build and on the twin; want none, the mention being owed already", counts)
				}
				step("the process start's marking")
			}
			upload := func() {
				t.Helper()
				o.version(mainsOnFirst, document, 2, second, false)
				o.version(twin, document, 2, second, false)
				step("version 2, main's upload too large to cut that changes the mention's cut")
			}
			if run.startBeforeLarge {
				start()
				upload()
			} else {
				upload()
				start()
			}
			cutA := read.excerpts[mention]
			o.record(read)
			o.record(twinRead)
			step("main's record of its read of version 1")
			for _, s := range o.sides {
				if got, served := o.excerptOf(s, mention, document); !served || got != cutA {
					t.Errorf("right after main's raced record, %s serves %+v (%t); want version 1's cut %+v, main's own race", s.name, got, served, cutA)
				}
			}
			o.replay(ours, document)
			o.replay(twin, document)
			step("the block-index pass at version 2")
			for _, s := range o.sides {
				cutB := o.cut(s.database, document, second).excerpts
				for target, row := range stampedRows(t, s.database.Pool, document) {
					if want := stamped(2, cutB[target]); row != want {
						t.Errorf("after the block-index pass at version 2, %s's mention of %s/%s holds %+v; want version 2's cut %+v", s.name, target.Kind, target.ID, row, want)
					}
				}
			}
		})
	}
}

// ruleOneSkip is the history the two tests of a rule-1 skip open with, on three databases: this
// build's, and two twins written by main's statements alone, one whose reconciliation reads the
// document only once version 2 is written (no race), and one whose read of version 1 records after
// it (the race). Version 1, an upload too large to cut, cites a comment by its short id in block A
// and by its whole id in block B, so its cut of the comment is block A's (cutA); this build's
// reconciliation and the race twin's read it; version 2, another such upload whose cut of the
// comment is still block A's, owes the row on all three; this build's record writes nothing
// (rule 1), and the race twin's records cutA at version 1.
type ruleOneSkip struct {
	o                  *excerptOracle
	ours, noRace, race excerptSide
	document           string
	comment            Target
	cutA               model.GraphExcerpt
}

func newRuleOneSkip(t *testing.T) ruleOneSkip {
	t.Helper()
	h := ruleOneSkip{
		ours:    excerptSide{"this build", thisBuild, storetest.Open(t)},
		noRace:  excerptSide{"main without its race", mainBuild, storetest.Open(t)},
		race:    excerptSide{"main with its race", mainBuild, storetest.Open(t)},
		comment: Target{Kind: "comment", ID: citedComment},
	}
	o := newExcerptOracle(t, h.ours, h.noRace, h.race)
	h.o = o
	o.createComment(citedComment, "CORE-50")
	h.document = o.create("skipped", 1, false)
	tail := func(body string) part { return part{"tail", "paragraph", body} }
	for _, s := range o.sides {
		o.version(s, h.document, 1, shortIDText(tail("The first upload's last paragraph.")).large(), false)
	}
	oursRead, raceRead := o.read(h.ours, h.document), o.read(h.race, h.document)
	for _, s := range o.sides {
		o.version(s, h.document, 2, shortIDText(tail("The second upload's last paragraph.")).large(), false)
	}
	if h.cutA = oursRead.excerpts[h.comment]; h.cutA.BlockID != "block-a" {
		t.Fatalf("version 1's cut of the comment is %+v; want block-a's, its short id naming the comment alone", h.cutA)
	}
	h.requireServed("version 2, which owes the row", nil, nil, nil)
	if moved := o.record(oursRead); len(moved) != 0 {
		t.Errorf("this build's record of its read of version 1 names %v as moved; want nothing (rule 1)", moved)
	}
	o.record(raceRead)
	h.requireServed("this build's rule-one skip and main's raced record", nil, nil, &h.cutA)
	o.requireAlike("this build's rule-one skip", h.ours, h.noRace)
	return h
}

// requireServed fails the test unless, after step, what each database serves of the document's
// mention of the comment - this build's, the no-race twin's and the race twin's, in that order - is
// the excerpt want holds for it, or none where want holds nil.
func (h ruleOneSkip) requireServed(step string, want ...*model.GraphExcerpt) {
	h.o.t.Helper()
	for index, s := range []excerptSide{h.ours, h.noRace, h.race} {
		got, served := h.o.excerptOf(s, h.comment, h.document)
		switch {
		case want[index] == nil && served:
			h.o.t.Errorf("after %s, %s serves the comment's mention as %+v; want no excerpt", step, s.name, got)
		case want[index] != nil && (!served || got != *want[index]):
			h.o.t.Errorf("after %s, %s serves the comment's mention as %+v (%t); want %+v", step, s.name, got, served, *want[index])
		}
	}
}

// Class (a), after a rule-1 skip (ruleOneSkip): right after the upload of version 2, none of the
// three databases serves the mention; after the skip, this build and the no-race twin serve none and
// the race twin serves block A's cut, stamped 1, main's race. The next pass lists the document at
// version 2 on this build and on the no-race twin, and each records block A's cut, which all three
// then serve. A second comment of the issue then makes block A's short id ambiguous, and the
// block-index pass at version 2 leaves this build's row, at a freshness of 2, as the no-race twin's
// guard leaves its row stamped 2, while the race twin's, whose row is stamped 1, writes block B's
// cut: the class (a) difference, main's answer where its race occurs. In a second run each process
// restarts after the next pass and before the block-index pass: this build's marking and the
// no-race twin's owe nothing and serve block A's cut, and the race twin's owes the row stamped 1 and
// hides it, which the test asserts right after the markings. A rendered version 3 on all three, in
// both runs, makes them answer alike.
func TestAfterARuleOneSkipThisBuildAnswersAsMainWithoutItsRace(t *testing.T) {
	t.Parallel()
	for _, run := range []struct {
		name    string
		restart bool
	}{
		{"no restart", false},
		{"each process restarts after the next pass, before the block-index pass", true},
	} {
		t.Run(run.name, func(t *testing.T) {
			h := newRuleOneSkip(t)
			o, cutA := h.o, &h.cutA
			for _, s := range o.sides {
				o.pass(s)
			}
			h.requireServed("the next reconciliation pass", cutA, cutA, cutA)
			o.requireAlike("the next reconciliation pass", h.ours, h.noRace)
			if run.restart {
				if counts := []int64{o.mark(h.ours, nil), o.mark(h.noRace, nil), o.mark(h.race, nil)}; !slices.Equal(counts, []int64{0, 0, 1}) {
					t.Errorf("the markings at the restart owed %v mentions on this build, the no-race twin and the race twin; want 0, 0 and 1", counts)
				}
				h.requireServed("each process's marking at its restart", cutA, cutA, nil)
				owedRaced := []string{"skipped: owes comment/" + citedComment}
				for index, s := range o.sides {
					if got, want := o.owed(s.database), [][]string{{}, {}, owedRaced}[index]; !slices.Equal(got, want) {
						t.Errorf("right after the markings at the restart, %s owes %v; want %v", s.name, got, want)
					}
				}
			}
			o.createComment(sharingComment, "CORE-50")
			cutB := o.cut(h.ours.database, h.document, o.databases[h.ours.database].texts[h.document]).excerpts[h.comment]
			if cutB.BlockID != "block-b" {
				t.Fatalf("once a second comment shares the short id's prefix, version 2's cut of the comment is %+v; want block-b's", cutB)
			}
			for _, s := range o.sides {
				o.replay(s, h.document)
			}
			h.requireServed("the block-index pass at version 2", cutA, cutA, &cutB)
			o.requireAlike("the block-index pass at version 2", h.ours, h.noRace)
			third := shortIDText(part{"tail", "paragraph", "The third version's last paragraph."})
			for _, s := range o.sides {
				o.version(s, h.document, 3, third, true)
			}
			o.requireAlike("version 3")
		})
	}
}

// Class (a), after a rule-1 skip (ruleOneSkip): the next read of the document fails, and the
// reconciliation defers version 2 (DeferExcerptsAt). Before the retry is due, no drift lists the
// document; this build owes the mention, as the no-race twin does, whose read of version 2 fails the
// same way, and the race twin owes nothing: the owed keys are compared on all three. At the retry
// this build and the no-race twin list the document at version 2, backed off. A rendered version 3
// on all three makes them answer alike.
func TestADeferralAfterARuleOneSkipAnswersAsMainWithoutItsRace(t *testing.T) {
	t.Parallel()
	h := newRuleOneSkip(t)
	o := h.o
	deferred := time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)
	retry := deferred.Add(2 * time.Minute)
	o.at = &deferred
	for _, s := range []excerptSide{h.ours, h.noRace} {
		o.databases[s.database].unreadable[h.document] = true
	}
	for index, s := range o.sides {
		if got, want := o.pass(s), []map[string]string{{"skipped": "deferred"}, {"skipped": "deferred"}, {}}[index]; !maps.Equal(got, want) {
			t.Errorf("the pass after the skip answers %v on %s; want %v", got, s.name, want)
		}
	}
	owed := []string{"skipped: owes comment/" + citedComment}
	for index, s := range o.sides {
		if drift := o.drift(s); len(drift) != 0 {
			t.Errorf("before the retry is due, %s's drift lists %v; want nothing", s.name, drift)
		}
		if got, want := o.owed(s.database), [][]string{owed, owed, {}}[index]; !slices.Equal(got, want) {
			t.Errorf("before the retry is due, %s owes %v; want %v", s.name, got, want)
		}
	}
	o.requireAlike("the deferral, before the retry is due", h.ours, h.noRace)

	o.at = &retry
	for index, s := range o.sides {
		if got, want := o.drift(s), [][]string{{"skipped: listed at version 2, backed off true"}, {"skipped: listed at version 2, backed off true"}, {}}[index]; !slices.Equal(got, want) {
			t.Errorf("at the retry, %s's drift lists %v; want %v", s.name, got, want)
		}
	}
	o.requireAlike("the retry", h.ours, h.noRace)

	o.at = nil
	third := shortIDText(part{"tail", "paragraph", "The third version's last paragraph."})
	for _, s := range o.sides {
		delete(o.databases[s.database].unreadable, h.document)
		o.version(s, h.document, 3, third, true)
	}
	o.requireAlike("version 3")
}

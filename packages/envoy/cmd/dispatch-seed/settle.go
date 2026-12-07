package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/api"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/graphcensus"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/textversions"
)

// settleOwedWork leaves the database in the state a settled system is in: nothing a Dispatch
// server starts up and drains. The writers the seed calls settle most of it as they run -
// refs.PlanBlocks's plan records the document's blocks at its latest version once the seed runs
// it, refs.IndexItem clears each item's owed_at and stores its body_sha256, and
// refs.WriteDocumentWindows and refs.WriteItemWindows write the windows those blocks stand in,
// which no write of this build writes for itself any more (INFRA-988) - and this settles what
// is left, then proves the invariant rather than trusting it.
//
// A server that drained owed work would rewrite the seeded rows: its boot's document_search fill
// (store.FillDocumentSearch) would rewrite every document's document_search row and so queue
// every document for the search table again, RunBlockIndexReconciliation would reindex every
// document, RunTaskProgressReconciliation would count every issue again,
// RunReferenceExcerptReconciliation would rewrite every mention's excerpt and
// RunSearchItemsWorker would write the search table's row of every item. A before-and-after
// measurement taken across that churn would be two readings of two data sets. And a server whose
// boot found an asks or ask_followers row naming no node would state every such row on its ask's
// node before it served (checkNoAsksOwed), and one whose boot found a closed issue holding an open
// ask, or an open issue holding a withdrawn one, would withdraw or restore those asks, or log the
// issue and leave it, before it served (checkNoIssueAsksOwed). And a server whose keyword fill
// found its cursor before the newest event would write the keyword table over the seeded log from
// its boot (checkKeywordFillCaughtUp); settleKeywordFill, the step before this one, leaves the
// cursor at the newest event.
func (r *seedRun) settleOwedWork(ctx context.Context) error {
	// The block-grammar queue holds one row for every body the seed wrote that names a block
	// (`#b-`), which the seed has already indexed: the grammar sweep would find nothing to
	// change in them.
	if _, err := r.database.Pool.Exec(ctx, `delete from block_grammar_owed`); err != nil {
		return fmt.Errorf("empty the block grammar queue: %w", err)
	}
	// The related-terms refresh queue (20261101182508, filled by 20261101182522's triggers on
	// the seed's own inserts and on settleDocumentSearchFill's rewrites) needs no truncation
	// here: buildTermStatistics empties it. Every project starts with no search_term_totals row,
	// so each takes a full build, whose `drained` CTE deletes the queue rows its snapshot saw. A
	// truncate added here would only duplicate that drain.
	//
	// The document_search fill runs before the search table's drain: each row it rewrites queues
	// its document in search_items_queue, which the drain empties.
	if err := r.settleDocumentSearchFill(ctx); err != nil {
		return err
	}
	if r.searchItems {
		if err := r.settleSearchItems(ctx); err != nil {
			return err
		}
	}
	if err := r.checkNoOwedWork(ctx); err != nil {
		return err
	}
	if err := r.checkNoOwedWindows(ctx); err != nil {
		return err
	}
	// kept for one release: decisions-step
	if err := r.checkNoAsksOwed(ctx); err != nil {
		return err
	}
	if err := r.checkNoIssueAsksOwed(ctx); err != nil {
		return err
	}
	return r.checkKeywordFillCaughtUp(ctx)
}

// settleKeywordFill runs the batches of the server's own keyword fill over the seeded log once, to
// its safe horizon, from the empty cursor the migrations leave (20261120021308), with no rest
// between them (textversions.FillToHorizonUnpaced): a server's fill rests after each batch as long
// as it ran, to take at most half of one backend's time, and no server serves the seed's database.
// So search_text_versions holds the rows a server's fill writes of each seeded event, and the
// fill's cursor (search_text_versions_fill) stands at the newest one, where a running server keeps
// it. A server runs this fill on its own from its boot (textversions.Run), over every event above
// the cursor: on a seeded database with no cursor row it read the whole log, about 1.34 million
// events at --scale 1, and wrote about 103,500 rows in its first 5 minutes, so a measurement taken
// then read a database the server was still writing. It is a step of its own, after every step
// that writes an event and before the settle step's checks, so that settleOwedWork's check
// (checkKeywordFillCaughtUp) refuses a cursor it finds behind rather than fill it again.
func (r *seedRun) settleKeywordFill(ctx context.Context) error {
	started := time.Now()
	if err := textversions.FillToHorizonUnpaced(ctx, r.database, events.NewHorizon(r.database.Pool)); err != nil {
		return fmt.Errorf("run the keyword fill: %w", err)
	}
	cursor, newest, err := r.keywordFillStanding(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintf(r.out, "  keyword fill cursor at event %d of %d in %s\n", cursor, newest, time.Since(started).Round(time.Millisecond))
	return nil
}

// keywordFillCursorAndNewest is where the keyword fill stands, in one statement: its cursor, 0
// where search_text_versions_fill holds no row, as the fill's tests read it
// (textversionstest.Cursor), and the newest event's id, 0 where the log holds none.
const keywordFillCursorAndNewest = `
	select coalesce((select event_id from search_text_versions_fill where id = 1), 0),
	       coalesce((select max(id) from events), 0)`

// keywordFillStanding answers keywordFillCursorAndNewest.
func (r *seedRun) keywordFillStanding(ctx context.Context) (cursor, newest int64, err error) {
	if err := r.database.Pool.QueryRow(ctx, keywordFillCursorAndNewest).Scan(&cursor, &newest); err != nil {
		return 0, 0, fmt.Errorf("read the keyword fill's cursor and the newest event: %w", err)
	}
	return cursor, newest, nil
}

// checkKeywordFillCaughtUp refuses a data set whose keyword fill cursor (search_text_versions_fill)
// stands before the newest event (keywordFillCursorAndNewest). A server runs the fill from its
// boot (textversions.Run) over every event above the cursor, and so would write the keyword table
// over the seeded log while a measurement read it. settleKeywordFill runs the fill to the newest
// event before this step, so a step of the seed that wrote an event after it, or a fill that
// stopped short, fails here, by the table's name, rather than in a measurement.
func (r *seedRun) checkKeywordFillCaughtUp(ctx context.Context) error {
	cursor, newest, err := r.keywordFillStanding(ctx)
	if err != nil {
		return err
	}
	if cursor < newest {
		return fmt.Errorf("the keyword fill is behind: search_text_versions_fill's cursor stands at event %d and the newest event is %d, so a server would fill the keyword table over the seeded log after its boot (checkKeywordFillCaughtUp)",
			cursor, newest)
	}
	return nil
}

// checkNoAsksOwed refuses a data set on which a server's boot would run the decisions step's first
// phase, asked with the step's own probe (graphcensus.AsksOwed) rather than with a copy of its
// predicates: the boot runs graphcensus.BackfillAsks wherever that probe answers true (docs'
// DecisionStep.Boot), which states every asks and ask_followers row naming no node on its ask's
// node before the server listens, and which over a seed at production's tenfold did not end in 90
// minutes. writeAsks names each row's node as it writes the row, so a writer of the seed that left
// an ask or a follower without one fails here, by the probe's name, rather than in a measurement.
//
// kept for one release: decisions-step
func (r *seedRun) checkNoAsksOwed(ctx context.Context) error {
	owed, err := graphcensus.AsksOwed(ctx, r.database)
	if err != nil {
		return fmt.Errorf("ask graphcensus.AsksOwed whether the seed left an ask or a follower naming no node: %w", err)
	}
	if owed {
		return errors.New("the seed left the asks backfill owed: graphcensus.AsksOwed answers true, so an ask, an ask follower or an object of the store names no node, and a server's boot would run graphcensus.BackfillAsks over the seeded rows before it served")
	}
	return nil
}

// checkNoIssueAsksOwed refuses a data set holding an issue whose asks a server's repair would
// withdraw or restore, asked with the repair's own probe (api.IssueAsksOwed) rather than with a
// copy of its predicates: a closed issue holding an open ask, or an open issue holding a withdrawn
// one. A server's boot runs api.RepairIssueAsks over every such issue before it serves, and the
// seed writes no issue.closed event, so the boot would log each closed one ("dispatch: leave the
// asks of a closed issue with no issue.closed event as they are") and leave it. planAsks writes no
// ask of the one kind or the other, so a writer of the seed that left one fails here, by the
// probe's name, rather than in a server's boot.
func (r *seedRun) checkNoIssueAsksOwed(ctx context.Context) error {
	closedWithOpen, openWithWithdrawn, err := api.IssueAsksOwed(ctx, r.database)
	if err != nil {
		return fmt.Errorf("ask api.IssueAsksOwed whether the seed left an issue whose asks a repair would withdraw or restore: %w", err)
	}
	if closedWithOpen > 0 || openWithWithdrawn > 0 {
		return fmt.Errorf("the seed left asks a server's repair would act on: api.IssueAsksOwed counts %d closed issues holding an open ask and %d open issues holding a withdrawn ask, so a server's boot would run api.RepairIssueAsks over them before it served",
			closedWithOpen, openWithWithdrawn)
	}
	return nil
}

// settleDocumentSearchFill runs the boot's own document_search fill (store.FillDocumentSearch),
// which 20261101182501's record, document_search_backfill, owes on a database the migrations
// made, and so leaves that record as a deployment's boot leaves it once the fill has run: its
// cursor on the last document with markdown, and done. 20261101182454's trigger wrote each
// seeded document's row as the seed wrote its versions, so the fill writes every row again with
// the values it holds, since its guard (`where excluded.number >= document_search.number`) takes
// an equal number. Each of those writes fires 20261201082432's trigger, which queues the document
// for the search table (settleSearchItems drains it), and 20261101182522's, which queues its
// terms for the related-terms refresh (buildTermStatistics empties it). A server whose boot found
// the record not done would make those writes, and fill those queues, itself.
func (r *seedRun) settleDocumentSearchFill(ctx context.Context) error {
	started := time.Now()
	written, err := r.database.FillDocumentSearch(ctx)
	if err != nil {
		return fmt.Errorf("run the document_search fill: %w", err)
	}
	fmt.Fprintf(r.out, "  document_search fill rows %d in %s\n", written, time.Since(started).Round(time.Millisecond))
	return nil
}

// settleSearchItems drains search_items_queue, which 20261201082432's triggers filled with a row
// for each item the seed wrote and each write to one, into search_items, with the server's own
// batch (store.DrainSearchItemsQueue): until a batch takes fewer rows than a full one
// (store.SearchItemsQueueBatch), as the server's worker drains it. So the search table holds the
// row of every searchable item, as the server's batch reads and writes it, and a server started
// on the seeded database finds the queue empty. Its fill finds nothing either: the migration that
// made the fill's record ran on the empty database, which holds no searchable item, and recorded
// the fill done (20261201082431).
func (r *seedRun) settleSearchItems(ctx context.Context) error {
	var total int
	if err := r.database.Pool.QueryRow(ctx, searchItemsOwed).Scan(&total); err != nil {
		return fmt.Errorf("count the items owed a search table row: %w", err)
	}
	started := time.Now()
	for done := 0; ; {
		taken, err := r.database.DrainSearchItemsQueue(ctx)
		if err != nil {
			return fmt.Errorf("drain the search items queue after %d of its %d rows: %w", done, total, err)
		}
		done += taken
		r.progress("search items queue rows", done, total, started)
		if taken < store.SearchItemsQueueBatch {
			fmt.Fprintf(r.out, "  search items queue rows %d in %s\n", done, time.Since(started).Round(time.Millisecond))
			return nil
		}
	}
}

// owedWorkCounts is five of the counts that must all be zero for the data set to be settled: the
// documents owed a block index, the bodies owed a grammar pass, the items owed a block index,
// the mentions owed an excerpt, and the document_search fill records not done. The third reads
// the three state tables the block index reconciliation reads (docs/block_index.go), an ask's
// parts among them, since every ask is written owed its parts and the seed's own index of them
// is what clears the mark. The fifth is 20261101182501's progress row: a server whose boot reads
// that record not done rewrites every document's document_search row, which queues each document
// for the search table again. The excerpts a server would owe again are counted beside these, by
// the rule of the schema the database carries (staleExcerptCounts,
// staleExcerptCountsBeforeFreshness), the items owed a search table row on a schema that carries
// the search table's queue (searchItemsOwed), and what the block index's window arm is owed with
// that arm's own reads (checkNoOwedWindows).
const owedWorkCounts = `
	select (select count(*) from document_block_versions where version is null),
	       (select count(*) from block_grammar_owed),
	       (select count(*) from comment_block_state where owed_at is not null)
	         + (select count(*) from message_block_state where owed_at is not null)
	         + (select count(*) from ask_block_state where owed_at is not null),
	       (select count(*) from refs where from_kind = 'artifact' and excerpt_version is null),
	       (select count(*) from document_search_backfill where not done)`

// staleExcerptCounts is the excerpt work refs.MarkStaleExcerpts would do on a schema that carries
// reference_excerpt_freshness (20261204150510), the two counts a seed has to be told about: the
// mentions stamped below their document's latest version whose document's freshness is missing or
// below that version too, which it would owe again, and the documents holding a mention whose
// freshness is missing or below their latest version (its staleExcerptDocumentsQuery), which it
// would list and whose freshness row it would write where the document owes no excerpt after it
// (markStaleDocumentStatement). The documents with 28 versions make the first the common case for
// a seed that stamped its excerpts at version 1, and the second is the one a seed that stamped
// them at the latest version but recorded no freshness fails on: such a seed owes no mention, and
// a server's first pass would still list every document holding one and write its freshness row.
// Each document's latest version and freshness are read through their keys, as MarkStaleExcerpts
// reads them.
//
// Both counts copy MarkStaleExcerpts' rule (staleExcerptDocumentsQuery, markStaleDocumentStatement)
// as it stood before reference_excerpt_owed (20261205112557), with no read of an owed row. The
// rule now also leaves out a document whose owed row holds its latest version, and moves no
// freshness over a document owed whole, but the seed writes no owed row: it records every
// document's excerpts at its latest version (refs.QueueRecordExcerpts, or recordExcerptsBeforeOwed
// on a schema with no reference_excerpt_owed, which writes the freshness as that does). So this
// copy still counts every mention and document the rule would, and it also runs on a schema that
// carries reference_excerpt_freshness and not reference_excerpt_owed, where a statement naming that
// table would fail whole.
const staleExcerptCounts = `
	select (select count(*) from refs r
	         cross join lateral (select coalesce(max(v.number), 0) as number from artifact_versions v
	                              where v.artifact_id = r.from_id::uuid) latest
	         where r.from_kind = 'artifact'
	           and r.excerpt_version < latest.number
	           and coalesce((select f.version from reference_excerpt_freshness f
	                          where f.artifact_id = r.from_id::uuid), 0) < latest.number),
	       (select count(*) from artifacts a
	         where exists (select 1 from refs r where r.from_kind = 'artifact' and r.from_id = a.id::text)
	           and coalesce((select f.version from reference_excerpt_freshness f where f.artifact_id = a.id), 0)
	               < (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = a.id))`

// staleExcerptCountsBeforeFreshness is staleExcerptCounts on a schema before 20261204150510, which
// has no reference_excerpt_freshness and so names none (a statement that names a table that is not
// there fails whole): by the rule of that release's refs.MarkStaleExcerpts, every mention stamped
// below its document's latest version is owed again, and no document is owed a freshness row,
// since that release keeps none.
const staleExcerptCountsBeforeFreshness = `
	select (select count(*) from refs r
	         where r.from_kind = 'artifact'
	           and r.excerpt_version < (select coalesce(max(v.number), 0) from artifact_versions v
	                                     where v.artifact_id = r.from_id::uuid)),
	       0`

// searchItemsOwed is the items owed a search table row: the rows of search_items_queue, each of
// which a server's worker would read its item for and write (api.RunSearchItemsWorker). It is a
// statement of its own rather than a count of owedWorkCounts because a schema migrated from the
// release before has no such table (seedRun.searchItems), and a statement that names a table that
// is not there fails whole.
const searchItemsOwed = `select count(*) from search_items_queue`

// checkNoOwedWork holds the database to the counts of owedWorkCounts, to staleExcerptCounts or,
// where the run found no reference_excerpt_freshness (seedRun.excerptFreshness),
// staleExcerptCountsBeforeFreshness, and to searchItemsOwed where the run found the search table's
// queue (seedRun.searchItems).
func (r *seedRun) checkNoOwedWork(ctx context.Context) error {
	var blocks, grammar, items, excerpts, docSearchFill, stale, staleDocuments, search int
	if err := r.database.Pool.QueryRow(ctx, owedWorkCounts).Scan(&blocks, &grammar, &items, &excerpts, &docSearchFill); err != nil {
		return fmt.Errorf("count the owed work: %w", err)
	}
	staleCounts := staleExcerptCountsBeforeFreshness
	if r.excerptFreshness {
		staleCounts = staleExcerptCounts
	}
	if err := r.database.Pool.QueryRow(ctx, staleCounts).Scan(&stale, &staleDocuments); err != nil {
		return fmt.Errorf("count the stale excerpts: %w", err)
	}
	if r.searchItems {
		if err := r.database.Pool.QueryRow(ctx, searchItemsOwed).Scan(&search); err != nil {
			return fmt.Errorf("count the items owed a search table row: %w", err)
		}
	}
	if blocks|grammar|items|excerpts|docSearchFill|stale|staleDocuments|search != 0 {
		return fmt.Errorf("the seed left owed work: %d documents owed a block index, %d bodies owed a grammar pass, %d items owed a block index, %d mentions owed an excerpt, %d document_search fills not finished, %d mentions holding an excerpt older than their document's latest version that would be owed again, %d documents holding a mention whose excerpt freshness is behind their latest version and %d items owed a search table row",
			blocks, grammar, items, excerpts, docSearchFill, stale, staleDocuments, search)
	}
	return nil
}

// checkNoOwedWindows proves that the block-index tick's window arm has nothing to do, asked
// with that arm's own reads rather than with a copy of their predicates
// (docs.Service.windowDrift). No write of this build writes an owner's embedding windows any
// more - a version write records a document's blocks and an item's write its own, each leaving
// the windows to that arm (INFRA-988) - so the seed writes them itself
// (refs.WriteDocumentWindows, refs.WriteItemWindows) and this is what says it wrote every one
// of them.
func (r *seedRun) checkNoOwedWindows(ctx context.Context) error {
	documents, err := refs.DocumentsOwedWindows(ctx, r.database.Pool, "", 1)
	if err != nil {
		return fmt.Errorf("list the documents owed their windows: %w", err)
	}
	if len(documents) > 0 {
		return fmt.Errorf("the seed left document %s owed its embedding windows", documents[0])
	}
	for _, kind := range []refs.ItemKind{refs.ItemComment, refs.ItemMessage, refs.ItemAsk} {
		items, err := refs.ItemsOwedWindows(ctx, r.database.Pool, kind, "", 1)
		if err != nil {
			return fmt.Errorf("list the %ss owed their windows: %w", kind, err)
		}
		if len(items) > 0 {
			return fmt.Errorf("the seed left %s %s owed its embedding windows", kind, items[0])
		}
	}
	return nil
}

// vacuum ends the run with `vacuum (analyze)`, not `analyze`. A freshly loaded table has no
// all-visible pages, so the planner avoids an index-only scan on it however good the statistics
// are, and a measurement taken there would read a plan production never chooses.
func (r *seedRun) vacuum(ctx context.Context) error {
	connection, err := r.database.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer connection.Release()
	_, err = connection.Exec(ctx, `vacuum (analyze)`)
	return err
}

package main

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// seedRun is one run: the database it writes, the plan it writes, and the text source it draws
// from. The text source is separate from the plan's, so a change to how the rows are laid out
// does not move every word of every document.
type seedRun struct {
	database *store.Store
	sizes    sizes
	out      io.Writer
	started  time.Time

	plan   *seedPlan
	random *rand.Rand
	// The expert-press profile plans deliveries before asks: their actual count decides how
	// many filler events precede the ask openings. The legacy profile plans at write time.
	expertPressDeliveries []delivery

	// progressAt is when the last progress line was written, so a phase reports often enough to
	// be watched and seldom enough to be read.
	progressAt time.Time

	// bands counts the versions written in each markdown size band, for the report.
	bands map[string]int

	// tableRow is the block id of the first table's first body row, which every latest version
	// shares and which a table-row anchor names (renderVersion).
	tableRow string

	// searchItems, excerptFreshness and excerptOwed are whether the schema carries
	// search_items_queue (20261201082432), reference_excerpt_freshness (20261204150510) and
	// reference_excerpt_owed (20261205112557), read once from the catalogue before the run writes
	// anything (schemaCarriesTable): the measurement protocol seeds with --no-migrate a database
	// another commit migrated, which can predate any of them. A schema with no search_items_queue
	// has neither the queue nor the search table it feeds, so nothing is owed there
	// (settleOwedWork, checkNoOwedWork). One with no reference_excerpt_freshness records each
	// document's excerpts with that release's statement (writeDocument,
	// recordExcerptsBeforeFreshness), whatever else it carries, since both later statements name
	// that table, and counts its stale mentions by that release's rule (checkNoOwedWork,
	// staleExcerptCountsBeforeFreshness). One with reference_excerpt_freshness and no
	// reference_excerpt_owed records them with the statement of the releases between the two
	// migrations (writeDocument, recordExcerptsBeforeOwed), which writes the freshness and deletes
	// no owed row, and counts its stale mentions by the rule of a schema with the freshness table
	// (checkNoOwedWork, staleExcerptCounts), which reads no owed row.
	searchItems, excerptFreshness, excerptOwed bool

	// subjects are the named rows the measurements take: filled as the run writes them.
	subject subjects
}

// subjects are the named rows a measurement binds that the run alone knows, which the command
// prints: they come out of this run's own draw, so no measurement elsewhere can name them by
// reading the code. Every other subject reportSubjects prints it reads from the plan or from
// the database as it prints it, so it is not held here.
type subjects struct {
	Model          string
	QueryVectorRow string
	RareWord       string
	RareHits       int
}

// batchRows is how many rows of a plain table one transaction writes, and batchDocuments how many
// documents, whose versions carry the markdown. A failure rolls back one batch, not the whole
// run, and a run can be watched as its batches land.
const (
	batchRows      = 2_000
	batchDocuments = 50
	batchItems     = 250
)

// do writes the whole data set and reports it. The order is the order the foreign keys demand:
// projects, then their architecture and issues, then the priorities the issues of every project
// advance, then the documents the issues own, then the asks, comments and messages over both,
// then the events, then the deliveries of a person's words to agent sessions, whose ids follow
// every event's and whose seqs follow their owners', and last the state a server would otherwise
// have to settle for itself. The priorities answer to no foreign key — a priority belongs to no
// project — and are written after the issues because the relations they take are stated on
// issue keys.
func (r *seedRun) do(ctx context.Context) error {
	r.bands = map[string]int{}
	r.random = rand.New(rand.NewPCG(randomSeed+1, randomSeed^0x5851f42d4c957f2d))

	var err error
	if r.searchItems, err = schemaCarriesTable(ctx, r.database, "search_items_queue"); err != nil {
		return err
	}
	if r.excerptFreshness, err = schemaCarriesTable(ctx, r.database, "reference_excerpt_freshness"); err != nil {
		return err
	}
	if r.excerptOwed, err = schemaCarriesTable(ctx, r.database, "reference_excerpt_owed"); err != nil {
		return err
	}

	planned := time.Now()
	r.plan = newPlan(r.sizes)
	if r.sizes.expertPress {
		r.expertPressDeliveries = r.planDeliveries()
		required := len(r.plan.asks) + len(r.expertPressDeliveries)
		r.sizes.TotalEvents = max(r.sizes.TotalEvents, required)
		r.sizes.Events = r.sizes.TotalEvents - required
	}
	fmt.Fprintf(r.out, "planned %d issues, %d documents, %d asks, %d comments and %d messages in %s\n",
		len(r.plan.issues), len(r.plan.documents), len(r.plan.asks), len(r.plan.comments),
		len(r.plan.messages), time.Since(planned).Round(time.Millisecond))

	steps := []struct {
		name string
		run  func(context.Context) error
	}{
		{"projects", r.writeProjects},
		{"architecture", r.writeArchitecture},
		{"issues", r.writeIssues},
		{"issue links", r.writeIssueLinks},
		{"issue components", r.writeIssueComponents},
		{"priorities", r.writePriorities},
		{"documents", r.writeDocuments},
		{"asks", r.writeAsks},
		{"comments", r.writeComments},
		{"messages", r.writeMessages},
		{"events", r.writeEvents},
		{"deliveries", r.writeDeliveries},
		{"event counters", r.settleEventCounters},
		{"keyword fill", r.settleKeywordFill},
		{"owed work", r.settleOwedWork},
		{"embeddings", r.writeEmbeddings},
		{"term statistics", r.buildTermStatistics},
		{"vacuum", r.vacuum},
	}
	for _, step := range steps {
		started := time.Now()
		if err := step.run(ctx); err != nil {
			return fmt.Errorf("%s: %w", step.name, err)
		}
		fmt.Fprintf(r.out, "%s: done in %s\n", step.name, time.Since(started).Round(time.Millisecond))
	}
	return r.report(ctx)
}

// inBatches runs write over [0, total) in transactions of at most size rows, reporting progress
// while it goes. A batch commits on its own, so a failure costs one batch and a long run can be
// watched.
func (r *seedRun) inBatches(ctx context.Context, label string, total, size int, write func(context.Context, pgx.Tx, int, int) error) error {
	if total == 0 {
		return nil
	}
	started := time.Now()
	for from := 0; from < total; from += size {
		to := min(from+size, total)
		if err := r.inTransaction(ctx, func(ctx context.Context, tx pgx.Tx) error {
			return write(ctx, tx, from, to)
		}); err != nil {
			return fmt.Errorf("rows %d to %d: %w", from, to, err)
		}
		r.progress(label, to, total, started)
	}
	fmt.Fprintf(r.out, "  %s %d in %s\n", label, total, time.Since(started).Round(time.Millisecond))
	return nil
}

// inTransaction runs write in one transaction and commits it.
func (r *seedRun) inTransaction(ctx context.Context, write func(context.Context, pgx.Tx) error) error {
	tx, err := r.database.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := write(ctx, tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// progressInterval is how often a phase writes a progress line.
const progressInterval = 5 * time.Second

func (r *seedRun) progress(label string, done, total int, started time.Time) {
	now := time.Now()
	if now.Sub(r.progressAt) < progressInterval || done == total {
		return
	}
	r.progressAt = now
	fmt.Fprintf(r.out, "  %s %d/%d (%.0f%%) in %s\n", label, done, total,
		100*float64(done)/float64(total), now.Sub(started).Round(time.Second))
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"

	"github.com/sjawhar/envoy/internal/dispatch/answerswindow"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/graphcensus"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/sessionanswers"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/searchtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/dispatch/textversions/textversionstest"
	"github.com/sjawhar/envoy/internal/explaintest"
)

func TestMain(m *testing.M) { os.Exit(storetest.MainEager(m)) }

// seedAtOnce seeds each of databases at scale at once, a goroutine each, and answers each run.
// Each database is its test's own (storetest.Open) and each render its own block ids
// (renderVersion), so the seeds of a test, and those of the package's parallel tests, run at once
// in one process.
func seedAtOnce(t *testing.T, scale float64, databases ...*store.Store) []*seedRun {
	t.Helper()
	runs := make([]*seedRun, len(databases))
	failures := make([]error, len(databases))
	var seeds sync.WaitGroup
	for index, database := range databases {
		seeds.Go(func() {
			started := time.Now()
			runs[index], failures[index] = seed(context.Background(), database, newSizes(scale), io.Discard)
			t.Logf("seed %d of %d at scale %v in %s", index+1, len(databases), scale,
				time.Since(started).Round(time.Millisecond))
		})
	}
	seeds.Wait()
	for index, failure := range failures {
		if failure != nil {
			t.Fatalf("seed %d of %d at scale %v: %v", index+1, len(databases), scale, failure)
		}
	}
	return runs
}

// testScale is about 200 issues, at which every arm of the graph, every size band and every anchor
// shape holds rows. TestSeedReplyPlansInheritTheirOwnersAndAskThreads builds its plan at it, and
// TestSeedRefusesAFilledDatabaseWithoutMigratingIt passes it to the seeds it expects refused. The
// census files (testdata/seed-shapes-<test>.txt) were captured from seeds at its value, 0.01; they
// are static, so a change of testScale changes none of them.
const testScale = 0.01

// pairScale is the scale TestSeedAtASmallScale seeds its two databases at. A seed is Postgres's
// work, so a smaller data set is what makes the test fast. At this scale each of its subtests
// passes, and every table, graph arm, size band and anchor shape of its census at 0.01 still holds
// rows, which the test asserts (assertSeedKeepsItsShapes). The answers read's subtest also needs
// facts the census does not name: a third session with a delivery in the answers window, and a
// message delivered in it. Those come from the seed's draws at each scale. The seed is
// deterministic, so a scale passes or fails the same way in every run, but a change of the plan's
// draws can move them: at 0.0025 the window's sizes are those of 0.002 (sizes.go's floors), so
// 0.0025 passes by its draws as 0.002 fails by its own. It is the smallest scale measured above
// which every scale measured passes (0.0025, 0.003, 0.0035, 0.004, 0.005, 0.006, 0.008 and 0.01).
// Below it, at 0.001 and 0.0012 the window holds a delivery to no third session, at 0.002 no
// message delivered in the window, and 0.0015 passes.
const pairScale = 0.0025

// oldSchemaScale is the scale the five tests of an older schema seed at
// (TestSeedBuildsTermStatisticsOnMainsSchema, TestSeedCommentsOnTheSchemaBeforeAnswers,
// TestSeedOnTheSchemaBeforeTheSearchTable, TestSeedOnTheSchemaBeforeTheExcerptFreshnessTable,
// TestSeedOnTheSchemaBeforeTheExcerptOwedTable). At this scale every table, graph arm, size band
// and anchor shape of the first two tests' censuses at 0.01 still holds rows, which each of them
// asserts (assertSeedKeepsItsShapes), the third's seed writes the issues it counts, and the
// fourth's and the fifth's the issues and the recorded mentions they count.
const oldSchemaScale = 0.001

// TestSeedAtASmallScale seeds two fresh databases and holds the pair, and then one of them, to
// everything the seed promises. Both runs are in one test so that the pair is seeded once: a test
// of its own for each check would seed a database to read one data set each time. The two seeds
// run at once, in this process (seedAtOnce), and so do the reads of the two databases that the pair
// is compared on (readBothAtOnce). The first seed is held to its census at 0.01
// (assertSeedKeepsItsShapes), so a smaller data set keeps every table, graph arm, size band and
// anchor shape of that census; what else its subtests need of the data set, pairScale says.
func TestSeedAtASmallScale(t *testing.T) {
	t.Parallel()
	first, second := storetest.Open(t), storetest.Open(t)
	runs := seedAtOnce(t, pairScale, first, second)
	firstRun := runs[0]
	assertSeedKeepsItsShapes(t, seedShapes(t, first, firstRun))

	t.Run("two runs at one scale write the same rows", func(t *testing.T) {
		assertSameRowCounts(t, first, second)
		assertSameChecksums(t, first, second)
	})
	t.Run("the seeded database owes no background work", func(t *testing.T) {
		assertNoOwedWork(t, first, staleExcerptCounts)
	})
	t.Run("the search table holds one row of every searchable item", func(t *testing.T) {
		assertSearchTableHoldsEveryItem(t, first)
	})
	t.Run("the event counters match the seeded events", func(t *testing.T) {
		assertEventCountersMatch(t, first)
	})
	t.Run("every ask has the event its reader resolves", func(t *testing.T) {
		assertEveryAskHasItsOpeningEvent(t, first)
	})
	t.Run("every ask and every follower names its node, which states what its row holds", func(t *testing.T) {
		assertAsksNameTheirNodes(t, first)
	})
	t.Run("no closed issue holds an open ask, and no open issue a withdrawn one", func(t *testing.T) {
		assertNoClosedIssueHoldsAnOpenAsk(t, first)
	})
	t.Run("every arm of graph_edges holds rows", func(t *testing.T) {
		assertEveryGraphArmHoldsRows(t, first)
	})
	t.Run("the store census reads no difference and every comment its author", func(t *testing.T) {
		assertStoreCensusAgrees(t, first)
	})
	t.Run("the rare word finds exactly the documents holding it", func(t *testing.T) {
		assertRareWordFindsItsDocuments(t, first, firstRun)
	})
	t.Run("every other owner's first window holds a vector, and no other window does", func(t *testing.T) {
		assertWindowVectors(t, first, firstRun)
	})
	t.Run("the answers read finds the seed's deliveries", func(t *testing.T) {
		assertAnswersReadFindsTheDeliveries(t, first, firstRun)
	})
	t.Run("every answer and decline names its ask after the ask's opening event", func(t *testing.T) {
		assertAnswersAndDeclinesNameTheirAsks(t, first)
	})
	t.Run("every issue's updates end in its row, and only an issue in backlog or icebox is re-ranked after its newest move", func(t *testing.T) {
		assertIssueUpdatesEndInTheRow(t, first)
	})
	t.Run("every project's default assignee is a person who has signed in", func(t *testing.T) {
		var unknown int
		if err := first.Pool.QueryRow(context.Background(), `
			select count(*) from projects p
			where not exists (select 1 from people person where person.email = p.default_assignee)
		`).Scan(&unknown); err != nil {
			t.Fatalf("count the projects whose default nobody has signed in as: %v", err)
		}
		if unknown != 0 {
			t.Fatalf("%d seeded projects default to a login no people row holds", unknown)
		}
	})
	t.Run("a second seed of a filled database is refused", func(t *testing.T) {
		err := refuseFilledDatabase(context.Background(), first)
		if err == nil {
			t.Fatal("seeding a filled database again was not refused")
		}
		if !strings.Contains(err.Error(), "projects rows") || !strings.Contains(err.Error(), "issues rows") {
			t.Fatalf("the refusal does not name what it found: %v", err)
		}
	})
	t.Run("the keyword fill reads the seeded log to its newest event", func(t *testing.T) {
		assertKeywordFillReadsTheLog(t, first)
	})
	if !t.Run("the first decisions-step tick leaves every seeded ask as the seed wrote it", func(t *testing.T) {
		assertTheFirstDecisionsStepTickLeavesEverySeededAskAsTheSeedWroteIt(t, second)
	}) {
		t.Fatal("the decisions step's first tick failed on the second database, and its restore may have written there, so the checks that read that database after it do not run")
	}
	// These checks change rows of the second database, and each puts back what it changes.
	t.Run("the settle step refuses an issue whose asks the repair would withdraw or restore", func(t *testing.T) {
		assertSettleRefusesAnAskTheRepairOwes(t, runs[1])
	})
	t.Run("the keyword fill stands at the newest seeded event with the rows a fill writes, and the settle step refuses it behind", func(t *testing.T) {
		assertKeywordFillCaughtUp(t, runs[1])
	})
	t.Run("the settle step refuses an ask that names no node", func(t *testing.T) {
		assertSettleRefusesAnUnmarkedAsk(t, runs[1])
	})
}

// assertWindowVectors holds the vectors of the four window kinds to the seed's rule
// (embeddedRows): for every other document, ask, comment and message in plan order, its first
// window by id holds a vector and its other windows hold none, and no window of any other owner
// holds one. It reads the kinds and each plan row's owner key from windowedKinds, and which owners
// the rule takes from the plan, not from embeddedRows, so it holds the rule rather than restating
// the code. Each kind must hold windows with a vector, since a kind with none leaves its window
// arm of meaning search reading nothing on a seeded database; the counts are logged for that
// reason.
func assertWindowVectors(t *testing.T, database *store.Store, run *seedRun) {
	t.Helper()
	// taken is, for each window kind, every owner key of the plan and whether the rule takes it.
	taken := map[string]map[string]bool{}
	for _, windowed := range windowedKinds {
		count := windowed.count(run.plan)
		taken[windowed.kind] = make(map[string]bool, count)
		for index := range count {
			taken[windowed.kind][windowed.owner(run.plan, index)] = index%2 == 0
		}
	}

	rows, err := database.Pool.Query(context.Background(), `
		select kind, split_part(id, '#', 1), count(*), min(id),
		       coalesce(array_agg(id order by id) filter (where embedding is not null), '{}')
		  from embeddings
		 where kind in `+refs.WindowKinds+`
		 group by 1, 2`)
	if err != nil {
		t.Fatalf("read the windows of each owner: %v", err)
	}
	type tally struct{ windows, embedded, owners, takenOwners int }
	tallies := map[string]*tally{}
	var wrong []string
	var kind, owner, firstWindow string
	var windows int
	var embedded []string
	if _, err := pgx.ForEachRow(rows, []any{&kind, &owner, &windows, &firstWindow, &embedded}, func() error {
		counted := tallies[kind]
		if counted == nil {
			counted = &tally{}
			tallies[kind] = counted
		}
		counted.windows += windows
		counted.embedded += len(embedded)
		counted.owners++
		chosen, planned := taken[kind][owner]
		switch {
		case !planned:
			wrong = append(wrong, fmt.Sprintf("%s %s is no owner of the plan", kind, owner))
		case chosen && !slices.Equal(embedded, []string{firstWindow}):
			counted.takenOwners++
			wrong = append(wrong, fmt.Sprintf("%s %s holds vectors on %v, want on its first window %s alone",
				kind, owner, embedded, firstWindow))
		case chosen:
			counted.takenOwners++
		case len(embedded) > 0:
			wrong = append(wrong, fmt.Sprintf("%s %s is not one the rule takes and holds vectors on %v", kind, owner, embedded))
		}
		return nil
	}); err != nil {
		t.Fatalf("read the windows of each owner: %v", err)
	}
	if len(wrong) > 0 {
		t.Errorf("%d owners' windows break the rule, the first few: %v", len(wrong), wrong[:min(5, len(wrong))])
	}
	for _, windowed := range windowedKinds {
		kind := windowed.kind
		counted := tallies[kind]
		if counted == nil || counted.embedded == 0 {
			t.Errorf("no %s window holds a vector, so meaning search's %s arm reads nothing on a seeded database", kind, kind)
			continue
		}
		t.Logf("%s: %d of %d window rows hold a vector, over %d owners: the %d of them the rule takes of the plan's %d",
			kind, counted.embedded, counted.windows, counted.owners, counted.takenOwners, len(taken[kind]))
	}
}

// seededPairs reads a seeded database: how many (issue, session) pairs main's group by answers over
// its events (legion's sessionWrote), how many rows issue_sessions holds, how many of them the group
// by does not hold and how many of the group by's it lacks, first times compared, and how many rows
// issue_sessions_fill holds.
const seededPairs = `
	with stored as (select issue_key, session_id, first_at from issue_sessions),
	     logged as (select issue_key, actor->>'id' as session_id, min(created_at) as first_at
	                  from events
	                 where issue_key is not null and actor->>'kind' = 'session' and actor->>'id' is not null
	                 group by 1, 2)
	select (select count(*) from logged), (select count(*) from stored),
	       (select count(*) from (select * from stored except all select * from logged) extra),
	       (select count(*) from (select * from logged except all select * from stored) missing),
	       (select count(*) from issue_sessions_fill)`

// checkSeededPairs fails t where a seeded database owes the issue_sessions fill, or where
// issue_sessions holds no pair or differs from main's group by over the events the seed wrote. Each
// failure is an Errorf, so a control's run of it can be held to failing it
// (explaintest.RequireControlFails).
func checkSeededPairs(t testing.TB, database *store.Store) {
	t.Helper()
	var logged, stored, extra, missing, owed int
	if err := database.Pool.QueryRow(context.Background(), seededPairs).Scan(&logged, &stored, &extra, &missing, &owed); err != nil {
		t.Fatalf("read the seeded pairs: %v", err)
	}
	if owed != 0 {
		t.Errorf("issue_sessions_fill holds %d rows after the seed, want none: a database migrated on an empty log owes no fill", owed)
	}
	if stored == 0 {
		t.Errorf("issue_sessions holds no pair after the seed, of the %d main's group by reads from its events", logged)
	}
	if extra+missing > 0 {
		t.Errorf("issue_sessions differs from main's group by over the seeded events: it holds %d rows the group by does not, and lacks %d of the group by's %d",
			extra, missing, logged)
	}
	t.Logf("issue_sessions holds %d pairs; main's group by over the seeded events reads %d", stored, logged)
}

// TestSeedPopulatesIssueSessionsThroughTheTrigger seeds, at testScale, a fresh database migrated to
// this head on an empty log (storetest.Open, the state Seed's own migration of an empty database
// leaves), so 20261204124952 wrote no progress row of the issue_sessions fill: the seed's COPY into
// events writes every (issue, session) pair through 20261204124951's insert trigger, and no boot of
// a server on the seeded database has a fill to run. The seed is held to issue_sessions_fill holding
// no row and to issue_sessions equalling main's group by over events, with more than 0 pairs
// (checkSeededPairs).
//
// Control: a second database, seeded at once beside the first (seedAtOnce), with
// events_issue_sessions_inserted disabled, holds no pair, and the check must fail it.
func TestSeedPopulatesIssueSessionsThroughTheTrigger(t *testing.T) {
	t.Parallel()
	seeded, control := storetest.Open(t), storetest.Open(t)
	if _, err := control.Pool.Exec(context.Background(),
		`alter table events disable trigger events_issue_sessions_inserted`); err != nil {
		t.Fatalf("disable events_issue_sessions_inserted on the control's database: %v", err)
	}
	seedAtOnce(t, testScale, seeded, control)
	checkSeededPairs(t, seeded)
	explaintest.RequireControlFails(t, "a seed with events_issue_sessions_inserted disabled", "the control",
		"a seed whose COPY writes the pairs through the trigger from one that writes none", nil,
		func(tb testing.TB) { checkSeededPairs(tb, control) })
}

// TestSeedBuildsTermStatisticsOnMainsSchema seeds the shape the measurement protocol's "before"
// side seeds: a database migrated from a checkout of the release before this change, filled by
// this tool with --no-migrate. Its search_term_totals carries no snapshot column (migration
// 20261101182515) and the build of this release reads one, so without the step choosing its
// build by the schema every project fails and the seed reports a data set whose term statistics
// were never built.
//
// The two columns are dropped from a database migrated to the head rather than the schema being
// migrated from that release, because a test process has no checkout of it to migrate from.
// Dropping them leaves search_term_totals the shape migration 0139 gave it, which is the shape
// the step reads the catalogue for; the rest of that release's schema is older still, and the
// step's build reads nothing of it that this head does not also have.
func TestSeedBuildsTermStatisticsOnMainsSchema(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := storetest.Open(t)
	if _, err := database.Pool.Exec(ctx,
		`alter table search_term_totals drop column snapshot, drop column snapshot_at`); err != nil {
		t.Fatalf("drop the snapshot columns 20261101182515 added: %v", err)
	}
	run := seedAtOnce(t, oldSchemaScale, database)[0]
	assertSeedKeepsItsShapes(t, seedShapes(t, database, run))

	var built int
	if err := database.Pool.QueryRow(ctx, `select count(*) from search_term_totals`).Scan(&built); err != nil {
		t.Fatalf("count the totals rows: %v", err)
	}
	if built != len(run.plan.projects) {
		t.Fatalf("the term statistics were built for %d projects, not %d", built, len(run.plan.projects))
	}
	// Every project's row holds a counted item total and the moment it was counted, which is
	// every column that release's search_term_totals has, and lexemes to go with it: a row
	// claimed and never rebuilt would carry 0 items and no statistics.
	var unbuilt int
	if err := database.Pool.QueryRow(ctx, `
		select count(*) from projects p
		where not exists (select 1 from search_term_totals t
		                   where t.project_key = p.key and t.items > 0 and t.refreshed_at is not null)
		   or not exists (select 1 from search_term_stats s where s.project_key = p.key)
	`).Scan(&unbuilt); err != nil {
		t.Fatalf("count the projects whose statistics were not built: %v", err)
	}
	if unbuilt != 0 {
		t.Fatalf("%d of %d projects hold no counted items or no lexemes", unbuilt, len(run.plan.projects))
	}
}

func TestSeedCommentsOnTheSchemaBeforeAnswers(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	rollback, err := os.ReadFile("../../internal/dispatch/store/migrations/20261105014808_comments_answers.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Pool.Exec(context.Background(), string(rollback)); err != nil {
		t.Fatalf("restore the schema before comment answers: %v", err)
	}
	run := seedAtOnce(t, oldSchemaScale, database)[0]
	assertSeedKeepsItsShapes(t, seedShapes(t, database, run))
	var replies int
	if err := database.Pool.QueryRow(context.Background(), `select count(*) from comments where reply_to is not null`).Scan(&replies); err != nil {
		t.Fatal(err)
	}
	if replies == 0 {
		t.Fatal("the old schema holds no comment replies")
	}
}

// TestSeedOnTheSchemaBeforeTheSearchTable seeds a database whose schema has no search table, the
// schema of a release before 20261201082431 and 20261201082432, which the measurement protocol
// seeds with --no-migrate (Seed). The run reads the catalogue for the search table's queue before
// it writes anything (seedRun.searchItems), finds none, so the step that drains that queue finds
// nothing owed, and the seed runs to its end. As TestSeedBuildsTermStatisticsOnMainsSchema does,
// the test drops what those migrations made from a database migrated to the head, since a test
// process has no checkout of that release to migrate from: their trigger functions, whose
// triggers go with them, and their three tables.
//
// Negative control: with settleOwedWork draining and counting the queue whatever the schema
// holds, the seed fails on the search_items_queue the database does not hold.
func TestSeedOnTheSchemaBeforeTheSearchTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := storetest.Open(t)
	if _, err := database.Pool.Exec(ctx, `
		drop function search_items_queue_by_id, issues_search_items_queue, messages_search_items_queue,
		              document_search_items_queue cascade;
		drop table search_items_queue, search_items, search_items_fill`); err != nil {
		t.Fatalf("drop what 20261201082431 and 20261201082432 made: %v", err)
	}
	seedAtOnce(t, oldSchemaScale, database)
	var issues int
	if err := database.Pool.QueryRow(ctx, `select count(*) from issues`).Scan(&issues); err != nil {
		t.Fatalf("count the seeded issues: %v", err)
	}
	if issues == 0 {
		t.Fatal("the seed wrote no issue on the schema before the search table")
	}
}

// TestSeedOnTheSchemaBeforeTheExcerptFreshnessTable seeds a database whose schema has no
// reference_excerpt_freshness, the schema of a release before 20261204150510, which the
// measurement protocol seeds with --no-migrate (Seed). The seed reads the catalogue for the table
// (seedRun.excerptFreshness), finds none, records each document's excerpts with that release's
// statement (recordExcerptsBeforeFreshness) and counts its stale mentions by that release's rule
// (staleExcerptCountsBeforeFreshness), and runs to its end owing nothing. As
// TestSeedOnTheSchemaBeforeTheSearchTable does, the test drops what that migration made from a
// database migrated to the head, since a test process has no checkout of that release to migrate
// from: the one table, which no trigger, view or function names. It leaves reference_excerpt_owed
// (20261205112557), which that schema does not carry either: the seed takes that release's
// statement wherever reference_excerpt_freshness is missing, whatever else the schema carries,
// since both later statements name that table (writeDocument).
//
// Negative control: with writeDocument queuing refs.QueueRecordExcerpts whatever the schema holds,
// the seed fails on the reference_excerpt_freshness the database does not hold.
func TestSeedOnTheSchemaBeforeTheExcerptFreshnessTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := storetest.Open(t)
	if _, err := database.Pool.Exec(ctx, `drop table reference_excerpt_freshness`); err != nil {
		t.Fatalf("drop what 20261204150510 made: %v", err)
	}
	seedAtOnce(t, oldSchemaScale, database)
	var issues, recorded int
	if err := database.Pool.QueryRow(ctx, `
		select (select count(*) from issues),
		       (select count(*) from refs where from_kind = 'artifact' and excerpt_version is not null)
	`).Scan(&issues, &recorded); err != nil {
		t.Fatalf("count the seeded issues and recorded mentions: %v", err)
	}
	if issues == 0 {
		t.Fatal("the seed wrote no issue on the schema before the excerpt freshness table")
	}
	// A data set with no recorded mention would owe no excerpt for want of any, and the counts
	// below would hold it to nothing.
	if recorded == 0 {
		t.Fatal("the seed recorded no mention's excerpt on the schema before the excerpt freshness table")
	}
	assertNoOwedWork(t, database, staleExcerptCountsBeforeFreshness)
}

// TestSeedOnTheSchemaBeforeTheExcerptOwedTable seeds a database whose schema carries
// reference_excerpt_freshness and no reference_excerpt_owed, the schema of the releases from
// 20261204150510 through the one before 20261205112557 (INFRA-7790's, merged as c586f74a), which
// the measurement protocol seeds with --no-migrate (Seed). The seed reads the catalogue for the
// table (seedRun.excerptOwed), finds none, records each document's excerpts with that release's
// statement (recordExcerptsBeforeOwed), which writes the freshness and names no owed row, counts
// its stale mentions by the rule of a schema with the freshness table (staleExcerptCounts, which
// reads no owed row), and runs to its end owing nothing, with the freshness of every document
// holding a mention at that document's latest version. As
// TestSeedOnTheSchemaBeforeTheExcerptFreshnessTable does, the test drops what that migration made
// from a database migrated to the head, since a test process has no checkout of that release to
// migrate from: the two tables, which no trigger, view or function names.
//
// Negative control: with writeDocument queuing refs.QueueRecordExcerpts wherever the schema carries
// reference_excerpt_freshness, the seed fails on the reference_excerpt_owed the database does not
// hold.
func TestSeedOnTheSchemaBeforeTheExcerptOwedTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := storetest.Open(t)
	if _, err := database.Pool.Exec(ctx, `
		drop table reference_excerpt_owed;
		drop table server_process_excerpts_owed_by_document`); err != nil {
		t.Fatalf("drop what 20261205112557 made: %v", err)
	}
	seedAtOnce(t, oldSchemaScale, database)
	var issues, recorded, behind int
	if err := database.Pool.QueryRow(ctx, `
		select (select count(*) from issues),
		       (select count(*) from refs where from_kind = 'artifact' and excerpt_version is not null),
		       (select count(*) from artifacts a
		         where exists (select 1 from refs r where r.from_kind = 'artifact' and r.from_id = a.id::text)
		           and (select f.version from reference_excerpt_freshness f where f.artifact_id = a.id)
		               is distinct from (select max(v.number) from artifact_versions v where v.artifact_id = a.id))
	`).Scan(&issues, &recorded, &behind); err != nil {
		t.Fatalf("count the seeded issues, recorded mentions and documents whose freshness is not their latest version: %v", err)
	}
	if issues == 0 {
		t.Fatal("the seed wrote no issue on the schema before the excerpt owed table")
	}
	// A data set with no recorded mention would owe no excerpt for want of any, and the counts
	// below would hold it to nothing.
	if recorded == 0 {
		t.Fatal("the seed recorded no mention's excerpt on the schema before the excerpt owed table")
	}
	// The record of that release writes the freshness of the document it records: a document
	// holding a mention whose freshness is missing, or other than its latest version, is one the
	// record did not reach.
	if behind != 0 {
		t.Errorf("%d documents holding a mention have no reference_excerpt_freshness row at their latest version, want 0", behind)
	}
	assertNoOwedWork(t, database, staleExcerptCounts)
}

func TestSeedReplyPlansInheritTheirOwnersAndAskThreads(t *testing.T) {
	t.Parallel()
	plan := newPlan(newSizes(testScale))
	var issueBlocks, projectBlocks int
	for index, ask := range plan.asks {
		if ask.BlockDoc < 0 {
			continue
		}
		wantIssue := plan.documents[ask.BlockDoc].Issue
		wantDocument := -1
		if wantIssue < 0 {
			wantDocument = ask.BlockDoc
			projectBlocks++
		} else {
			issueBlocks++
		}
		if ask.Issue != wantIssue || ask.Document != wantDocument {
			t.Errorf("ask %d on block document %d has owner (%d,%d), want (%d,%d)",
				index, ask.BlockDoc, ask.Issue, ask.Document, wantIssue, wantDocument)
		}
	}
	if issueBlocks == 0 || projectBlocks == 0 {
		t.Errorf("block asks: issue-owned=%d project-owned=%d, want both", issueBlocks, projectBlocks)
	}
	for index, comment := range plan.comments {
		parent := comment.ReplyTo
		if comment.RepliesTo >= 0 {
			parent = comment.RepliesTo
		}
		if parent >= 0 {
			owner := plan.comments[parent]
			if comment.Issue != owner.Issue || comment.Document != owner.Document || comment.Ask != owner.Ask {
				t.Errorf("comment %d replies to %d but owner/thread (%d,%d,%d) differs from (%d,%d,%d)",
					index, parent, comment.Issue, comment.Document, comment.Ask, owner.Issue, owner.Document, owner.Ask)
			}
		}
		if comment.Ask >= 0 {
			ask := plan.asks[comment.Ask]
			if comment.Issue != ask.Issue || comment.Document != ask.Document {
				t.Errorf("comment %d answers ask %d but its owner (%d,%d) differs from (%d,%d)",
					index, comment.Ask, comment.Issue, comment.Document, ask.Issue, ask.Document)
			}
		}
	}
}

// TestSeedRefusesAFilledDatabaseWithoutMigratingIt holds the seed to refusing a database that
// already holds rows before it has written anything to it, its migrations included. A
// --database-url that names a database in use by mistake is the case the order decides: the
// ten migrations this release adds (20261101182419 to 20261101182522) have been run by no
// release, and applying them to somebody else's database is not something the refusal that
// follows takes back.
//
// Each case reads schema_migrations before and after, whole and in order. A database with no
// Dispatch schema carries no such table, so "it did not change" is "it is still not there": a
// migrate-first run creates schema_migrations before it applies anything (store.prepareVersionTable),
// so it shows there whichever migration it then fails on.
func TestSeedRefusesAFilledDatabaseWithoutMigratingIt(t *testing.T) {
	t.Parallel()
	t.Run("a database that is not Dispatch's", func(t *testing.T) {
		ctx := context.Background()
		database := storetest.Open(t)
		// Somebody else's database: no Dispatch schema, no schema_migrations, and a projects
		// table of its own carrying rows.
		for _, statement := range []string{
			`drop schema public cascade`,
			`create schema public`,
			`create table projects (key text primary key, owner text not null)`,
			`insert into projects (key, owner) values ('ledger', 'somebody else')`,
		} {
			if _, err := database.Pool.Exec(ctx, statement); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
		if before := migrationVersionsOf(t, database); before != nil {
			t.Fatalf("the database carries schema_migrations %v before the seed was pointed at it", before)
		}

		err := Seed(ctx, Options{DatabaseURL: databaseURLOf(t, database), Scale: testScale,
			Migrate: true, Out: io.Discard})
		assertFilledDatabaseRefusal(t, err, "1 projects rows")

		if after := migrationVersionsOf(t, database); after != nil {
			t.Errorf("the seed migrated the database it refused: schema_migrations holds %v", after)
		}
		var dispatchTable bool
		if err := database.Pool.QueryRow(ctx, `select to_regclass('issues') is not null`).Scan(&dispatchTable); err != nil {
			t.Fatalf("look for the issues table: %v", err)
		}
		if dispatchTable {
			t.Error("the seed created Dispatch's issues table in the database it refused")
		}
	})

	t.Run("a Dispatch database that already holds rows", func(t *testing.T) {
		ctx := context.Background()
		database := storetest.Open(t)
		if _, err := database.Pool.Exec(ctx, `
			insert into projects (key, name, default_assignee, next_number, created_at, last_seq)
			values ('INUSE', 'a database in use', 'seed@dispatch.invalid', 1, now(), 0)
		`); err != nil {
			t.Fatalf("fill the database: %v", err)
		}
		before := migrationVersionsOf(t, database)
		if len(before) == 0 {
			t.Fatal("the test database records no migration, so its before and after compare nothing")
		}

		err := Seed(ctx, Options{DatabaseURL: databaseURLOf(t, database), Scale: testScale,
			Migrate: true, Out: io.Discard})
		assertFilledDatabaseRefusal(t, err, "1 projects rows")

		if after := migrationVersionsOf(t, database); !slices.Equal(after, before) {
			t.Errorf("schema_migrations holds %v after the refusal and held %v before it", after, before)
		}
	})

	t.Run("an empty database and an empty schema both pass", func(t *testing.T) {
		ctx := context.Background()
		database := storetest.Open(t)
		if err := refuseFilledDatabase(ctx, database); err != nil {
			t.Errorf("a migrated database holding no row was refused: %v", err)
		}
		// And the same database with nothing in it at all, which is what --database-url names
		// before the seed migrates it.
		for _, statement := range []string{`drop schema public cascade`, `create schema public`} {
			if _, err := database.Pool.Exec(ctx, statement); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
		if err := refuseFilledDatabase(ctx, database); err != nil {
			t.Errorf("a database carrying no table at all was refused: %v", err)
		}
	})
}

// databaseURLOf is the URL the store was opened with. Seed takes a URL and opens a pool of its
// own from it, and what it does between opening one and seeding it is this test's subject, so
// the test calls Seed rather than seed; storetest hands out the database and not its URL.
func databaseURLOf(t *testing.T, database *store.Store) string {
	t.Helper()
	return database.Pool.Config().ConnString()
}

// migrationVersionsOf is every version schema_migrations records, in order, and nil when the
// database carries no such table.
func migrationVersionsOf(t *testing.T, database *store.Store) []int {
	t.Helper()
	ctx := context.Background()
	var present bool
	if err := database.Pool.QueryRow(ctx, `select to_regclass('schema_migrations') is not null`).Scan(&present); err != nil {
		t.Fatalf("look for schema_migrations: %v", err)
	}
	if !present {
		return nil
	}
	rows, err := database.Pool.Query(ctx, `select version from schema_migrations order by version`)
	if err != nil {
		t.Fatalf("read schema_migrations: %v", err)
	}
	versions, err := pgx.CollectRows(rows, pgx.RowTo[int])
	if err != nil {
		t.Fatalf("read schema_migrations: %v", err)
	}
	return versions
}

// assertFilledDatabaseRefusal holds err to the refusal refuseFilledDatabase writes, naming what
// it counted: a run that failed for another reason - a migration it could not apply, say - is not
// this test passing. It reports rather than stops, so the comparison of schema_migrations that
// follows it runs and says whether the database was written to as well.
func assertFilledDatabaseRefusal(t *testing.T, err error, counted string) {
	t.Helper()
	if err == nil {
		t.Error("the seed accepted a database that already holds rows")
		return
	}
	for _, want := range []string{"the database already holds data", counted} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not name %q: %v", want, err)
		}
	}
}

// readBothAtOnce runs read over first and second at once, a goroutine each, and answers both
// reads once both are done, so a comparison of the two databases waits on the slower read and not
// on the sum of the two. Only the test's own goroutine may stop the test, so each read answers its
// error and the test fails on it here, naming the run whose database it read.
func readBothAtOnce[T any](t *testing.T, first, second *store.Store, read func(*store.Store) (T, error)) (T, T) {
	t.Helper()
	var firstValue, secondValue T
	var firstErr, secondErr error
	var reads sync.WaitGroup
	reads.Go(func() { firstValue, firstErr = read(first) })
	reads.Go(func() { secondValue, secondErr = read(second) })
	reads.Wait()
	if firstErr != nil {
		t.Errorf("the first run's database: %v", firstErr)
	}
	if secondErr != nil {
		t.Errorf("the second run's database: %v", secondErr)
	}
	if firstErr != nil || secondErr != nil {
		t.FailNow()
	}
	return firstValue, secondValue
}

// assertSameRowCounts holds every table of the two databases to the same count. The tables are
// read from the catalogue rather than listed here, so a table a later migration adds is covered
// without this test being edited.
func assertSameRowCounts(t *testing.T, first, second *store.Store) {
	t.Helper()
	firstCounts, secondCounts := readBothAtOnce(t, first, second, rowCountsOf)
	for table, count := range firstCounts {
		if other := secondCounts[table]; other != count {
			t.Errorf("%s holds %d rows in the first run and %d in the second", table, count, other)
		}
	}
	for table := range secondCounts {
		if _, held := firstCounts[table]; !held {
			t.Errorf("%s is in the second run's database and not the first's", table)
		}
	}
}

// readsAtOnce bounds the queries rowCountsOf and checksumsOf run at once on one database, each on
// a connection of its pool, so a read waits on its slowest few queries and not on the sum of them
// all. Eight is well under the 64 connections store.Open gives a pool, and keeps the pair a
// comparison reads at once (readBothAtOnce) to 16 connections of the server's limit, which the
// package's parallel tests share.
const readsAtOnce = 8

// rowCountsOf is the count of rows of each table of database's public schema, by table. The
// tables are counted at once, readsAtOnce at a time, and the first count to fail cancels the rest.
func rowCountsOf(database *store.Store) (map[string]int, error) {
	ctx := context.Background()
	rows, err := database.Pool.Query(ctx, `
		select table_name from information_schema.tables
		where table_schema = 'public' and table_type = 'BASE TABLE' order by table_name
	`)
	if err != nil {
		return nil, fmt.Errorf("list the tables: %w", err)
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list the tables: %w", err)
	}
	// Each count is written at its table's index, so the goroutines share no map and need no lock.
	counted := make([]int, len(tables))
	counting, ctx := errgroup.WithContext(ctx)
	counting.SetLimit(readsAtOnce)
	for index, table := range tables {
		counting.Go(func() error {
			query := `select count(*) from ` + pgx.Identifier{table}.Sanitize()
			if err := database.Pool.QueryRow(ctx, query).Scan(&counted[index]); err != nil {
				return fmt.Errorf("count %s: %w", table, err)
			}
			return nil
		})
	}
	if err := counting.Wait(); err != nil {
		return nil, err
	}
	counts := make(map[string]int, len(tables))
	for index, table := range tables {
		counts[table] = counted[index]
	}
	return counts, nil
}

// checksums are the sorted samples the repeatability check compares, by table. Each names its
// columns: a column a trigger or a default fills with now() is left out, because two runs are not
// at one instant, and so is every transaction-id column, which the queue of a later seam carries.
// A long text column is compared by its md5, so one checksum is not the whole database again.
var checksums = []struct {
	table   string
	columns string
}{
	{"projects", `key, name, default_repo, next_number, created_at, last_seq`},
	{"issues", `key, project_key, number, title, status, parent_key, created_at, updated_at,
		closed_at, rank, repo, priority, last_seq, tasks_done, tasks_total, tasks_version,
		md5(search::text), title_lexemes::text`},
	{"issue_links", `issue_key, kind, target_key, created_at`},
	{"issue_components", `issue_key, mode, reason, created_at, updated_at`},
	{"issue_component_members", `issue_key, project_key, component_id`},
	// The priority node row carries its own attributes and the tuple log carries how each got
	// there, so both are compared whole; `seq` is in the tuple's sample because the log position
	// is the order a history reads, as the events table's own `id` is.
	{"priority_nodes", `kind, id, supertag, visibility, state, attributes::text, made_at, made_by::text, source_event`},
	{"priority_tuples", `seq, from_kind, from_id, kind, to_kind, to_id, at, who::text, source_event, asserted`},
	{"components", `project_key, id, title, prose, parent, snapshot_id, source_id`},
	{"component_depends", `project_key, from_id, to_id`},
	{"artifacts", `id::text, issue_key, project_key, slug, name, kind, is_primary, created_at, ref_key, last_seq`},
	{"artifact_versions", `artifact_id::text, number, md5(markdown), named, created_at, md5(search::text)`},
	{"document_blocks", `artifact_id::text, block_id, node_id, type, text_sha256, md5(excerpt), changed_version, changed_at`},
	{"document_block_texts", `artifact_id::text, block_id, version, md5(text)`},
	{"document_block_versions", `artifact_id::text, version`},
	{"document_indexed_versions", `artifact_id::text, version`},
	{"asks", `id::text, issue_key, artifact_id::text, md5(question), options::text, state, answer::text,
		resolution::text, anchor::text, created_at, block_id, block_artifact_id::text, written_version,
		md5(search::text)`},
	{"ask_followers", `ask_id::text, session_id, since`},
	{"ask_blocks", `ask_id::text, block_id, node_id, position, type, text_sha256, md5(excerpt),
		made_at, made_by::text, changed_revision, changed_at, removed_at`},
	{"ask_block_texts", `ask_id::text, block_id, revision, md5(text)`},
	{"ask_block_state", `ask_id::text, revision, next_block, body_sha256, owed_at`},
	{"ask_block_refs", `ask_id::text, block_id, from_node, to_kind, to_id, kind, created_at`},
	{"comments", `id::text, issue_key, artifact_id::text, md5(body), anchor::text, reply_to::text, answers::text, resolved,
		created_at, ask_id::text, replies_to_block, edited_at, written_version, md5(search::text)`},
	{"comment_blocks", `comment_id::text, block_id, node_id, position, type, text_sha256, md5(excerpt),
		made_at, changed_revision, changed_at, removed_at`},
	{"comment_block_texts", `comment_id::text, block_id, revision, md5(text)`},
	{"comment_block_state", `comment_id::text, revision, next_block, body_sha256, owed_at`},
	{"messages", `id::text, issue_key, md5(body), created_at, in_reply_to::text, replies_to_block, md5(search::text)`},
	{"message_blocks", `message_id::text, block_id, node_id, position, type, text_sha256, md5(excerpt),
		made_at, changed_at, removed_at`},
	{"message_block_state", `message_id::text, body_sha256, owed_at`},
	{"refs", `from_kind, from_id, to_kind, to_id, kind, created_at, excerpt_block_id, md5(excerpt_text), excerpt_version`},
	{"reference_excerpt_freshness", `artifact_id::text, version`},
	{"block_refs", `artifact_id::text, block_id, from_node, to_kind, to_id, kind, created_at, created_version`},
	{"comment_block_refs", `comment_id::text, block_id, from_node, to_kind, to_id, kind, created_at`},
	{"message_block_refs", `message_id::text, block_id, from_node, to_kind, to_id, kind, created_at`},
	{"events", `id, issue_key, artifact_id::text, project_key, seq, type, actor::text, payload::text,
		notify, published_at, created_at, published_destinations::text`},
	{"embeddings", `kind, id, content_hash, embedded_hash, model, embedded_at, md5(embedding::text)`},
	{"search_term_stats", `project_key, lexeme, ndoc`},
	{"search_term_totals", `project_key, items`},
	{"search_items", `kind, id, project_key, issue_key, author::text, written_at, node_kind, node_id, name,
		md5(text), md5(search::text)`},
}

func assertSameChecksums(t *testing.T, first, second *store.Store) {
	t.Helper()
	firstSums, secondSums := readBothAtOnce(t, first, second, checksumsOf)
	for index, item := range checksums {
		firstSum, secondSum := firstSums[index], secondSums[index]
		if firstSum != secondSum {
			t.Errorf("%s: the two runs checksum differently (%s and %s)", item.table, firstSum, secondSum)
		}
		if firstSum == "empty" {
			t.Errorf("%s: both runs left the table empty, so its checksum proves nothing", item.table)
		}
	}
}

// checksumsOf is the checksum of each sample of checksums in database, in the order checksums
// lists them. The samples are read at once, readsAtOnce at a time, each written at its own index
// so the order is the list's whatever order the queries end in, and the first checksum to fail
// cancels the rest.
func checksumsOf(database *store.Store) ([]string, error) {
	sums := make([]string, len(checksums))
	summing, ctx := errgroup.WithContext(context.Background())
	summing.SetLimit(readsAtOnce)
	for index, item := range checksums {
		summing.Go(func() error {
			query := fmt.Sprintf(
				`select coalesce(md5(string_agg(row_text, '|' order by row_text)), 'empty')
				 from (select concat_ws(':', %s) as row_text from %s) sample`,
				item.columns, pgx.Identifier{item.table}.Sanitize())
			if err := database.Pool.QueryRow(ctx, query).Scan(&sums[index]); err != nil {
				return fmt.Errorf("checksum %s: %w", item.table, err)
			}
			return nil
		})
	}
	if err := summing.Wait(); err != nil {
		return nil, err
	}
	return sums, nil
}

// assertNoOwedWork holds the seeded database to the five counts settle.go's owedWorkCounts
// leaves at zero, the document_search fill record included, to the two counts of staleCounts
// (staleExcerptCounts, or staleExcerptCountsBeforeFreshness on a schema with no
// reference_excerpt_freshness), and to its count of the items owed a search table row
// (searchItemsOwed), since each test's database that calls it carries the search table's queue. A
// Dispatch server started on a database that answered anything else would rewrite every
// document's document_search row (queuing each document for the search table again), reindex the
// documents, rebuild the item blocks, count the tasks again, rewrite the excerpts or their
// documents' freshness and write the search table's rows, and a measurement taken across that
// churn would read two different data sets.
//
// Negative control: with writeDocument recording with recordExcerptsBeforeFreshness on a schema
// that carries reference_excerpt_freshness, the seed's own check of these counts (checkNoOwedWork)
// refuses the data set: every mention is stamped at its document's latest version, so none is
// owed again, and every document holding one is counted as holding no freshness row.
func assertNoOwedWork(t *testing.T, database *store.Store, staleCounts string) {
	t.Helper()
	var blocks, grammar, items, excerpts, docSearchFill, stale, staleDocuments, search int
	if err := database.Pool.QueryRow(context.Background(), owedWorkCounts).
		Scan(&blocks, &grammar, &items, &excerpts, &docSearchFill); err != nil {
		t.Fatalf("count the owed work: %v", err)
	}
	if err := database.Pool.QueryRow(context.Background(), staleCounts).Scan(&stale, &staleDocuments); err != nil {
		t.Fatalf("count the stale excerpts: %v", err)
	}
	if err := database.Pool.QueryRow(context.Background(), searchItemsOwed).Scan(&search); err != nil {
		t.Fatalf("count the items owed a search table row: %v", err)
	}
	for _, count := range []struct {
		label string
		value int
	}{
		{"documents owed a block index", blocks},
		{"bodies owed a grammar pass", grammar},
		{"items owed a block index", items},
		{"mentions owed an excerpt", excerpts},
		{"document_search fills not finished", docSearchFill},
		{"mentions whose excerpt is older than their document's latest version and would be owed again", stale},
		{"documents holding a mention whose excerpt freshness is behind their latest version", staleDocuments},
		{"items owed a search table row", search},
	} {
		if count.value != 0 {
			t.Errorf("%s: %d, want 0", count.label, count.value)
		}
	}
}

// assertSearchTableHoldsEveryItem holds search_items to one row of each item today's five keyword
// arms search, read from the live tables apart from the store's own read
// (searchtest.ExpectedItemsQuery), and to no other row: the seed drains the queue its writes filled
// with the server's own batch (settleSearchItems), so a server started on the seeded database
// writes no row of the table.
//
// Negative control: with settleSearchItems emptying the queue (`delete from search_items_queue`)
// rather than draining it with the server's batch, the table holds no row and every item is
// reported missing.
func assertSearchTableHoldsEveryItem(t *testing.T, database *store.Store) {
	t.Helper()
	var missing, extra, items int
	if err := database.Pool.QueryRow(context.Background(), `
		with expected as (select kind, id from (`+searchtest.ExpectedItemsQuery+`) e)
		select (select count(*) from (select kind, id from expected except select kind, id from search_items) m),
		       (select count(*) from (select kind, id from search_items except select kind, id from expected) x),
		       (select count(*) from expected)`).Scan(&missing, &extra, &items); err != nil {
		t.Fatalf("compare the search table with the searchable items: %v", err)
	}
	if items == 0 {
		t.Fatal("the seeded database holds no searchable item, so this check examined nothing")
	}
	if missing != 0 || extra != 0 {
		t.Errorf("of %d searchable items, %d have no search table row, and the table holds %d rows of no searchable item",
			items, missing, extra)
	}
}

// assertKeywordFillReadsTheLog holds the keyword fill the seed ran over its log (settleKeywordFill,
// the batches of the server's own fill, textversions.FillToHorizonUnpaced) to reading every event:
// its cursor stands at the newest event, which the fill reaches only past every event before it,
// since it stops at the first event whose payload its rules cannot read and the seed fails with its
// error. Every version it wrote is of an item the database holds, and no issue has two, since the
// seed writes each issue's title once: a version of an item no row holds, or a second of an issue,
// would be one the filler events started of nothing that happened to the item.
//
// Negative control: with the filler turns' types put back to `issue.created`, `issue.updated`,
// `comment.created`, `message.created` and `artifact.version.created`, every filler event carrying
// `{"seeded":true}`, the seed's keyword fill stops at event 1, whose payload has no title, and the
// seed fails at that step.
func assertKeywordFillReadsTheLog(t *testing.T, database *store.Store) {
	t.Helper()
	var newest int64
	if err := database.Pool.QueryRow(t.Context(), `select coalesce(max(id), 0) from events`).Scan(&newest); err != nil {
		t.Fatalf("read the newest event: %v", err)
	}
	if cursor := textversionstest.Cursor(t, database); newest == 0 || cursor != newest {
		t.Fatalf("the keyword fill's cursor stands at event %d, want the newest event %d", cursor, newest)
	}
	var versions, orphans, twice int
	if err := database.Pool.QueryRow(t.Context(), `
		select count(*),
		       count(*) filter (where not case v.kind
		         when 'issue' then exists (select 1 from issues i where i.key = v.id)
		         when 'comment' then exists (select 1 from comments c where c.id::text = v.id)
		         when 'message' then exists (select 1 from messages m where m.id::text = v.id and m.issue_key is not null)
		         when 'ask' then exists (select 1 from asks k where k.id::text = v.id)
		         else false end),
		       (select count(*) from (select v.id from search_text_versions v where v.kind = 'issue'
		                               group by v.id having count(*) > 1) i)
		  from search_text_versions v`).Scan(&versions, &orphans, &twice); err != nil {
		t.Fatalf("read the keyword versions: %v", err)
	}
	if versions == 0 {
		t.Fatal("the keyword fill wrote no version, so this check examined nothing")
	}
	if orphans != 0 || twice != 0 {
		t.Errorf("of the %d keyword versions, %d are of an item the database does not hold, and %d issues have more than one",
			versions, orphans, twice)
	}
	t.Logf("the keyword fill read all %d events and wrote %d versions", newest, versions)
}

// assertEventCountersMatch holds every event owner's last_seq to the highest seq it carries, and
// every project's next_number above its highest issue number. events/broker.go's Append inserts
// seq = last_seq + 1 under the unique (issue_key, seq), so an owner whose counter is behind fails
// the first write to it.
func assertEventCountersMatch(t *testing.T, database *store.Store) {
	t.Helper()
	rows, err := database.Pool.Query(context.Background(), `
		select 'issue ' || i.key || ' last_seq ' || i.last_seq || ' events ' || coalesce(e.top, 0)
		  from issues i left join (select issue_key, max(seq) as top from events where issue_key is not null group by issue_key) e
		    on e.issue_key = i.key
		 where i.last_seq is distinct from coalesce(e.top, 0)
		union all
		select 'artifact ' || a.id || ' last_seq ' || a.last_seq || ' events ' || coalesce(e.top, 0)
		  from artifacts a left join (select artifact_id, max(seq) as top from events where artifact_id is not null group by artifact_id) e
		    on e.artifact_id = a.id
		 where a.last_seq is distinct from coalesce(e.top, 0)
		union all
		select 'project ' || p.key || ' last_seq ' || p.last_seq || ' events ' || coalesce(e.top, 0)
		  from projects p left join (select project_key, max(seq) as top from events where project_key is not null group by project_key) e
		    on e.project_key = p.key
		 where p.last_seq is distinct from coalesce(e.top, 0)
		union all
		select 'project ' || p.key || ' next_number ' || p.next_number || ' highest issue ' || i.top
		  from projects p join (select project_key, max(number) as top from issues group by project_key) i
		    on i.project_key = p.key
		 where p.next_number <= i.top
	`)
	if err != nil {
		t.Fatalf("read the event counters: %v", err)
	}
	mismatched, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("read the event counters: %v", err)
	}
	if len(mismatched) > 0 {
		t.Errorf("%d owners whose counter does not match their events, the first few: %v",
			len(mismatched), mismatched[:min(5, len(mismatched))])
	}
}

// assertEveryAskHasItsOpeningEvent holds every seeded ask to the identity event a read of it
// resolves. Every read of an ask fails the whole request when the ask has none: GET
// /api/v1/asks/{id} resolves it in the ask's own row statement (events.AskOpenedEventIDSQL,
// through api's loadAsk), and GET /api/v1/issues/{key}/asks, GET /api/v1/artifacts/{id}/asks, the
// Inbox and the issue read's open_asks resolve it for all their asks in one statement of their
// batch (events.QueueOpenedEventIDs, through api's queueAskDetails), so an ask without one answers
// 500 on each of them. The check calls events.OpenedEventIDs, which runs the statement those
// batches queue and reads the event types events.AskOpenedEventIDSQL reads, rather than restating
// a query, so a change to which types establish an ask's identity is followed here.
func assertEveryAskHasItsOpeningEvent(t *testing.T, database *store.Store) {
	t.Helper()
	ctx := context.Background()
	rows, err := database.Pool.Query(ctx, `select id::text from asks order by id`)
	if err != nil {
		t.Fatalf("list the asks: %v", err)
	}
	askIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("list the asks: %v", err)
	}
	if len(askIDs) == 0 {
		t.Fatal("the seeded database holds no ask, so this check proves nothing")
	}
	openedEventIDs, err := events.OpenedEventIDs(ctx, database.Pool, askIDs)
	if err != nil {
		t.Fatalf("resolve the opening events: %v", err)
	}
	missing := []string{}
	for _, askID := range askIDs {
		if _, held := openedEventIDs[askID]; !held {
			missing = append(missing, askID)
		}
	}
	if len(missing) > 0 {
		t.Errorf("%d of %d asks have no opening event, the first few: %v",
			len(missing), len(askIDs), missing[:min(5, len(missing))])
	}
}

// assertAnswersReadFindsTheDeliveries holds the seed's deliveries to the agents' answers read
// (sessionanswers.List), over the window's start by its one rule (answerswindow.StartQuery).
// Each of the five types the read lists has a person's event delivered to a session; the read
// lists at least one item for each of the three sessions the report names, and the three
// together list every kind of item; and the old session holds at least OldDeliveries of those
// events before the window, which the read must not read. The report's subjects are logged, as
// the command prints them.
func assertAnswersReadFindsTheDeliveries(t *testing.T, database *store.Store, run *seedRun) {
	t.Helper()
	ctx := context.Background()
	rows, err := database.Pool.Query(ctx, `select e.type, count(*) from events e where `+answerswindow.DeliveredPersonEvent+` group by e.type`)
	if err != nil {
		t.Fatalf("count the deliveries by type: %v", err)
	}
	delivered := map[string]int{}
	for rows.Next() {
		var eventType string
		var count int
		if err := rows.Scan(&eventType, &count); err != nil {
			t.Fatalf("count the deliveries by type: %v", err)
		}
		delivered[eventType] = count
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("count the deliveries by type: %v", err)
	}
	t.Logf("person events delivered to a session, by type: %v", delivered)
	for _, eventType := range deliveryTypes {
		if delivered[eventType] == 0 {
			t.Errorf("no person's %s event names a session among its destinations", eventType)
		}
	}

	subjects, err := answerswindow.Read(ctx, database.Pool)
	if err != nil {
		t.Fatal(err)
	}
	if subjects.Since.IsZero() {
		t.Fatal("the answers window has no start: no event delivers a person's words to a session")
	}
	report := *run
	var printed bytes.Buffer
	report.out = &printed
	if err := report.reportSubjects(ctx); err != nil {
		t.Fatalf("print the subjects: %v", err)
	}
	t.Logf("the report's subjects:%s", printed.String())

	kinds := map[string]int{}
	for _, subject := range []struct {
		name    string
		subject answerswindow.Subject
	}{{"old", subjects.Old}, {"most", subjects.Most}, {"fewest", subjects.Fewest}} {
		if subject.subject.Session == "" {
			t.Errorf("the seed holds no %s session for the answers read", subject.name)
			continue
		}
		items, err := sessionanswers.List(ctx, database.Pool, subject.subject.Session, subjects.Since, false)
		if err != nil {
			t.Fatalf("list the answers of the %s session %s: %v", subject.name, subject.subject.Session, err)
		}
		listed := map[string]int{}
		for _, item := range items {
			listed[item.Kind]++
			kinds[item.Kind]++
		}
		t.Logf("the %s session %s: %d deliveries in the window, %d before it; the read lists %v",
			subject.name, subject.subject.Session, subject.subject.InWindow, subject.subject.BeforeWindow, listed)
		if len(items) == 0 {
			t.Errorf("the answers read lists nothing for the %s session %s since %s",
				subject.name, subject.subject.Session, subjects.Since.Format(time.RFC3339))
		}
	}
	for _, kind := range []string{model.SessionAnswerKindAnswer, model.SessionAnswerKindComment,
		model.SessionAnswerKindMessage, model.SessionAnswerKindDeclined} {
		if kinds[kind] == 0 {
			t.Errorf("the answers read lists no %s item for any of the three sessions", kind)
		}
	}

	if before := subjects.Old.BeforeWindow; before < run.sizes.OldDeliveries {
		t.Errorf("the old session %s holds %d deliveries before the window, want at least %d",
			subjects.Old.Session, before, run.sizes.OldDeliveries)
	}
}

// assertAnswersAndDeclinesNameTheirAsks holds every ask.answered and ask.resolved event to the
// ask it carries. Its payload decodes as its type's payload, with no field the type does not
// know: model.AskAnsweredEventPayload for an answer and model.AskEventPayload for a decline,
// whose resolution is of kind declined. It names an ask the database holds, whose row holds the
// answer or the resolution the event carries. And its id is above the id of the ask's identity
// event as events.OpenedEventIDs resolves it, the lowest id of the ask's events, so the ask's
// ask.opened stays that event: an event numbered below its ask.opened resolves to itself, and
// fails.
func assertAnswersAndDeclinesNameTheirAsks(t *testing.T, database *store.Store) {
	t.Helper()
	ctx := context.Background()
	type closing struct {
		id       int64
		kind     string
		payload  []byte
		askID    string
		askHeld  bool
		rowAgree bool
	}
	rows, err := database.Pool.Query(ctx, `
		select e.id, e.type, e.payload::text, coalesce(e.payload->>'id', ''),
		       a.id is not null,
		       coalesce(case e.type when 'ask.answered' then a.answer = e.payload->'answer'
		                            else a.resolution = e.payload->'resolution' end, false)
		from events e
		left join asks a on a.id::text = e.payload->>'id'
		where e.type in ('ask.answered', 'ask.resolved')
		order by e.id
	`)
	if err != nil {
		t.Fatalf("read the answers and declines: %v", err)
	}
	closings, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (closing, error) {
		var read closing
		var payload string
		err := row.Scan(&read.id, &read.kind, &payload, &read.askID, &read.askHeld, &read.rowAgree)
		read.payload = []byte(payload)
		return read, err
	})
	if err != nil {
		t.Fatalf("read the answers and declines: %v", err)
	}
	askIDs := make([]string, 0, len(closings))
	for _, read := range closings {
		askIDs = append(askIDs, read.askID)
	}
	openedEventIDs, err := events.OpenedEventIDs(ctx, database.Pool, askIDs)
	if err != nil {
		t.Fatalf("resolve the asks' identity events: %v", err)
	}
	written := map[string]int{}
	for _, read := range closings {
		written[read.kind]++
		decoder := json.NewDecoder(bytes.NewReader(read.payload))
		decoder.DisallowUnknownFields()
		var ask model.Ask
		if read.kind == "ask.answered" {
			var payload model.AskAnsweredEventPayload
			err = decoder.Decode(&payload)
			ask = payload.Ask
		} else {
			var payload model.AskEventPayload
			err = decoder.Decode(&payload)
			ask = payload.Ask
			if err == nil && (ask.Resolution == nil || ask.Resolution.Kind != model.AskResolutionDeclined) {
				t.Errorf("ask.resolved event %d carries resolution %+v, not a decline", read.id, ask.Resolution)
			}
		}
		opened, resolved := openedEventIDs[read.askID]
		switch {
		case err != nil:
			t.Errorf("%s event %d does not decode as its payload: %v\n%s", read.kind, read.id, err, read.payload)
		case ask.ID == "" || !read.askHeld:
			t.Errorf("%s event %d names ask %q, which the database does not hold", read.kind, read.id, ask.ID)
		case !read.rowAgree:
			t.Errorf("%s event %d carries an answer or a resolution that ask %s's row does not hold", read.kind, read.id, ask.ID)
		case !resolved || opened >= read.id:
			t.Errorf("%s event %d of ask %s is not after the ask's ask.opened event (%d)", read.kind, read.id, ask.ID, opened)
		}
	}
	for _, kind := range []string{"ask.answered", "ask.resolved"} {
		if written[kind] == 0 {
			t.Errorf("the seed wrote no %s event, so this check proves nothing of it", kind)
		}
	}
}

// assertIssueUpdatesEndInTheRow holds the seed's `issue.updated` events to what the backlog move
// read (api's backlogMoveLateral) finds of them and to their issues' rows. Each is a status move,
// whose payload names `status` alone in `changed`, which are the lateral's own conditions beside
// the status, or a re-rank, whose payload names `rank` alone; a move changes the status the update
// before it left (triage, where every issue is created, before the first) and keeps its rank, and a
// re-rank changes the rank and keeps the status. Every issue that stands in `backlog` or `icebox`
// has a status move, and its newest one, by seq, is into the status the issue stands in: so the
// event the lateral stops at is the issue's newest move, and at least one move into backlog or
// icebox is on an issue that stands elsewhere now. A re-rank comes only after the newest move of
// an issue that stands in backlog or icebox, and at least one such issue holds one, so a read
// through events_issue_state, which holds every `issue.updated`, walks entries above the move that
// events_backlog_moves does not hold. The newest update of every issue leaves it in the status and
// at the rank its row holds. Each payload decodes as the payload of the patch route's write
// (model.IssueEventPayload), with no field the type does not know, names its issue and its own seq
// as the issue's last_seq, and carries an empty `thread_logins` on a move and none on a re-rank,
// as that route writes them.
func assertIssueUpdatesEndInTheRow(t *testing.T, database *store.Store) {
	t.Helper()
	ctx := context.Background()
	type state struct {
		seq          int
		status, rank string
	}
	rows, err := database.Pool.Query(ctx, `select key, status, rank from issues`)
	if err != nil {
		t.Fatalf("read the issues: %v", err)
	}
	issues := map[string]state{}
	for rows.Next() {
		var key string
		var row state
		if err := rows.Scan(&key, &row.status, &row.rank); err != nil {
			t.Fatalf("read the issues: %v", err)
		}
		issues[key] = row
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the issues: %v", err)
	}

	// moved is each issue's newest status move, last its newest update and reranked how many
	// re-ranks it holds.
	moved, last, reranked := map[string]state{}, map[string]state{}, map[string]int{}
	var moves, reranks, backlogElsewhere int
	rows, err = database.Pool.Query(ctx, `
		select e.issue_key, e.seq, e.payload::text from events e
		where e.type = 'issue.updated'
		order by e.issue_key, e.seq
	`)
	if err != nil {
		t.Fatalf("read the issue updates: %v", err)
	}
	for rows.Next() {
		var key, raw string
		var seq int
		if err := rows.Scan(&key, &seq, &raw); err != nil {
			t.Fatalf("read the issue updates: %v", err)
		}
		decoder := json.NewDecoder(strings.NewReader(raw))
		decoder.DisallowUnknownFields()
		var payload model.IssueEventPayload
		if err := decoder.Decode(&payload); err != nil {
			t.Errorf("the update of %s at seq %d does not decode as the patch route's payload: %v\n%s", key, seq, err, raw)
			continue
		}
		if payload.Key != key || payload.LastSeq != seq {
			t.Errorf("the update of %s at seq %d names issue %s and last_seq %d", key, seq, payload.Key, payload.LastSeq)
		}
		before, updated := last[key]
		if !updated {
			before.status = model.IssueStatusTriage
		}
		now := state{seq: seq, status: payload.Status, rank: payload.Rank}
		switch {
		case slices.Equal(payload.Changed, []string{"status"}):
			moves++
			switch {
			case reranked[key] > 0:
				t.Errorf("the status move of %s at seq %d comes after a re-rank of it", key, seq)
			case now.status == before.status || updated && now.rank != before.rank:
				t.Errorf("the status move of %s at seq %d leaves it in %s at rank %q, after %s at rank %q",
					key, seq, now.status, now.rank, before.status, before.rank)
			case payload.ThreadLogins == nil || len(payload.ThreadLogins) != 0:
				t.Errorf("the status move of %s at seq %d carries thread_logins %#v, not []", key, seq, payload.ThreadLogins)
			}
			if slices.Contains(model.IssueStatusesParked, now.status) && !slices.Contains(model.IssueStatusesParked, issues[key].status) {
				backlogElsewhere++
			}
			moved[key] = now
		case slices.Equal(payload.Changed, []string{"rank"}):
			reranks++
			reranked[key]++
			switch {
			case !updated:
				t.Errorf("the re-rank of %s at seq %d comes before any status move of it", key, seq)
			case now.rank == before.rank || now.status != before.status:
				t.Errorf("the re-rank of %s at seq %d leaves it in %s at rank %q, after %s at rank %q",
					key, seq, now.status, now.rank, before.status, before.rank)
			case payload.ThreadLogins != nil:
				t.Errorf("the re-rank of %s at seq %d carries thread_logins %#v, which a write of the rank alone does not", key, seq, payload.ThreadLogins)
			}
		default:
			t.Errorf("the update of %s at seq %d names %v in changed, not the status alone or the rank alone", key, seq, payload.Changed)
		}
		last[key] = now
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the issue updates: %v", err)
	}

	var inBacklog, rerankedInBacklog int
	for key, issue := range issues {
		if newest, updated := last[key]; updated && (newest.status != issue.status || newest.rank != issue.rank) {
			t.Errorf("%s stands in %s at rank %q, and its newest update, at seq %d, leaves it in %s at rank %q",
				key, issue.status, issue.rank, newest.seq, newest.status, newest.rank)
		}
		if !slices.Contains(model.IssueStatusesParked, issue.status) {
			if reranked[key] > 0 {
				t.Errorf("%s stands in %s and holds %d re-ranks, which only an issue in backlog or icebox takes", key, issue.status, reranked[key])
			}
			continue
		}
		inBacklog++
		switch move, hasMove := moved[key]; {
		case !hasMove:
			t.Errorf("%s stands in %s and has no status move", key, issue.status)
		case move.status != issue.status:
			t.Errorf("%s stands in %s, and its newest status move, at seq %d, is into %s", key, issue.status, move.seq, move.status)
		case reranked[key] > 0:
			rerankedInBacklog++
		}
	}
	t.Logf("%d status moves, %d of them into backlog or icebox on an issue that stands elsewhere; %d issues in backlog or icebox, %d of them with re-ranks after their newest move, %d re-ranks",
		moves, backlogElsewhere, inBacklog, rerankedInBacklog, reranks)
	if inBacklog == 0 {
		t.Fatal("no seeded issue stands in backlog or icebox, so this check proves nothing")
	}
	if rerankedInBacklog == 0 {
		t.Error("no issue in backlog or icebox holds a re-rank after its newest status move, so events_issue_state holds no entry above a move that events_backlog_moves does not")
	}
	if backlogElsewhere == 0 {
		t.Error("no move into backlog or icebox is on an issue that stands elsewhere now")
	}
}

// assertStoreCensusAgrees runs `census --store` over the seeded database as the subcommand runs
// it (graphcensus.StoreCensus, on a connection of its own) and holds it to zero differences over
// a census that read comment rows. The census holds each comment row to the authored_by tuple
// graphstore.AuthorOf reads off the row's author, so a comment the seed wrote with an author and
// no authored_by is one difference of the comment kind, which the printed report names.
//
// Each comment is then read through the store's own current read (graphstore.CurrentOut): one
// that names an author holds exactly one current authored_by, ending at the node AuthorOf names,
// and that node is live and states its two base attributes. A comment that names nobody holds
// none.
//
// The seed states its author through its batch write and not through graphstore.QueueAuthored,
// so QueueAuthored is run again over one seeded comment, as a batch of its own in a transaction
// rolled back, and held to adding nothing but that comment's authored_by: no node, since the
// seed already made the author's, and no alias the seed left out.
func assertStoreCensusAgrees(t *testing.T, database *store.Store) {
	t.Helper()
	ctx := context.Background()
	report, err := graphcensus.StoreCensus(ctx, databaseURLOf(t, database), false, docs.ReturnDeclined)
	if err != nil {
		t.Fatalf("take the store census: %v", err)
	}
	var printed strings.Builder
	report.Write(&printed)
	// The seed routes no issue to a role, so the census as a whole refuses on the kinds it
	// checked no row of (graphcensus.StoreReport.Refused); what this holds it to is the comment
	// kind, which must have checked rows and read no difference in either direction.
	var commentKind graphcensus.KindReport
	for _, kind := range report.Kinds {
		if kind.Kind == graphstore.KindComment {
			commentKind = kind
		}
	}
	if commentKind.Rows == 0 {
		t.Fatalf("the store census read no comment row, so it proves nothing about them:\n%s", printed.String())
	}
	if report.Differences() != 0 || commentKind.RowDifferences != 0 || commentKind.NodeDifferences != 0 {
		t.Errorf("the store census reads %d difference(s) over the seeded database, %d and %d of them of comments:\n%s",
			report.Differences(), commentKind.RowDifferences, commentKind.NodeDifferences, printed.String())
	}

	type commentAuthor struct {
		id        string
		author    model.Actor
		createdAt time.Time
	}
	rows, err := database.Pool.Query(ctx, `select id::text, author, created_at from comments order by id`)
	if err != nil {
		t.Fatalf("list the comments: %v", err)
	}
	comments, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (commentAuthor, error) {
		var comment commentAuthor
		err := row.Scan(&comment.id, &comment.author, &comment.createdAt)
		return comment, err
	})
	if err != nil {
		t.Fatalf("list the comments: %v", err)
	}
	var sample commentAuthor
	authored := 0
	authors := map[[2]string]struct{}{}
	wrong := []string{}
	for _, comment := range comments {
		held, err := graphstore.CurrentOut(ctx, database.Pool, graphstore.KindComment, comment.id,
			[]string{graphstore.TupleAuthoredBy})
		if err != nil {
			t.Fatalf("read who wrote comment %s: %v", comment.id, err)
		}
		kind, id, ok := graphstore.AuthorOf(comment.author)
		if !ok {
			if len(held) != 0 {
				wrong = append(wrong, fmt.Sprintf("%s names nobody and holds %d authored_by", comment.id, len(held)))
			}
			continue
		}
		if authored == 0 {
			sample = comment
		}
		authored++
		if len(held) != 1 || held[0].ToKind != kind || held[0].ToID != id {
			wrong = append(wrong, fmt.Sprintf("%s holds %d current authored_by, want one to %s:%s",
				comment.id, len(held), kind, id))
			continue
		}
		authors[[2]string{kind, id}] = struct{}{}
	}
	if authored == 0 {
		t.Fatalf("none of the %d seeded comments names an author, so this check proves nothing", len(comments))
	}
	if len(wrong) > 0 {
		t.Errorf("%d of %d seeded comments do not hold their author, the first few: %v",
			len(wrong), len(comments), wrong[:min(5, len(wrong))])
	}
	for author := range authors {
		node, found, err := graphstore.ReadNode(ctx, database.Pool, author[0], author[1])
		if err != nil {
			t.Fatalf("read the node of %s:%s: %v", author[0], author[1], err)
		}
		if !found || node.State != graphstore.StateLive {
			t.Errorf("the authored_by tuples end at %s:%s, which the store holds as %+v (found %t), not live",
				author[0], author[1], node, found)
		}
		for attribute, want := range map[string]string{
			"visibility": graphstore.VisibilityProject, "state": graphstore.StateLive,
		} {
			value, held, err := graphstore.CurrentValue(ctx, database.Pool, author[0], author[1], attribute)
			if err != nil {
				t.Fatalf("read the %s of %s:%s: %v", attribute, author[0], author[1], err)
			}
			if !held || value != want {
				t.Errorf("%s:%s states %s %q (held %t), want %q", author[0], author[1], attribute, value, held, want)
			}
		}
	}

	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("open the transaction QueueAuthored runs in: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var lastSeq, nodesBefore, nodesAfter int64
	if err := tx.QueryRow(ctx, `select coalesce(max(seq), 0), (select count(*) from graph_nodes) from graph_tuples`).
		Scan(&lastSeq, &nodesBefore); err != nil {
		t.Fatalf("read the store before QueueAuthored: %v", err)
	}
	if err := store.RunWrite(ctx, tx, func(b *store.WriteBatch) error {
		return graphstore.QueueAuthored(b, graphstore.KindComment, sample.id, sample.author, sample.createdAt,
			graphstore.NoEvent)
	}); err != nil {
		t.Fatalf("state the author of comment %s through QueueAuthored: %v", sample.id, err)
	}
	if err := tx.QueryRow(ctx, `select count(*) from graph_nodes`).Scan(&nodesAfter); err != nil {
		t.Fatalf("count the nodes after QueueAuthored: %v", err)
	}
	rows, err = tx.Query(ctx, `
		select from_kind || ':' || from_id || ' ' || kind || ' ' || to_kind || ':' || to_id
		from graph_tuples where seq > $1 order by seq`, lastSeq)
	if err != nil {
		t.Fatalf("read what QueueAuthored appended: %v", err)
	}
	appended, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("read what QueueAuthored appended: %v", err)
	}
	kind, id, _ := graphstore.AuthorOf(sample.author)
	want := []string{graphstore.KindComment + ":" + sample.id + " " + graphstore.TupleAuthoredBy + " " + kind + ":" + id}
	if nodesAfter != nodesBefore || !slices.Equal(appended, want) {
		t.Errorf("QueueAuthored over comment %s made %d node(s) and appended %v, want no node and %v: the seed"+
			" states less of its author than QueueAuthored does", sample.id, nodesAfter-nodesBefore, appended, want)
	}
}

// graphArmCount guards that the census reads every arm. It is the arm list of
// 20261109215947_graph_edges_tuples: the 27 arms 20261105014808 restated it with, the comment
// answers arm among them, and the one arm over the store's current tuples that migration adds.
// 20261126050007_graph_edges_store_class_last, the last migration to restate graph_edges, keeps
// that list, with 20261125163553's tests on the asks and ask_followers arms, 20261120122700's
// filter of the tuple arm and 20261126050002's class `store` in it, and adds 20261126050002's arm
// over the relations out of a finding of a lens: 29 arms. Each of the seven arms over a kind the
// store now writes - a comment's and an ask's anchored_to and owned_by, an ask follower's
// followed_by, a block's reference and a document block's part_of - answers only the rows of its
// table that name no node, and the seed names the node of every row it writes, so those seven
// answer nothing here (armGatedPerRow).
const graphArmCount = 29

var (
	armKindLiteral   = regexp.MustCompile(`'([a-z_]+)'::text AS kind`)
	armToKindLiteral = regexp.MustCompile(`'([a-z_]+)'::text AS to_kind`)
)

// armGatedPerRow matches one of the seven arms over a kind the node and tuple store writes: the
// test that keeps it to the rows of its own table that name no node.
var armGatedPerRow = regexp.MustCompile(`node_kind IS NULL`)

// armOfAFinding matches the arm that answers the relations out of a finding of a lens, which it
// names by the literal from_kind lens_block. The seed writes no lens and so no finding, the work
// of a person or an agent reasoning about an issue, so that arm holds no row here.
var armOfAFinding = regexp.MustCompile(`'lens_block'::text AS from_kind`)

// assertEveryGraphArmHoldsRows runs each arm of graph_edges as its own query and holds it to at
// least one row, and holds each (kind, to_kind) pair the view's literals define to a non-zero
// count in the view itself. The arms come from pg_get_viewdef, the view's own text, not from a
// list in this test and not from the seed's fixture: an arm a later migration adds is covered the
// day it lands. An arm the store answers for may hold no row of its own, since
// every row the seed writes names its node; its pair is still held to a count in the view,
// which is where the store's arm answers those rows.
func assertEveryGraphArmHoldsRows(t *testing.T, database *store.Store) {
	t.Helper()
	ctx := context.Background()
	arms := graphEdgeArms(t, database)
	if len(arms) != graphArmCount {
		t.Fatalf("graph_edges has %d arms, not the %d 20261126050007, the last migration to restate it, states; read the view and update the test",
			len(arms), graphArmCount)
	}
	pairs := map[[2]string]bool{}
	for index, arm := range arms {
		rows := armRows(t, database, index, arm)
		switch {
		case rows > 0:
		case armGatedPerRow.MatchString(arm):
			t.Logf("arm %d of graph_edges answers no row: it answers the rows of its table that name no node, and every row the seed writes names one, so the store's own arm answers them:\n%s",
				index+1, arm)
		case armOfAFinding.MatchString(arm):
			t.Logf("arm %d of graph_edges answers no row: it answers the relations out of a finding of a lens, and the seed writes no lens:\n%s",
				index+1, arm)
		default:
			t.Errorf("arm %d of graph_edges holds no row:\n%s", index+1, arm)
		}
		if kind, toKind, ok := armPair(arm); ok {
			pairs[[2]string{kind, toKind}] = true
		}
	}
	if len(pairs) == 0 {
		t.Fatal("no arm of graph_edges names its kind and its target kind as literals")
	}
	rows, err := database.Pool.Query(ctx, `
		select kind, to_kind, count(*) from graph_edges group by 1, 2
	`)
	if err != nil {
		t.Fatalf("group the graph edges: %v", err)
	}
	counted := map[[2]string]int{}
	for rows.Next() {
		var kind, toKind string
		var count int
		if err := rows.Scan(&kind, &toKind, &count); err != nil {
			t.Fatalf("group the graph edges: %v", err)
		}
		counted[[2]string{kind, toKind}] = count
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("group the graph edges: %v", err)
	}
	for pair := range pairs {
		if counted[pair] == 0 {
			t.Errorf("graph_edges holds no %s edge to a %s", pair[0], pair[1])
		}
	}
	// Every node kind the backlink count resolves must be the target of a mention as well, which
	// the pairs above do not cover: the mention arms take their kind from a column.
	for _, kind := range []string{"issue", "artifact", "ask", "comment", "message", "component",
		"session", "block", "ask_block", "comment_block", "message_block"} {
		if counted[[2]string{"mentions", kind}] == 0 {
			t.Errorf("no mention names a %s, so the backlink count of that kind reads nothing", kind)
		}
	}
}

// assertRareWordFindsItsDocuments is the draft's A3, run as SQL rather than through a server: a
// search for the printed rare word finds exactly the documents whose latest version matches
// plainto_tsquery for it, and no older version brings one in.
func assertRareWordFindsItsDocuments(t *testing.T, database *store.Store, run *seedRun) {
	t.Helper()
	word := run.subject.RareWord
	if word == "" {
		t.Fatal("the run printed no rare word")
	}
	if run.subject.RareHits == 0 || run.subject.RareHits >= 100 {
		t.Fatalf("the rare word %q is in %d documents, which is not fewer than search's per-arm limit and more than none",
			word, run.subject.RareHits)
	}
	found := documentsMatching(t, database, `
		select a.id::text from artifacts a
		  join lateral (select v.search from artifact_versions v where v.artifact_id = a.id order by v.number desc limit 1) v on true
		 where a.kind = 'doc' and v.search @@ plainto_tsquery('english', $1)
		 order by 1`, word)
	expected := documentsMatching(t, database, `
		select artifact_id::text from (
			select distinct on (artifact_id) artifact_id, search
			  from artifact_versions order by artifact_id, number desc) latest
		 where search @@ plainto_tsquery('english', $1)
		 order by 1`, word)
	if !slices.Equal(found, expected) {
		t.Errorf("the rare word %q finds %d documents through the search leg and %d through the latest versions",
			word, len(found), len(expected))
	}
	if len(found) != run.subject.RareHits {
		t.Errorf("the command printed %d documents for %q and the database holds %d",
			run.subject.RareHits, word, len(found))
	}
}

func documentsMatching(t *testing.T, database *store.Store, query, word string) []string {
	t.Helper()
	rows, err := database.Pool.Query(context.Background(), query, word)
	if err != nil {
		t.Fatalf("find the documents holding %q: %v", word, err)
	}
	found, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("find the documents holding %q: %v", word, err)
	}
	return found
}

package legionfacts

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/legion"
	"github.com/sjawhar/envoy/internal/dispatch/legion/metrics"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// Lease names the lease every pass takes (duty.Exclusive with no period, which is mutual
// exclusion and nothing else). Two processes are woken by one commit, and a pass reads its
// cursors, computes the rows and then writes both in one transaction, so two passes at once
// would compute the same projects twice and the second would write what the first already
// wrote. The lease is what keeps the read and the write one step.
const Lease = "legion-facts"

// Freshness is how far behind the event that changed it a stored row may stand: the requirement
// of dispatch://INFRA-5577 (R2). An open issue's hours grow with the clock while no input moves,
// and no pass recomputes them for that: the row holds its facts closed at the newest input they
// read and how fast each grows after it, and a reader closes each at its own clock (Row.At). A
// row is therefore never behind the clock, and only an input can leave it behind.
const Freshness = time.Minute

// PassRetry is how long a process that found the lease held waits, plus up to a tenth again,
// before it tries once more (duty.WokenLoop.Retry), since the other process's pass may have read
// before the change that woke this one, and how far on a pass that failed, whose cursors stand
// where they were, asks for the next (runPass). It is also the longest a pass that ended holding
// an input back (pass) waits for the next: an event above its safe horizon
// (events.Horizon.HeldBack), since the end of the write that holds the event wakes nothing, or an
// observation its last page held, newer than that page's moment (readObservationPage), which no
// later commit need wake. Such a pass asks for the next horizonRetry on, doubling with each such
// pass in a row up to PassRetry (duty.Backoff). None of these is a timer that rewrites a row: the
// pass it asks for reads what the last one could not, and one that finds nothing new computes
// nothing and writes no facts row; it stamps its cursors alone (advanceCursors), which is what
// CursorAge reads. Every other pass answers the zero time, and the loop waits for a wake.
//
// Nothing holds one pass back from the next (the loop's MinGap is zero): at most one pass runs
// and at most one is owed, so a change that commits while a pass runs earns the one pass after it,
// which starts as soon as the running one ends, and any number of changes during a pass earn that
// one pass. A row therefore stands behind the event that moved it by the pass running when the
// event commits, one lease retry and its own pass at most, from the moment the safe horizon can
// pass that event: the running pass, 11 s and the pass, against the minute Freshness allows. A
// held-back event waits past the end of the write that held it for the retry the loop then
// stands at, horizonRetry after a brief hold and PassRetry at most. A transaction left open on the
// Postgres instance holds the horizon, and so the event, back for as long as it stands, as it
// holds every reader of the horizon (events.Horizon), and the pass that meets it waits for
// nothing. Measured against the pod's test Postgres by TestAPassHoldsTheFreshnessRequirement
// (`go test -count=1 -v -run '^TestAPassHoldsTheFreshnessRequirement$'
// ./internal/dispatch/legionfacts/` from packages/envoy), over two runs on 2026-11-27 in a pod of
// 2 CPUs shared with other work: one pass that reads one event on one issue, timed alone with the
// horizon awaited before its timer starts, takes 66 ms to 72 ms over the 252 issues of the facts'
// own rig, 210 of them with Legion phase work, and 77 ms to 106 ms over four times that
// population; one whole read of the project (ComputeProject and WriteProject), the pass a new
// build makes once, takes 278 ms to 288 ms and 888 ms to 968 ms. The read of the rows another
// build wrote, which every first page of the recorded build makes (otherBuildsRows), takes
// 0.6 ms finding none over the rig and 1.1 ms to 1.2 ms over four times it, and 1.3 ms and
// 4.1 ms to 4.2 ms finding every row of the project written by another build.
//
// Every pass that computes a project narrowly also reads the project's tree links
// (metrics.TreeLinks). That read takes about 4.5 ms over the rig's 252 issues and 2,142
// observations, best of five against the pod's test Postgres.
//
// A page that reads a `tree` observation marks that issue moved, as it marks an issue whose
// parent link moved (touch), so it makes the two reads of leftTrees over that issue's project:
// the rows of issue_facts of the moved issue and of the issues below it, for their stored roots,
// and the rows of that project held under those roots. Over the rig's eight-tree history, where
// the moved issue has no issue below it, the second read answers five rows, which is a root and
// the four issues of its tree that carry Legion phase work, and the set the pass states is six
// keys where it would be two without them: the issue, the root it joined, and those five. A
// `tree` observation is written only where the tree the daemon reports differs from the newest
// one recorded (legion.RecordObservations), so a daemon that goes on reporting one tree costs a
// pass nothing.
//
// Every pass also states the issues below each key it computes, because an input that names one
// issue can move where every issue under that issue stands (rowsTouchedBy). Over the rig's 252
// issues one event of a worker session states 2.8 keys on average and 6 at most, where the keys
// and the issues above them alone are 1.8 and 2. The issues below cost no read of their own:
// metrics.ReadIssues reads the whole tree of every key it is given (treeScopeKeys), so an issue
// below a key is read whether or not the set names it. upsert writes a row only where a value of
// that row moved. A row the issues below added and the computation left where it stood is
// therefore written by nothing.
const PassRetry = 10 * time.Second

// horizonRetry is how far on a pass whose safe horizon held an event back asks for the next, the
// first time in a row: each such pass after it doubles the wait, up to PassRetry.
const horizonRetry = 250 * time.Millisecond

// feedPage is the most rows one transaction reads of each feed. A pass whose page was full reads
// the next one at once, in a transaction of its own, so a backlog is worked through in bounded
// steps that each commit their progress.
const feedPage = 1000

// The cursors, one row of issue_facts_cursor each, named for the feed it is read by (feedCursors).
// The events cursor holds the id of the last event a committed page read, stamped with the moment
// its pass ran (pass). The observations feed has two (observationCursor): the observations cursor
// holds the id at or below which a committed page read every observation, stamped with the moment
// the last page of the last pass that ended holding none read the observations at, and the cursor
// of the observations read ahead holds the last id a committed page read, past a row it held, with
// the moment that page read them at (its at), stamped with that same moment. The change cursor is
// a delivery.ChangeCursor, stamped with when a page last read the change log to its end. One more
// row stands in no feed: the roll row holds no position, and its at is the moment the last page
// that found two stamped builds serving at once computed at (legionProjects), null where no page
// has, stamped with the moment its pass ran. It is a row of this table rather than a process's own
// memory because the registry keeps no row of a process that has stopped, and every process of
// the build, one that starts after the other build's last process stopped among them, judges its
// records against that moment.
const (
	eventsCursor            = "events"
	observationsCursor      = "legion_observations"
	observationsAheadCursor = "legion_observations_ahead"
	changesCursor           = "delivery_changes"
	rollCursor              = "stamped_builds_roll"
)

// cursorRows is the four cursors and the roll row in one list, which is how a pass reads them
// (readCursors) and the order it writes them in (advanceCursors).
var cursorRows = []string{eventsCursor, observationsCursor, observationsAheadCursor, changesCursor, rollCursor}

// Deps is what Run needs of the server.
type Deps struct {
	// Pool is the database the facts are computed from and written to.
	Pool *store.Pool
	// Horizon is the process's one events.Horizon, the Horizon the live event feed reads
	// through: the events feed is paged by a global id, so it must stop at a safe horizon.
	Horizon *events.Horizon
	// Build names the build this process is, which the loop records against each project it
	// reads whole, compares on every pass after that (legionProjects), and stamps on every row
	// it writes (ProjectWrite.Build). The server gives it the commit the image build stamped
	// into the binary, and a build no release stamped gives it a string of that one process
	// (cmd/dispatch's processBuild). The empty string is no build: the loop refuses it where it
	// starts (run), because a pass that carried it would record "no build" against every
	// project it read whole, and the next process to carry it - another binary, holding another
	// phase-work rule - would compare equal to that record and read none of the projects R27
	// says to read whole.
	Build string
	// Leases is the pool a pass takes its lease connection from (duty.Exclusive).
	Leases duty.Leases
	// Events is signalled when an event commits, whichever process wrote it: in the server the
	// pglisten.Hub wake on api.EventsChannel.
	Events <-chan struct{}
	// Observations is signalled when the Legion state intake has recorded a daemon's state, a
	// batch of its state events or a whole read, and when a Legion setting is written: the hub's
	// wake on legion.StateChannel.
	Observations <-chan struct{}
	// Deliveries is signalled when a delivery fact changed: the hub's wake on
	// delivery.ChangesChannel. A facts write of either process notifies it once its changes
	// are drained, which is how the build a project's record names hears of a row the other
	// build of a roll wrote (otherBuildsRows).
	Deliveries <-chan struct{}
	// Workflow is the workflow feed: the issues whose plans or runs a write signalled on
	// workflowstore.PlansChannel or workflowstore.RunsChannel, and the compare of every stored
	// row's plan_tuples and run_tuples that the consumer's start and each connection of the
	// listener owe (WorkflowSignals). The server gives it ListenForWorkflow of its listener hub;
	// nil is no workflow feed, which a rig that calls a pass itself runs with.
	Workflow *WorkflowSignals
}

// schedule is what a test replaces of the loop: page is the most rows a page reads of each feed
// (feedPage); now is the consumer's clock; and started is when this process started, which a
// record another build wrote is judged against (legionProjects). run sets started from now where
// the schedule leaves it zero. The loop reads now for three moments: the moment a pass runs at,
// read once after its safe horizon, which the events cursor's and the roll row's stamps carry
// (pass); the moment each page computes at, read right before the page reads its page of the
// observations, which a row's updated_at, the observations cursors' stamps and the record of a
// whole read carry (readPages); and checked, which each page reads before it reads its feeds,
// and judges and stamps its change cursor by (readPages).
type schedule struct {
	page    int
	now     func() time.Time
	started time.Time
}

// serverSchedule is the schedule the server runs the loop under.
var serverSchedule = schedule{
	page: feedPage,
	now:  func() time.Time { return time.Now().UTC() },
}

// process is the process a pass runs in, as a project's record of its whole read is judged
// against it (legionProjects) and written by it (markComputedWhole): the build it runs under
// (Deps.Build) and when it started (schedule.started).
type process struct {
	build   string
	started time.Time
}

// Run keeps every project's stored Legion facts within a minute of their inputs. It stops when
// ctx is done.
//
// It is a woken loop (duty.RunWoken) under one lease (Lease): one pass at start, a pass on each
// of the four wakes, which starts as soon as the pass running when it came ends (PassRetry), a
// pass PassRetry after one that failed, a pass soon after one whose safe horizon held an event
// back, and no timer that rewrites a row. A pass recomputes an issue and upserts its row when
// that issue's inputs move, and at no other time. An open issue's hours grow with the clock while
// no input moves, and that is no input: the row holds the issue's facts closed at the newest
// input they read and how fast each grows after it (metrics.ProjectFactsClosed), so a
// recomputation whose inputs did not move answers the row the table holds and writes nothing,
// and a reader gives each fact at its own clock (Row.At).
//
// Five inputs move a stored row. A pass reads the first three each from a cursor of its own:
//  1. The issue's events, woken by Deps.Events. Every event of an issue can move that issue's
//     facts - a status mark, a role event, an ask turn, a handoff.recorded, and the session
//     title an event's actor carries, which decides whether the issue carries Legion phase work
//     at all - so the pass takes the page's issues and recomputes them (readEventPage).
//  2. The daemon's observations, woken by Deps.Observations: the phase, the slot and the wait
//     the Legion state intake recorded of an issue, and the project's admission block, which
//     every open row's waiting reason reads, so a move of the block recomputes those rows
//     (readObservationPage).
//  3. A pull request's merge time, woken by Deps.Deliveries: of the issue that holds the pull
//     request now, and of the issue a move of it left with a merge no pull request backs
//     (readChangePage).
//  4. The issue's plans, woken by Deps.Workflow, which holds no cursor: a plan write appends no
//     event and signals its issue on workflowstore.PlansChannel, and the first page of the next
//     pass computes each signalled issue, and, at the consumer's start and after each connection
//     of its listener, each issue whose stored plan_tuples differs from the count of its plans'
//     tuples now (WorkflowSignals, workflowIssues).
//  5. The issue's runs of the steps of the roles the deployment defines, woken by Deps.Workflow
//     as its plans are: a run write appends no event and signals its issue on
//     workflowstore.RunsChannel, and a pass computes each signalled issue, and each whose stored
//     run_tuples differs from the count of its runs' tuples now, as it computes a plan's issue.
//
// Two reads answer what no feed carries, both on the first page of a pass (unfed, passPage).
// A project the running build has not read whole is read whole (legionProjects, R27): the rule
// that decides which issues carry Legion phase work lives in the build, so a release can give an
// issue work or take it away with no event, and the whole read is what writes the one row and
// deletes the other (deleteStaleProjectRows). So is each project once the last process of another
// stamped build that served beside this build has stopped (legionProjects): the previous release's
// intake takes no observations' lock, and an observation it wrote below the observations cursor
// is one no feed names. And the build a project's record names reads the rows and the filings
// another build of a roll wrote and computes them again (otherBuildsRows, otherBuildsFilings),
// which is how the running build learns the roll has ended with no timer: once the older process
// has stopped no row or filing is left that it wrote.
//
// The same passes keep each project's filings (issue_filings): an `issue.created` event a Legion
// session wrote is a new filing of that session's project, a session that writes under a title
// naming another issue moves every filing it made to the project and the filer that title names
// (readEventPage, sessionFilings), and a stored filing is computed again whenever the pass
// computes its filed issue or its filer's issue (filingsToCompute), so its class, its filer's
// phase and its root move with the inputs the rows move with.
//
// A pass that fails logs and leaves its cursors where they were, and asks for a pass PassRetry
// later, which reads the same rows again unless a wake's pass has read them first (runPass).
// Every pass is safe to run twice: a row whose values did not move is not rewritten (upsert), and
// a cursor moves only in the transaction that wrote the rows it covers (passPage).
func Run(ctx context.Context, deps Deps) {
	run(ctx, deps, serverSchedule)
}

func run(ctx context.Context, deps Deps, sched schedule) {
	// The build is what every pass compares and records. A loop with no build records "no
	// build" against each project it reads whole, and the next process that also carries none
	// finds its own record and reads none of those projects whole, although another binary holds
	// another phase-work rule. It is a caller's mistake and never a deployment's:
	// cmd/dispatch's processBuild answers a commit or a string of its own process, and neither is
	// empty. Refusing it here keeps a rig from passing it as well.
	if deps.Build == "" {
		panic("legionfacts: Deps.Build is empty, and the loop needs the build this process is")
	}
	if sched.started.IsZero() {
		sched.started = sched.now()
	}
	ctx = store.WithTransactionTracking(ctx)
	held := &duty.Backoff{First: horizonRetry, Max: PassRetry}
	// The loop's timer and each due time a pass answers read one clock (duty.WokenLoop.Clock), so
	// a retry the pass asks for falls where the loop's timer waits for it.
	loopClock := clock.Real()
	duty.RunWoken(ctx, duty.WokenLoop{
		Lease:  Lease,
		Leases: deps.Leases,
		Wake:   duty.MergeWakes(ctx, deps.Events, deps.Observations, deps.Deliveries, deps.Workflow.wakes()),
		Retry:  PassRetry,
		Clock:  loopClock,
		Pass:   func(ctx context.Context) time.Time { return runPass(ctx, deps, sched, held, loopClock) },
	})
}

// runPass is one pass as the loop runs it (pass), and the due time it answers the loop, on c, the
// clock the loop's timer runs on (duty.WokenLoop.Clock), rather than sched's, which a test stands
// still: PassRetry on for a pass that failed, as the suggestion outcomes retry theirs, held's next
// wait on for a pass that ended holding an input back (PassRetry), and the zero time for every
// other pass, which begins held's waits again. A failed pass left its cursors where they were, so
// the event whose wake started it is still unread, and with no retry it would wait for an
// unrelated wake. A pass whose context ended answers the zero time: the loop is stopping.
func runPass(ctx context.Context, deps Deps, sched schedule, held *duty.Backoff, c clock.Clock) time.Time {
	changed, heldBack, err := pass(ctx, deps, sched)
	if ctx.Err() != nil {
		return time.Time{}
	}
	if len(changed) > 0 {
		slog.Debug("dispatch: Legion facts written", "rows", len(changed))
	}
	if err != nil {
		slog.Warn("dispatch: the Legion facts pass failed", "error", err)
		return c.Now().Add(PassRetry)
	}
	if heldBack {
		return c.Now().Add(held.Next())
	}
	held.Reset()
	return time.Time{}
}

// pass is one pass of the loop: it reads page after page of the three feeds until one comes back
// short, each page computed and written in a transaction of its own, and answers the keys whose
// stored rows it changed and whether it ended holding an input back: an event above its safe
// horizon, an observation its last page held, newer than that page's moment, or the logs reset
// under a page that had read them, whose write wrote nothing and ended the pass, so that page is
// its last (writePass). Each page computes its rows as of a moment of its own, read right before
// it reads its page of the observations, and judges and stamps its change cursor by another
// reading of the clock (readPages). The first page carries the work no feed announces (passPage),
// and so does a later page where the page before it met a lost change cursor it held (readPages),
// so the pass answers the loss itself rather than leave it to a pass no wake may start.
//
// The events feed is read up to the safe horizon the pass reads once (safeHorizon,
// events.Horizon.SafeOrAwait, the reading the suggestion outcomes take): one observation, which
// waits on no open transaction, and an Await only while the horizon has proven nothing yet, a
// process's first pass. The lease is held for the pass, so a pass that waited out every
// transaction open on the instance would hold every facts update, and the other process's, behind
// the longest of them. A pass that leaves an event above what it read (events.Horizon.HeldBack),
// the event whose commit woke it among them, says so, and the loop asks for another soon, which
// reads it once the horizon has passed it (runPass). The pass's moment, ran, is read after the
// horizon and stamps the events cursor and the roll row (advanceCursors).
//
// Each page reads a moment of its own right before it reads its page of the observations
// (readPages): its rows are computed as of that moment, and its page of the observations holds
// every observation newer than it, which names no issue (readObservationPage). The moment is read
// after the horizon and after the page's events, so no event the page reads, each at or below a
// horizon read before it, and no observation the page names an issue for is newer than the moment
// its rows are of. The observations feed has no horizon, so a page can hold an observation, one
// committed after the page read its moment or one a daemon whose clock leads Dispatch's stamped
// ahead, and it reads the rows of every project past that observation (readObservationPage). A
// pass whose last page held one says it held an input back as well, and one whose earlier page
// alone held one does not: each page after one that held a row reads that row again, and the first
// whose moment has passed it names it (readObservationPage), so a row an earlier page held and a
// later page read is no hold of the pass, and the last page, which reads again every row still
// held, answers the pass's hold (nextPage). The moment is the page's and not the pass's because a
// pass that takes minutes, as one that catches up a backlog does, makes its later reads long after
// it starts: a moment read once at its start would hold every observation that arrived meanwhile,
// so every such pass would hold one, and the observations cursor's stamp, which moves only with a
// pass that ends holding none, would never move. A pass whose write found a reset says it held an
// input back too, and the next pass reads the reset logs from their heads.
func pass(ctx context.Context, deps Deps, sched schedule) ([]string, bool, error) {
	safe, err := safeHorizon(ctx, deps)
	if err != nil {
		return nil, false, err
	}
	ran := sched.now()
	changed := []string{}
	page := nextPage{more: true, unfed: true}
	for page.more {
		var keys []string
		keys, page, err = passPage(ctx, deps, sched, safe, ran, page.unfed)
		changed = append(changed, keys...)
		if err != nil {
			return changed, false, err
		}
	}
	return changed, page.held || deps.Horizon.HeldBack(safe), nil
}

// safeHorizon is the event log's safe horizon as a pass reads it (events.Horizon.SafeOrAwait),
// read again after a Reset where it stands above the log's newest event, as the keyword fill reads
// it (textversions' batch and its oldHorizon). Such a horizon is one an event log since reset
// proved: e2e/seed.ts deletes the log's rows between browser scenarios and starts its ids again at
// 1, and the shared horizon holds the old log's H until a reader forgets it. That H names no
// position in the log as it stands: it caps nothing until the new log's ids climb back past it,
// while a new id below it may still be committing, and a pass on a database that holds no cursor
// row, as the reset leaves it, would start its events cursor there (readFeedHeads), above every id
// the new log has handed out, which no page would then read. H is the id of an event that had
// committed, and nothing but a reset deletes an event, so the horizon read again stands at or
// below the newest event read after it.
func safeHorizon(ctx context.Context, deps Deps) (int64, error) {
	for {
		safe, err := deps.Horizon.SafeOrAwait(ctx)
		if err != nil {
			return 0, err
		}
		var newest int64
		if err := deps.Pool.QueryRow(ctx, `select coalesce(max(id), 0) from events`).Scan(&newest); err != nil {
			return 0, fmt.Errorf("read the event log's newest event: %w", err)
		}
		if safe <= newest {
			return safe, nil
		}
		deps.Horizon.Reset()
	}
}

// nextPage is what one page tells its pass of the page after it (passPage): whether to read one
// at all, because a feed holds more rows, and whether it must carry the work no feed names
// (unfed); and what it tells the pass itself: whether this page held an input back (held), an
// observation its observations' page holds, newer than the page's own moment
// (readObservationPage), or the logs reset under it, which its write found (writePage). held is
// this page's hold alone, and the pass answers its last page's (pass): a later page reads again
// each row an earlier page held.
type nextPage struct {
	more, unfed, held bool
}

// passPage is one page of one pass: it reads where each feed stands, reads a page of each,
// computes the rows those pages name, and writes those rows, the deletion of the stale rows
// inside the set it stated, and the cursors in one transaction. It answers the keys whose
// stored rows it changed and what the page after it owes (nextPage).
//
// unfed says the page carries the work no feed names: the whole read of a project the running
// build has not read whole, the whole read the stop of another stamped build's last process calls
// for, the whole read a lost change cursor calls for, the rows another build wrote
// (otherBuildsRows), and the issues the workflow feed names (WorkflowSignals). The first page of a
// pass carries it, and so does the page after one that met a lost change cursor it held
// (readPages); no other page does, because each part of that work reads the whole of what it
// covers, and the workflow feed is emptied by the page that takes it. The page reads its feeds
// under the same flag, because only a page that carries the whole read may move a lost change
// cursor.
//
// The rows are computed before the transaction opens and written inside it, so no connection is
// held open while a whole project is read. The cursor moves in the transaction that wrote the
// rows it covers, so a crash between the two cannot lose a change: the next pass reads the same
// rows again and writes the same values.
//
// The rows are computed as of the page's own moment, a reading of the clock the page takes right
// before it reads its page of the observations (readPages, pages.at), and ran, the pass's moment,
// stamps the events cursor and the roll row alone (advanceCursors). The change cursor is judged
// lost or not, and a read of the change log to its end stamped, by checked, a reading of the clock
// this page takes before it reads (readPages, delivery.ChangeCursor): a pass that catches up a
// backlog for long enough crosses the change log's retention between two of its pages, and a page
// judged at the pass's start would read on past what a prune took meanwhile.
func passPage(ctx context.Context, deps Deps, sched schedule, safe int64, ran time.Time, unfed bool) ([]string, nextPage, error) {
	page, err := readPage(ctx, deps, sched, safe, ran, unfed)
	if err != nil {
		return nil, nextPage{}, err
	}
	return writePage(ctx, deps, sched, page)
}

// pageRead is what one page read and computed, which its write takes (writePage): where the
// feeds stood when the page read them (from, and committed, whether any cursor row stood at all,
// readCursors), the projects it computed, where the feeds stand after it (to), the moment it
// computed at (now, the moment it read the observations at, pages.at), the moment its pass ran at
// (ran), which stamps the events cursor and the roll row, what the page after it owes, and what it
// took of the workflow feed (workflow), which a write that writes nothing gives back.
type pageRead struct {
	from      feedCursors
	committed bool
	computed  []projectPass
	to        feedCursors
	now       time.Time
	ran       time.Time
	next      nextPage
	workflow  workflowWork
}

// readPage is the first half of passPage: it reads where each feed stands, reads a page of each and
// computes the rows those pages name, all before the write's transaction opens. A page that fails
// after it took the workflow feed gives the feed back what it took (WorkflowSignals.restore).
func readPage(ctx context.Context, deps Deps, sched schedule, safe int64, ran time.Time, unfed bool) (_ pageRead, err error) {
	self := process{build: deps.Build, started: sched.started}
	cursors, committed, err := readCursors(ctx, deps.Pool)
	if err != nil {
		return pageRead{}, err
	}
	read, err := readPages(ctx, deps.Pool, cursors, committed, safe, sched.now, sched.page, unfed)
	if err != nil {
		return pageRead{}, err
	}
	// The page computes as of its own moment (pages.at), and not the pass's: its page of the
	// observations held each row newer than that moment, so no event and no observation the page
	// names an issue for is newer than the moment its rows are of.
	now := read.at
	projects, rollAt, err := legionProjects(ctx, deps.Pool, self, now, cursors.rollAt, read.lost)
	if err != nil {
		return pageRead{}, err
	}

	work := map[string]*projectWork{}
	needed := func(project string) *projectWork {
		if _, known := projects[project]; !known {
			return nil
		}
		if work[project] == nil {
			work[project] = &projectWork{
				keys: map[string]bool{}, moved: map[string]bool{}, repos: map[string]bool{}, filed: map[string]bool{},
				yielded: projects[project].yielded, taken: projects[project].taken,
			}
		}
		return work[project]
	}
	for _, page := range []feed{read.events, read.observations, read.changes} {
		for _, touched := range page.touches {
			if project := needed(touched.project); project != nil {
				if touched.admission {
					project.admission = true
				}
				// The project's own observations, its admission block and its settings, name
				// no issue and so no row: a move of the block owes the open rows (admission).
				if touched.issue == legion.AdmissionKey {
					continue
				}
				project.keys[touched.issue] = true
				if touched.moved {
					project.moved[touched.issue] = true
				}
				if touched.repo {
					project.repos[touched.issue] = true
				}
			}
		}
	}
	// A filing is the filer's project's, wherever the filed issue lives (legion.SessionTitle's
	// OfProject, the rule metrics reads a filing by), so it is owed to the project its filer's
	// newest title names, which computes and writes it. One project at most answers that: a
	// project's key is upper case, and OfProject compares it ignoring case. A filing stored under
	// another project is owed to that project as well, whose computation answers no filing for it
	// and so deletes it: the one pass takes the filing out of the project it left and writes it
	// into the project it joined, and the upsert of the one moves the stored row to it whichever
	// of the two is written first (upsertFilings).
	for _, filed := range read.events.filings {
		for project := range projects {
			if !(filed.legion && filed.filer.OfProject(project)) && project != filed.stored {
				continue
			}
			if work := needed(project); work != nil {
				work.filed[filed.issue] = true
			}
		}
	}
	// The issues the workflow feed names join the feeds' keys, so each is computed as an event's
	// issue is, with the issues above and below it (rowsToCompute). The page empties the feed when
	// it takes it, so it gives the feed back what it took where it writes nothing.
	var workflow workflowWork
	if unfed {
		workflow = deps.Workflow.take()
		defer func() {
			if err != nil {
				deps.Workflow.restore(workflow)
			}
		}()
		signalled, err := workflowIssues(ctx, deps.Pool, workflow, projects)
		if err != nil {
			return pageRead{}, err
		}
		for _, touched := range signalled {
			if work := needed(touched.project); work != nil {
				work.keys[touched.issue] = true
			}
		}
		for project, standing := range projects {
			if !standing.whole {
				continue
			}
			if work := needed(project); work != nil {
				work.backfill = true
			}
		}
		// The rows another build wrote join the feeds' keys, and the filings another build wrote
		// the filings the events moved: the build that wrote them may hold another phase-work
		// rule, which can move a filing as well as a row. The reads answer the projects whose
		// record names this build alone, and a project read whole already reads them.
		rows, err := otherBuildsRows(ctx, deps.Pool, self.build)
		if err != nil {
			return pageRead{}, err
		}
		filings, err := otherBuildsFilings(ctx, deps.Pool, self.build)
		if err != nil {
			return pageRead{}, err
		}
		narrow := func(project string) *projectWork {
			if projects[project].whole {
				return nil
			}
			return needed(project)
		}
		for project, keys := range rows {
			if work := narrow(project); work != nil {
				for _, key := range keys {
					work.keys[key] = true
				}
			}
		}
		for project, issues := range filings {
			if work := narrow(project); work != nil {
				for _, issue := range issues {
					work.filed[issue] = true
				}
			}
		}
	}

	// Every project this page owes work for is kept, whatever its computation answered. A
	// project whose issues have all lost their Legion phase work answers no row at all and
	// still owes the deletion of the stale rows its stated set holds, which is the one pass
	// that takes those rows away.
	computed := []projectPass{}
	for _, project := range slices.Sorted(maps.Keys(work)) {
		one, err := computeProjectWork(ctx, deps.Pool, project, work[project], now)
		if err != nil {
			return pageRead{}, err
		}
		computed = append(computed, one)
	}

	// The observations cursor's stamp moves only with a pass that ends holding no row, which is a
	// page with no page after it that held none, and it moves to the moment that page read the
	// observations at. A page a later page of its pass follows keeps the stamp as well, since it
	// cannot know whether that page holds a row. While a row is held the stamp stays at the last
	// pass that held none, so the cursors' age (CursorAge) grows with the hold.
	stamped := now
	if read.observations.held || read.more {
		stamped = cursors.observations.stamped
	}
	return pageRead{
		from:      cursors,
		committed: committed,
		computed:  computed,
		to: feedCursors{
			events: read.events.position,
			observations: observationCursor{
				through: read.observations.position, ahead: read.observations.ahead, aheadAt: now, stamped: stamped,
			},
			changes: delivery.ChangeCursor{Seq: read.changes.position, At: read.changes.at, ReadAt: read.changes.readAt},
			rollAt:  rollAt,
		},
		now:      now,
		ran:      ran,
		next:     nextPage{more: read.more, unfed: read.unfed, held: read.observations.held},
		workflow: workflow,
	}, nil
}

// writePage is the second half of passPage: it writes what the page computed and moves the
// cursors (writePass), and answers the keys whose stored rows changed and what the page after it
// owes. A page whose write found the logs reset since the page read them (writePass) wrote
// nothing and answers that it held an input back, with no page after it: the loop runs the next
// pass soon (runPass), which finds the cursors where the reset left them and reads the logs from
// their heads. A write that failed or found the reset gives the workflow feed back what the page
// took of it (WorkflowSignals.restore), so the next pass computes those issues.
func writePage(ctx context.Context, deps Deps, sched schedule, page pageRead) ([]string, nextPage, error) {
	self := process{build: deps.Build, started: sched.started}
	changed, reset, err := writePass(ctx, deps.Pool, page, self)
	if err != nil || reset {
		deps.Workflow.restore(page.workflow)
	}
	if err != nil {
		return changed, nextPage{}, err
	}
	if reset {
		slog.Warn("dispatch: the event log or the Legion observations were reset under a Legion facts pass; it wrote nothing and the next pass reads them from their heads")
		return nil, nextPage{held: true}, nil
	}
	return changed, page.next, nil
}

// projectWork is what one page owes one project: the issues its feeds named and the rows another
// build wrote (keys), those of the feeds' issues a row moved between trees (touch), those whose
// repository an event moved (touch.repo), whether the page read a move of the project's admission
// block, which owes every open row of the project (openRows), the filings its events moved that
// the project owes, the ones it joined and the ones it left (feed.filings), whether the project
// is to be computed whole (a backfill), whether its record names a newer build this process
// yields to (projectStanding.yielded), which the write of its rows carries
// (ProjectWrite.Yielded), and the build of a record whose build no live process serves, which
// the whole read takes the record from (projectStanding.taken).
type projectWork struct {
	keys      map[string]bool
	moved     map[string]bool
	repos     map[string]bool
	admission bool
	filed     map[string]bool
	backfill  bool
	yielded   bool
	taken     string
}

// projectPass is what one page computed for one project: the write of its rows and the write of
// its filings, which writePass makes in one transaction, and the build of the record its whole
// read takes (projectWork.taken), which markComputedWhole records itself over.
type projectPass struct {
	facts   ProjectWrite
	filings FilingsWrite
	taken   string
}

// computeProjectWork computes the rows and the filings one project owes and answers them as the
// writes of that project (ProjectWrite, FilingsWrite): the rows and the filings, the sets the
// pass stated for them, and whether the pass read the project whole. A backfill reads the whole
// project (ComputeProject) and the keys its feeds named are left out of the call, because the
// whole project already holds them: its stated set is the project itself, and its filings are
// every filing a Legion session of the project made. Every other project is computed over the
// rows its keys touch (rowsToCompute) and the filings named by its moved filings and by those
// rows (filingsToCompute), and no row or filing outside those sets is written or deleted.
func computeProjectWork(ctx context.Context, pool *store.Pool, project string, work *projectWork, now time.Time) (projectPass, error) {
	if work.backfill {
		rows, filings, err := ComputeProject(ctx, pool, project, now)
		if err != nil {
			return projectPass{}, err
		}
		return projectPass{
			facts:   ProjectWrite{Project: project, Whole: true, Rows: rows, Yielded: work.yielded},
			filings: FilingsWrite{Project: project, Whole: true, Filings: filings, Yielded: work.yielded},
			taken:   work.taken,
		}, nil
	}
	above, err := metrics.TreeLinks(ctx, pool, project)
	if err != nil {
		return projectPass{}, err
	}
	keys, err := rowsToCompute(ctx, pool, project, slices.Sorted(maps.Keys(work.keys)), work.moved, work.repos, work.admission, above)
	if err != nil {
		return projectPass{}, err
	}
	filed, err := filingsToCompute(ctx, pool, project, keys, work.filed)
	if err != nil {
		return projectPass{}, err
	}
	rows, filings, err := computeKeys(ctx, pool, project, keys, filed, now)
	if err != nil {
		return projectPass{}, err
	}
	return projectPass{
		facts:   ProjectWrite{Project: project, Stated: keys, Rows: rows, Yielded: work.yielded},
		filings: FilingsWrite{Project: project, Stated: filed, Filings: filings, Yielded: work.yielded},
	}, nil
}

// writePass writes every project's rows and filings under the build self runs in, deletes the
// stale rows and filings inside the sets each project's pass stated (a project whose record names
// a newer build has its stale rows and filings stamped instead, WriteProject and WriteFilings),
// records the projects it computed whole and moves the cursors, all in one transaction. It
// answers the keys whose stored rows changed, the deleted and stamped keys among them, because a
// row that went is a change of the stored facts as much as a row that moved. A failure leaves the
// cursors and the marks where they were, so the next pass reads the same rows again.
//
// The transaction first locks issue_facts_cursor in share row exclusive mode (lockCursors), then
// asks whether the logs were reset since the page read them (resetSinceRead), and writes nothing
// where they were: it answers reset true with no key. A page reads its cursors and its feeds and
// computes its rows before this transaction opens, and a reset (e2e/seed.ts deletes the rows of
// the event log, the observations and every table of the facts, the cursors among them, in one
// transaction, and starts the logs' ids again at 1) that commits between the two makes what the
// page holds the old logs': its positions stand above every id the new logs hand out, and the rows
// the new logs write below them would never be read. The lock is what leaves no gap. A reset that
// has deleted the cursor rows and not yet committed makes this transaction wait for its commit,
// and reads the cursor rows as the reset left them; a reset that has not yet deleted them waits
// for this transaction's commit and then deletes what it wrote. The lock conflicts with the
// reset's delete and with itself, and not with the read of CursorAge.
//
// The rows' and the filings' triggers record their changes in the change log's outbox (migrations
// 20261117100002 and 20261117100019) and take no lock, so the transaction never takes the change
// log's lock (6900, delivery's lockChangesStatement); once it has committed, the pass moves them
// into the log (delivery.DrainPending). A drain that fails is logged and fails nothing: the rows committed, and
// the next drain of any process moves their changes (delivery.DrainPending states the bound). The
// drain's notification is also the wake of the other process of a roll, whose build the project's
// record may name (Deps.Deliveries).
func writePass(ctx context.Context, pool *store.Pool, page pageRead, self process) (changed []string, reset bool, err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("open the Legion facts' write: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := lockCursors(ctx, tx); err != nil {
		return nil, false, err
	}
	if reset, err := resetSinceRead(ctx, tx, page); err != nil || reset {
		return nil, reset, err
	}
	changed = []string{}
	for _, project := range page.computed {
		facts, filings := project.facts, project.filings
		facts.Build, filings.Build = self.build, self.build
		written, err := WriteProject(ctx, tx, facts)
		if err != nil {
			return nil, false, err
		}
		changed = append(changed, written...)
		if err := WriteFilings(ctx, tx, filings); err != nil {
			return nil, false, err
		}
	}
	if err := markComputedWhole(ctx, tx, page.computed, page.now, self); err != nil {
		return nil, false, err
	}
	if err := advanceCursors(ctx, tx, page.to, page.ran); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("commit the Legion facts: %w", err)
	}
	if _, err := delivery.DrainPending(ctx, pool); err != nil && ctx.Err() == nil {
		slog.Warn("dispatch: the Legion facts consumer could not move its changes into the delivery change log; the next drain moves them", "error", err)
	}
	return changed, false, nil
}

// markComputedWhole records that each project this write read whole was computed whole as of now,
// the moment its page computed at (pageRead.now), how many rows that computation answered and
// which build made it, which is what legionProjects reads a project's whole read from. It runs in
// the transaction that wrote those rows (writePass), so a pass that failed leaves no mark and the
// next pass reads the project whole again.
//
// The mark is a record rather than the absence of a stored row, because a project whose issues
// carry no Legion phase work is computed whole and answers no row at all: read from an absence,
// such a project would be computed whole again on every pass for ever. The count is what still
// answers for the rows of a project going missing under the consumer, which is the other thing
// an absence used to say (migration 20261117100003).
//
// The build is the one the pass ran under (Deps.Build), the same string the read that sent
// this project to a whole read compared against (legionProjects). The pass carries that one
// value through both steps rather than reading it a second time (process), so a project read
// whole is marked as read whole by the build that read it and the next pass of that build reads
// it whole no more. A whole read of a project whose record already names this build moves the
// record's moment to now, and that is how the build takes its own record once the last process
// of another stamped build has stopped: the moment then stands after the roll row's (rollCursor),
// the moment of the last page that found the two builds serving at once, and no process of the
// build reads the project whole for it again.
//
// A record another build wrote after this process started is left where it stands: that build
// is newer, rolling in while this one still serves, and the record is what makes it the build
// that corrects the rows of the other (otherBuildsRows). This process reads such a project whole
// only for a lost change cursor (legionProjects), and a mark of that read taken over the newer
// build's would hand the project back to the older build for good. The process's start is the
// moment the record's own time is judged against.
//
// The one record of that kind this write takes is one whose build no live process serves any
// more (projectPass.taken, legionProjects): the write first moves such a record to this build,
// where it still names the build the pass found gone, and then records the whole read over it as
// over its own. A record that another build took meanwhile names neither, and stands.
func markComputedWhole(ctx context.Context, tx pgx.Tx, computed []projectPass, now time.Time, self process) error {
	projects := []string{}
	answered := []int32{}
	taken := []string{}
	for _, one := range computed {
		if !one.facts.Whole {
			continue
		}
		projects = append(projects, one.facts.Project)
		answered = append(answered, int32(len(one.facts.Rows)))
		taken = append(taken, one.taken)
	}
	if len(projects) == 0 {
		return nil
	}
	if slices.ContainsFunc(taken, func(build string) bool { return build != "" }) {
		if _, err := tx.Exec(ctx, `
			update issue_facts_computed mark set computed_build = $3
			from unnest($1::text[], $2::text[]) as given(project, gone)
			where mark.project_key = given.project and given.gone <> '' and mark.computed_build = given.gone
		`, projects, taken, self.build); err != nil {
			return fmt.Errorf("take the records of the builds no live process serves: %w", err)
		}
	}
	_, err := tx.Exec(ctx, `
		insert into issue_facts_computed (project_key, computed_at, computed_rows, computed_build)
		select project, $3, rows, $4 from unnest($1::text[], $2::integer[]) as given(project, rows)
		on conflict (project_key) do update
		set computed_at = excluded.computed_at,
		    computed_rows = excluded.computed_rows,
		    computed_build = excluded.computed_build
		where issue_facts_computed.computed_build is not distinct from excluded.computed_build
		   or issue_facts_computed.computed_at < $5
	`, projects, answered, now, self.build, self.started)
	if err != nil {
		return fmt.Errorf("record the %d projects computed whole: %w", len(projects), err)
	}
	return nil
}

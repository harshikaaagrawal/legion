package main

import (
	"log/slog"
	"os"

	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/legion"
	"github.com/sjawhar/envoy/internal/dispatch/textversions"
)

func (startup *startupState) openLeasePool() {
	database := startup.database
	// Two or more envoy-dispatch processes serve one Postgres and one NATS, so each background
	// loop the later startup stages start either runs once overall or is deliberately
	// per-process. The ones that must run once overall take a named lease on this pool for the
	// length of their pass (duty.Exclusive): a lease is a session-level advisory lock on a
	// connection of its own, so it needs a pool the shared one's request connections are not spent
	// on. A boot that cannot open it is a boot whose loops would each run everywhere, so it ends
	// here.
	//
	// The loops come in these shapes, so that a database nobody writes costs them nothing except
	// where GitHub gives them nothing to wake on, and the eight timers of the last shape:
	//   - woken loops, which run a pass at start and then only when a Postgres notification on the
	//     shared listener (configureWakes) says their work may have changed, or when a due time
	//     their last pass asked for comes round: the embedding queue (embedqueue.WakeChannel), the
	//     reference excerpts (docs.ExcerptsOwedChannel), the edit notices (docs.EditNoticesChannel),
	//     the suggestion outcomes (api.EventsChannel), the delivery settings both delivery intakes
	//     route by (delivery.SettingsChannel), the Legion settings, on whose every write the Legion
	//     state intake checks each project's starting point (legion.SettingsChannel), and the
	//     Legion facts (legionfacts.Run, whose due times are a pass legionfacts.PassRetry after one
	//     that failed and one soon after one whose safe horizon held an event back). The facts
	//     consumer holds no pass a change woke: it starts as soon as the pass running when the
	//     change came ends. The three leased ones, reference-excerpts, edit-notices and
	//     legion-facts, take their lease with no period (duty.RunWoken): a process that finds it
	//     held retries until a pass of its own runs, since the other process's pass may have read
	//     before the change that woke this one. The suggestion-outcome loop takes none: each of its
	//     pages runs in a transaction holding the suggestion_outcome_cursor row for update, which
	//     serialises two processes woken by one commit, the first pass on a database included
	//     (api/suggestion_outcomes.go). The keyed writes' own sweep - the Idempotency-Keys past
	//     their window, and the deliveries a process that died left owed - keeps a timer of its
	//     own below, because no wake announces either: a death commits nothing.
	//   - boot passes, which run once at start: the embedding coverage pass (embedqueue.Run starts
	//     it, and repeats its identity steps and its record of issues' inputs every 10 minutes for
	//     as long as the process runs), the task progress reconciliation (retrying, briefly,
	//     rows another writer held) and the search items fill (api.RunSearchItemsFill), which runs
	//     once overall under the lease search-items-fill, with no period, and which a process that
	//     finds the lease held tries for again every five minutes until the fill's record reads
	//     done.
	//   - timers that stay, because GitHub has no feed of what they would miss - a webhook that
	//     never arrived, a delivery that failed: the delivery reconcile and the architecture
	//     import every 5 minutes, each starting after a random delay within one interval
	//     (duty.RunJittered), and the webhook redelivery sweep every 2, sweeping at start
	//     (redeliver.Sweeper.Run). A push of a source's branch imports that source at once
	//     (delivery.PushImports, architecture.Importer.Pushed), so the architecture import's
	//     timer repairs a push that never arrived. Each then
	//     waits its interval less up to a tenth of it, drawn afresh every time
	//     (duty.JitteredWithin), so no wait is longer than
	//     the interval and two processes' ticks drift apart rather than staying in step. Under
	//     the lease each of these passes is recorded with its loop's own period, 0.9 of its
	//     interval (duty.LeasePeriod, duty_passes, migration 0115), which every wait is longer
	//     than: that is what makes it run once per period rather than once per process, and
	//     never refuses a lone process's tick. Two tickers started minutes apart almost never
	//     meet inside a pass, so the lease alone would exclude nothing.
	//   - timers that poll the database: the block-index reconciliation (every 30 s, 2 s while a
	//     batch is full), the reference forms drain (docs.Service.RunRefsFormsReconciliation, at
	//     the same pace under a lease of its own), the repair of closed and reopened issues' asks
	//     (api.RunIssueAskRepair, every 10 minutes on a plain ticker, after the boot's own
	//     unleased pass), the prune of the server process registry (processes.RunPrune, every
	//     minute, which joinRegistry starts in serve), the keyed writes' maintenance sweep
	//     (api.RunMaintenanceSweep, every minute), the document compaction sweep
	//     (docs.Service.RunCompactionSweep, every hour from a tick at start, with or without NATS)
	//     and the display tree fill (texttreefill.Run, every hour from a tick at start, whose
	//     first pass of a display parser version runs until every stored text has a tree at it),
	//     each recording its passes in duty_passes like the timers above; each tick sends its
	//     statements whether or not anything is owed. The search items worker
	//     (api.RunSearchItemsWorker, every second, at once again while a batch is full) is the
	//     eighth, and the one not leased: it runs in every process and records no pass, because
	//     each of its batches takes the one transaction-scoped advisory lock the search items
	//     fill's batches take too, so two processes' workers and the fill write search_items one
	//     batch at a time.
	//
	// The shared listener is one pglisten.Hub per process, on one held connection of the store's
	// listener pool, carrying every woken loop's channel and the document rooms' room-sync
	// channels alike. Every wake and handler is registered before it runs (a channel added later
	// would never be LISTENed on), and no loop waits for it: each runs its boot pass whether or
	// not the hub has connected. Postgres does not replay a notification sent while nothing
	// listened, so the hub signals every wake after each successful LISTEN, and a change made
	// while it was redialing (backing off up to 30 s) is caught up then.
	//
	// The events outbox publishes under a hold of its own rather than such a lease
	// (outbox.Outbox): it renews duty.Hold "dispatch-outbox" on its own pool every second, so
	// one process publishes at a time and the other takes over within seconds of a holder that
	// stops, dies or loses NATS.
	//
	// The keyword fill writes search_text_versions under a hold of its own as well
	// (textversions.Run): one process fills at a time, and the others stand by for its hold.
	//
	// The search coverage counts loop (embedqueue.RunCounts) takes no lease either: its fill,
	// each fold and each recount take one transaction-scoped advisory lock, so two processes'
	// loops, as during a roll, run one of them at a time, and each is exact beside the other's.
	//
	// Deliberately NOT leased, in three classes:
	//   - already claims its own work, so two processes never do one unit of it twice: the
	//     embedding queue (embedqueue, `for update skip locked`), the task progress
	//     reconciliation (`for no key update ... skip locked`), the delivery intakes (each
	//     delivers from its durable only while it holds that durable's duty.Hold, which
	//     delivery.StartIntakes takes) and the Legion state intake (likewise under its own
	//     durable's hold, legion.StartIntake).
	//   - per-process by design, because each serves this process's own connections or memory:
	//     the delivery live hub and its listener (migration 0107_events_notify.up.sql states that
	//     purpose), the event stream relay, the document rooms' timers, the document compaction
	//     queue (docs.New starts it; it compacts the documents this process's own appends and
	//     loads noted, and the hourly compaction sweep startStoreLoops starts is the leased pass
	//     over the documents doc_compaction_owed names, those with rows to fold), the process's shared
	//     listener hub (its connection is this process's membership and every loop above waits on
	//     a wake of this process's own, so it has to run in every process), the room sync
	//     registered on it (it serves the rooms resident in this process: it catches them up with
	//     the other processes' writes and answers their room queries), the document sockets'
	//     schema re-check (it closes this process's own sockets) and the GitHub rate reading
	//     (runRateReading: the own calls it reports are this process's, and its lines name the
	//     process).
	//   - a boot one-shot already serialised by an advisory lock or idempotent: the migrations,
	//     the drain of the delivery change log's outbox (two drains take turns on the change
	//     log's lock and move each row once), retirePlainRefreshTokens, restoreDecidedWordings and
	//     renameRepositories before this stage, repairIssueAsks after the parent status fix in
	//     buildAppContext, and the embedding coverage pass (two processes' passes at once leave
	//     what one leaves).
	leaseCallers, err := database.Pool.Leases()
	if err != nil {
		slog.Error("dispatch: open the lease pool for the maintenance loops", "error", err)
		os.Exit(1)
	}
	startup.leaseCallers = leaseCallers
}

func (startup *startupState) reserveLeases() {
	leaseCallers := startup.leaseCallers
	// reserve takes the lease pool's connection for one caller, by a name that says which caller
	// it is, and ends the process if that name has reserved one already. Every caller reserves
	// just below, before any loop starts and whether or not this configuration runs its loop, so
	// every configuration reserves the same callers; leaseCallers.Complete then checks them
	// against the pool's size while nothing of this process is yet at work.
	//
	// The check sees only callers that reserve. For hands every name the same pool, so a
	// goroutine added inside a caller that has reserved already, or one reservation variable
	// passed to a second consumer, takes a connection nothing counted, and the count still
	// matches. Each caller that can hold a connection while another does needs a reserve of its
	// own here.
	reserve := func(name string) duty.Leases {
		leases, err := leaseCallers.For(name)
		if err != nil {
			slog.Error("dispatch: reserve a connection of the lease pool", "caller", name, "error", err)
			os.Exit(1)
		}
		return leases
	}

	// Every caller's connection, taken here, before a later stage starts the first loop. Each
	// reservation goes to the one consumer named after it, by the field that names it.
	var leases startupLeases
	leases.settlementResumption = reserve("settlement resumption")
	leases.searchTermStats = reserve("search term statistics")
	leases.referenceExcerpt = reserve("reference excerpts")
	leases.documentCompaction = reserve("document compaction")
	leases.editNotices = reserve("edit notices")
	leases.blockIndex = reserve("block index")
	// The reference forms drain's, a caller of its own beside the block index's: the two passes
	// run on their own goroutines under their own leases, so each can hold a connection while the
	// other does. It drains all of its queues under the one lease, a pass of each one after the
	// other (docs.Service.RunRefsFormsReconciliation), so it keeps the one connection it had
	// before the added queues, and the pool's size stays what it was.
	leases.refsForms = reserve("refs forms")
	leases.issueAskRepair = reserve("issue ask repair")
	// The webhook redelivery sweep's and the CI reconcile pass's, reserved whether or not this
	// configuration runs them, as every caller's here is: the count the pool is sized for is the
	// same in every configuration.
	leases.redeliver = reserve("webhook redelivery")
	leases.ciReconcile = reserve("CI reconcile")
	leases.windowReconcile = reserve("merge window reconcile")
	// The merge window's evaluator (mergewindow.Run), apart from its reconcile: a reconcile pass
	// holds its lease for minutes of GitHub reads while the evaluator judges and posts beside it.
	leases.mergeWindow = reserve("merge window")
	// The CI verify loop's (cireconcile.Reconciler.Verify), apart from the reconcile pass's: a
	// reconcile pass holds its lease connection for up to five minutes while a verify pass that has
	// requests to answer holds another under its own lease.
	leases.ciVerify = reserve("CI verify")
	leases.architectureImport = reserve("architecture import")
	leases.deliveryReconcile = reserve("delivery reconcile")
	leases.maintenanceSweep = reserve("maintenance sweep")
	// The registry's prune (processes.RunPrune), which the registration in serve starts: reserved
	// here so that this process's count is the same whether or not the registry admits it.
	leases.registryPrune = reserve("process registry prune")
	// The embeddings project_key fill (api.RunEmbeddingProjectKeyFill): it is leased like any
	// loop, and it holds its connection for the one pass of one to two hours it makes, so it
	// reserves a caller of its own here as the loops do.
	leases.embeddingProjectKeyFill = reserve("embeddings project key fill")
	// The search items fill (api.RunSearchItemsFill): leased like the embeddings fill above it,
	// it holds its connection for the whole of its one pass over every searchable item and gives
	// it back for good once its record reads done, so it reserves a caller of its own here. The
	// search items worker beside it takes no lease and so no caller: it writes through the shared
	// pool, its batches serialised by their own transaction lock.
	leases.searchItemsFill = reserve("search items fill")
	// The display tree fill (texttreefill.Run): a leased loop like the rest, reserved here so
	// that this process's count is the same whether or not it has work to do.
	leases.textTreeFill = reserve("text tree fill")
	// R25's one-time fix of parents' statuses at boot (api.RunParentStatusFixAtBoot, in
	// buildAppContext): it takes its lease only with DISPATCH_PARENT_STATUS_RULE on, and is
	// reserved here so that this process's count is the same with the setting off.
	leases.parentStatusFix = reserve("parent status fix")
	// The per-issue Legion facts (legionfacts.Run): a leased loop like the rest, reserved here so
	// that this process's count is the same whatever work it finds.
	leases.legionFacts = reserve("Legion facts")
	// The delivery intakes' six callers - a consumer lease, a hold and the hold's renewal per
	// durable - whether or not this configuration starts them (delivery.ReserveIntakeLeases).
	var err error
	if leases.intake, err = delivery.ReserveIntakeLeases(leaseCallers); err != nil {
		slog.Error("dispatch delivery: reserve the lease pool for the intakes", "error", err)
		os.Exit(1)
	}
	// The Legion state intake's three callers - its durable's consumer lease, its hold and the
	// hold's renewal - whether or not this configuration starts it (legion.ReserveLeases).
	if leases.legionIntake, err = legion.ReserveLeases(leaseCallers); err != nil {
		slog.Error("dispatch: reserve the lease pool for the Legion state intake", "error", err)
		os.Exit(1)
	}
	// The keyword fill's two callers - its own goroutine's hold statements, batches and reads, and
	// its hold's renewal (textversions.ReserveLeases).
	if leases.textVersions, err = textversions.ReserveLeases(leaseCallers); err != nil {
		slog.Error("dispatch: reserve the lease pool for the keyword fill", "error", err)
		os.Exit(1)
	}
	// Every caller of the lease pool has reserved its connection now, so the count is this
	// process's real one: a caller short of a connection would wait for one for as long as the
	// longest pass - minutes, for the compaction - with an intake's hold reported lost
	// meanwhile, and a connection short of a caller is one the process opens and nothing uses.
	// Either is a wiring mistake, so the process refuses to serve rather than run short. Nothing
	// has started yet - no loop, no intake, no listener - so this exit has nothing to stop.
	if err := leaseCallers.Complete(); err != nil {
		slog.Error("dispatch: the lease pool's callers are not its connections", "error", err)
		os.Exit(1)
	}
	startup.leases = leases
}

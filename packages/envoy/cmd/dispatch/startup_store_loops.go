package main

import (
	"github.com/sjawhar/envoy/internal/dispatch/api"
	"github.com/sjawhar/envoy/internal/dispatch/embedqueue"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc/schemanodes"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/texttreefill"
)

func (startup *startupState) startStoreLoops() {
	ctx, database, documentService := startup.ctx, startup.database, startup.documentService
	boot, embedder, decisionStep, appCtx := startup.boot, startup.embedder, startup.decisionStep, startup.appCtx
	listenerHub, wakes, leases := startup.listenerHub, startup.wakes, startup.leases
	embeddingsWake, schemaWake := wakes.embeddings, wakes.schema
	excerptsWake, editNoticesWake := wakes.excerpts, wakes.editNotices
	settlementResumptionLeases, searchTermStatsLeases := leases.settlementResumption, leases.searchTermStats
	referenceExcerptLeases, documentCompactionLeases, editNoticesLeases := leases.referenceExcerpt, leases.documentCompaction, leases.editNotices
	blockIndexLeases, refsFormsLeases, issueAskRepairLeases := leases.blockIndex, leases.refsForms, leases.issueAskRepair
	embeddingProjectKeyFillLeases, searchItemsFillLeases := leases.embeddingProjectKeyFill, leases.searchItemsFill
	textTreeFillLeases := leases.textTreeFill
	// embedqueue.Run no-ops when its own Deps.Embedder is nil, so this always starts: the server's
	// embedding queue keeps coverage itself, so a later deploy that gives meaning search a place
	// to embed needs no other wiring change and no person-run step to cover existing content.
	// It gets a rate-limited wrapper around the same client api.Deps holds unwrapped (embedder, the
	// Embedder option configureRuntime gives BuildAppContext): the queue is the only embedqueue
	// caller, and pacing only its calls - never a live search request's own query embedding, which
	// always goes straight through the unwrapped client - is what keeps saturating background work
	// from taking live search down with it (LEGION-549 round 5; embed.RateLimitedEmbedder's own doc
	// comment has the AIMD mechanism and the headroom this leaves). Deps.Paced makes the wrapper
	// and keeps it as the queue's pace, so the pace's wait renews the queue's claim on the rows it
	// waits to embed, and a canary that meets an outage backs the pace off. A nil embedder (meaning
	// search off) stays nil rather than becoming a non-nil wrapper around nothing, which
	// embedqueue.Run's own nil check depends on. The queue starts before this process registers in
	// serve; it embeds and drops only while its embedder's identity is the active one, which every
	// process decides from the live registry rows (embedqueue, active.go), so a process configured
	// with another embedder than the fleet's leaves the vectors as they are.
	go embedqueue.Run(ctx, embedqueue.Deps{Store: database, Embedder: embedder, Wake: embeddingsWake}.Paced())
	// The block schema the store holds, read again each time a supertag write announces itself.
	// A read that fails, and a value the install refuses, leaves the installed schema in place
	// and is read again; a store a newer build migrated is installed at this build's own
	// version (pmdoc.Install). A read that moved the schema this process serves first writes the
	// numbers it serves now into its registry row, which every process's socket admission reads,
	// and then closes its document sockets, so each editor connects again and its admission
	// decides against the schema installed now, rather than writing against types this process
	// no longer holds. The registration is made later, in serve, once this process holds its
	// listener, so the installer reaches it through registered.
	registered := &startup.registered
	go (&schemanodes.Installer{
		Store: database.Pool,
		Wake:  schemaWake,
		OnSwitch: func() {
			if registration := registered.Load(); registration != nil {
				refreshRegistrySchema(ctx, registration)
			}
			documentService.CloseDocumentSockets()
		},
	}).Run(store.WithTransactionTracking(ctx))
	// project_key (migration 20261109120000) is the project each embeddings row belongs to, the
	// predicate every arm of a project-scoped meaning search reads (api/search.go). Both write
	// functions set it from the deploy on, and this labels the rows stored before it, in
	// committed batches of its own (20261109120100 holds the cursor it records its place in).
	//
	// In the background, where the document_search fill in openDatabase blocks the boot: a label
	// costs about 253 bytes of heap and 4.9 KiB of growth in the vector index, and the pass is one
	// to two hours on a deployment of a million rows (INFRA-988, store.EmbeddingProjectKeyBatch), so
	// a boot that waited for it would outlast any rollout. What waiting would buy is nothing a
	// search needs: an unlabelled row is invisible to the column's own predicate, which is worse
	// than the release before this one, so a project-scoped meaning search is answered by the
	// owner each arm joins, as that release answered it, until this pass records itself done
	// (api/search.go, meaningProjectScope), and every batch moves rows onto the faster predicate
	// the pass exists for. A failure is logged and the process serves on, for the same reason.
	//
	// Here, among the loops, and not beside the document_search fill in openDatabase, because it
	// needs the lease pool, which openLeasePool opens after that: one process of a roll fills and
	// the other skips, since two of them would each pay the same hours for one result. The process
	// that skipped tries again every five minutes until the labelling is over, so a holder killed
	// mid-pass costs the fill that wait rather than lasting until something next boots
	// (runLeasedFill in api/leased_fill.go, the loop this fill and the search items fill below both
	// make their passes through, says why the retry is written there and not taken from duty's
	// loops). It and the search items fill are the leased callers here that stop of their own
	// accord, so each one's goroutine and its connection of the lease pool go back for good once
	// its pass is over.
	go api.RunEmbeddingProjectKeyFill(ctx, database, embeddingProjectKeyFillLeases)
	// search_items (migrations 20261201082431 and 20261201082432) holds one row for every item
	// the five keyword arms search, for the indexes a later release builds on the filled table;
	// nothing in this release reads it. Two writers keep it, both started here, among the loops,
	// and stopping with ctx as they do.
	//
	// The worker runs in every process with no lease: every second it drains the queue the
	// triggers fill inside each person's write, at once again while a batch is full, and each of
	// its batches takes the one transaction lock the fill's batches take, so two processes'
	// workers and the fill write the table one batch at a time (api.RunSearchItemsWorker).
	go api.RunSearchItemsWorker(ctx, database)
	// The fill writes the row of every item stored before the triggers, once, in the background
	// like the embeddings fill above and for the same reasons: the boot does not wait for a pass
	// over every item, and one process of a roll makes it under the lease search-items-fill while
	// the other tries again every five minutes until the fill's record reads done. A database
	// with no searchable item at 20261201082431 has that record done already, so there the fill
	// costs one take of the lease and one read of the record.
	go api.RunSearchItemsFill(ctx, database, searchItemsFillLeases)
	// priority_members (migrations 20261203101732 to 20261203101734) stores the materialized
	// `advances` membership projection kept by deferred constraint triggers. The fill populates
	// rows written before the triggers existed, once, in the background on the shared pool with no
	// lease: each short batch serializes on the triggers' advisory transaction lock and the
	// singleton cursor row, so processes booting together share the work and exit as soon as
	// `priority_members_fill.done` reads true (api.RunPriorityMembersFill).
	go api.RunPriorityMembersFill(ctx, database)
	// issue_resolved (migrations 20261205103100 to 20261205103102) stores what each issue resolves
	// by its parent chain, kept by deferred constraint triggers on issues and issue_components. Its
	// fill writes the row of every issue stored before the triggers existed, once, in the
	// background on the shared pool with no lease, as priority_members' does and for the same
	// reasons (api.RunIssueResolvedFill).
	go api.RunIssueResolvedFill(ctx, database)
	// The issue fields priority_members stores on each row (migrations 20261206010100 to
	// 20261206010102) are filled the same way, by a fill with a progress row of its own, which
	// writes the issue values onto the rows written before the recompute wrote them, in place; the priorities read takes the
	// fields from the table once `priority_members_fields_fill.done` reads true
	// (api.RunPriorityMembersFieldsFill).
	go api.RunPriorityMembersFieldsFill(ctx, database)
	// A settlement a shutdown cut short, here or in the task this one replaces, runs without
	// anyone opening its document. One process per period arms them (docs.RunSettlementResumption).
	go documentService.RunSettlementResumption(ctx, settlementResumptionLeases)
	// The document rooms' room sync, registered on the hub configureWakes builds and run beside it:
	// a document written by another process is announced over Postgres, and the room this process
	// holds for it catches up from the stored updates within that round trip, so its browsers see
	// the write without a reconnect. The hub takes no registration once it runs, so every wake
	// configureWakes registers and every room-sync handler is registered before the line that
	// starts it. Both stop with ctx, like the loops beside them; the service's NOTIFY sender stays
	// open until documentService.Shutdown has drained the rooms.
	runRoomSync := documentService.RegisterRoomSync(listenerHub)
	go runRoomSync(ctx)
	go listenerHub.Run(ctx)
	// Every live window each document socket this process serves that is writable is
	// checked again against the live server processes' schema numbers (registered in serve), and one
	// the fleet no longer admits closes with contracts.DocumentAdmissionRevokedCloseCode, once the
	// message in flight on it is out, on which the provider reconnects and is admitted again
	// (docs.Service.authorize).
	go documentService.RunSchemaAdmission(ctx)
	// The related-item check's keyword statistics (each project's df and N), rebuilt at
	// boot and every ten minutes.
	go api.RunSearchTermStatsRefresh(ctx, database.Pool, api.SearchTermStatsInterval, searchTermStatsLeases)
	// Issues whose spec's task count is not their latest version's - every row the migration that
	// added the count columns found, and any the task this one replaces versions while both run -
	// are counted again once at start, so their progress shows without anyone editing them
	// (LEGION-542). Every version write records its count in its own transaction, so no timer
	// follows: only rows another writer held during the pass are retried, briefly.
	go documentService.RunTaskProgressReconciliation(ctx)
	// The references route serves each document mention's stored excerpt; this fills the ones no
	// version write stored: every mention indexed before migration 0092, and each rebuild-refs
	// inserts (LEGION-531), woken by the refs trigger that announces each mention left owed.
	go documentService.RunReferenceExcerptReconciliation(ctx, referenceExcerptLeases, excerptsWake)
	// Documents the compaction queues let go - every room a restart, a Shutdown or a Quiesce
	// dropped from one - fold within an hour of coming due, whether or not NATS is configured
	// (INFRA-593).
	go documentService.RunCompactionSweep(ctx, documentCompactionLeases)
	// Every stored text written before INFRA-635 stored display trees, and every stored text at
	// all after a deploy raises pmdoc.DisplayTreeVersion, gets its tree without waiting for a
	// reader to open it; the same pass drops the trees of every version before the two newest,
	// which is what lets a rolling deploy and a rollback read each other's rows.
	go texttreefill.Run(ctx, database.Pool, textTreeFillLeases)
	// Each document's edit notice goes once its quiet window after a person's last
	// settled version ends, as one artifact.human_edited event; the window is a row, so a notice
	// still pending when this process stops is sent by the next sweep of either process. The sweep
	// is woken by the trigger that announces each notice given a due time, and waits for the
	// earliest one.
	go documentService.RunEditNotices(ctx, editNoticesLeases, editNoticesWake)
	// The block index: each document version no block-aware write indexed - every document at
	// migration 0121, each version a build without the block index writes during a roll, and each
	// rebuild-refs marks - and each comment, ask and issue message citing a block (`#b-`) that such
	// a build indexed without the block grammar.
	go documentService.RunBlockIndexReconciliation(ctx, blockIndexLeases)
	// The reference forms drain: each comment, ask, issue message and document a build that
	// predates an issue's tab addresses and a document's dashboard URLs indexed without them
	// (refs_forms_owed), each one the release before settled that reads an issue's Decisions
	// page as no more than its document (refs_decisions_forms_owed, and refs_decisions_forms_seed_owed
	// for the text stored before it), and each one the release before indexed without the
	// reference forms of this release's node kinds (refs_store_forms_owed). A loop of its own under a
	// lease of its own, on the block index's interval: a period a process of the previous release
	// served under the block index's lease would otherwise drain none of it, and a document's row
	// is settled only by this build's own index of the document.
	go documentService.RunRefsFormsReconciliation(ctx, refsFormsLeases)
	// The decisions step's tick, for as long as the process runs: the backfill while a row the
	// release before wrote stands unmarked, the catch-up of what a process of another build
	// writes while one lives, and, once the fleet is this one build, the restore of the answered
	// asks that left their specs and the conversion of every decisions document.
	// kept for one release: decisions-step
	if !boot.HoldDecisionsStep {
		go decisionStep.Run(ctx)
	}
	// The asks a process older than the withdrawal leaves on an issue it closes or
	// reopens during a roll are withdrawn or restored every interval after the boot's own pass.
	go api.RunIssueAskRepair(ctx, appCtx.APIDeps(), issueAskRepairLeases)
}

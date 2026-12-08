package main

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"time"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/embedqueue"
	"github.com/sjawhar/envoy/internal/dispatch/githubreads"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/processes"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/routes"
	"github.com/sjawhar/envoy/internal/dispatch/startup"
	"github.com/sjawhar/envoy/internal/dispatch/textversions"
	"github.com/sjawhar/envoy/listenfd"
)

func (state *startupState) prepareServer() {
	ctx, database, appCtx := state.ctx, state.database, state.appCtx
	boot, natsClient := state.boot, state.natsClient
	cancel := state.cancel
	postSystemMessage := &state.postSystemMessage
	answersLatency, waitIntakes, waitCancel := state.answersLatency, state.waitIntakes, state.waitCancel
	leases := state.leases
	textVersionsLeases := leases.textVersions
	textVersionsEventsWake, textVersionsReleasedWake := state.wakes.textVersionsEvents, state.wakes.textVersionsReleased
	// LEGION-781, INFRA-555: the announcer publishes server.started once each time every live
	// server process comes to serve one build (startup.Announcer), and /healthz reports the latest
	// announcement's commit as fleet_commit. It runs once serve registers this process
	// (joinRegistry, registry.go). A process without NATS announces into the database and leaves
	// the publish to a process whose bus answers. It announces only the commit it registers under,
	// with the relation kinds this build writes as tuples, the list graph_edges' tuple arm renders.
	var announcements startup.Publisher
	if natsClient != nil {
		announcements = natsClient
	}
	announcer := startup.New(startup.Deps{
		Pool: database.Pool, Publisher: announcements, Commit: buildCommit, TupleKinds: refs.TupleKinds,
	})

	routesHandler, background := routes.New(appCtx)
	postSystemMessage.Store(&background.PostSystemMessage)
	// The keyword fill (textversions.Run) writes search_text_versions, the keyword table of each
	// past version of the searchable text, from the event log. It is a held duty, not a loop woken
	// per pass: one process holds its duty.Hold (search-text-versions-fill) for as long as it
	// serves and fills, its passes woken by every commit that wrote an event (its own wake on
	// api.EventsChannel, which configureWakes registers), and every other process stands by for the
	// hold, woken by a hold's release and a 10 s retry. A lease taken per pass (duty.RunWoken)
	// would move the fill between processes from pass to pass, and the pause each batch asks first
	// reads the answers reads of the process that writes (answersLatency). Its goroutine starts
	// here, once all it runs with exists, but the fill takes nothing and writes nothing until
	// serving closes, after the server listens and the registry of live server processes admits
	// this process (joinRegistry, in serve). So it never runs inside a migration, and never in a
	// process that the registry refuses or is still waiting to admit: its pause reads the answers
	// reads this process serves, and a process the registry has not admitted serves none. Every way
	// out from here waits for the fill (waitFill) only once ctx is cancelled, or exits without
	// waiting for it: once ctx is cancelled, a fill still waiting for serving returns at once,
	// having taken nothing, and a serving fill commits or rolls back its batch in flight and
	// releases its hold through the pool, before the pool closes. DISPATCH_SEARCH_FILL=off starts
	// no fill at all: the process says so once, with whether each table the fill writes holds a row
	// (searchFillTableRows), and fillStopped is closed from the start, so nothing waits for it.
	serving := make(chan struct{})
	fillStopped := make(chan struct{})
	if boot.SearchFillOff {
		close(fillStopped)
		bounds := searchFillBounds(boot.SearchFillLockTimeout)
		if boot.SearchFillReadTimeout > 0 {
			bounds.client = boot.SearchFillReadTimeout
		}
		slog.Info(searchFillDeferredLine, append([]any{"setting", "DISPATCH_SEARCH_FILL", "value", "off"},
			searchFillTableRows(ctx, database.Pool, clock.Real(), bounds)...)...)
	} else {
		go func() {
			defer close(fillStopped)
			if err := textversions.Run(ctx, textversions.Config{
				Leases:         textVersionsLeases,
				Horizon:        background.EventHorizon(),
				Latency:        answersLatency,
				Serving:        serving,
				Events:         textVersionsEventsWake,
				Released:       textVersionsReleasedWake,
				StandbyRetry:   boot.SearchFillStandbyRetry,
				ReleaseTimeout: boot.SearchFillReleaseTimeout,
			}); err != nil {
				slog.Error("dispatch: start the keyword fill", "error", err)
			}
		}()
	}
	// waitFill waits for the keyword fill to stop; only a cancelled ctx stops it.
	waitFill := func() { <-fillStopped }
	// The search coverage counts loop (embedqueue.RunCounts) keeps the counts GET
	// /api/v1/search/coverage reads: it fills them where no fill has ended, folds the delta rows the
	// counting triggers write every 10 s, and recounts every kind, each recount starting 11 minutes
	// less the recount's bound (coverageRecountTimeout) after the one before started, or at a random
	// time from 10 minutes up to that while the bound is under a minute, so a write the triggers
	// missed is counted within 11 minutes. It starts at every start, with an embedder or with none,
	// since the counts follow every write whatever embeds; its goroutine starts here, but like the
	// keyword fill it takes nothing and writes nothing until serving closes, so no start waits for a
	// count and the route answers 503 SEARCH_COVERAGE_NOT_FILLED until the first fill ends. Every
	// way out from here waits for it (waitCounts) before the pool closes: once ctx is cancelled it
	// returns at once, rolling back the fill, fold or recount in flight. The four
	// DISPATCH_TEST_COVERAGE_* settings, read only under DISPATCH_TEST_HOOKS=1, shorten the fill's
	// timeout, its first retry bound and the route's bound, and make fills fail, for a test of each.
	if boot.CoverageFillTimeout > 0 {
		embedqueue.ShortenCoverageFillTimeoutForTest(boot.CoverageFillTimeout)
	}
	if boot.CoverageFillBackoff > 0 {
		embedqueue.ShortenCoverageBackoffForTest(boot.CoverageFillBackoff)
	}
	if boot.CoverageStatementTimeout > 0 {
		embedqueue.ShortenCoverageBoundForTest(boot.CoverageStatementTimeout)
	}
	if boot.CoverageFillFailures > 0 {
		embedqueue.FailCoverageFillsForTest(boot.CoverageFillFailures)
	}
	countsStopped := make(chan struct{})
	go func() {
		defer close(countsStopped)
		embedqueue.RunCounts(ctx, embedqueue.CountsDeps{Store: database, Serving: serving})
	}()
	waitCounts := func() { <-countsStopped }
	// exitAfterIntakes ends a process that started its intakes, its keyword fill, its counts loop
	// and its merge-group cancel worker and will not serve: it cancels ctx, waits for all four to
	// stop, which releases the intakes' holds and the events the cancel worker left waiting, and
	// exits 1. The deferred stop (stopIntakesOnExit) does not run on an os.Exit, so every exit here
	// goes through this.
	exitAfterIntakes := func() {
		cancel()
		waitIntakes()
		waitFill()
		waitCounts()
		waitCancel()
		os.Exit(1)
	}
	state.announcer = announcer
	state.background = background
	state.routesHandler = routesHandler
	state.waitFill = waitFill
	state.waitCounts = waitCounts
	state.exitAfterIntakes = exitAfterIntakes
	state.serving = serving
}

func (state *startupState) serve() {
	ctx, cancel, database := state.ctx, state.cancel, state.database
	boot, routesHandler, met := state.boot, state.routesHandler, state.met
	natsClient, outboxPublisher, fileStore := state.natsClient, state.outboxPublisher, state.fileStore
	announcer, signIn, serviceTokens := state.announcer, state.signIn, state.serviceTokens
	exitAfterIntakes, embedder := state.exitAfterIntakes, state.embedder
	dashboardBuild, signingKey := state.dashboardBuild, state.signingKey
	registryPruneLeases := state.leases.registryPrune
	documentService, appCtx := state.documentService, state.appCtx
	registered, ciInstance := &state.registered, state.ciInstance
	serving, background := state.serving, state.background
	waitIntakes, waitFill, waitCounts, waitCancel := state.waitIntakes, state.waitFill, state.waitCounts, state.waitCancel
	outboxStopped := state.outboxStopped
	appCfg, sweeper, reconciler := state.appCfg, state.sweeper, state.reconciler
	gitHubReadCopy, reconcile := state.gitHubReadCopy, state.reconcile
	decisionStep := state.decisionStep
	// /healthz names each GitHub read this process runs, from the copy of the record
	// startGitHubLoops keeps. A loop this process did not start, for want of NATS or of the App's
	// private key, is a read it does not run.
	var reads *gitHubReads
	if appCfg != nil {
		reads = &gitHubReads{recordCopy: gitHubReadCopy, runs: map[githubreads.Read]bool{
			githubreads.WebhookRedelivery:  sweeper != nil,
			githubreads.ArchitectureImport: appCtx.Architecture().HasApp(),
			githubreads.DeliveryReconcile:  reconcile.HasApp(),
			githubreads.CIReconcile:        reconciler != nil,
		}}
	}
	handler := dispatchHandler(routesHandler, met, database, natsClient, outboxPublisher, fileStore, buildCommit, announcer,
		// kept for one release: decisions-step
		decisionStep,
		issuers{signIn: signIn, serviceTokens: serviceTokens}, reads)
	server := newHTTPServer(handler, time.Now)
	// The server serves on the socket it inherited (DISPATCH_LISTEN_FD) or binds its address, and
	// does either before serving, so a socket it cannot serve on or an address it cannot take ends
	// the process with 1: a supervisor must not read a port clash as a clean stop.
	var listener net.Listener
	var err error
	if boot.ListenSocket != nil {
		listener, err = listenfd.Adopt(*boot.ListenSocket)
	} else {
		listener, err = net.Listen("tcp", boot.ListenAddr)
	}
	if err != nil {
		slog.Error("dispatch: listen", "addr", boot.ListenAddr, "error", err)
		exitAfterIntakes()
	}
	// The registry row carries the document schema numbers this build reads and creates,
	// which every process's document socket admission reads; the identity of its embedder, "" with
	// none, the same string the embedding queue compares stored vectors with, from which every
	// process's queue takes the one identity that embeds and drops (embedqueue, active.go); and
	// whether it stores files in a bucket, which keeps an upload's bytes in its row as well while
	// any live process has none, and refuses backfill-files meanwhile.
	embedderIdentity := ""
	if embedder != nil {
		embedderIdentity = embedder.Identity()
	}
	registration, err := joinRegistry(ctx, database, processes.Instance{
		Commit:           buildCommit,
		DashboardBuild:   dashboardBuild.Build,
		SigningKeys:      signingKey.Fingerprints(),
		SchemaVersion:    pmdoc.SchemaVersion(),
		SchemaCreatable:  pmdoc.SchemaCreatable(),
		EmbedderIdentity: embedderIdentity,
		FileStore:        fileStore != nil,
	}, registryPruneLeases, announcer)
	if err != nil {
		// A deploy that stops this process while the registration waits for a refusing peer's
		// heartbeat to lapse (processes.Register's wait, up to a live window and a heartbeat) stops
		// a process that has served nothing: a clean stop, not a failed start.
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			waitIntakes()
			waitFill()
			waitCounts()
			waitCancel()
			slog.Info("dispatch: stopped while waiting for admission to the registry of live server processes")
			return
		}
		slog.Error("dispatch: register this server process", "error", err)
		exitAfterIntakes()
	}
	// From here a reinstall that moves the schema refreshes this row before it closes the
	// document sockets; the refresh after it covers a reinstall that came after the registration
	// read the numbers and before the installer could reach the registration.
	registered.Store(registration)
	refreshRegistrySchema(ctx, registration)
	// The CI reconcile loop started before this, so it has been reading the holder and finding
	// nothing; from here each of its passes records its counts under this process's row.
	ciInstance.set(registration.ID)
	// The registry admitted this process, so it serves: the keyword fill and the coverage counts
	// loop, whose goroutines prepareServer started, begin.
	close(serving)
	// The importer's flights outlive the ticker's context, so they are closed inside the
	// background wait: shutdown runs it before waitUntilIdle and pool.Close, and a sync still
	// fetching then would write into a closing pool. The keyword fill is waited for here too, so
	// its hold is released before the pool closes, and so is the coverage counts loop, whose
	// statement in flight rolls back through the pool, and the merge-group cancel's worker, which
	// releases through the pool the events it left waiting.
	waitBackground := func() {
		background.Wait()
		appCtx.Architecture().Close()
		waitFill()
		waitCounts()
		waitCancel()
	}
	httpDrain := cmp.Or(boot.HTTPDrain, httpDrainBeforeDocuments)
	exitDeadline, err := serveUntilStopped(ctx, cancel, server, listener, documentService, database.Pool, background.ArmExit, waitBackground, waitIntakes,
		deregisterAfterDrain(registration), registration.Lost(), outboxStopped, httpDrain, shutdownProbes(boot.ShutdownProbe))
	state.exitDeadline = exitDeadline
	if err != nil {
		slog.Error("dispatch: serve", "error", err)
		os.Exit(1)
	}
}

const (
	// defaultListenPort is the port when DISPATCH_PORT is unset; listenAddress joins it to the host.
	defaultListenPort = "8766"
	// defaultEnvoyURL is the Envoy listener when ENVOY_URL is unset: this machine's.
	defaultEnvoyURL   = "http://127.0.0.1:9020"
	readHeaderTimeout = 10 * time.Second
	// idleTimeout is how long the server keeps an idle client connection open. An internal
	// Application Load Balancer keeps an idle connection to a backend for 600 seconds, a value
	// Google fixes, and asks for a backend idle timeout above it ("Backend HTTP keepalive timeout"
	// on Google's internal Application Load Balancer page): a server that closes first can close a
	// connection the balancer has just sent a request on, and that request fails with a 502. So
	// this is 650 seconds, above the balancer's 600 (conn_age_test.go holds it there).
	idleTimeout = 650 * time.Second
)

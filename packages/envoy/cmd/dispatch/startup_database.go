package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/dispatch/api"
	"github.com/sjawhar/envoy/internal/dispatch/dashboard"
	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/files"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc/schemanodes"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

func (startup *startupState) openDatabase() {
	ctx, boot, appCfg := startup.ctx, startup.boot, startup.appCfg
	database, err := store.Open(ctx, boot.DatabaseURL)
	if err != nil {
		slog.Error("dispatch: open database", "error", err)
		os.Exit(1)
	}
	if err := database.Migrate(ctx); err != nil {
		slog.Error("dispatch: migrate database", "error", explainMigrateError(err))
		os.Exit(1)
	}
	logExtensionVersions(ctx, database.Pool, slog.Default(), "pg_textsearch")

	// A test process told to creates the elements its manifest stages for the next version. The
	// switch is set before the first install and is apart from the manifest, so no reinstall
	// clears it.
	if boot.CreateStaged {
		pmdoc.CreateStagedForTest()
		slog.Warn(createStagedLine, "setting", "DISPATCH_TEST_CREATE_STAGED=1")
	}
	// A type is a node of the store, and the schema this process validates writes against and
	// serves to an editor is built from those nodes (migration 20261109051232). The first
	// install is here, beside the migration run: a process serving on a schema that is not the
	// store's would hold documents to types the deployment has moved on from, so a failure
	// stops the boot as a failed migration does. The reinstall on each change is a loop of its
	// own, started beside the other woken loops in startStoreLoops. Each opens the pool's
	// transactions, so each marks its context for the pool's nested-acquire guard
	// (store.WithTransactionTracking).
	if err := schemanodes.InstallFromStore(store.WithTransactionTracking(ctx), database.Pool); err != nil {
		slog.Error("dispatch: install the block schema from the store", "error", err)
		os.Exit(1)
	}

	// The change rows a Legion write recorded in the change log's outbox and never moved into
	// delivery_changes, its process killed between its commit and its drain, are moved before
	// this process serves (delivery.DrainPending, migration 20261117100001). While any process is
	// alive, the next drain of any process moves them (delivery.DrainPending states the bound);
	// this boot is what moves them when none was alive, and its drain's notification wakes every
	// hub listening by then. A drain that fails is logged and the boot goes on: the hub drains
	// before each read, and each Legion facts pass after its commit.
	if moved, err := delivery.DrainPending(ctx, database.Pool); err != nil {
		slog.Warn("dispatch: move the delivery changes left pending into the change log; the hub's and the facts consumer's drains move them", "error", err)
	} else if moved > 0 {
		slog.Info("dispatch: moved the delivery changes left pending into the change log", "moved", moved)
	}

	// The rename pairs are read once, here, before any part that reads them is built: the API,
	// the delivery reconcile and intakes and the CI reconcile are each given this one value
	// (refs.Renames). The delivery reconcile, the intakes and the merge window share the one
	// Attributor built of it here (delivery.NewAttributor), and the API builds its own of the same
	// pairs (api.NewDeps).
	// A read that fails does not stop the boot: it is logged, it is one failure in the rename
	// pass's summary (renameRepositories, which main runs after prepareServices), and the process
	// serves with no pairs, so an old name reads as a repository of its own until a later boot
	// reads the pairs.
	renamesCtx, cancelRenames := context.WithTimeout(ctx, repoRenamesReadTimeout)
	renamePairs, renamesErr := store.ReadRepoRenames(renamesCtx, database.Pool)
	cancelRenames()
	if renamesErr != nil {
		slog.Error("dispatch: read the renamed repositories' pairs; serving with none", "error", renamesErr)
	}
	renames := refs.NewRenames(renamePairs)
	// The repositories the merge window runs for: DISPATCH_MERGE_WINDOW_REPOS, and none where the
	// App's key is missing, since the window then does not run (githubapp.New answers no client, and
	// the same list starts the window in startGitHubLoops). Both Attributors take this one list,
	// this process's and the API's (built.MergeWindowRepos), so every writer that marks a link owes
	// the window the same reads, and a window that does not run is owed none. This process's also
	// takes the window's approval check, none where the window does not run: its evaluator's
	// snapshots read approval by it, and its intake asks the reconcile for reads of it.
	mergeWindow, approvalCheck := boot.MergeWindowRepos, boot.MergeWindowApprovalCheck
	if appCfg == nil || appCfg.PEM == "" {
		mergeWindow, approvalCheck = nil, mergewindow.ApprovalCheck{}
	}
	attributor := delivery.NewAttributor(renames).WithMergeWindow(mergeWindow).WithApprovalCheck(approvalCheck)

	// document_search (migration 20261101182447) holds each document's latest search vector,
	// 20261101182454's trigger keeps it in step from the deploy on, and this fills it for the
	// documents stored before that. It runs here, in committed batches, rather than as migration
	// 20261101182501: one transaction over artifact_versions measured 35.5 s on a
	// production-shaped database, and 20261101182454's trigger makes every concurrent version
	// write to a document the pass has already written wait that whole transaction out
	// (20261101182501's comment holds the measurement).
	//
	// A failure stops the boot, unlike the count below: this release's search reads
	// document_search alone, so a process that served with the table unfilled would answer a
	// search with documents missing. The rolling deploy keeps that correct - the release
	// before this one serves every request until this process has filled the table and begins
	// serving.
	if filled, err := database.FillDocumentSearch(ctx); err != nil {
		slog.Error("dispatch: fill document_search for the documents stored before this release", "error", err)
		os.Exit(1)
	} else if filled > 0 {
		slog.Info("dispatch: filled document_search for the documents stored before this release", "rows", filled)
	}

	// session_titles (migration 20261117100008) holds each session's newest stamped title,
	// 20261117100015's trigger keeps it in step from the deploy on, and this fills it for the
	// events stored before that, in committed batches, for document_search's reason above
	// (20261117100016's comment). Production runs two replicas under `strategy: RollingUpdate`.
	// This pod listens only after the fill, so the old pods serve while it migrates and fills.
	// The old build reads titles from events, and the trigger stores the titles the old pods write.
	// A failed fill exits this pod, stops the rollout and leaves the old pods serving: with the
	// table unfilled, delivery.ResolveSessionTitles would name every earlier session by its id.
	if filled, err := database.FillSessionTitles(ctx); err != nil {
		slog.Error("dispatch: fill session_titles for the events stored before this release", "error", err)
		os.Exit(1)
	} else if filled > 0 {
		slog.Info("dispatch: filled session_titles for the events stored before this release", "rows", filled)
	}

	// issue_sessions (migration 20261204124950) holds each (issue, session) pair named by a
	// session event with its earliest created_at, 20261204124951's triggers keep it in step from
	// the deploy on, and this fills it for the events stored before that in committed batches
	// (20261204124952's comment). It must finish before any caller of the two statements that read
	// issue_sessions starts: the Legion facts consumer (legionfacts.Run) and the HTTP listener
	// (net.Listen), which serves the Legion board's PhaseWorkOf. On failure exit so the old pods
	// keep serving under RollingUpdate until the fill finishes; the old build reads events and
	// never reads issue_sessions.
	if filled, err := database.FillIssueSessions(ctx); err != nil {
		slog.Error("dispatch: fill issue_sessions for the events stored before this release", "error", err)
		os.Exit(1)
	} else if filled > 0 {
		slog.Info("dispatch: filled issue_sessions", "rows", filled)
	}

	// The decisions step's first phase (docs.DecisionStep): every asks and ask_followers row the
	// release before wrote is stated on its ask's node and marked, in committed batches, before
	// this process serves, as document_search is filled above. A reading's check of its ask takes
	// the answer from the node, which reads an ask the backfill has not stated as open, so a
	// failure stops the boot, and the release before keeps serving in a roll until this process
	// can. The process waits here for the step's lock only while the first phase owes a row, so a
	// process that holds the lock, stalled or not, keeps no boot waiting when nothing is owed. Its
	// catch-up, its count of what the restore and the conversion owe, and its later passes run on
	// its own tick (decisionStep.Run, which startStoreLoops starts): the boot reads only what the
	// first phase reads, so a table it does not need, held by another transaction, keeps no
	// process from serving.
	// kept for one release: decisions-step
	decisionStep := docs.NewDecisionStep(database, buildCommit, nil)
	// kept for one release: decisions-step
	if !boot.HoldDecisionsStep {
		if err := decisionStep.Boot(ctx); err != nil {
			slog.Error("dispatch: the decisions step's backfill", "error", err)
			os.Exit(1)
		}
	}

	// asks_anchor_artifact_id (migration 0148) indexes the anchors whose artifact_id is a
	// lower-case document id, the form every server-written anchor carries. A row an earlier
	// release stored with another spelling is left out, and settlement records no mark for it:
	// the migration refuses no such row, so the log is where its count is visible. A count that
	// fails is a log line too, never a boot that stops: the server serves without it.
	if outside, err := database.AsksOutsideAnchorArtifactIndex(ctx); err != nil {
		slog.Warn("dispatch: count the anchored asks left out of asks_anchor_artifact_id", "error", err)
	} else if outside > 0 {
		slog.Warn("dispatch: anchored asks left out of asks_anchor_artifact_id: their anchor's artifact_id is not a lower-case document id, so settlement records no mark for them", "count", outside)
	}

	webDistDir, err := defaultWebDistDir(boot.WebDist)
	if err != nil {
		slog.Error("dispatch: resolve web dist dir", "error", err)
		os.Exit(1)
	}
	// The build's assets are in the database before the process serves, before it binds its port
	// or adopts the socket DISPATCH_LISTEN_FD names, so a page of this build that another process
	// serves, during a rolling update or a rollback, finds its chunks here, and this process
	// answers another build's from there (the dashboard.Store configureRuntime gives the router). A
	// process that cannot publish exits before it is ready, and a rolling update keeps the
	// processes it would have replaced. The build is what serve registers (joinRegistry) as the
	// build this process serves, and its entry chunk what GET /api/v1/dashboard/builds answers as
	// this process's and GET /api/v2/dashboard-builds marks as serving.
	dashboardBuild, err := publishDashboard(store.WithTransactionTracking(ctx), database.Pool, webDistDir, dashboardPublishTimeout)
	if err != nil {
		slog.Error("dispatch: publish dashboard assets", "error", err)
		os.Exit(1)
	}

	// The store's construction reads no network: credentials come with the first request.
	fileStore, err := openFileStore(ctx, boot)
	if err != nil {
		slog.Error("dispatch: configure the file store", "error", err)
		os.Exit(1)
	}
	if fileStore != nil {
		slog.Info("dispatch: storing uploaded files in a bucket", "bucket", boot.FileStoreBucket)
	}
	startup.database = database
	startup.renamePairs = renamePairs
	startup.renamesErr = renamesErr
	startup.renames = renames
	startup.mergeWindow = mergeWindow
	startup.approvalCheck = approvalCheck
	startup.attributor = attributor
	startup.webDistDir = webDistDir
	startup.dashboardBuild = dashboardBuild
	startup.fileStore = fileStore
	startup.decisionStep = decisionStep
}

// defaultWebDistDir resolves the SPA build directory: configured (DISPATCH_WEB_DIST) when it is
// not empty, otherwise relative to the running binary. The binary lives at packages/envoy/dispatch
// (when built locally) or is installed elsewhere; we walk up to find packages/dispatch/web/dist.
func defaultWebDistDir(configured string) (string, error) {
	// The configured directory is made absolute and clean like every path below, so a value
	// spelled through `..` names the same directory the static handler joins requests under.
	if configured != "" {
		return filepath.Abs(configured)
	}
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	// Resolve symlinks so we get the real on-disk binary path.
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	dir := filepath.Dir(exe)
	// Walk up looking for packages/dispatch/web/dist.
	for i := 0; i < 6; i++ {
		candidate := filepath.Join(dir, "packages", "dispatch", "web", "dist")
		if info, err := os.Stat(candidate); err == nil && info.IsDir() {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	// Fall back to a sibling layout: ../../dispatch/web/dist relative to binary.
	candidate := filepath.Join(filepath.Dir(exe), "..", "..", "dispatch", "web", "dist")
	if info, err := os.Stat(candidate); err == nil && info.IsDir() {
		abs, _ := filepath.Abs(candidate)
		return abs, nil
	}
	// Last resort: cwd-relative.
	cwd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	return filepath.Join(cwd, "packages", "dispatch", "web", "dist"), nil
}

// explainMigrateError wraps a migration failure Postgres attributes to a missing CREATE
// permission on the vector extension (0072_embeddings_core.up.sql's `create extension if not
// exists vector`) with what that actually means operationally: the deployment's own bootstrap
// (the cluster's master role, which this application's migration role is not) must create the
// extension before this Dispatch ever boots against this database - a one-time ops dependency,
// not a bug in the migration retried. Every other migration failure passes through unchanged.
// Classified the same way the rest of this codebase classifies a specific Postgres failure
// (api/issue_create.go's isUniqueViolation, internal/pgmigrate/lock.go and census.go's own
// errors.As(..., &pgErr) checks): by the stable SQLSTATE code (42501, insufficient_privilege),
// not by matching the fully wrapped error's text, which a locale or Postgres version could
// change; pgErr.Message is Postgres's own unwrapped message, so the extension-name check still
// narrows to this specific failure rather than every insufficient-privilege error any migration
// could ever raise.
func explainMigrateError(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	const insufficientPrivilege = "42501"
	if !errors.As(err, &pgErr) || pgErr.Code != insufficientPrivilege || !strings.Contains(pgErr.Message, `extension "vector"`) {
		return err
	}
	return fmt.Errorf(
		"%w (this database's own migration role cannot CREATE EXTENSION; the deployment's bootstrap, "+
			"run as the cluster's master role, must install the vector extension before Dispatch boots "+
			"against this database for the first time - not something retrying the migration fixes)",
		err,
	)
}

// dashboardPublishTimeout bounds the boot's publish of its dashboard build and the prune after it.
// A first publish writes the whole build, 45 files and 5.4 MB for the dashboard of 2026-10-27; a
// restart on a stored build writes nothing.
const dashboardPublishTimeout = 60 * time.Second

// publishDashboard stores the dashboard build at webDistDir in the database
// (dashboard.Publish, stamped with buildCommit) and then prunes the builds no process needs any
// more (dashboard.Prune), both within timeout, and returns what it published: the build's id
// (routes.DashboardBuild's) and entry chunk among it. A dist with no index.html (the Go test
// rigs serve an empty directory) publishes nothing, logs that it did not, and returns the zero
// Published, whose empty build and entry say this process serves no dashboard. A failed publish
// is the error returned, and refuses the boot; a failed prune is logged and the start goes on,
// since it leaves only builds the next boot's prune deletes.
func publishDashboard(ctx context.Context, pool *store.Pool, webDistDir string, timeout time.Duration) (dashboard.Published, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	published, err := dashboard.Publish(ctx, pool, webDistDir, buildCommit)
	switch {
	case errors.Is(err, dashboard.ErrNoBuild):
		slog.Info("dispatch: no dashboard build to publish: the web dist holds no index.html", "dir", webDistDir)
	case err != nil:
		return dashboard.Published{}, err
	default:
		slog.Info("dispatch: published dashboard assets", "build", published.Build, "entry", published.Entry,
			"assets", published.Assets, "written", published.Written)
	}
	// The prune keeps every build a live server process serves (processes.Live, read here at boot)
	// beside the newest dashboard.KeepNewest. This process registers only once it listens, after
	// this, so it is not among them yet; the publish above has just renewed its build's
	// last_started_at, which puts it among the newest.
	liveBuilds, err := api.LiveDashboardBuilds(ctx, pool)
	if err != nil {
		slog.Error("dispatch: prune dashboard builds", "error", err)
		return published, nil
	}
	pruned, err := dashboard.Prune(ctx, pool, liveBuilds)
	if err != nil {
		slog.Error("dispatch: prune dashboard builds", "error", err)
		return published, nil
	}
	slog.Info("dispatch: pruned dashboard builds", "builds", pruned.Builds, "assets", pruned.Assets)
	return published, nil
}

// createStagedLine is the line a test process logs at boot when DISPATCH_TEST_CREATE_STAGED=1
// makes every element its block schema stages for the next version creatable
// (pmdoc.CreateStagedForTest).
const createStagedLine = "dispatch: this test process creates the elements its block schema stages for the next version"

// searchFillDeferredLine is the line a process logs once at boot when DISPATCH_SEARCH_FILL=off
// keeps it from starting the keyword fill.
const searchFillDeferredLine = "dispatch: the keyword fill is deferred; this process fills no keyword table"

// searchFillTables are the tables the keyword fill writes: search_text_versions, the keyword
// table, and search_text_versions_fill, its cursor. searchFillTableHoldsRow writes their names into
// SQL, so they are fixed here and never read from input. The fill's process also writes
// search_text_versions_spec, through the fill's background pass, whose rows the boot line does not
// report: the line reports whether the keyword table and its cursor hold a row, and a mark says
// nothing about whether the fill wrote, since a mark can outlive the row it names. A fill of an
// earlier build, which knows no mark, empties the keyword table of a reset log, writes the cursor
// row again and leaves the marks. Each mark carries the token of the cursor row it was written
// under, and the cursor row written again takes a new one, so the keyword relation
// (store.TextVersions) reads each such mark as none; the first sweep of the next hold of this
// build's pass deletes them, and the restore (envoy-dispatch keyword-versions-restore) deletes
// them and writes no row. A reset of this build's fill deletes every mark.
var searchFillTables = [...]string{"search_text_versions", "search_text_versions_fill"}

// searchFillReadBounds are the three bounds of each read of searchFillTableRows. Each read sets
// lock_timeout and statement_timeout in a transaction of its own, so Postgres itself ends a read
// that waits for a lock on its table (55P03, after lock) or that runs on for any reason (57014,
// after statement), and no read is left running at the server once the boot moves on. client is
// the client's own deadline for each table, for a server that answers nothing: pgx then closes the
// connection and asks the server to cancel the statement. The two reads run one after the other
// before the server listens, so they delay the boot by at most twice client in all; a lock on a
// table alone delays it by about lock for that table. A test process may stage client past its run
// instead (bootConfig.SearchFillReadTimeout).
type searchFillReadBounds struct{ lock, statement, client time.Duration }

// A deployment's lock timeout of the reads, and the margins the other two bounds keep past it. The
// statement timeout sits searchFillTableStatementMargin past the lock timeout, so a read that waits
// for a lock ends with 55P03 and never 57014. The client's deadline also covers taking a connection
// from the pool, a dial or a wait for a free one included, so it sits searchFillTableClientMargin
// past the statement timeout: a slow dial still leaves the server's own errors to end the read.
// A deployment's bounds are 5, 6 and 10 s.
const (
	searchFillTableLockTimeout     = 5 * time.Second
	searchFillTableStatementMargin = time.Second
	searchFillTableClientMargin    = 4 * time.Second
)

// searchFillTableLockTimeoutFloor is the shortest lock timeout resolveBootConfig takes from
// DISPATCH_TEST_SEARCH_FILL_LOCK_TIMEOUT. searchFillTableHoldsRow sends each timeout to Postgres in
// whole milliseconds, and Postgres reads a lock_timeout of 0 as no lock timeout, so a shorter one
// would leave a read that waits for a lock to end at the statement timeout, with 57014 and not
// 55P03.
const searchFillTableLockTimeoutFloor = time.Millisecond

// searchFillBounds are the read bounds with lock as the lock timeout, and zero is a deployment's,
// searchFillTableLockTimeout (bootConfig.SearchFillLockTimeout, which only a test process sets,
// and never below searchFillTableLockTimeoutFloor). The other two bounds keep their margins past
// it whatever lock is, so no setting can order them otherwise.
func searchFillBounds(lock time.Duration) searchFillReadBounds {
	if lock <= 0 {
		lock = searchFillTableLockTimeout
	}
	statement := lock + searchFillTableStatementMargin
	return searchFillReadBounds{lock: lock, statement: statement, client: statement + searchFillTableClientMargin}
}

// searchFillTableRows answers the deferral line's fields that say whether each of
// searchFillTables holds a row: <table>_rows=none or some, read by searchFillTableHoldsRow within
// bounds, the client's deadline armed on clk. A read that fails, a timeout included, gives
// <table>_rows=unknown and the error in <table>_rows_error, and the boot goes on: the line reports
// the tables and never decides whether the process starts. The line is how a deployment learns,
// from the boot log alone, that a process booted with the fill off found both tables empty.
func searchFillTableRows(ctx context.Context, pool *store.Pool, clk bootClock, bounds searchFillReadBounds) []any {
	fields := make([]any, 0, 4*len(searchFillTables))
	for _, table := range searchFillTables {
		key := table + "_rows"
		holdsRow, err := searchFillTableHoldsRow(ctx, pool, clk, table, bounds)
		switch {
		case err != nil:
			fields = append(fields, key, "unknown", key+"_error", err.Error())
		case holdsRow:
			fields = append(fields, key, "some")
		default:
			fields = append(fields, key, "none")
		}
	}
	return fields
}

// searchFillTableHoldsRow reads whether table holds a row by
// `select exists(select 1 from public.<table>)`, which reads no column and stops at the first
// visible row; it may scan dead rows before that one, which the statement timeout bounds. It reads
// in a read-only transaction of its own that first sets bounds' lock and statement timeouts, local
// to that transaction, under bounds' client deadline armed on clk: clock.Real in main, and a test's
// clocktest.Fake that the test never moves, so only Postgres's own timeouts end the read. The read
// takes ACCESS SHARE on the table and holds it until that transaction rolls back (the deferred
// Rollback) or its connection ends, normally milliseconds after the read; no statement timeout
// bounds how long it holds it. Row writes go on beside it, but a TRUNCATE or another statement that
// wants ACCESS EXCLUSIVE waits behind it for that long.
func searchFillTableHoldsRow(ctx context.Context, pool *store.Pool, clk bootClock, table string, bounds searchFillReadBounds) (bool, error) {
	ctx, cancel := clk.WithTimeout(ctx, bounds.client)
	defer cancel()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `select set_config('lock_timeout', $1, true), set_config('statement_timeout', $2, true)`,
		fmt.Sprintf("%dms", bounds.lock.Milliseconds()),
		fmt.Sprintf("%dms", bounds.statement.Milliseconds())); err != nil {
		return false, err
	}
	var holdsRow bool
	err = tx.QueryRow(ctx, "select exists(select 1 from public."+table+")").Scan(&holdsRow)
	return holdsRow, err
}

// openFileStore is the uploaded-file store boot names (files.Open: gs://<bucket> is a Cloud
// Storage bucket, a bare name an S3 bucket), or nil when DISPATCH_FILE_STORE_BUCKET is unset,
// which keeps every file in Postgres. A nil interface, never a typed nil, so every caller's nil
// check reads the setting.
func openFileStore(ctx context.Context, boot bootConfig) (files.Store, error) {
	if boot.FileStoreBucket == "" {
		return nil, nil
	}
	return files.Open(ctx, boot.FileStoreBucket)
}

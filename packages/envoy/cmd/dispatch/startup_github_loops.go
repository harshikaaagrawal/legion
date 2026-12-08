package main

import (
	"cmp"
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/sjawhar/envoy/githubrate"
	"github.com/sjawhar/envoy/internal/buildversion"
	"github.com/sjawhar/envoy/internal/dispatch/architecture"
	"github.com/sjawhar/envoy/internal/dispatch/cireconcile"
	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/ratelimit"
	"github.com/sjawhar/envoy/internal/dispatch/githubreads"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	mergecancel "github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/conflicts"
	"github.com/sjawhar/envoy/internal/dispatch/redeliver"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/redact"
)

func (startup *startupState) startGitHubLoops() (closeWatch func()) {
	ctx, database, appCfg := startup.ctx, startup.database, startup.appCfg
	boot, natsClient, gitHubCalls := startup.boot, startup.natsClient, startup.gitHubCalls
	appCtx, mergeWindow, attributor, broker := startup.appCtx, startup.mergeWindow, startup.attributor, startup.broker
	approvalCheck := startup.approvalCheck
	leases, wakes := startup.leases, startup.wakes
	gitHubReadsWake, windowRefreshWake := wakes.gitHubReads, wakes.windowRefresh
	mergeWindowWakes, mergeGroupCancelWake := wakes.mergeWindow, wakes.mergeGroupCancel
	redeliverLeases, ciReconcileLeases, ciVerifyLeases := leases.redeliver, leases.ciReconcile, leases.ciVerify
	windowReconcileLeases, mergeWindowLeases := leases.windowReconcile, leases.mergeWindow
	architectureImportLeases := leases.architectureImport
	// Each of the four loops that read GitHub under a lease - the webhook redelivery sweep, the CI
	// reconcile and the architecture import below, and the delivery reconcile startDelivery starts
	// - records its newest attempt in the record of GitHub reads (githubreads,
	// store.GitHubReadAttempts) when its pass ends, and this process keeps a copy of the record,
	// loaded at start and again at every write any process makes (the wake configureWakes
	// registers), which GET /healthz answers from (gitHubReads), so the probe sends the database
	// nothing. Without the GitHub App no loop reads GitHub, and there is nothing to record or keep.
	var (
		recordGitHubRead githubreads.Recorder
		gitHubReadCopy   *githubreads.Copy
	)
	if appCfg != nil {
		attempts := store.NewGitHubReadAttempts(database.Pool)
		recordGitHubRead = attempts.Record
		gitHubReadCopy = &githubreads.Copy{}
		go gitHubReadCopy.Run(ctx, attempts.All, gitHubReadsWake, slog.Default())
	}

	sweeper, err := webhookSweeper(natsClient, database, appCfg, boot.GitHubAPIBase, boot.NATSReplicas)
	if err != nil {
		slog.Error("dispatch: open webhook redelivery", "error", err)
		os.Exit(1)
	}
	redeliveryInterval := redeliver.Interval
	if boot.RedeliveryInterval > 0 {
		redeliveryInterval = boot.RedeliveryInterval
	}
	if sweeper != nil {
		sweeper.GitHubReads = recordGitHubRead
		slog.Info("dispatch: redelivering the GitHub App webhook's failed deliveries", "client_id", appCfg.ClientID, "interval", redeliveryInterval)
		go sweeper.Run(ctx, redeliveryInterval, redeliverLeases)
	} else {
		slog.Info("dispatch: webhook redelivery off: it needs NATS and the GitHub App private key")
	}

	// A webhook that never arrived leaves a head's record behind GitHub. Every interval one
	// process takes up the open pull request heads an event moved since a pass last looked, and
	// beside a listener of the release before, where the process knows which listener ran in the
	// last hour, every open head, and reads from GitHub those whose record does not carry them
	// (cireconcile.Reconciler.Pass): a head no webhook reached, a fork's head, a head whose record
	// no webhook has marked (every record written before this release, until a webhook of the head
	// marks it), and a head whose record holds no check run. No pass lists a repository's open pull
	// requests, so a run missed whole on a head other webhooks recorded, and a head whose
	// pull_request event was lost, are not repaired. It is a timer over rows the `pull_request`
	// events write, so beside a listener that marks records a pass with no unread head reads
	// nothing of GitHub for heads. After the heads it lists the runs of the two CI-results
	// workflows of each project's default repository
	// created since its last listing of them, never before 7 days ago, and in a process's first
	// pass and once a day after those of the last 72 days, the longest a run can hold a fresh
	// report after a re-run (cireconcile.CIResultsSweepReach), and reads each completed run whose
	// latest attempt no read is recorded of, at most 100 a pass (cireconcile's readCIResultsRuns),
	// with the reader ciReconciler builds on the pass's own client and the rename pairs openDatabase
	// read.
	ciReconcileInterval := cireconcile.Interval
	if boot.CIReconcileInterval > 0 {
		ciReconcileInterval = boot.CIReconcileInterval
	}
	// The interval is the pass's own bound as well as the loop's period: a pass ends on that
	// bound with the heads it did not reach still unread for the next, so the loop's lease is
	// free when the next pass is due. ciInstance is filled in once serve registers this process,
	// and each pass records its counts in ci_reconcile_passes under the id it then holds.
	ciInstance := &registeredInstance{}
	// The CI reconciler's writers share one verify requests watch for the process's life.
	ciVerifyWatch := newCIVerifyWatch()
	// The closure reads startup.exitDeadline when main's deferred call runs it, after serve sets it
	// on the serving path; a boot return reads zero and keeps endCIVerifyWatch's 5 s cap.
	closeWatch = func() { endCIVerifyWatch(ciVerifyWatch.End, startup.exitDeadline) }
	returned := false
	defer func() {
		if !returned {
			closeWatch()
		}
	}()
	reconciler, err := ciReconciler(natsClient, database, appCfg, boot.GitHubAPIBase, boot.VerdictAppID, ciReconcileInterval, ciInstance, gitHubCalls, ciVerifyWatch, startup.renames)
	if err != nil {
		slog.Error("dispatch: open the CI reconcile pass", "error", err)
		os.Exit(1)
	}
	if reconciler != nil {
		slog.Info("dispatch: reconciling the CI records GitHub's webhook never delivered", "client_id", appCfg.ClientID, "interval", ciReconcileInterval)
		if boot.VerdictAppID == "" {
			slog.Info("dispatch: CI reconcile trusts no tester or architect runs and leaves out no verdict App's check suites: both verdict App settings are unset; set DISPATCH_VERDICT_APP_ID to the listener's ENVOY_VERDICT_APP_ID. It still records only the suites of GitHub Actions or of no App")
		}
		reconciler.GitHubReads = recordGitHubRead
		// ciReconcileFirstTick selects when the loop first tries to run a leased pass.
		ciReconcileFirstTick := duty.TickAfterInterval
		if boot.CIReconcileAtStart {
			ciReconcileFirstTick = duty.TickAtStart
		}
		// The period argument is what makes one process serve each period (duty_passes): the
		// lease alone only keeps two passes from overlapping, and the App's budget pays for every
		// pass that runs.
		go duty.RunLeased(ctx, ciReconcileLeases, cireconcile.Lease, ciReconcileInterval, ciReconcileFirstTick, reconciler.Pass)
		// A listener with ENVOY_CI_VERIFY on publishes a head's settlement only after this loop has
		// read the head from GitHub after it asked, and every listener asks it to read a head it
		// holds on a run whose end may be lost (cistore's read requests). It lists both kinds of
		// request every VerifyInterval with no lease, and answers any it finds under a lease of its
		// own (VerifyLeases), so a pass with nothing to answer takes no lease connection and logs
		// nothing, and a reconcile pass that runs for minutes holds none back.
		reconciler.VerifyLeases = ciVerifyLeases
		go duty.RunWoken(ctx, duty.WokenLoop{
			MinGap: cireconcile.VerifyInterval,
			Pass:   reconciler.Verify,
		})
	} else {
		slog.Info("dispatch: CI reconcile off: it needs NATS and the GitHub App private key")
	}
	switch {
	case len(mergeWindow) > 0:
		window := delivery.NewWindowReconcile(database.Pool, appCtx.GitHub(), &windowCIRecords{client: natsClient}, mergeWindow, slog.Default()).
			WithHeads(attributor, broker).WithApprovalCheck(approvalCheck)
		// The reconcile's runner alone takes the refresh wake (delivery.MergeWindowRefreshChannel),
		// which asks for reads of GitHub; the evaluator below is woken by the facts those reads write
		// (mergewindow.MergeWindowChannel) and by Dispatch's events, never by a request for a read.
		go window.Run(ctx, windowReconcileLeases, windowRefreshWake)
		// The window's evaluator posts the merge-window check run to each head whose verdict
		// changed, through the App, asking the conflict worker for the answers it lacks.
		evaluator := &mergewindow.Evaluator{
			Pool:      database.Pool,
			GitHub:    appCtx.GitHub(),
			Worker:    conflicts.NewClient(boot.MergeWindowWorkerURL, nil),
			Repos:     mergeWindow,
			QueueCaps: boot.MergeWindowQueueCaps,
			Log:       slog.Default(),
			Load: func(ctx context.Context, repo string, now time.Time) (mergewindow.Snapshot, error) {
				return attributor.LoadWindowSnapshot(ctx, database.Pool, repo, now)
			},
		}
		slog.Info("dispatch: merge window on", "repositories", mergeWindow, "queue_caps", boot.MergeWindowQueueCaps,
			"approval_check", approvalCheck.Name, "approval_app_id", approvalCheck.AppID, "worker", redact.URL(boot.MergeWindowWorkerURL))
		go mergewindow.Run(ctx, evaluator, mergeWindowLeases, mergeWindowWakes...)
	case len(boot.MergeWindowRepos) > 0:
		slog.Info("dispatch: merge window off: its reconcile and its evaluator need the GitHub App private key", "repositories", boot.MergeWindowRepos)
	}

	// The merge-group cancel's own App client (DISPATCH_MERGE_GROUP_CANCELS, DISPATCH_CANCEL_APP_*),
	// built only when the list names an entry, on the GitHub rate limits every process shares and
	// the process's one count of its calls to GitHub. No reader of the API's client is handed it:
	// the cancel worker is its one reader. The worker is a woken loop with no lease, whose durable
	// claim on each event is the one exclusion between processes (mergecancel.Worker), so it
	// reserves nothing of the lease pool. It runs only beside the App's key: without it the
	// delivery intakes, which record the events it works, are idle (delivery.StartIntakes).
	mergeGroupCancel, err := boot.mergeGroupCancelClient(ratelimit.New(database.Pool), gitHubCalls)
	if err != nil {
		slog.Error("dispatch: build the merge-group cancel App client", "error", err)
		os.Exit(1)
	}
	shownCancels := make([]string, len(boot.MergeGroupCancels))
	for i, entry := range boot.MergeGroupCancels {
		shownCancels[i] = entry.Repo + "/" + entry.Workflow
	}
	// cancelStopped is closed once the merge-group cancel's worker has stopped: its Run returns
	// once ctx is cancelled and its last pass has returned, after it has released through the pool
	// the events it left waiting (mergecancel.ReleaseWaiting). It is closed from the start where no
	// worker runs, so nothing waits for it. Every way out that waits for the keyword fill waits for
	// it too (waitCancel), before the pool closes.
	cancelStopped := make(chan struct{})
	switch {
	case mergeGroupCancel != nil && appCtx.GitHub() == nil:
		slog.Info("dispatch: merge group cancel off: the delivery intake that records its events needs the GitHub App private key", "entries", shownCancels)
		close(cancelStopped)
	case mergeGroupCancel != nil:
		slog.Info("dispatch: merge group cancel on", "entries", shownCancels, "app_id", boot.CancelApp.ID,
			"commit", buildCommit, "build", buildversion.String())
		go func() {
			defer close(cancelStopped)
			(&mergecancel.Worker{DB: database.Pool, GitHub: mergeGroupCancel, Entries: boot.MergeGroupCancels, Wake: mergeGroupCancelWake}).Run(ctx)
		}()
	default:
		close(cancelStopped)
	}
	// waitCancel waits for the merge-group cancel's worker to stop; only a cancelled ctx stops it.
	startup.waitCancel = func() { <-cancelStopped }

	appCtx.Architecture().GitHubReads = recordGitHubRead
	go architecture.Run(ctx, appCtx.Architecture(), architectureImportLeases, boot.ArchitectureImportAtStart)

	// The GitHub rate reading: every 10 minutes, and once in the last minute before each counter
	// resets, one github_rate_reading line for each installation of the App, through a JSON logger
	// of its own, so a log store reads the line's fields where the rest of the log is text. It reads
	// with the API's client, which counts on gitHubCalls with the CI reconcile's, and needs the
	// App's private key.
	if gitHub := appCtx.GitHub(); gitHub != nil {
		slog.Info("dispatch: reading the GitHub rate counters of each installation of the App", "client_id", appCfg.ClientID, "interval", githubrate.Interval)
		go runRateReading(ctx, gitHub, slog.New(slog.NewJSONHandler(os.Stderr, nil)),
			cmp.Or(boot.RateReadingBeforeReset, githubrate.BeforeReset))
	} else {
		slog.Info("dispatch: GitHub rate reading off: it needs the GitHub App private key")
	}
	startup.recordGitHubRead = recordGitHubRead
	startup.gitHubReadCopy = gitHubReadCopy
	startup.sweeper = sweeper
	startup.ciInstance = ciInstance
	startup.reconciler = reconciler
	returned = true
	return closeWatch
}

// mergeGroupCancelClient is the merge-group cancel's own App client, built through
// githubapp.NewCancelClient for boot.CancelApp only when boot.MergeGroupCancels names an entry, on
// limits, the GitHub rate limits every process shares, and counted, the process's one count of its
// calls to GitHub; nil otherwise, so a process with the cancel off holds no cancel client, starts
// no cancel worker and makes no call as the cancel App. It is apart from the API's client
// (appCtx.GitHub()), the cancel worker is its one reader, and building it sends nothing.
func (boot *bootConfig) mergeGroupCancelClient(limits githubapp.Limits, counted *githubrate.Counter) (*githubapp.CancelClient, error) {
	if len(boot.MergeGroupCancels) == 0 {
		return nil, nil
	}
	return githubapp.NewCancelClient(boot.CancelApp, boot.GitHubAPIBase, githubapp.WithLimits(limits), githubapp.WithRateCounter(counted))
}

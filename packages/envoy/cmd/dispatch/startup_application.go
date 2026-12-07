package main

import (
	"context"
	"errors"
	"log/slog"
	"os"

	"github.com/sjawhar/envoy/internal/dispatch/api"
	"github.com/sjawhar/envoy/internal/dispatch/routes"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

func (startup *startupState) buildAppContext() bool {
	ctx, database, documentService := startup.ctx, startup.database, startup.documentService
	broker, boot, built := startup.broker, startup.boot, startup.built
	parentStatusFixLeases := startup.leases.parentStatusFix
	// R25's one-time fix, with DISPATCH_PARENT_STATUS_RULE on (api.RunParentStatusFixAtBoot): one
	// process unlinks each open issue from its done parent and moves each not-started ancestor of an
	// issue in work to in_progress, under the lease parent-status-fix, and then records that it ran.
	// A process that finds the lease held waits for that record. The fix runs here, before the
	// outbox, every loop and the listen, so the server takes no write and no loop writes until it is
	// over. With the setting off it reads and writes nothing. A stop during the wait is a clean stop,
	// as one during the registry's admission wait in serve is; a step that fails ends the boot with
	// no record, and the next boot plans again from what stands.
	parentStatusRule, err := api.RunParentStatusFixAtBoot(store.WithTransactionTracking(ctx),
		api.Deps{Store: database, Docs: documentService, Events: broker}, parentStatusFixLeases, boot.ParentStatusRule)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			slog.Info("dispatch: stopped while waiting for the parent status fix")
			return false
		}
		slog.Error("dispatch: run the parent status fix", "error", err)
		os.Exit(1)
	}
	// Every project has an owner: a project the access migration left with none is given to
	// DISPATCH_PROJECT_OWNER_FALLBACK's full member, recorded as an operator's grant is
	// (giveOwnerlessProject), and while one still has none the boot refuses, naming each and both
	// repairs. The grant appends events, so it runs after every step of the boot that takes the copy
	// lock (restoreDecidedWordings, which main runs before this stage, and the parent status fix
	// just before it), and before the outbox, every loop and the listen, so the server serves no
	// project without an owner.
	if err := store.EnsureProjectOwners(store.WithTransactionTracking(ctx), database.Pool, boot.ProjectOwnerFallback, giveOwnerlessProject); err != nil {
		slog.Error("dispatch: give every project an owner", "error", err)
		os.Exit(1)
	}
	// The app context is built only now, so the rule the fix answered reaches the server
	// (api.DepsInput through appContextOptions). Nothing above reads it.
	built.ParentStatusRule = parentStatusRule
	appCtx, err := routes.BuildAppContext(appContextOptions(boot, built))
	if err != nil {
		slog.Error("dispatch: build app context", "error", err)
		os.Exit(1)
	}
	// The asks a close or a reopen by a release older than the withdrawal left: at boot, then on an
	// interval (api.RunIssueAskRepair, in startStoreLoops). The pass restores an approval request as
	// a reopen does, so it runs on the API's own dependencies (appCtx.APIDeps), which the routes run
	// on, and never on a set built here beside them that could leave a field out. It appends events
	// and takes no copy lock, so it runs after restoreDecidedWordings, which takes the copy lock
	// (see above), and after the parent status fix, before which nothing writes.
	repairIssueAsks(ctx, appCtx.APIDeps(), issueAskRepairBootTimeout)
	startup.appCtx = appCtx
	return true
}

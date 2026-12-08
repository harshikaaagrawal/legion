package main

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/dispatch/api"
	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/embedqueue"
	"github.com/sjawhar/envoy/internal/dispatch/githubreads"
	"github.com/sjawhar/envoy/internal/dispatch/legion"
	"github.com/sjawhar/envoy/internal/dispatch/legionfacts"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	mergecancel "github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc/schemanodes"
	"github.com/sjawhar/envoy/internal/pglisten"
)

func (startup *startupState) configureWakes() {
	database, documentService := startup.database, startup.documentService
	embedder, natsClient, appCtx := startup.embedder, startup.natsClient, startup.appCtx
	appCfg, mergeWindow := startup.appCfg, startup.mergeWindow
	// This process's one shared LISTEN connection. Its name is what makes this process a member:
	// the other envoy-dispatch processes read it in pg_stat_activity (docs/room_sync.go), and only
	// one connection per process can answer for that, so the woken loops' wakes and the document
	// rooms' room sync are registered on the one hub. The delivery hub and the event stream relay
	// still hold listener connections of their own (store.Pool.Listener).
	//
	// A wake is registered only for a loop that will read it: with no embedder embedqueue.Run
	// returns at once, without NATS or the GitHub App no delivery intake starts to route by the
	// delivery settings, without NATS no Legion state intake starts to read a project's daemon on
	// a write of its Legion setting, and without the GitHub App this process keeps no copy of the
	// GitHub reads' record (startGitHubLoops), so none of those channels is LISTENed on.
	listenerHub := &pglisten.Hub{
		Owner: "dispatch",
		Dial: func(ctx context.Context) (*pgx.Conn, error) {
			return database.Pool.Dedicated(ctx, docs.ListenerApplicationPrefix+documentService.ProcessID())
		},
	}
	var embeddingsWake, settingsWake, legionSettingsWake, gitHubReadsWake <-chan struct{}
	if embedder != nil {
		embeddingsWake = listenerHub.Wake(embedqueue.WakeChannel)
	}
	excerptsWake := listenerHub.Wake(docs.ExcerptsOwedChannel)
	editNoticesWake := listenerHub.Wake(docs.EditNoticesChannel)
	eventsWake := listenerHub.Wake(api.EventsChannel)
	// The Legion facts consumer reads three feeds, so it registers a wake of its own on each:
	// the events it recomputes an issue from, the Legion state intake's records of a daemon's
	// state (each batch of state events it applied and each whole read, legion.StateChannel), and
	// the delivery changes that carry a pull request's merge time (legionfacts.Run). It reads a
	// fourth and a fifth input with no cursor, an issue's plans and its runs: a plan write signals
	// its issue's key on workflowstore.PlansChannel and a run write on workflowstore.RunsChannel,
	// which the consumer's workflow feed takes, and each connection of this hub owes the feed the
	// compare that finds a signal sent while it had none (legionfacts.ListenForWorkflow).
	factsEventsWake := listenerHub.Wake(api.EventsChannel)
	factsStateWake := listenerHub.Wake(legion.StateChannel)
	factsChangesWake := listenerHub.Wake(delivery.ChangesChannel)
	factsWorkflow := legionfacts.ListenForWorkflow(listenerHub)
	// The block schema's own wake. It is a Wake and not a Handle because the reinstall reads
	// the store, which a handler on Run's goroutine must not do (schemanodes.Installer).
	schemaWake := schemanodes.RegisterWake(listenerHub)
	if natsClient != nil && appCtx.GitHub() != nil {
		settingsWake = listenerHub.Wake(delivery.SettingsChannel)
	}
	if natsClient != nil {
		legionSettingsWake = listenerHub.Wake(legion.SettingsChannel)
	}
	if appCfg != nil {
		gitHubReadsWake = listenerHub.Wake(githubreads.Channel)
	}
	var windowRefreshWake <-chan struct{}
	var mergeWindowWakes []<-chan struct{}
	if len(mergeWindow) > 0 {
		windowRefreshWake = listenerHub.Wake(delivery.MergeWindowRefreshChannel)
		// The evaluator wakes on writes of window facts and on events, which carry priority,
		// board rank or issue link changes.
		mergeWindowWakes = []<-chan struct{}{listenerHub.Wake(mergewindow.MergeWindowChannel), listenerHub.Wake(api.EventsChannel)}
	}
	// The merge-group cancel's worker wakes on each event the delivery intake records, or opens
	// again, for it (mergecancel.Channel), and at each due time its passes return; registered only
	// where DISPATCH_MERGE_GROUP_CANCELS names an entry and the App's key is present, the one case
	// the worker runs.
	var mergeGroupCancelWake <-chan struct{}
	if len(startup.boot.MergeGroupCancels) > 0 && appCtx.GitHub() != nil {
		mergeGroupCancelWake = listenerHub.Wake(mergecancel.Channel)
	}
	// The deploy fan-out's wake: a deploy write that owes deploy.recorded events signals it at
	// its commit, and each process's worker takes the deploys that owe them (delivery.RunDeployFanOut).
	deployFanOutWake := listenerHub.Wake(delivery.DeployFanOutChannel)
	// The keyword fill's own wakes (textversions.Run): a commit that wrote an event wakes its
	// holder's next pass, and a hold's release its standby's next try for the hold. A Wake is a
	// channel of its own with one buffered signal, which one reader takes, so the fill registers
	// its own on api.EventsChannel rather than reading the suggestion sweep's eventsWake.
	textVersionsEventsWake := listenerHub.Wake(api.EventsChannel)
	textVersionsReleasedWake := listenerHub.Wake(duty.HoldReleasedChannel)
	startup.listenerHub = listenerHub
	startup.wakes = startupWakes{
		embeddings:           embeddingsWake,
		settings:             settingsWake,
		legionSettings:       legionSettingsWake,
		gitHubReads:          gitHubReadsWake,
		excerpts:             excerptsWake,
		editNotices:          editNoticesWake,
		events:               eventsWake,
		factsEvents:          factsEventsWake,
		factsState:           factsStateWake,
		factsChanges:         factsChangesWake,
		factsWorkflow:        factsWorkflow,
		schema:               schemaWake,
		windowRefresh:        windowRefreshWake,
		mergeWindow:          mergeWindowWakes,
		mergeGroupCancel:     mergeGroupCancelWake,
		deployFanOut:         deployFanOutWake,
		textVersionsEvents:   textVersionsEventsWake,
		textVersionsReleased: textVersionsReleasedWake,
	}
}

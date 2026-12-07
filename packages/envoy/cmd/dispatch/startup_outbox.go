package main

import (
	"context"
	"errors"
	"log/slog"
	"os"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/outbox"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/roles"
)

func (startup *startupState) startOutbox() {
	ctx, natsClient, database := startup.ctx, startup.natsClient, startup.database
	boot, broker, met := startup.boot, startup.broker, startup.met
	// The outbox runs only with NATS, so a process with NATS disabled never publishes
	// (outboxPublisher stays nil, and /healthz reports outbox_publisher false). outboxStopped is
	// closed once its Run has returned - its last batch recorded and its hold released - which
	// shutdown waits for before it closes the pool; it stays nil with no outbox.
	var outboxPublisher *outbox.Outbox
	var outboxStopped chan struct{}
	// The API server's writer of an issue message, which the outbox posts the message about the
	// events a role did not take with (outbox.Deps.PostIssueMessage). The outbox starts before the
	// API server is registered (routes.New, in prepareServer), so it reads the writer from here
	// once that has happened, and a post before it fails and is tried again on the post's own
	// back-off.
	postSystemMessage := &startup.postSystemMessage
	outboxPublishFailures := met.NewCounter(
		"envoy_dispatch_outbox_publish_failures_total",
		"Destinations of an outbox publish attempt that were not reached, by reason: denied (the server refused the send under the connection's own publish permissions), refused (NATS refuses it however often it is retried), unanswered (NATS took the forward and the stream did not acknowledge the copy it stored, which is the whole of a forward's answer) or failed (every other failure)",
	)
	// The holds beside the failures: a role-routed event whose holder is not answering is waiting
	// for that session, with nothing sent and nothing failed, so it is counted here rather than
	// under the publish failures an operator alerts on (outbox.Deps.RoleForwardsHeld).
	outboxRoleForwardsHeld := met.NewCounter(
		"envoy_dispatch_outbox_role_forwards_held_total",
		"Role forwards an event's holder resolution held pending with nothing sent, by the holder's state: unresponsive (the holder is past the live window), undated (nothing dates the holder) or unresolved (the role claim or the holder's session could not be read)",
	)
	if natsClient != nil {
		outboxPool, err := database.Pool.Outbox()
		if err != nil {
			slog.Error("dispatch: open the events outbox's pool", "error", err)
			os.Exit(1)
		}
		// One reader of the role and session buckets serves both: a role route's holder is read
		// straight from the buckets on the bus client's connection, with no watcher, and judged
		// by the windows this deployment gave its listeners (roleHolderWindows).
		holders := roles.NewBuckets(natsClient, boot.RoleHolderWindows)
		outboxPublisher = outbox.New(outbox.Deps{
			Store:      &store.Store{Pool: outboxPool},
			Publisher:  natsClient,
			Broker:     broker,
			Listen:     database.Pool.Listener,
			RoleClaims: holders,
			Sessions:   holders,
			KeptLanes:  natsClient,
			PostIssueMessage: func(ctx context.Context, actor model.Actor, message model.SystemMessage) (string, error) {
				post := postSystemMessage.Load()
				if post == nil {
					return "", errors.New("the API server is not registered yet")
				}
				return (*post)(ctx, actor, message)
			},
			PublishFailures:  outboxPublishFailures,
			RoleForwardsHeld: outboxRoleForwardsHeld,
			Metrics:          met,
		})
		outboxStopped = make(chan struct{})
		go func() {
			defer close(outboxStopped)
			outboxPublisher.Run(ctx)
		}()
	}
	startup.outboxPublisher = outboxPublisher
	startup.outboxStopped = outboxStopped
}

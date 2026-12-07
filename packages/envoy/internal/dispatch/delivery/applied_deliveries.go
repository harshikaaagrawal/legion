package delivery

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// A GitHub delivery can reach the intake more than once: NATS hands an envelope back after a
// handler error, and Dispatch's redelivery sweep asks GitHub to send the deliveries of the last
// three days again. applied_deliveries records each effect a delivery applied, keyed by GitHub's
// delivery id (the envelope's SourceEventID) and the effect's name, in the transaction of the
// effect: a delivery seen again writes none of the effects it applied, and a failed apply records
// nothing, so its redelivery applies it again. The reconcile's own writes carry no delivery and
// are not keyed.

// The effects a delivery applies, each one write of its own: a pull request's head row with the
// attribution event it appends, its delivery row, a run, its jobs, each issue.deployed a delivery
// writes, and the production deploys it records.
const (
	effectPullRequestHead = "pull_request_head"
	effectAttribution     = "attribution_event"
	effectPullRequest     = "pull_request"
	effectRun             = "run"
	effectRunJobs         = "run_jobs"
	effectDeployedEvent   = "deployed_event"
	effectDeployRecorded  = "deploy_recorded"
)

// AppliedDeliveriesKept is how long a delivery's effects stay recorded: more than twice the three
// days of deliveries the redelivery sweep asks GitHub for (redeliver/index.go keeps 72 hours).
const AppliedDeliveriesKept = 7 * 24 * time.Hour

type deliveryIDKey struct{}

// withDeliveryID is ctx carrying the GitHub delivery whose envelope the intake handles: every
// effect written under it is written once for that delivery (appliedOnce, claimEffect).
func withDeliveryID(ctx context.Context, delivery string) context.Context {
	if delivery == "" {
		return ctx
	}
	return context.WithValue(ctx, deliveryIDKey{}, delivery)
}

// deliveryIDOf is the delivery ctx carries, "" for none.
func deliveryIDOf(ctx context.Context) string {
	delivery, _ := ctx.Value(deliveryIDKey{}).(string)
	return delivery
}

// dbWriter is what a write of one effect runs on: the pool, or the transaction that records the
// effect beside it.
type dbWriter interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// claimEffect records in tx that the delivery ctx carries applied effect, and answers whether tx
// is to write the effect: false where the delivery applied it before. A ctx with no delivery claims
// nothing and answers true.
func claimEffect(ctx context.Context, tx pgx.Tx, effect string) (bool, error) {
	delivery := deliveryIDOf(ctx)
	if delivery == "" {
		return true, nil
	}
	tag, err := tx.Exec(ctx, `insert into applied_deliveries (delivery_id, effect) values ($1, $2)
		on conflict (delivery_id, effect) do nothing`, delivery, effect)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// appliedOnce runs write as effect of the delivery ctx carries, once: in one transaction with the
// effect's claim, and not at all where the delivery applied the effect before. A ctx with no
// delivery runs write on the pool.
func appliedOnce(ctx context.Context, pool *store.Pool, effect string, write func(q dbWriter) error) error {
	if deliveryIDOf(ctx) == "" {
		return write(pool)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	claimed, err := claimEffect(ctx, tx, effect)
	if err != nil || !claimed {
		return err
	}
	if err := write(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// PruneAppliedDeliveries deletes the records of the effects applied before before, and answers how
// many it deleted.
func PruneAppliedDeliveries(ctx context.Context, pool *store.Pool, before time.Time) (int64, error) {
	tag, err := pool.Exec(ctx, `delete from applied_deliveries where applied_at < $1`, before)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

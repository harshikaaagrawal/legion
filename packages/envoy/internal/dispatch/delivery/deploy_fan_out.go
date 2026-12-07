package delivery

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// The fan-out of a recorded deploy: each open issue with a live production or graph result of the
// deploy's repository and program gets one deploy.recorded event, which tells its readers that the
// deploy a live check compares against moved. The deploy row is the work item: fanned_out_at null
// says it still owes events, and fan_out_cursor is the last issue key a committed batch reached,
// so a worker that stopped resumes after it and no issue gets two events. No answer of a read
// waits on an event: a live check reads the deploys table itself (api's withLiveDeploy).

// DeployFanOutBatch is how many issues one fan-out transaction announces a deploy on, and so how
// many owner locks it holds at once: a writer of one of those issues waits for at most one
// batch's appends.
const DeployFanOutBatch = 50

// DeployFanOutScan is how often a worker looks for a deploy that owes events with no wake. A wake
// comes at the commit of each deploy write (DeployFanOutChannel); the scan repairs a wake lost
// while the process listened on nothing.
const DeployFanOutScan = time.Minute

// RunDeployFanOut appends the events every recorded deploy owes (FanOutDeploys) at each wake and
// at each DeployFanOutScan, until ctx ends.
func RunDeployFanOut(ctx context.Context, pool *store.Pool, broker *events.Broker, wake <-chan struct{}) {
	scan := time.NewTicker(DeployFanOutScan)
	defer scan.Stop()
	for {
		appended, err := FanOutDeploys(ctx, pool, broker)
		if err != nil && ctx.Err() == nil {
			slog.Error("dispatch delivery: announce recorded deploys; the next scan tries again", "error", err)
		}
		if appended > 0 {
			slog.Info("dispatch delivery: announced recorded deploys", "events", appended)
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-scan.C:
		}
	}
}

// FanOutDeploys appends the deploy.recorded events of every deploy that owes them, one batch of at
// most DeployFanOutBatch issues per transaction, oldest deploy first, and answers how many it
// appended. A deploy another worker is fanning out is skipped, not waited on.
func FanOutDeploys(ctx context.Context, pool *store.Pool, broker *events.Broker) (int, error) {
	total := 0
	for {
		appended, worked, err := fanOutBatch(ctx, pool, broker)
		total += appended
		if err != nil || !worked {
			return total, err
		}
	}
}

// fanOutBatch announces the oldest deploy that owes events on its next batch of issues, after its
// cursor, and moves the cursor in the same transaction, or marks the deploy fanned out once a batch
// reads fewer than DeployFanOutBatch issues. worked is false when no deploy owes events.
func fanOutBatch(ctx context.Context, pool *store.Pool, broker *events.Broker) (appended int, worked bool, err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// For no key update, so a pull_request_deploys row that names the deploy, whose foreign key
	// takes the row for key share, is not held up by a batch.
	var cursor *string
	deploy, err := scanDeploy(tx.QueryRow(ctx, `select `+deployColumns+`, fan_out_cursor from deploys
		where fanned_out_at is null order by id limit 1 for no key update skip locked`), &cursor)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	after := ""
	if cursor != nil {
		after = *cursor
	}
	issues, err := liveCheckIssues(ctx, tx, deploy.Repo, deploy.Program, after, DeployFanOutBatch)
	if err != nil {
		return 0, false, err
	}
	owners := make([]model.Event, len(issues))
	for index := range issues {
		owners[index].IssueKey = &issues[index]
	}
	if err := broker.LockOwners(ctx, tx, owners...); err != nil {
		return 0, false, err
	}
	recorded := make([]model.Event, 0, len(owners))
	for _, owner := range owners {
		owner.Type, owner.Actor = "deploy.recorded", deploy.RecordedBy
		owner.Payload = struct {
			Repo       string    `json:"repo"`
			Program    string    `json:"program"`
			Commit     string    `json:"commit"`
			DeployedAt time.Time `json:"deployed_at"`
			Source     string    `json:"source"`
		}{deploy.Repo, deploy.Program, deploy.Commit, deploy.DeployedAt, deploy.Source}
		event, err := broker.Append(ctx, tx, owner)
		if err != nil {
			return 0, false, err
		}
		recorded = append(recorded, event)
	}
	if len(issues) < DeployFanOutBatch {
		_, err = tx.Exec(ctx, `update deploys set fanned_out_at = now(), fan_out_cursor = null where id = $1`, deploy.ID)
	} else {
		_, err = tx.Exec(ctx, `update deploys set fan_out_cursor = $2 where id = $1`, deploy.ID, issues[len(issues)-1])
	}
	if err != nil {
		return 0, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, false, err
	}
	for _, event := range recorded {
		broker.Publish(event)
	}
	return len(recorded), true, nil
}

// liveCheckIssues reads stored result attributes, never a document: the open issues, after the key
// after and at most limit of them in key order, that hold a live production or graph result of
// program, as the recording issue or as the check's owner, and that resolve to repo. The
// repository is resolved in the same statement (refs.IssueRepoTerms), for the open issues after
// the cursor alone, so a page of issues costs one statement; an issue whose parent chain runs past
// refs.IssueDepthCap resolves to none.
func liveCheckIssues(ctx context.Context, q Querier, repo, program, after string, limit int) ([]string, error) {
	rows, err := q.Query(ctx, `with recursive subjects as (
			select distinct candidate.issue_key as key
			from check_results r
			cross join lateral (values (r.issue_key), (r.check_issue_key)) candidate(issue_key)
			join issues issue on issue.key = candidate.issue_key and issue.closed_at is null and issue.key > $3
			where r.check_subject in ('production', 'graph')
				and (r.check_program = $1 or r.check_program = '')
				and not exists (select 1 from check_result_retractions x where x.result_id = r.id)
		), `+refs.IssueRepoTerms+`
		select i.key
		from issues i `+refs.IssueRepoJoin+`
		where i.key in (select key from subjects)
			and not `+refs.IssueRepoTooDeep+` and lower(`+refs.IssueRepoResolved+`) = lower($2)
		order by i.key
		limit $4`, program, repo, after, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

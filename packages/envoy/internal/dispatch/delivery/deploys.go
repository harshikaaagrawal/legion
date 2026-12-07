package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

const deployColumns = `id, repo, program, commit_sha, deployed_at, source, run_id, run_attempt, url, recorded_at, recorded_by,
	generation, image_digest, config_fingerprint`

// scanDeploy reads one row of deployColumns, and of each column after them into extra.
func scanDeploy(row pgx.Row, extra ...any) (model.Deploy, error) {
	var deploy model.Deploy
	var actor []byte
	if err := row.Scan(append([]any{&deploy.ID, &deploy.Repo, &deploy.Program, &deploy.Commit, &deploy.DeployedAt,
		&deploy.Source, &deploy.RunID, &deploy.RunAttempt, &deploy.URL, &deploy.RecordedAt, &actor,
		&deploy.Generation, &deploy.ImageDigest, &deploy.ConfigFingerprint}, extra...)...); err != nil {
		return model.Deploy{}, err
	}
	if err := json.Unmarshal(actor, &deploy.RecordedBy); err != nil {
		return model.Deploy{}, err
	}
	return deploy, nil
}

func CurrentDeploys(ctx context.Context, q Querier, repo string) ([]model.Deploy, error) {
	rows, err := q.Query(ctx, `select distinct on (program) `+deployColumns+` from deploys
		where repo = $1 order by program, deployed_at desc, id desc`, repo)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	deploys := []model.Deploy{}
	for rows.Next() {
		deploy, err := scanDeploy(rows)
		if err != nil {
			return nil, err
		}
		deploys = append(deploys, deploy)
	}
	return deploys, rows.Err()
}

func currentDeploy(ctx context.Context, q Querier, repo, program string) (model.Deploy, error) {
	deploy, err := scanDeploy(q.QueryRow(ctx, `select `+deployColumns+` from deploys
		where repo = $1 and program = $2 order by deployed_at desc, id desc limit 1`, repo, program))
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Deploy{}, nil
	}
	return deploy, err
}

// DeployNotNewest refuses a deploy older than its program's current one: a deployed_at before the
// current deploy's, or, for a deploy that names a generation, a generation below the newest the
// program has recorded (NewestGeneration).
type DeployNotNewest struct {
	Current          model.Deploy
	NewestGeneration *int64
}

func (e *DeployNotNewest) Error() string {
	if e.NewestGeneration != nil {
		return fmt.Sprintf("the newest generation of the program is %d", *e.NewestGeneration)
	}
	return fmt.Sprintf("the current deploy is %s at %s", e.Current.Commit, e.Current.DeployedAt.Format(time.RFC3339Nano))
}

// lockDeployProgram takes, for the rest of tx, the lock that orders the deploy writes of one
// program of repo. Two programs of one repository record their deploys side by side.
func lockDeployProgram(ctx context.Context, tx pgx.Tx, repo, program string) error {
	_, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('deploy:' || $1 || ':' || $2, 0))`, repo, program)
	return err
}

// DeployFanOutChannel is the Postgres notification channel a deploy that owes its deploy.recorded
// events announces itself on, at the commit of the write that recorded it. Each process's fan-out
// worker listens on it (RunDeployFanOut).
const DeployFanOutChannel = "dispatch_deploy_fan_out"

func notifyDeployFanOut(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `select pg_notify($1, '')`, DeployFanOutChannel)
	return err
}

// RecordDeploy records deploy as its program's deployed build and answers the deploy and whether it
// is new. It takes the lock of the deploy's repository and program alone, takes no issue-owner
// lock, and commits; the fan-out worker announces the deploy on each open issue with a live result
// later (FanOutDeploys).
//
// A deploy that names a generation is keyed by (repository, program, generation): the same
// generation again answers the stored row and records nothing; a generation below the program's
// newest, or a deployed_at before the current deploy's, is DeployNotNewest, so a new generation it
// records is the program's current deploy; and any other generation records a new deploy whatever
// its commit, so a roll of the same build with a new config opens a new observation window. A
// deploy with no generation keeps the rule of the senders deployed before generations: the current
// deploy's commit again records nothing, and a deployed_at before the current deploy's is
// DeployNotNewest.
func RecordDeploy(ctx context.Context, pool *store.Pool, deploy model.Deploy) (model.Deploy, bool, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return model.Deploy{}, false, err
	}
	defer tx.Rollback(ctx)
	if err := lockDeployProgram(ctx, tx, deploy.Repo, deploy.Program); err != nil {
		return model.Deploy{}, false, err
	}
	if deploy.Generation != nil {
		recorded, err := scanDeploy(tx.QueryRow(ctx, `select `+deployColumns+` from deploys
			where repo = $1 and program = $2 and generation = $3`, deploy.Repo, deploy.Program, *deploy.Generation))
		switch {
		case err == nil:
			return recorded, false, nil
		case !errors.Is(err, pgx.ErrNoRows):
			return model.Deploy{}, false, err
		}
		var newest *int64
		if err := tx.QueryRow(ctx, `select max(generation) from deploys where repo = $1 and program = $2`,
			deploy.Repo, deploy.Program).Scan(&newest); err != nil {
			return model.Deploy{}, false, err
		}
		if newest != nil && *deploy.Generation < *newest {
			return model.Deploy{}, false, &DeployNotNewest{NewestGeneration: newest}
		}
	}
	current, err := currentDeploy(ctx, tx, deploy.Repo, deploy.Program)
	if err != nil {
		return model.Deploy{}, false, err
	}
	if deploy.Generation == nil && current.ID != 0 && current.Commit == deploy.Commit {
		return current, false, nil
	}
	if current.ID != 0 && deploy.DeployedAt.Before(current.DeployedAt) {
		return model.Deploy{}, false, &DeployNotNewest{Current: current}
	}
	actor, err := json.Marshal(deploy.RecordedBy)
	if err != nil {
		return model.Deploy{}, false, err
	}
	deploy, err = scanDeploy(tx.QueryRow(ctx, `insert into deploys (repo, program, commit_sha, deployed_at, source, url, recorded_by,
			generation, image_digest, config_fingerprint, fanned_out_at)
		values ($1, $2, $3, $4, 'route', $5, $6, $7, $8, $9, null) returning `+deployColumns,
		deploy.Repo, deploy.Program, deploy.Commit, deploy.DeployedAt, deploy.URL, actor,
		deploy.Generation, deploy.ImageDigest, deploy.ConfigFingerprint))
	if err != nil {
		return model.Deploy{}, false, err
	}
	if err := notifyDeployFanOut(ctx, tx); err != nil {
		return model.Deploy{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return model.Deploy{}, false, err
	}
	return deploy, true, nil
}

// RecordProductionDeploys observes each successful production job in completion order. The
// source completion is stored separately from deployed_at: a rerun of the current build must
// be remembered without starting a new interval for its existing results. A deploy of a new build
// owes its deploy.recorded events (fanned_out_at null), which the fan-out worker appends after the
// commit; the first deploys a repository records, and a rerun of the current build, owe none.
func RecordProductionDeploys(ctx context.Context, pool *store.Pool, settings DeliverySettings) (int, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	if err := lockDeployProgram(ctx, tx, settings.DeployRepo, "delivery"); err != nil {
		return 0, err
	}
	if claimed, err := claimEffect(ctx, tx, effectDeployRecorded); err != nil || !claimed {
		return 0, err
	}
	var boot bool
	if err := tx.QueryRow(ctx, `select not exists(select 1 from deploys where repo = $1 and source = 'delivery_run')`, settings.DeployRepo).Scan(&boot); err != nil {
		return 0, err
	}
	production := settings.Production()
	// Production.Job selects the earliest successful production job, breaking ties by name;
	// Production.Conclusion excludes a configured apply step that did not succeed (model.go).
	rows, err := tx.Query(ctx, `select r.run_id, r.head_sha, r.run_attempt, r.url, job.completed_at
		from delivery_runs r
		join lateral (select j.completed_at from delivery_run_jobs j
			where j.repo = r.repo and j.run_id = r.run_id and j.name = any($2)
				and j.conclusion = 'success' and j.completed_at is not null
				and ($3::text is null or j.apply_step is distinct from $3 or j.apply_step_conclusion = 'success')
			order by j.completed_at, j.name limit 1) job on true
		left join deploys d on d.source = 'delivery_run' and d.run_id = r.run_id
		where r.repo = $1 and r.kind = 'deploy' and r.head_branch = 'main'
			and (d.id is null or (d.commit_sha, d.run_completed_at, d.run_attempt, d.url)
				is distinct from (r.head_sha, job.completed_at, r.run_attempt, r.url))
		order by job.completed_at, r.run_id`, settings.DeployRepo, production.JobNames, production.ApplyStep)
	if err != nil {
		return 0, err
	}
	var candidates []model.Deploy
	for rows.Next() {
		deploy := model.Deploy{Repo: settings.DeployRepo, Program: "delivery", Source: "delivery_run", RecordedBy: DeployedEventActor}
		if err := rows.Scan(&deploy.RunID, &deploy.Commit, &deploy.RunAttempt, &deploy.URL, &deploy.DeployedAt); err != nil {
			rows.Close()
			return 0, err
		}
		candidates = append(candidates, deploy)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return 0, err
	}
	if len(candidates) == 0 {
		return 0, nil
	}
	actor, err := json.Marshal(DeployedEventActor)
	if err != nil {
		return 0, err
	}
	owed := false
	for _, deploy := range candidates {
		current, err := currentDeploy(ctx, tx, deploy.Repo, deploy.Program)
		if err != nil {
			return 0, err
		}
		completed := deploy.DeployedAt
		same := current.ID != 0 && current.Commit == deploy.Commit
		if same {
			deploy.DeployedAt = current.DeployedAt
		}
		// A row that owes no events is written fanned out; a rerun that moves a row to a new
		// build owes them again from the first issue, and one that does not keeps the row's
		// fan-out as it stands.
		owes := !boot && !same
		owed = owed || owes
		if _, err := tx.Exec(ctx, `insert into deploys
			(repo, program, commit_sha, deployed_at, source, run_id, run_attempt, url, recorded_by, run_completed_at, fanned_out_at)
			values ($1, 'delivery', $2, $3, 'delivery_run', $4, $5, $6, $7, $8, case when $9::bool then null else now() end)
			on conflict (source, run_id) where run_id is not null do update set
				commit_sha = excluded.commit_sha, deployed_at = excluded.deployed_at,
				run_attempt = excluded.run_attempt, url = excluded.url, run_completed_at = excluded.run_completed_at,
				fanned_out_at = case when $9::bool then null else deploys.fanned_out_at end,
				fan_out_cursor = case when $9::bool then null else deploys.fan_out_cursor end`,
			deploy.Repo, deploy.Commit, deploy.DeployedAt, deploy.RunID, deploy.RunAttempt, deploy.URL, actor, completed, owes); err != nil {
			return 0, err
		}
	}
	if owed {
		if err := notifyDeployFanOut(ctx, tx); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(candidates), nil
}

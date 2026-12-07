package delivery

import (
	"fmt"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/events"
)

// The deploy statements of the build before this one, as that build sends them
// (delivery/deploys.go at main 5b588242): the text is copied, not built from this build's
// constants, so a change of this build's schema that the old text cannot run fails here.
const (
	beforeDeployColumns = `id, repo, program, commit_sha, deployed_at, source, run_id, run_attempt, url, recorded_at, recorded_by`
	beforeLock          = `select pg_advisory_xact_lock(hashtextextended('deploy:' || $1, 0))`
	beforeRouteInsert   = `insert into deploys (repo, program, commit_sha, deployed_at, source, url, recorded_by)
		values ($1, $2, $3, $4, 'route', $5, $6) returning ` + beforeDeployColumns
	beforeRunInsert = `insert into deploys
			(repo, program, commit_sha, deployed_at, source, run_id, run_attempt, url, recorded_by, run_completed_at)
			values ($1, 'delivery', $2, $3, 'delivery_run', $4, $5, $6, $7, $8)
			on conflict (source, run_id) where run_id is not null do update set
				commit_sha = excluded.commit_sha, deployed_at = excluded.deployed_at,
				run_attempt = excluded.run_attempt, url = excluded.url, run_completed_at = excluded.run_completed_at
			returning ` + beforeDeployColumns
	beforeCurrentDeploys = `select distinct on (program) ` + beforeDeployColumns + ` from deploys
		where repo = $1 order by program, deployed_at desc, id desc`
	beforeCurrentDeploy = `select ` + beforeDeployColumns + ` from deploys
		where repo = $1 and program = $2 order by deployed_at desc, id desc limit 1`
	beforeLiveCheckIssues = `select distinct candidate.issue_key
		from check_results r
		cross join lateral (values (r.issue_key), (r.check_issue_key)) candidate(issue_key)
		join issues i on i.key = candidate.issue_key
		where i.closed_at is null and r.check_subject in ('production', 'graph')
			and (r.check_program = $1 or r.check_program = '')
			and not exists (select 1 from check_result_retractions x where x.result_id = r.id)
		order by candidate.issue_key`
)

// TestTheDeployStatementsOfTheBuildBeforeRunOnTheNewSchema: while a release rolls, the build before
// this one records and reads deploys on the migrated schema, and each row it writes reads as
// fanned out, since that build appended its events in its own transaction: this build's worker
// appends none for it.
func TestTheDeployStatementsOfTheBuildBeforeRunOnTheNewSchema(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	issue := seedLiveCheck(t, ctx, pool, 900, "")
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, beforeLock, "acme/widgets"); err != nil {
		t.Fatalf("the old lock: %v", err)
	}
	actor := `{"kind":"system","id":"old-build"}`
	at := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	if _, err := tx.Exec(ctx, beforeRouteInsert, "acme/widgets", "renderer", fmt.Sprintf("%040d", 1), at, "", actor); err != nil {
		t.Fatalf("the old route insert: %v", err)
	}
	for _, commit := range []int{2, 3} {
		if _, err := tx.Exec(ctx, beforeRunInsert, "acme/widgets", fmt.Sprintf("%040d", commit), at.Add(time.Hour), int64(77), 1, "", actor, at.Add(time.Hour)); err != nil {
			t.Fatalf("the old run insert of commit %d: %v", commit, err)
		}
	}
	if _, err := tx.Exec(ctx, beforeCurrentDeploys, "acme/widgets"); err != nil {
		t.Fatalf("the old read of the current deploys: %v", err)
	}
	if _, err := tx.Exec(ctx, beforeCurrentDeploy, "acme/widgets", "delivery"); err != nil {
		t.Fatalf("the old read of a program's current deploy: %v", err)
	}
	var candidates []string
	rows, err := tx.Query(ctx, beforeLiveCheckIssues, "renderer")
	if err != nil {
		t.Fatalf("the old read of the live check issues: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		candidates = append(candidates, key)
	}
	if err := rows.Err(); err != nil || len(candidates) != 1 || candidates[0] != issue {
		t.Fatalf("the old read of the live check issues = %v, %v: want %s", candidates, err, issue)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	var rowsOwing, written int
	if err := pool.QueryRow(ctx, `select count(*) filter (where fanned_out_at is null), count(*) from deploys`).Scan(&rowsOwing, &written); err != nil || written != 2 || rowsOwing != 0 {
		t.Fatalf("the old build wrote %d deploys, %d of them owing events, %v: want 2 and none", written, rowsOwing, err)
	}
	deploys, err := CurrentDeploys(ctx, pool, "acme/widgets")
	if err != nil || len(deploys) != 2 {
		t.Fatalf("this build reads the old build's deploys as %+v, %v", deploys, err)
	}
	if appended, err := FanOutDeploys(ctx, pool, events.NewBroker()); err != nil || appended != 0 {
		t.Fatalf("this build's fan-out appended %d events for the old build's deploys, %v: want none", appended, err)
	}
}

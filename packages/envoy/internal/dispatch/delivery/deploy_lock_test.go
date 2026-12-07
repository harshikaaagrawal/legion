package delivery

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/lockwaittest"
)

// seedLiveCheck writes HEAD-<number>, an open issue of acme/widgets, with a live production result
// of program, and answers its key: an issue a deploy of acme/widgets announces itself on.
func seedLiveCheck(t *testing.T, ctx context.Context, pool *store.Pool, number int, program string) string {
	t.Helper()
	issue := seedHeadIssue(t, ctx, pool, number)
	var artifact string
	if err := pool.QueryRow(ctx, `insert into artifacts (issue_key, project_key, slug, name, kind, created_by)
		values ($1, $2, 'deploy-check', 'deploy.md', 'doc', '{"kind":"system","id":"test"}') returning id`, issue, deliveryProject).Scan(&artifact); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `insert into check_results (issue_key, check_issue_key, check_artifact_id, check_block_id,
		check_version, check_sha256, role, commit_sha, verdict, actor, check_subject, check_program)
		values ($1, $1, $2, 'live', 1, 'digest', 'tester', $3, 'pass', '{"kind":"system","id":"test"}', 'production', $4)`,
		issue, artifact, fmt.Sprintf("%040d", number), program); err != nil {
		t.Fatal(err)
	}
	return issue
}

// holdOwner begins a transaction that holds issue's owner lock, as every writer of the issue takes
// it, until the test ends or it is rolled back.
func holdOwner(t *testing.T, ctx context.Context, pool *store.Pool, issue string) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if err := events.NewBroker().LockOwners(ctx, tx, model.Event{IssueKey: &issue}); err != nil {
		t.Fatalf("hold the owner lock of %s: %v", issue, err)
	}
	return tx
}

// advisoryWaiter reports whether a backend of the test's database waits on an advisory lock.
func advisoryWaiter(t *testing.T, ctx context.Context, pool *store.Pool) bool {
	t.Helper()
	var waits bool
	if err := pool.QueryRow(ctx, `select exists (select 1 from pg_stat_activity
		where datname = current_database() and `+lockwaittest.WaitingOn("advisory")+`)`).Scan(&waits); err != nil {
		t.Fatalf("read whether a backend waits on an advisory lock: %v", err)
	}
	return waits
}

// finishesWithoutWaiting runs write and fails the test if, before write returns, a backend of the
// test's database waits on an advisory lock: the write waited on a lock the test holds.
func finishesWithoutWaiting(t *testing.T, ctx context.Context, pool *store.Pool, what string, write func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- write() }()
	var err error
	finished := false
	testwait.Eventually(t, what+" to finish or to wait on a lock", func() bool {
		select {
		case err = <-done:
			finished = true
			return true
		default:
			return advisoryWaiter(t, ctx, pool)
		}
	})
	if !finished {
		t.Fatalf("%s waits on an advisory lock the test holds", what)
	}
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

func routeDeploy(program string, commit int) model.Deploy {
	return model.Deploy{
		Repo: "acme/widgets", Program: program, Commit: fmt.Sprintf("%040d", commit),
		DeployedAt: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC).Add(time.Duration(commit) * time.Minute),
		Source:     "route", RecordedBy: model.Actor{Kind: "system", ID: "deploy-test"},
	}
}

// TestRecordingADeployTakesNoIssueOwnerLock: a deploy write, by the route and by the delivery
// timeline, commits while another writer holds the owner lock of an issue the deploy announces
// itself on, and the deploy then owes that issue its event.
func TestRecordingADeployTakesNoIssueOwnerLock(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	settings := seedDeliverySettings(t, ctx, pool)
	issue := seedLiveCheck(t, ctx, pool, 900, "")
	base := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	seedDeployRun(t, ctx, pool, 100, base, base.Add(time.Hour), DeliveryJobConclusionSuccess)
	if _, err := RecordProductionDeploys(ctx, pool, settings); err != nil {
		t.Fatal(err)
	}
	seedDeployRun(t, ctx, pool, 200, base, base.Add(2*time.Hour), DeliveryJobConclusionSuccess)
	holder := holdOwner(t, ctx, pool, issue)

	finishesWithoutWaiting(t, ctx, pool, "the route's deploy write", func() error {
		_, created, err := RecordDeploy(ctx, pool, routeDeploy("renderer", 1))
		if err == nil && !created {
			err = fmt.Errorf("the deploy was not recorded")
		}
		return err
	})
	finishesWithoutWaiting(t, ctx, pool, "the delivery timeline's deploy write", func() error {
		recorded, err := RecordProductionDeploys(ctx, pool, settings)
		if err == nil && recorded != 1 {
			err = fmt.Errorf("recorded %d deploys, want 1", recorded)
		}
		return err
	})
	var owed int
	if err := pool.QueryRow(ctx, `select count(*) from deploys where fanned_out_at is null`).Scan(&owed); err != nil || owed != 2 {
		t.Fatalf("%d deploys owe their events, %v: want both new deploys", owed, err)
	}
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if appended, err := FanOutDeploys(ctx, pool, events.NewBroker()); err != nil || appended != 2 {
		t.Fatalf("the fan-out appended %d events, %v: want one for each deploy", appended, err)
	}
}

// TestRecordingADeployHoldsNoRepositoryLockAcrossTheFanOut: while a fan-out batch waits for the
// owner lock of an issue of its batch, a deploy of the same repository and program is recorded,
// and a writer of an issue of a later batch takes that issue's owner lock, neither waiting.
func TestRecordingADeployHoldsNoRepositoryLockAcrossTheFanOut(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	var issues []string
	for number := range DeployFanOutBatch + 10 {
		issues = append(issues, seedLiveCheck(t, ctx, pool, 1000+number, ""))
	}
	if _, _, err := RecordDeploy(ctx, pool, routeDeploy("renderer", 1)); err != nil {
		t.Fatal(err)
	}
	holder := holdOwner(t, ctx, pool, issues[0])
	fanned := make(chan error, 1)
	go func() {
		_, err := FanOutDeploys(ctx, pool, events.NewBroker())
		fanned <- err
	}()
	testwait.Eventually(t, "the fan-out's first batch to wait on the owner lock the test holds", func() bool {
		return advisoryWaiter(t, ctx, pool)
	})

	recorded := make(chan error, 1)
	go func() {
		_, _, err := RecordDeploy(ctx, pool, routeDeploy("renderer", 2))
		recorded <- err
	}()
	if err := testwait.Receive(t, "the deploy write beside the fan-out", recorded); err != nil {
		t.Fatalf("record a deploy while the fan-out runs: %v", err)
	}
	later, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = later.Rollback(ctx) }()
	lastIssue := issues[len(issues)-1]
	locked := make(chan error, 1)
	go func() { locked <- events.NewBroker().LockOwners(ctx, later, model.Event{IssueKey: &lastIssue}) }()
	if err := testwait.Receive(t, "the owner lock of an issue of a later batch", locked); err != nil {
		t.Fatal(err)
	}
	if err := later.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := testwait.Receive(t, "the fan-out", fanned); err != nil {
		t.Fatal(err)
	}
	var events int
	if err := pool.QueryRow(ctx, `select count(*) from events where type = 'deploy.recorded'`).Scan(&events); err != nil || events != 2*len(issues) {
		t.Fatalf("%d deploy.recorded events, %v: want one for each issue of each of the two deploys, %d", events, err, 2*len(issues))
	}
}

// TestTwoProgramsOfOneRepositoryRecordTheirDeploysTogether: a deploy of one program of a
// repository is recorded while a write of another program of it holds its program's lock, and a
// deploy of the held program waits for it.
func TestTwoProgramsOfOneRepositoryRecordTheirDeploysTogether(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(ctx) }()
	if err := lockDeployProgram(ctx, holder, "acme/widgets", "renderer"); err != nil {
		t.Fatal(err)
	}

	finishesWithoutWaiting(t, ctx, pool, "a deploy of the other program", func() error {
		_, _, err := RecordDeploy(ctx, pool, routeDeploy("worker", 1))
		return err
	})
	same := make(chan error, 1)
	go func() {
		_, _, err := RecordDeploy(ctx, pool, routeDeploy("renderer", 2))
		same <- err
	}()
	testwait.Eventually(t, "a deploy of the held program to wait on its lock", func() bool {
		return advisoryWaiter(t, ctx, pool)
	})
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := testwait.Receive(t, "the deploy of the held program", same); err != nil {
		t.Fatal(err)
	}
}

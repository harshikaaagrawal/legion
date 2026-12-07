// Package linearhistory writes the attribution of a delivery history whose main is linear: the
// deploys the delivery timeline records of its production applies, and each merged pull request's
// deploy (pull_request_deploys), as the reconcile's attribution step would store them, for a
// history written with no commits for that step to compare. ShipLinearly is the one writer of it.
//
// Test rigs call it (deliveryseed.Write, deliverytest.ShipAsALinearHistory) and so does a program
// that is no test, legionbench's load, whose non-test files may import no test support
// (internal/textcheck's TestTestSupportStaysInTestsAndEachServerPackageIsInAProgram). So the
// writer sits in this ordinary package, which imports no test support and is in the build of
// legionbench's program, rather than in deliveryseed, which is test support.
package linearhistory

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// wholeCommit is a commit as deploys takes it: 40 lower-case hexadecimal characters.
var wholeCommit = regexp.MustCompile(`^[0-9a-f]{40}$`)

// Shipping is what ShipLinearly recorded: every production apply of the deploy runs on main, in
// completion order (delivery.ProductionApplies), and the run of the apply that ships each pull
// request it attributed, by the pull request's number.
type Shipping struct {
	Applies []delivery.Apply
	Shipped map[int]int64
}

// ShipLinearly records each production apply of the deploy runs on main of settings' deploy
// repository as the deploy the delivery timeline records of it, announced already, and attributes
// each merged pull request of that repository to the first of them, by completion, whose run
// GitHub created after the merge (pull_request_deploys), logging each attributed pull request's
// change as the reconcile's attribution step does (delivery_change_log). On a history whose main is
// linear, that is the first deploy whose commit holds the merge, which the attribution step would
// find: a history written with no commits to compare is attributed by this rather than by that
// step. It reads the runs, their production jobs and the pull requests from pool, and refuses a
// history whose runs reach the read's bound (delivery.ApplyRows.ReachedBound) rather than
// attribute part of it.
//
// A deploy's commit is its run's head where that is a whole commit (wholeCommit), else the run id
// in hexadecimal, padded to 40; a pull request with no merge commit is attributed at its number in
// hexadecimal, padded the same. An apply the timeline recorded already
// (delivery.RecordProductionDeploys, which legionbench's load runs first) keeps its row, and its
// pull requests are attributed to that row.
//
// It is the one writer of a linear history's attribution: deliveryseed.Write,
// deliverytest.ShipAsALinearHistory and legionbench's load call it. The tests of package delivery
// keep a copy of their own (attributeLinearHistory), since a test of that package cannot import
// this one, which imports it.
func ShipLinearly(ctx context.Context, pool *store.Pool, settings delivery.DeliverySettings) (Shipping, error) {
	repo := settings.DeployRepo
	rows, err := delivery.ReadApplyRows(ctx, pool, settings, time.Unix(0, 0))
	if err != nil {
		return Shipping{}, fmt.Errorf("read the deploy runs of %s: %w", repo, err)
	}
	if rows.ReachedBound() {
		return Shipping{}, fmt.Errorf("the deploy runs of %s reach the bound of one read (%d runs): a linear history this large is refused, not attributed in part", repo, len(rows.Runs))
	}
	shipping := Shipping{Applies: delivery.ProductionApplies(rows.Runs, rows.Jobs, settings.Production()).Applies, Shipped: map[int]int64{}}
	heads := make(map[int64]string, len(rows.Runs))
	for _, run := range rows.Runs {
		heads[run.RunID] = run.HeadSHA
	}
	runs, commits, at := make([]int64, len(shipping.Applies)), make([]string, len(shipping.Applies)), make([]time.Time, len(shipping.Applies))
	for i, apply := range shipping.Applies {
		runs[i], commits[i], at[i] = apply.RunID, heads[apply.RunID], apply.CompletedAt
		if !wholeCommit.MatchString(commits[i]) {
			commits[i] = fmt.Sprintf("%040x", apply.RunID)
		}
	}
	actor := fmt.Sprintf(`{"kind":%q,"id":%q}`, delivery.DeployedEventActor.Kind, delivery.DeployedEventActor.ID)
	if _, err := pool.Exec(ctx, `
		insert into deploys (repo, program, commit_sha, deployed_at, source, run_id, url, recorded_by, run_completed_at, fanned_out_at)
		select lower($1), 'delivery', commit, at, 'delivery_run', run, '', $5::jsonb, at, at
		from unnest($2::bigint[], $3::text[], $4::timestamptz[]) with ordinality as applied(run, commit, at, i)
		order by applied.i
		on conflict (source, run_id) where run_id is not null do nothing`,
		repo, runs, commits, at, actor); err != nil {
		return Shipping{}, fmt.Errorf("record the deploys of %s: %w", repo, err)
	}
	prs, err := pool.Query(ctx, `
		select number, merged_at, coalesce(merge_commit_sha, '') from delivery_pull_requests
		where repo = $1 and merged_at is not null
		order by merged_at, (repo || '#' || number) collate "C"`, repo)
	if err != nil {
		return Shipping{}, fmt.Errorf("read the pull requests of %s: %w", repo, err)
	}
	defer prs.Close()
	var numbers []int32
	var merges []string
	var merged []time.Time
	var shippedBy []int64
	for prs.Next() {
		var number int32
		var mergedAt time.Time
		var merge string
		if err := prs.Scan(&number, &mergedAt, &merge); err != nil {
			return Shipping{}, fmt.Errorf("read the pull requests of %s: %w", repo, err)
		}
		// The applies are in completion order, so the first created after the merge is the first
		// deploy of this linear history whose commit holds it.
		holder := slices.IndexFunc(shipping.Applies, func(apply delivery.Apply) bool { return apply.CreatedAt.After(mergedAt) })
		if holder < 0 {
			continue
		}
		if merge == "" {
			merge = fmt.Sprintf("%040x", number)
		}
		run := shipping.Applies[holder].RunID
		shipping.Shipped[int(number)] = run
		numbers, merges, merged, shippedBy = append(numbers, number), append(merges, merge), append(merged, mergedAt), append(shippedBy, run)
	}
	if err := prs.Err(); err != nil {
		return Shipping{}, fmt.Errorf("read the pull requests of %s: %w", repo, err)
	}
	if _, err := pool.Exec(ctx, `
		with shipped as (
			select * from unnest($2::int[], $3::text[], $4::timestamptz[], $5::bigint[]) with ordinality as pr(number, merge, merged, run, i)
		), attributed as (
			insert into pull_request_deploys (repo, number, merge_sha, deploy_id)
			select lower($1), shipped.number, shipped.merge, d.id
			from shipped join deploys d on d.source = 'delivery_run' and d.run_id = shipped.run
			returning number
		)
		select delivery_change_log('pull_request', null::text, $1::text, shipped.number::text, shipped.merged, shipped.merged)
		from attributed join shipped on shipped.number = attributed.number
		order by shipped.i`,
		repo, numbers, merges, merged, shippedBy); err != nil {
		return Shipping{}, fmt.Errorf("attribute the pull requests of %s: %w", repo, err)
	}
	return shipping, nil
}

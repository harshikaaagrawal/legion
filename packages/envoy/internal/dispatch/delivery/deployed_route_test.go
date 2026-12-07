package delivery

// The issue.deployed event (deployed.go) of a pull request whose attributed deploy has no run.

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/events"
)

// TestIssueDeployedNamesOnlyADeployWithARun: the attribution step attributes one pull request of
// the deploy repository to the deploy the timeline recorded of a production run, and a later one
// to a deploy a route recorded, each the first deploy whose commit holds its merge. Both name one
// issue. The first writes exactly one issue.deployed, naming the run, and the run ships it
// (Deploys.ShippedBy, which a run's shipped pull requests and with_prs read); the second writes
// none, since its deploy has no run for the event to name, and reads deployed by the route's
// deploy, at that deploy's deployed_at, with no run.
func TestIssueDeployedNamesOnlyADeployWithARun(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	settings := seedDeliverySettings(t, ctx, pool)
	seedDeployedIssues(t, ctx, pool)
	fake := newFakeGitHub(t)
	rig := &attributionRig{ctx: ctx, pool: pool, compares: newCompareAnswers(t, fake), r: NewReconcile(pool, fake.newTestClient(), events.NewBroker(), unrenamed())}

	merged := time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC)
	seedMergedPullRequest(t, ctx, pool, "acme/widgets", 501, merged, deployedIssue)
	seedDeployRun(t, ctx, pool, 900, merged.Add(time.Hour), merged.Add(70*time.Minute), DeliveryJobConclusionSuccess)
	if _, err := RecordProductionDeploys(ctx, pool, settings); err != nil {
		t.Fatalf("record the deploy of run 900: %v", err)
	}
	seedMergedPullRequest(t, ctx, pool, "acme/widgets", 502, merged.Add(2*time.Hour), deployedIssue)
	routeAt := merged.Add(3 * time.Hour)
	route := rig.deployed(t, "acme/widgets", "renderer", commitNumbered(3000), routeAt)
	rig.compares.answer(fmt.Sprintf("%040d", 900), fmt.Sprintf("%040x", 501), answerBehind)
	rig.compares.answer(commitNumbered(3000), fmt.Sprintf("%040x", 502), answerBehind)
	rig.pass(t)

	written, err := RecordDeployedEvents(ctx, pool, settings, events.NewBroker())
	if err != nil {
		t.Fatalf("RecordDeployedEvents: %v", err)
	}
	if written != 1 {
		t.Fatalf("wrote %d issue.deployed events, want 1, for the pull request the run's deploy shipped", written)
	}
	requireDeployedEvent(t, ctx, pool, deployedIssue, "acme/widgets", 501, 900, "2024-01-01T02:10:00Z")
	if at := deployedEventAt(t, ctx, pool, "acme/widgets", 502); at != nil {
		t.Fatalf("the marker of acme/widgets#502, which the route's deploy shipped, is set at %v, want unset", at)
	}

	prs, err := ListPullRequestsInWindow(ctx, pool, time.Unix(0, 0), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	deployOf := map[int]*PullRequestDeploy{}
	for _, pr := range prs {
		deployOf[pr.Number] = pr.Deploy
	}
	if deploy := deployOf[501]; deploy == nil || deploy.RunID == nil || *deploy.RunID != 900 || !deploy.DeployedAt.Equal(merged.Add(70*time.Minute)) {
		t.Fatalf("acme/widgets#501 reads the deploy %v, want run 900's, deployed at %v", deploy, merged.Add(70*time.Minute))
	}
	if deploy := deployOf[502]; deploy == nil || deploy.DeployID != route || deploy.RunID != nil || !deploy.DeployedAt.Equal(routeAt) {
		t.Fatalf("acme/widgets#502 reads the deploy %v, want the route's deploy %d, deployed at %v, with no run", deploy, route, routeAt)
	}
	if status := rig.statusOf(t, "acme/widgets", 502); status != DeployedStatusDeployed {
		t.Fatalf("acme/widgets#502 is %q, want deployed", status)
	}

	from, to := merged, merged.Add(24*time.Hour)
	deploys, err := ReadDeploys(ctx, pool, settings, from, to)
	if err != nil {
		t.Fatalf("ReadDeploys: %v", err)
	}
	window, err := ListPullRequestsInWindow(ctx, pool, from, to)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := shippedIDs(deploys.ShippedBy(window)), map[int64][]string{900: {"acme/widgets#501"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the deploys ship %v, want %v: run 900 ships the pull request attributed to its deploy, and no run ships the route's", got, want)
	}
}

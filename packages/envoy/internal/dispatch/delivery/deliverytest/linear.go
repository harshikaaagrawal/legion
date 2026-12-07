package deliverytest

import (
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/delivery/linearhistory"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// ShipAsALinearHistory replaces every deploy and attribution stored before with those of the
// stored history read as one whose main is linear (linearhistory.ShipLinearly): each production
// apply of the deploy repository's deploy runs on main is the deploy the delivery timeline records
// of it, and each merged pull request of the deploy repository is attributed to the first of them,
// by completion, whose run GitHub created after the merge, the first deploy whose commit holds the
// merge, which the reconcile's attribution step would find (pull_request_deploys). A test that
// seeds runs and pull requests with no commits to compare calls it once its history and its
// delivery settings are written, in place of that step. It logs each attributed pull request's
// change as the step does.
func ShipAsALinearHistory(t testing.TB, pool *store.Pool) {
	t.Helper()
	ctx := t.Context()
	settings, err := delivery.GetSettings(ctx, pool)
	if err != nil {
		t.Fatalf("read the delivery settings: %v", err)
	}
	if _, err := pool.Exec(ctx, `delete from pull_request_deploys`); err != nil {
		t.Fatalf("clear pull_request_deploys: %v", err)
	}
	if _, err := pool.Exec(ctx, `delete from deploys`); err != nil {
		t.Fatalf("clear deploys: %v", err)
	}
	if _, err := linearhistory.ShipLinearly(ctx, pool, settings); err != nil {
		t.Fatalf("ship the history as a linear one: %v", err)
	}
}

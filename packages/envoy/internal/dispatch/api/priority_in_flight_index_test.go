package api

import (
	"context"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// TestTheInFlightIndexHoldsTheStatusesInFlight holds issues_in_flight_projects (migration
// 20261207080200) to the conditions the priorities read writes for the open issues in flight:
// Postgres reads a partial index only for a query whose conditions imply its predicate, so the
// conditions the read writes from priorityInFlightStatuses (store.QuoteLiterals) must imply the
// index's. With sequential scans off (explaintest.AnalyzedPlan), the plan of a read of those issues
// under those conditions reads them through issues_in_flight_projects; after a change to
// model.IssueStatusesInFlight that the index's predicate does not follow, it does not, and the test
// names the plan.
func TestTheInFlightIndexHoldsTheStatusesInFlight(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := storetest.Open(t)
	plan, raw := explaintest.AnalyzedPlan(t, ctx, database.Pool, `select i.key from issues i
		where i.closed_at is null and i.status in (`+store.QuoteLiterals(priorityInFlightStatuses)+`)`)
	for _, scan := range explaintest.IndexScans(t, plan) {
		if scan.Index == "issues_in_flight_projects" {
			return
		}
	}
	t.Errorf("the read of the open issues in flight under the conditions the priorities read writes does not read issues_in_flight_projects, so its predicate is not those conditions:\n%s", raw)
}

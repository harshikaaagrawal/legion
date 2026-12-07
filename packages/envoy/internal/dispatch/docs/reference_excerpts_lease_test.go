package docs

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// excerptLeases is the pool a reconciliation pass takes its lease on, the one cmd/dispatch gives
// the loop.
func excerptLeases(t *testing.T, database *store.Store) *store.LeasePool {
	t.Helper()
	return storetest.Leases(t, database.Pool)
}

// countExcerptLeaseLines counts the lease lines of logged carrying message for lease.
func countExcerptLeaseLines(logged, message, lease string) int {
	count := 0
	for line := range strings.Lines(logged) {
		if strings.Contains(line, `msg="`+message+`"`) && strings.Contains(line, "lease="+lease) {
			count++
		}
	}
	return count
}

// Two envoy-dispatch processes reconcile one database's reference excerpts, each through
// RunReferenceExcerptReconciliation itself and each on a pool of its own (storetest.SecondProcess,
// as a second process has): one takes the reference-excerpts lease and runs its pass, and the
// other finds it held and does not run the same pass beside it. The first pass is held inside its
// own first statement (MarkStaleExcerpts' read of reference_excerpt_freshness) by an access
// exclusive lock this test takes on reference_excerpt_freshness, which is the moment the lease is
// about - both processes' loops woken at once. The second keeps trying, and once the first pass is
// done it runs a pass of its own: the first may have read before whatever woke the second, so a
// woken loop never gives its pass up to another process's.
func TestTwoExcerptReconciliationRunnersNeverPassAtOnceAndBothPass(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := storetest.Open(t)
	second := storetest.SecondProcess(t, database)
	firstLeases, secondLeases := excerptLeases(t, database), excerptLeases(t, second)
	document := createProjectDocument(t, database, "# Document\n\nSee dispatch://CORE-1 here.\n")
	if _, err := database.Pool.Exec(ctx,
		`insert into refs (from_kind, from_id, to_kind, to_id) values ('artifact', $1, 'issue', 'CORE-1')`, document); err != nil {
		t.Fatalf("index the document's mention: %v", err)
	}
	logs, logger := testLogger(slog.LevelInfo)
	first, other := newExcerptServiceTo(t, database, nil, logger), newExcerptServiceTo(t, second, nil, logger)

	gate, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("open the transaction holding reference_excerpt_freshness: %v", err)
	}
	defer func() { _ = gate.Rollback(context.Background()) }()
	if _, err := gate.Exec(ctx, `lock table reference_excerpt_freshness in access exclusive mode`); err != nil {
		t.Fatalf("hold reference_excerpt_freshness: %v", err)
	}

	runExcerpts(t, func(ctx context.Context) { first.RunReferenceExcerptReconciliation(ctx, firstLeases, nil) })
	storetest.WaitForLockWaiters(t, gate, 1)
	runExcerpts(t, func(ctx context.Context) { other.RunReferenceExcerptReconciliation(ctx, secondLeases, nil) })
	// The second runner's boot attempt and at least one retry find the lease held.
	waitFor(t, 30*time.Second, "the second runner to find the lease held twice", func() bool {
		return countExcerptLeaseLines(logs.String(), "dispatch duty: leased pass skipped", ReferenceExcerptLease) >= 2
	})
	if ran := countExcerptLeaseLines(logs.String(), "dispatch duty: leased pass ran", ReferenceExcerptLease); ran != 0 {
		t.Fatalf("%d passes ran while the first one was held inside its pass; want none:\n%s", ran, logs.Lines("lease="))
	}

	if err := gate.Rollback(context.Background()); err != nil {
		t.Fatalf("release reference_excerpt_freshness: %v", err)
	}
	waitFor(t, 30*time.Second, "both runners to run a pass of their own", func() bool {
		return countExcerptLeaseLines(logs.String(), "dispatch duty: leased pass ran", ReferenceExcerptLease) == 2
	})
	if isOwed(t, database, document) {
		t.Fatal("the document's mention is still owed after both passes")
	}
}

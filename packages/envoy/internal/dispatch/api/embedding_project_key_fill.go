package api

import (
	"context"
	"time"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// embeddingProjectKeyFillLease names the lease the one pass of the embeddings project_key fill
// runs under. Two server processes in a roll must never both fill: the pass is one to two hours
// of labelling on a deployment of a million vectors, each label about 253 bytes of heap and
// 4.9 KiB of growth in the vector index (store.EmbeddingProjectKeyBatch holds the measurements),
// and the second process would walk the same keyset behind the first's commits, reading every
// row the first had already labelled for no row of its own.
//
// Lower case and hyphenated, saying what the pass does rather than which release wanted it, as
// every other lease name is (they are listed in store.LeasePoolSize's comment).
const embeddingProjectKeyFillLease = "embeddings-project-key-fill"

// embeddingProjectKeyFillRetry is how long a process waits before trying for the lease again
// after a try that neither finished the labelling nor ran at all. Five minutes: the pass itself
// is one to two hours, so five minutes is lost in the noise of it, and it is the whole of what a
// holder that dies mid-pass costs - the other process picks the pass up within five minutes of
// that session ending, rather than when something next boots. A process that keeps skipping pays
// one try for the lease and one read of a one-row table every five minutes for as long as the
// labelling lasts, which is a dozen round trips an hour.
//
// The wait runs on the caller's clock (runEmbeddingProjectKeyFillOn), so a test moves a fake to
// the next try rather than waiting five minutes or shortening the interval.
const embeddingProjectKeyFillRetry = 5 * time.Minute

// RunEmbeddingProjectKeyFill makes store.FillEmbeddingProjectKeys' pass under
// embeddingProjectKeyFillLease, and keeps trying for that lease until the labelling is over,
// whichever process finishes it. The boot starts it in the background (cmd/dispatch/startup_store_loops.go),
// which is where what it does and why it does not block the boot is written; this is the lease
// around it. It lives here beside the other leased passes over the store rather than in store
// itself, because duty's own tests read the store package, so a store that imported duty would
// be an import cycle in test.
//
// The loop is runLeasedFill's (api/leased_fill.go), which gives its reasons: why it tries again
// every embeddingProjectKeyFillRetry rather than making one attempt, why it is written there and
// not taken from duty, and what it logs, which here is the fill's own lines
// (store.FillEmbeddingProjectKeys) and duty's "leased pass skipped" for each try that found the
// lease held. It stops for good on the progress row not being there to read
// (store.ErrEmbeddingProjectKeyProgressGone).
func RunEmbeddingProjectKeyFill(ctx context.Context, database *store.Store, leases duty.Leases) {
	runEmbeddingProjectKeyFillOn(ctx, clock.Real(), database, leases)
}

// runEmbeddingProjectKeyFillOn is RunEmbeddingProjectKeyFill with its wait between tries on c, so
// a test moves a fake to the next try.
func runEmbeddingProjectKeyFillOn(ctx context.Context, c clock.Clock, database *store.Store, leases duty.Leases) {
	runLeasedFill(ctx, c, leases, leasedFill{
		lease:          embeddingProjectKeyFillLease,
		fill:           database.FillEmbeddingProjectKeys,
		done:           database.EmbeddingProjectKeyFillDone,
		retry:          embeddingProjectKeyFillRetry,
		gone:           store.ErrEmbeddingProjectKeyProgressGone,
		table:          "embeddings_project_key_backfill",
		failedLine:     "dispatch: the embeddings project_key fill failed",
		doneFailedLine: "dispatch: reading whether the embeddings project_key fill is finished failed",
		goneLine:       "dispatch: the embeddings project_key fill has no progress row to record its place in, so this process will not try to fill again",
	})
}

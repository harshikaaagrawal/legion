package cancel_test

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
)

// A connection can lose the acknowledgement after Postgres committed the attempt
// record. The same worker must recover that unknown record, not keep it attempting
// under its healthy owner until the event is handed to CI with no POST.
func TestLostAttemptRecordAcknowledgementIsReconciledBeforeRetry(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	a, b := r.olderAndAsking(4401, 4402)
	id := r.record(startedOf("guid-b", b))
	db := &lostAttemptAckDB{DB: r.db.Pool}
	one := r.worker("one", db)
	next := one.Pass(t.Context())
	if !db.committed.Load() {
		t.Fatal("the fixture did not lose an acknowledgement after the real attempt statement committed")
	}
	if rows := calls(t, r.db.Pool, a.ID); len(rows) != 1 || rows[0].State != cancel.CallAttempting {
		t.Fatalf("the committed attempt is %+v, want its one unanswered attempting record", rows)
	}
	r.requirePosts()
	for passes := 0; !next.IsZero() && passes < 80; passes++ {
		r.clock.Set(next)
		next = one.Pass(t.Context())
	}
	if !next.IsZero() {
		t.Fatalf("the event did not finish after 80 due passes; next due %s", next.Sub(t0))
	}
	r.requireEveryRequestLogged()
	if posts := r.gh.posts(); !slices.Equal(posts, []int64{a.ID}) {
		t.Errorf("after losing the committed attempt acknowledgement, force-cancels = %v, want [%d]; call rows %+v; event outcome %q", posts, a.ID, calls(t, r.db.Pool, a.ID), decision(t, r.db.Pool, id))
	}
	if reads := r.runReads("one"); !slices.Equal(reads, []int64{a.ID}) {
		t.Errorf("recovery read runs %v, want the uncertain attempt's run %d before sending its force-cancel", reads, a.ID)
	}
	r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
}

type lostAttemptAckDB struct {
	cancel.DB
	selected  atomic.Bool
	committed atomic.Bool
}

func (d *lostAttemptAckDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	row := d.DB.QueryRow(ctx, sql, args...)
	if strings.Contains(sql, "insert into merge_group_cancel_calls") && d.selected.CompareAndSwap(false, true) {
		return lostAttemptAckRow{Row: row, committed: &d.committed}
	}
	return row
}

type lostAttemptAckRow struct {
	pgx.Row
	committed *atomic.Bool
}

func (r lostAttemptAckRow) Scan(dest ...any) error {
	if err := r.Row.Scan(dest...); err != nil {
		return err
	}
	r.committed.Store(true)
	return errRefused
}

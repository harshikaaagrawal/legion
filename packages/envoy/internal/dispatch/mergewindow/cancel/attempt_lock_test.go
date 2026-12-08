package cancel_test

import (
	"context"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// A record of an attempt that waits on its run's row, which another transaction holds, keeps its
// event's row locked until it ends (cancel.RecordAttempt), so a claim made once the pass's claim
// and request deadline have passed takes nothing while the record waits. The record then commits
// before the takeover's claim, and the takeover's mark (cancel.MarkUnknown) finds that attempt.
// Without the lock the claim takes the event while the record waits, the mark finds nothing, and
// the record commits after it: a row attempting under a token no event holds, which no pass marks.
func TestAnAttemptRecordWaitingOnItsRunKeepsItsEventFromATakeover(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	record(t, pool, delivery("guid-a"), at(0))
	first := claim(t, pool, at(0)) // held until 30 s, its requests ending by 60 s
	if _, recorded, err := cancel.RecordAttempt(ctx, pool, first.ID, first.Owner, 100, cancel.Call{}, at(1)); err != nil || !recorded {
		t.Fatalf("the first attempt: %t, %v", recorded, err)
	}
	if answered, err := cancel.RecordAnswer(ctx, pool, testRepo, 100, first.Owner, 0, at(2)); err != nil || !answered {
		t.Fatalf("record no answer to the first attempt: %t, %v", answered, err)
	}
	unknown := observed(t, pool, 100)
	if unknown.State != cancel.CallUnknown {
		t.Fatalf("the call with no answer = %+v, want it unknown", unknown)
	}

	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the transaction that holds the run's row: %v", err)
	}
	defer func() { _ = holder.Rollback(context.Background()) }()
	if _, err := holder.Exec(ctx, `select 1 from merge_group_cancel_calls where repo = $1 and run_id = 100 for update`, testRepo); err != nil {
		t.Fatalf("hold the run's row: %v", err)
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("take the attempt's connection: %v", err)
	}
	type attempt struct {
		call     cancel.Call
		recorded bool
		err      error
	}
	answered := make(chan attempt, 1)
	ended := make(chan struct{})
	// The connection goes back once its statement has ended: where the test failed with the
	// record still waiting, the deferred rollback has freed the run's row by then.
	t.Cleanup(func() {
		testwait.Receive(t, "the attempt's statement to end", ended)
		conn.Release()
	})
	go func() {
		defer close(ended)
		call, recorded, err := cancel.RecordAttempt(ctx, conn, first.ID, first.Owner, 100, unknown, at(10))
		answered <- attempt{call: utcCall(call), recorded: recorded, err: err}
	}()
	if early, ok := storetest.WaitForQueuedBehind(t, holder, conn.Conn().PgConn().PID(), answered); ok {
		t.Fatalf("the attempt answered %+v, %t, %v before it waited on the run's held row", early.call, early.recorded, early.err)
	}
	refuseClaim(t, pool, at(61), "the attempt's record, waiting on the run's row, holds the event's row")

	if err := holder.Commit(ctx); err != nil {
		t.Fatalf("free the run's row: %v", err)
	}
	got := testwait.Receive(t, "the attempt's record once the run's row is free", answered)
	want := cancel.Call{Repo: testRepo, RunID: 100, GUID: "guid-a", State: cancel.CallAttempting, Owner: first.Owner, AttemptedAt: at(10)}
	if got.err != nil || !got.recorded || got.call != want {
		t.Fatalf("the attempt once the run's row was free = %+v, %t, %v; want %+v recorded", got.call, got.recorded, got.err, want)
	}

	second := claim(t, pool, at(61))
	if second.ID != first.ID || second.PreviousOwner != first.Owner {
		t.Fatalf("the takeover took %+v, want guid-a from %s", second, first.Owner)
	}
	wantMarked := want
	wantMarked.State = cancel.CallUnknown
	marked, err := cancel.MarkUnknown(ctx, pool, second.ID, second.Owner)
	if err != nil || len(marked) != 1 || utcCall(marked[0]) != wantMarked {
		t.Fatalf("the takeover's mark = %+v, %v; want the attempt that committed before its claim, %+v", marked, err, wantMarked)
	}
	if rows := calls(t, pool, 100); len(rows) != 1 || rows[0] != wantMarked {
		t.Fatalf("the call after the takeover = %+v, want %+v", rows, wantMarked)
	}
}

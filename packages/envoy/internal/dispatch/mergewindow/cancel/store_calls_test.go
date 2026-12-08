package cancel_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
)

// A force-cancel GitHub answered 202 or 409 is never asked again, by the pass that asked, by a
// pass that took the event over, or by another event's pass, even on the row exactly as it stands.
// One answered another status, or not answered, is asked again; one whose request has not been
// answered refuses a second; and none is asked after its pass's claim or request deadline has
// passed.
func TestAnAcceptedForceCancelIsNeverAskedAgain(t *testing.T) {
	t.Parallel()
	for _, status := range []int{202, 409} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			t.Parallel()
			pool, ctx := openPool(t)
			record(t, pool, delivery("guid-a"), at(0))
			owner := claim(t, pool, at(0))
			call, recorded, err := cancel.RecordAttempt(ctx, pool, owner.ID, owner.Owner, 100, cancel.Call{}, at(1))
			wantCall := cancel.Call{Repo: testRepo, RunID: 100, GUID: "guid-a", State: cancel.CallAttempting, Owner: owner.Owner, AttemptedAt: at(1)}
			if err != nil || !recorded || utcCall(call) != wantCall {
				t.Fatalf("the first attempt = %+v, %t, %v; want %+v recorded", call, recorded, err, wantCall)
			}
			if answered, err := cancel.RecordAnswer(ctx, pool, testRepo, 100, owner.Owner, status, at(2)); err != nil || !answered {
				t.Fatalf("record the answer %d: %t, %v", status, answered, err)
			}
			refused := func(who string, id int64, token string, now time.Time) {
				t.Helper()
				call, recorded, err := cancel.RecordAttempt(ctx, pool, id, token, 100, observed(t, pool, 100), now)
				if err != nil || recorded || !call.Accepted() || call.Status != status || call.Owner != owner.Owner {
					t.Fatalf("%s's attempt after a %d = %+v, %t, %v; want it refused with the accepted call", who, status, call, recorded, err)
				}
			}
			refused("the same pass", owner.ID, owner.Owner, at(3))
			record(t, pool, delivery("guid-b"), at(4))
			other := claim(t, pool, at(4))
			refused("another event's pass", other.ID, other.Owner, at(5))
			takeover := claim(t, pool, at(60))
			if takeover.ID != owner.ID {
				t.Fatalf("the claim at 60 s took %s, want guid-a", takeover.GUID)
			}
			refused("the pass that took the event over", takeover.ID, takeover.Owner, at(61))
			wantRow := cancel.Call{Repo: testRepo, RunID: 100, GUID: "guid-a", State: cancel.CallAnswered, Owner: owner.Owner,
				AttemptedAt: at(1), Status: status, AnsweredAt: at(2)}
			if rows := calls(t, pool, 100); !slices.Equal(rows, []cancel.Call{wantRow}) {
				t.Fatalf("the call rows = %+v, want %+v", rows, wantRow)
			}
		})
	}

	t.Run("another answer, no answer, and an attempt in flight", func(t *testing.T) {
		t.Parallel()
		pool, ctx := openPool(t)
		record(t, pool, delivery("guid-a"), at(0))
		owner := claim(t, pool, at(0))
		attempt := func(now time.Time) (cancel.Call, bool) {
			t.Helper()
			call, recorded, err := cancel.RecordAttempt(ctx, pool, owner.ID, owner.Owner, 100, observed(t, pool, 100), now)
			if err != nil {
				t.Fatalf("attempt at %s: %v", now, err)
			}
			return call, recorded
		}
		if _, recorded := attempt(at(1)); !recorded {
			t.Fatal("the first attempt was refused")
		}
		if answered, err := cancel.RecordAnswer(ctx, pool, testRepo, 100, owner.Owner, 500, at(2)); err != nil || !answered {
			t.Fatalf("record a 500: %t, %v", answered, err)
		}
		if _, recorded := attempt(at(3)); !recorded {
			t.Fatal("a call answered 500 was not asked again")
		}
		if answered, err := cancel.RecordAnswer(ctx, pool, testRepo, 100, owner.Owner, 0, at(4)); err != nil || !answered {
			t.Fatalf("record no answer: %t, %v", answered, err)
		}
		if rows := calls(t, pool, 100); len(rows) != 1 || rows[0].State != cancel.CallUnknown || rows[0].Status != 0 || rows[0].AnsweredAt != at(4) {
			t.Fatalf("the call with no answer = %+v, want it unknown", rows)
		}
		if _, recorded := attempt(at(5)); !recorded {
			t.Fatal("a call with no answer was not asked again")
		}
		if inFlight, recorded := attempt(at(6)); recorded || inFlight.State != cancel.CallAttempting || inFlight.AttemptedAt.UTC() != at(5) {
			t.Fatalf("an attempt beside one in flight = %+v, %t; want it refused with the call attempting since 5 s", inFlight, recorded)
		}
		if _, _, err := cancel.RecordAttempt(ctx, pool, owner.ID, owner.Owner, 101, cancel.Call{}, at(30)); !errors.Is(err, cancel.ErrNotOwner) {
			t.Fatalf("an attempt as the claim expires = %v, want ErrNotOwner", err)
		}
		record(t, pool, delivery("guid-b"), at(0))
		late, ok, err := cancel.Claim(ctx, pool, claimer, at(1), at(100), at(20))
		if err != nil || !ok || late.GUID != "guid-b" {
			t.Fatalf("claim guid-b: %+v, %t, %v", late, ok, err)
		}
		if _, _, err := cancel.RecordAttempt(ctx, pool, late.ID, late.Owner, 102, cancel.Call{}, at(20)); !errors.Is(err, cancel.ErrNotOwner) {
			t.Fatalf("an attempt at the request deadline = %v, want ErrNotOwner", err)
		}
	})
}

// A pass that takes an event over marks unknown each call its delivery's earlier pass left
// attempting, and leaves an answered call, and a call another live pass is attempting, as they
// stand. The old pass's late answer is refused once the new one has asked again.
func TestATakeoverMarksThePriorAttemptUnknown(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	d := delivery("guid-a")
	other := d
	other.Workflow = "merge.yml"
	record(t, pool, d, at(0))
	record(t, pool, other, at(0))
	first := claim(t, pool, at(0))
	live, ok, err := cancel.Claim(ctx, pool, claimer, at(1), at(1000), at(1000))
	if err != nil || !ok || first.Workflow != testWorkflow || live.Workflow != "merge.yml" {
		t.Fatalf("the claims took %+v and %+v (%t, %v), want the delivery's two events", first, live, ok, err)
	}
	for _, run := range []int64{7, 8} {
		if _, recorded, err := cancel.RecordAttempt(ctx, pool, first.ID, first.Owner, run, cancel.Call{}, at(2)); err != nil || !recorded {
			t.Fatalf("attempt run %d: %t, %v", run, recorded, err)
		}
	}
	if answered, err := cancel.RecordAnswer(ctx, pool, testRepo, 8, first.Owner, 202, at(3)); err != nil || !answered {
		t.Fatalf("answer run 8: %t, %v", answered, err)
	}
	if _, recorded, err := cancel.RecordAttempt(ctx, pool, live.ID, live.Owner, 9, cancel.Call{}, at(3)); err != nil || !recorded {
		t.Fatalf("attempt run 9: %t, %v", recorded, err)
	}

	second := claim(t, pool, at(60))
	if second.ID != first.ID || second.PreviousOwner != first.Owner {
		t.Fatalf("the takeover took %+v, want the ci.yaml event from %s", second, first.Owner)
	}
	marked, err := cancel.MarkUnknown(ctx, pool, second.ID, second.Owner)
	if err != nil {
		t.Fatal(err)
	}
	wantMarked := cancel.Call{Repo: testRepo, RunID: 7, GUID: "guid-a", State: cancel.CallUnknown, Owner: first.Owner, AttemptedAt: at(2)}
	if len(marked) != 1 || marked[0].RunID != 7 || marked[0].State != cancel.CallUnknown || marked[0].Owner != first.Owner || !marked[0].AttemptedAt.Equal(at(2)) {
		t.Fatalf("the calls marked unknown = %+v, want %+v alone", marked, wantMarked)
	}
	rows := calls(t, pool, 7, 8, 9)
	if len(rows) != 3 || rows[0] != wantMarked || rows[1].State != cancel.CallAnswered || rows[1].Status != 202 ||
		rows[2].State != cancel.CallAttempting || rows[2].Owner != live.Owner {
		t.Fatalf("the call rows after the takeover = %+v, want run 7 unknown, run 8 answered 202 and run 9 still attempting under its live pass", rows)
	}
	if again, err := cancel.MarkUnknown(ctx, pool, second.ID, second.Owner); err != nil || len(again) != 0 {
		t.Fatalf("a second mark = %+v, %v; want nothing left to mark", again, err)
	}
	if _, recorded, err := cancel.RecordAttempt(ctx, pool, second.ID, second.Owner, 7, marked[0], at(61)); err != nil || !recorded {
		t.Fatalf("the new pass's attempt of the unknown call: %t, %v", recorded, err)
	}
	if answered, err := cancel.RecordAnswer(ctx, pool, testRepo, 7, first.Owner, 202, at(62)); err != nil || answered {
		t.Fatalf("the old pass's late answer = %t, %v; want it refused, since the new pass has asked since", answered, err)
	}
	if answered, err := cancel.RecordAnswer(ctx, pool, testRepo, 7, second.Owner, 409, at(62)); err != nil || !answered {
		t.Fatalf("the new pass's answer: %t, %v", answered, err)
	}
}

// A pass records its attempt of a run's force-cancel only on the run's row exactly as it read it
// (cancel.RecordAttempt, a compare-and-set): where it read no row, none may stand; where it read
// one, every column must stand as read, its attempt owner and times as well as its state. A row
// another pass inserted, attempted and left unknown again, answered or deleted since is never
// overwritten into a new attempt on that read: the refusal changes nothing and answers the row as
// it stands, on which the pass then records.
func TestAnAttemptIsRecordedOnlyOnTheRowAsThePassReadIt(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	for _, guid := range []string{"guid-a", "guid-b", "guid-c"} {
		record(t, pool, delivery(guid), at(0))
	}
	a, b, c := claim(t, pool, at(0)), claim(t, pool, at(0)), claim(t, pool, at(0))
	attempt := func(who cancel.Claimed, read cancel.Call, now time.Time) (cancel.Call, bool) {
		t.Helper()
		call, recorded, err := cancel.RecordAttempt(ctx, pool, who.ID, who.Owner, 100, read, now)
		if err != nil {
			t.Fatalf("%s's attempt at %s: %v", who.GUID, now, err)
		}
		return utcCall(call), recorded
	}
	recordOn := func(who cancel.Claimed, read cancel.Call, now time.Time) {
		t.Helper()
		if call, recorded := attempt(who, read, now); !recorded || call.State != cancel.CallAttempting || call.Owner != who.Owner || call.AttemptedAt != now {
			t.Fatalf("%s's attempt on %+v = %+v, %t; want it recorded attempting under its token at %s", who.GUID, read, call, recorded, now)
		}
	}
	answer := func(who cancel.Claimed, status int, now time.Time) cancel.Call {
		t.Helper()
		if answered, err := cancel.RecordAnswer(ctx, pool, testRepo, 100, who.Owner, status, now); err != nil || !answered {
			t.Fatalf("%s's answer %d: %t, %v", who.GUID, status, answered, err)
		}
		return observed(t, pool, 100)
	}
	refused := func(who cancel.Claimed, read cancel.Call, now time.Time, why string) {
		t.Helper()
		stands := observed(t, pool, 100)
		if call, recorded := attempt(who, read, now); recorded || call != stands {
			t.Fatalf("%s's attempt on %+v = %+v, %t; want it refused with the row as it stands, %+v: %s", who.GUID, read, call, recorded, stands, why)
		}
		if after := observed(t, pool, 100); after != stands {
			t.Fatalf("the row after %s's refused attempt = %+v, want it as it stood: %+v", who.GUID, after, stands)
		}
	}

	recordOn(a, cancel.Call{}, at(1))
	refused(b, cancel.Call{}, at(2), "b read no row, and a inserted one since")

	readByB := answer(a, 0, at(3))
	recordOn(c, readByB, at(4))
	unknownUnderC := answer(c, 0, at(5))
	if unknownUnderC.State != readByB.State {
		t.Fatalf("the row is %s, want it unknown again, as b read it", unknownUnderC.State)
	}
	refused(b, readByB, at(6), "b read the row unknown under a's attempt; it is unknown again, under c's attempt and times")

	readByB = unknownUnderC
	recordOn(c, unknownUnderC, at(7))
	if again := answer(c, 0, at(8)); again.State != readByB.State || again.Owner != readByB.Owner {
		t.Fatalf("the row is %+v, want it unknown again under c, as b read it", again)
	}
	refused(b, readByB, at(9), "b read the row unknown under c's attempt; it is unknown again under c, at another time")

	readByB = observed(t, pool, 100)
	recordOn(a, readByB, at(10))
	answer(a, 500, at(11))
	refused(b, readByB, at(12), "b read the row unknown; a has answered it 500 since")

	recordOn(b, observed(t, pool, 100), at(13))
	readByB = answer(b, 0, at(14))
	if _, err := pool.Exec(ctx, `delete from merge_group_cancel_calls where repo = $1 and run_id = 100`, testRepo); err != nil {
		t.Fatal(err)
	}
	refused(b, readByB, at(15), "b read a row that has been deleted since")
	recordOn(b, cancel.Call{}, at(16))
}

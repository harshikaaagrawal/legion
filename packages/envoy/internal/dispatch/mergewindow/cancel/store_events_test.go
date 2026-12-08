package cancel_test

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
)

// A delivery is recorded once, keyed by its dedupe key and its workflow, due at its receipt, with
// a notification on cancel.Channel naming its repository. A repeated delivery records no second
// event: it opens again an event decided failed or handed off, due at its own receipt with no
// reads and no decision, and leaves an open event and one decided cancelled or kept as they stand,
// with no notification. The same delivery is one event for each workflow of its repository.
func TestARepeatedDeliveryAddsNoEventAndReopensOnlyAFailedOrHandedOffOne(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	notified := listen(t, pool)
	d := delivery("guid-1")
	// A marker of another repository, never due in this test, whose notification follows each
	// step that should notify nothing, so a notification a step made in error comes first.
	marker := func(guid string) {
		t.Helper()
		m := delivery(guid)
		m.Repo = "acme/gadgets"
		if got := record(t, pool, m, at(1_000_000)); got != cancel.EventInserted {
			t.Fatalf("record the marker %s = %s, want inserted", guid, got)
		}
	}
	var notices []string

	if got := record(t, pool, d, at(0)); got != cancel.EventInserted {
		t.Fatalf("the first delivery = %s, want inserted", got)
	}
	notices = append(notices, notified())
	events := due(t, pool, at(0))
	if len(events) != 1 {
		t.Fatalf("the due events = %+v, want the delivery's one", events)
	}
	recorded := events[0]
	want := cancel.Event{ID: recorded.ID, DeliveryKey: d.Key, GUID: d.GUID, Repo: d.Repo, Workflow: d.Workflow, Action: d.Action,
		HeadRef: d.HeadRef, HeadSHA: d.HeadSHA, BaseRef: d.BaseRef, BaseSHA: d.BaseSHA, IssuedAt: d.IssuedAt, ReceivedAt: at(0), NextDueAt: at(0)}
	if !reflect.DeepEqual(recorded, want) {
		t.Fatalf("the recorded event = %+v, want %+v", recorded, want)
	}

	if got := record(t, pool, d, at(5)); got != cancel.EventUnchanged {
		t.Fatalf("a delivery of the open event again = %s, want unchanged", got)
	}
	if again := due(t, pool, at(5)); !reflect.DeepEqual(again, []cancel.Event{want}) {
		t.Fatalf("the open event after it was delivered again = %+v, want it as it was: %+v", again, want)
	}
	marker("guid-marker-1")
	notices = append(notices, notified())

	failed := claim(t, pool, at(10))
	if err := cancel.Persist(ctx, pool, failed.ID, failed.Owner, cancel.Progress{NextDueAt: at(15), First: &cancel.RefSnapshot{At: at(10), Base: "base-0"}}); err != nil {
		t.Fatal(err)
	}
	if err := cancel.Decide(ctx, pool, failed.ID, failed.Owner, at(11), cancel.OutcomeFailed); err != nil {
		t.Fatal(err)
	}
	if got := record(t, pool, d, at(20)); got != cancel.EventReopened {
		t.Fatalf("a delivery of the failed event again = %s, want reopened", got)
	}
	notices = append(notices, notified())
	reopened := want
	reopened.ReceivedAt, reopened.NextDueAt = at(20), at(20)
	if again := due(t, pool, at(20)); !reflect.DeepEqual(again, []cancel.Event{reopened}) {
		t.Fatalf("the failed event delivered again = %+v, want it open, due at its receipt, with no reads: %+v", again, reopened)
	}

	handedOff := claim(t, pool, at(21))
	if err := cancel.Decide(ctx, pool, handedOff.ID, handedOff.Owner, at(22), cancel.OutcomeHandedOff); err != nil {
		t.Fatal(err)
	}
	if got := record(t, pool, d, at(30)); got != cancel.EventReopened {
		t.Fatalf("a delivery of the handed-off event again = %s, want reopened", got)
	}
	notices = append(notices, notified())

	cancelled := claim(t, pool, at(31))
	if err := cancel.Decide(ctx, pool, cancelled.ID, cancelled.Owner, at(32), cancel.OutcomeCancelled); err != nil {
		t.Fatal(err)
	}
	if got := record(t, pool, d, at(40)); got != cancel.EventUnchanged {
		t.Fatalf("a delivery of the cancelled event again = %s, want unchanged", got)
	}
	if outcome := decision(t, pool, recorded.ID); outcome != string(cancel.OutcomeCancelled) {
		t.Fatalf("the cancelled event delivered again is %q, want still cancelled", outcome)
	}

	keptDelivery := delivery("guid-kept")
	record(t, pool, keptDelivery, at(50))
	notices = append(notices, notified())
	kept := claim(t, pool, at(50))
	if err := cancel.Decide(ctx, pool, kept.ID, kept.Owner, at(51), cancel.OutcomeKept); err != nil {
		t.Fatal(err)
	}
	if got := record(t, pool, keptDelivery, at(60)); got != cancel.EventUnchanged {
		t.Fatalf("a delivery of the kept event again = %s, want unchanged", got)
	}
	if outcome := decision(t, pool, kept.ID); outcome != string(cancel.OutcomeKept) {
		t.Fatalf("the kept event delivered again is %q, want still kept", outcome)
	}

	second := d
	second.Workflow = "merge.yml"
	if got := record(t, pool, second, at(70)); got != cancel.EventInserted {
		t.Fatalf("the delivery for its repository's second workflow = %s, want inserted", got)
	}
	notices = append(notices, notified())
	marker("guid-marker-2")
	notices = append(notices, notified())

	wantNotices := []string{testRepo, "acme/gadgets", testRepo, testRepo, testRepo, testRepo, "acme/gadgets"}
	if !slices.Equal(notices, wantNotices) {
		t.Fatalf("the notifications = %q, want %q: one for each insert and reopen, none for a delivery left as it stands", notices, wantNotices)
	}
	var count int
	if err := pool.QueryRow(ctx, `select count(*) from merge_group_cancel_events where delivery_key = $1`, d.Key).Scan(&count); err != nil || count != 2 {
		t.Fatalf("the events of delivery %s = %d (%v), want one for each of its two workflows", d.Key, count, err)
	}
}

// The due events are the open events whose next due time has come, held or not, in the order they
// fell due; the next due time is the earliest time an open event can be claimed. A pass persists
// when its event is next due and its reads, and a read the event holds already is kept.
func TestTheDueEventsAndTheNextDueTime(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	nextDue := func() (time.Time, bool) {
		t.Helper()
		next, ok, err := cancel.NextDue(ctx, pool, claimer)
		if err != nil {
			t.Fatal(err)
		}
		return next.UTC(), ok
	}
	if _, ok := nextDue(); ok {
		t.Fatal("a next due time with no event")
	}
	record(t, pool, delivery("guid-a"), at(0))
	record(t, pool, delivery("guid-b"), at(10))
	guids := func(events []cancel.Event) []string {
		var names []string
		for _, e := range events {
			names = append(names, e.GUID)
		}
		return names
	}
	if got := guids(due(t, pool, at(0))); !slices.Equal(got, []string{"guid-a"}) {
		t.Fatalf("due at 0 s: %v", got)
	}
	if got := guids(due(t, pool, at(10))); !slices.Equal(got, []string{"guid-a", "guid-b"}) {
		t.Fatalf("due at 10 s: %v", got)
	}
	if next, ok := nextDue(); !ok || next != at(0) {
		t.Fatalf("the next due time = %s, %t; want 0 s", next, ok)
	}
	a := claim(t, pool, at(0))
	if next, _ := nextDue(); next != at(10) {
		t.Fatalf("the next due time with guid-a held until 60 s = %s, want guid-b's 10 s", next)
	}
	if held := due(t, pool, at(10)); len(held) != 2 || held[0].Owner != a.Owner {
		t.Fatalf("due at 10 s with guid-a held: %+v", held)
	}

	b := claim(t, pool, at(10))
	firstRead := cancel.RefSnapshot{At: at(10), Base: "base-1"}
	if err := cancel.Persist(ctx, pool, b.ID, b.Owner, cancel.Progress{NextDueAt: at(100), First: &firstRead}); err != nil {
		t.Fatal(err)
	}
	if err := cancel.Release(ctx, pool, b.ID, b.Owner); err != nil {
		t.Fatal(err)
	}
	if next, _ := nextDue(); next != at(60) {
		t.Fatalf("the next due time = %s, want 60 s, when guid-a's claim and request deadline have passed", next)
	}
	if got := guids(due(t, pool, at(99))); !slices.Equal(got, []string{"guid-a"}) {
		t.Fatalf("due at 99 s: %v, want guid-b due at 100 s", got)
	}
	// A pass decides with its own token after its claim expired, while no pass has taken it.
	if err := cancel.Decide(ctx, pool, a.ID, a.Owner, at(61), cancel.OutcomeKept); err != nil {
		t.Fatal(err)
	}
	if next, _ := nextDue(); next != at(100) {
		t.Fatalf("the next due time = %s, want guid-b's 100 s", next)
	}

	again := claim(t, pool, at(100))
	secondRead := cancel.RefSnapshot{At: at(105), Branch: "moved", Base: "base-2"}
	if err := cancel.Persist(ctx, pool, again.ID, again.Owner, cancel.Progress{NextDueAt: at(105),
		First: &cancel.RefSnapshot{At: at(100), Branch: "other", Base: "base-9"}, Second: &secondRead}); err != nil {
		t.Fatal(err)
	}
	persisted := due(t, pool, at(105))
	if len(persisted) != 1 || persisted[0].NextDueAt != at(105) || persisted[0].First == nil || *persisted[0].First != firstRead ||
		persisted[0].Second == nil || *persisted[0].Second != secondRead {
		t.Fatalf("guid-b after its second pass = %+v, want due at 105 s with its first read kept and its second persisted", persisted)
	}
	if err := cancel.Decide(ctx, pool, again.ID, again.Owner, at(106), cancel.OutcomeHandedOff); err != nil {
		t.Fatal(err)
	}
	if next, ok := nextDue(); ok {
		t.Fatalf("a next due time %s with every event decided", next)
	}
	if left := due(t, pool, at(1000)); len(left) != 0 {
		t.Fatalf("due events with every event decided: %+v", left)
	}
}

// The purge deletes each event received more than 72 hours ago that has no active attempt, and
// each call row older than that which is not attempting and which no event left standing names.
// It keeps an event whose call is attempting, one a live claim holds, one received again since,
// and the old call that event names, and a recent call no event names.
func TestPurgeKeepsACallARetainedEventNames(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	now := t0.Add(100 * time.Hour)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	// step records guid at receivedAt, has a pass claim it at claimAt and attempt run, answer it
	// status (none for 0), and decide outcome (none for "").
	step := func(guid string, receivedAt, claimAt time.Time, run int64, status int, outcome cancel.Outcome) {
		t.Helper()
		record(t, pool, delivery(guid), receivedAt)
		owner := claim(t, pool, claimAt)
		if owner.GUID != guid {
			t.Fatalf("the claim at %s took %s, want %s", claimAt, owner.GUID, guid)
		}
		if _, recorded, err := cancel.RecordAttempt(ctx, pool, owner.ID, owner.Owner, run, cancel.Call{}, claimAt.Add(time.Second)); err != nil || !recorded {
			t.Fatalf("attempt run %d: %t, %v", run, recorded, err)
		}
		if status != 0 {
			if answered, err := cancel.RecordAnswer(ctx, pool, testRepo, run, owner.Owner, status, claimAt.Add(2*time.Second)); err != nil || !answered {
				t.Fatalf("answer run %d: %t, %v", run, answered, err)
			}
		}
		if outcome != "" {
			if err := cancel.Decide(ctx, pool, owner.ID, owner.Owner, claimAt.Add(3*time.Second), outcome); err != nil {
				t.Fatal(err)
			}
		}
	}
	step("guid-old", ago(73*time.Hour), ago(73*time.Hour), 1, 202, cancel.OutcomeKept)
	step("guid-recent-call", ago(73*time.Hour), ago(2*time.Hour), 4, 202, cancel.OutcomeKept)
	step("guid-reopened", ago(74*time.Hour), ago(74*time.Hour), 2, 409, cancel.OutcomeFailed)
	if got := record(t, pool, delivery("guid-reopened"), ago(time.Hour)); got != cancel.EventReopened {
		t.Fatalf("guid-reopened delivered again = %s", got)
	}
	record(t, pool, delivery("guid-held"), ago(75*time.Hour))
	if held, ok, err := cancel.Claim(ctx, pool, claimer, ago(time.Second), now.Add(30*time.Second), now.Add(time.Minute)); err != nil || !ok || held.GUID != "guid-held" {
		t.Fatalf("claim guid-held: %+v, %t, %v", held, ok, err)
	}
	step("guid-active", ago(80*time.Hour), ago(80*time.Hour), 3, 0, "")

	events, purgedCalls, err := cancel.Purge(ctx, pool, now)
	if err != nil || events != 2 || purgedCalls != 1 {
		t.Fatalf("the purge deleted %d events and %d calls (%v), want guid-old and guid-recent-call, and run 1", events, purgedCalls, err)
	}
	rows, err := pool.Query(ctx, `select source_guid from merge_group_cancel_events order by source_guid`)
	if err != nil {
		t.Fatal(err)
	}
	left, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"guid-active", "guid-held", "guid-reopened"}; !slices.Equal(left, want) {
		t.Fatalf("the events the purge kept = %v, want %v", left, want)
	}
	var runs []int64
	for _, call := range calls(t, pool, 1, 2, 3, 4) {
		runs = append(runs, call.RunID)
	}
	if want := []int64{2, 3, 4}; !slices.Equal(runs, want) {
		t.Fatalf("the calls the purge kept = %v, want %v: run 2, which guid-reopened names, run 3, attempting, and run 4, recent", runs, want)
	}
	if events, purgedCalls, err := cancel.Purge(ctx, pool, now); err != nil || events != 0 || purgedCalls != 0 {
		t.Fatalf("a second purge deleted %d events and %d calls (%v), want none", events, purgedCalls, err)
	}
}

package cancel_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
)

// Two claims made at once never take one event: one takes it and the other takes nothing. A claim
// skips an event whose row another transaction holds locked rather than waiting for it, and takes
// the next due one.
func TestOneOfTwoConcurrentClaimersTakesTheEvent(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	for round := range 20 {
		d := delivery(fmt.Sprintf("guid-%d", round))
		now := at(round)
		record(t, pool, d, now)
		start := make(chan struct{})
		var (
			wg      sync.WaitGroup
			claimed [2]cancel.Claimed
			took    [2]bool
			errs    [2]error
		)
		for i := range 2 {
			wg.Go(func() {
				<-start
				claimed[i], took[i], errs[i] = cancel.Claim(ctx, pool, claimer, now, now.Add(30*time.Second), now.Add(time.Minute))
			})
		}
		close(start)
		wg.Wait()
		if errs[0] != nil || errs[1] != nil || took[0] == took[1] {
			t.Fatalf("round %d: two claims at once took %t and %t (%v, %v); want exactly one", round, took[0], took[1], errs[0], errs[1])
		}
		winner := claimed[0]
		if took[1] {
			winner = claimed[1]
		}
		if winner.GUID != d.GUID || winner.Owner == "" || winner.PreviousOwner != "" {
			t.Fatalf("round %d: the winner took %+v, want %s held under a fresh token", round, winner, d.GUID)
		}
		if err := cancel.Decide(ctx, pool, winner.ID, winner.Owner, now, cancel.OutcomeKept); err != nil {
			t.Fatal(err)
		}
	}

	locked, free := delivery("guid-locked"), delivery("guid-free")
	record(t, pool, locked, at(100))
	record(t, pool, free, at(101))
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `select 1 from merge_group_cancel_events where delivery_key = $1 for update`, locked.Key); err != nil {
		t.Fatal(err)
	}
	bounded, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	skipped, ok, err := cancel.Claim(bounded, pool, claimer, at(110), at(140), at(170))
	if err != nil || !ok || skipped.GUID != free.GUID {
		t.Fatalf("a claim beside a locked row took %+v, %t, %v; want %s, the next due event, at once", skipped, ok, err, free.GUID)
	}
	refuseClaim(t, pool, at(110), "the one event no pass holds is locked")
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if unlocked := claim(t, pool, at(110)); unlocked.GUID != locked.GUID {
		t.Fatalf("the claim once the lock was gone took %s, want %s", unlocked.GUID, locked.GUID)
	}
}

// Another pass takes a held event over only once both its claim and its request deadline have
// passed, whichever ends first, and draws a token of its own; every write of the pass it took the
// event from is then refused, and changes nothing.
func TestATakeoverWaitsUntilBothTheClaimAndTheRequestDeadlineHavePassed(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	if _, _, err := cancel.Claim(ctx, pool, claimer, at(0), at(0), at(60)); err == nil {
		t.Fatal("a claim that expires at once was taken, want it refused")
	}
	record(t, pool, delivery("guid-a"), at(0))
	first, ok, err := cancel.Claim(ctx, pool, claimer, at(0), at(30), at(60))
	if err != nil || !ok || first.Owner == "" || first.PreviousOwner != "" {
		t.Fatalf("the first claim = %+v, %t, %v; want the event under a fresh token", first, ok, err)
	}
	refuseClaim(t, pool, at(10), "the claim has not expired")
	refuseClaim(t, pool, at(45), "the claim expired at 30 s, but its requests may run until 60 s")
	second, ok, err := cancel.Claim(ctx, pool, claimer, at(60), at(1000), at(1000))
	if err != nil || !ok || second.ID != first.ID || second.PreviousOwner != first.Owner || second.Owner == first.Owner {
		t.Fatalf("the claim at the request deadline = %+v, %t, %v; want the event taken over from %s under a token of its own", second, ok, err, first.Owner)
	}

	record(t, pool, delivery("guid-b"), at(0))
	b, ok, err := cancel.Claim(ctx, pool, claimer, at(61), at(200), at(80))
	if err != nil || !ok || b.GUID != "guid-b" {
		t.Fatalf("the claim of guid-b = %+v, %t, %v", b, ok, err)
	}
	refuseClaim(t, pool, at(100), "guid-b's request deadline has passed, but its claim lasts until 200 s")
	if took := claim(t, pool, at(200)); took.ID != b.ID || took.PreviousOwner != b.Owner {
		t.Fatalf("the claim at 200 s took %+v, want guid-b from %s", took, b.Owner)
	}

	stale := []struct {
		name  string
		write func() error
	}{
		{"persist", func() error {
			return cancel.Persist(ctx, pool, first.ID, first.Owner, cancel.Progress{NextDueAt: at(999), First: &cancel.RefSnapshot{At: at(999)}})
		}},
		{"decide", func() error { return cancel.Decide(ctx, pool, first.ID, first.Owner, at(999), cancel.OutcomeKept) }},
		{"release", func() error { return cancel.Release(ctx, pool, first.ID, first.Owner) }},
		{"renew", func() error { return cancel.Renew(ctx, pool, first.ID, first.Owner, at(61), at(999), at(999)) }},
		{"attempt", func() error {
			_, _, err := cancel.RecordAttempt(ctx, pool, first.ID, first.Owner, 1, cancel.Call{}, at(61))
			return err
		}},
		{"mark unknown", func() error {
			_, err := cancel.MarkUnknown(ctx, pool, first.ID, first.Owner)
			return err
		}},
	}
	for _, write := range stale {
		if err := write.write(); !errors.Is(err, cancel.ErrNotOwner) {
			t.Errorf("the stale owner's %s = %v, want ErrNotOwner", write.name, err)
		}
	}
	events := due(t, pool, at(999))
	if len(events) != 2 || events[0].ID != first.ID || events[0].Owner != second.Owner || events[0].NextDueAt != at(0) || events[0].First != nil {
		t.Fatalf("the events after the stale owner's writes = %+v, want guid-a held by %s as it was", events, second.Owner)
	}
	if err := cancel.Decide(ctx, pool, second.ID, second.Owner, at(61), cancel.OutcomeKept); err != nil {
		t.Fatalf("the owner's decision: %v", err)
	}
	if err := cancel.Decide(ctx, pool, second.ID, second.Owner, at(62), "pending"); err == nil || errors.Is(err, cancel.ErrNotOwner) {
		t.Fatalf("a decision of no outcome = %v, want it refused as no outcome", err)
	}
}

// A renewal extends a live claim and its request deadline, never earlier than they were. It is
// refused once the claim has expired, whether or not another pass has taken the event yet, and to
// a pass whose event another has taken.
func TestARenewalByAStaleOwnerIsRefused(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	record(t, pool, delivery("guid-a"), at(0))
	first := claim(t, pool, at(0))
	if err := cancel.Renew(ctx, pool, first.ID, first.Owner, at(20), at(50), at(80)); err != nil {
		t.Fatalf("a renewal of a live claim: %v", err)
	}
	if err := cancel.Renew(ctx, pool, first.ID, first.Owner, at(25), at(40), at(70)); err != nil {
		t.Fatalf("a renewal to earlier times: %v", err)
	}
	if events := due(t, pool, at(25)); len(events) != 1 || events[0].ClaimExpiresAt != at(50) || events[0].RequestDeadline != at(80) {
		t.Fatalf("the claim after a renewal to earlier times = %+v, want it to expire at 50 s with its requests ending by 80 s", events)
	}
	if err := cancel.Renew(ctx, pool, first.ID, first.Owner, at(50), at(90), at(120)); !errors.Is(err, cancel.ErrNotOwner) {
		t.Fatalf("a renewal as the claim expires = %v, want ErrNotOwner", err)
	}
	refuseClaim(t, pool, at(79), "the claim expired at 50 s, but its requests may run until 80 s")
	second := claim(t, pool, at(80))
	if err := cancel.Renew(ctx, pool, first.ID, first.Owner, at(81), at(120), at(150)); !errors.Is(err, cancel.ErrNotOwner) {
		t.Fatalf("the stale owner's renewal = %v, want ErrNotOwner", err)
	}
	if err := cancel.Renew(ctx, pool, second.ID, second.Owner, at(90), at(120), at(150)); err != nil {
		t.Fatalf("the owner's renewal: %v", err)
	}
}

// A release leaves the event open and held by no pass, and notifies cancel.Channel once, naming the
// event's repository, in the same statement, so a worker of another process claims it at once,
// before the released claim's expiry and request deadline. A release by a token that does not hold
// the event is refused, changes nothing and notifies nothing.
func TestAReleaseNotifiesTheChannelWithTheEventsRepository(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	notified := listen(t, pool)
	// A marker of another repository, never due in this test, whose notification follows each
	// step, so a notification a step made in error, or a second one it made, comes before it.
	marker := func(guid string) {
		t.Helper()
		m := delivery(guid)
		m.Repo = "acme/gadgets"
		record(t, pool, m, at(1_000_000))
		if got := notified(); got != "acme/gadgets" {
			t.Fatalf("the notification before marker %s = %q, want the marker's own acme/gadgets: the step before it notified in error", guid, got)
		}
	}
	record(t, pool, delivery("guid-a"), at(0))
	if got := notified(); got != testRepo {
		t.Fatalf("the delivery's notification = %q, want acme/widgets", got)
	}
	held := claim(t, pool, at(0))

	if err := cancel.Release(ctx, pool, held.ID, "a token that holds nothing"); !errors.Is(err, cancel.ErrNotOwner) {
		t.Fatalf("a release by a token that does not hold the event = %v, want ErrNotOwner", err)
	}
	marker("guid-marker-1")
	if events := due(t, pool, at(0)); len(events) != 1 || events[0].Owner != held.Owner {
		t.Fatalf("the event after a refused release = %+v, want it still held by %s", events, held.Owner)
	}

	if err := cancel.Release(ctx, pool, held.ID, held.Owner); err != nil {
		t.Fatalf("the owner's release: %v", err)
	}
	if got := notified(); got != testRepo {
		t.Fatalf("the release's notification = %q, want the event's repository, acme/widgets", got)
	}
	marker("guid-marker-2")
	if events := due(t, pool, at(0)); len(events) != 1 || events[0].Owner != "" || !events[0].ClaimExpiresAt.IsZero() || !events[0].RequestDeadline.IsZero() {
		t.Fatalf("the released event = %+v, want it open and held by no pass", events)
	}
	if again := claim(t, pool, at(1)); again.ID != held.ID || again.PreviousOwner != "" {
		t.Fatalf("the claim at 1 s took %+v, want the released event, held by no pass, before its old claim expired at 30 s", again)
	}

	if err := cancel.Release(ctx, pool, held.ID, held.Owner); !errors.Is(err, cancel.ErrNotOwner) {
		t.Fatalf("a second release by the released token = %v, want ErrNotOwner", err)
	}
	marker("guid-marker-3")
}

// A pass that leaves its event waiting for a later due time (cancel.Wait) keeps it held for its
// worker: the event's next due time and reads are persisted, and its claim and request deadline
// last until the hold Wait names, never earlier than they were. No other worker claims the event
// before that hold has passed, and each other worker reads the hold's end as its next due time;
// its own worker reads the due time and takes the event back then, under the same token and as no
// takeover. An event a pass of that worker holds with no wait, as one left to lapse, is taken back
// by no worker before its claim and request deadline have passed. A worker that never takes its
// event back, a stalled one, leaves it to another once the hold has passed, as a takeover. A wait
// by a token that does not hold the event is refused.
func TestALeftWaitingEventIsHeldForItsWorker(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	nextDue := func(worker string) time.Time {
		t.Helper()
		next, ok, err := cancel.NextDue(ctx, pool, worker)
		if err != nil || !ok {
			t.Fatalf("worker %s's next due time: %t, %v", worker, ok, err)
		}
		return next.UTC()
	}
	held := func() cancel.Event {
		t.Helper()
		events := due(t, pool, at(1000))
		if len(events) != 1 {
			t.Fatalf("the open events = %+v, want the one", events)
		}
		return events[0]
	}
	record(t, pool, delivery("guid-a"), at(0))
	first := claimAs(t, pool, "one", at(0))
	read := cancel.RefSnapshot{At: at(1), Base: "base-1"}
	if err := cancel.Wait(ctx, pool, first.ID, "a token that holds nothing", "one", cancel.Progress{NextDueAt: at(10)}, at(70)); !errors.Is(err, cancel.ErrNotOwner) {
		t.Fatalf("a wait by a token that does not hold the event = %v, want ErrNotOwner", err)
	}
	if err := cancel.Wait(ctx, pool, first.ID, first.Owner, "one", cancel.Progress{NextDueAt: at(10), First: &read}, at(70)); err != nil {
		t.Fatalf("worker one's wait: %v", err)
	}
	if waiting := held(); waiting.Owner != first.Owner || waiting.WaitingWorker != "one" || waiting.NextDueAt != at(10) ||
		waiting.ClaimExpiresAt != at(70) || waiting.RequestDeadline != at(70) || waiting.First == nil || *waiting.First != read {
		t.Fatalf("the waiting event = %+v, want it held by %s for worker one until 70 s, due at 10 s with its read", waiting, first.Owner)
	}
	if err := cancel.Wait(ctx, pool, first.ID, first.Owner, "one", cancel.Progress{NextDueAt: at(10)}, at(50)); err != nil {
		t.Fatalf("worker one's wait to an earlier hold: %v", err)
	}
	if waiting := held(); waiting.ClaimExpiresAt != at(70) || waiting.RequestDeadline != at(70) || waiting.First == nil {
		t.Fatalf("the event after a wait to an earlier hold = %+v, want its hold until 70 s and its read kept", waiting)
	}
	if next := nextDue("one"); next != at(10) {
		t.Fatalf("worker one's next due time = %s, want its waiting event's 10 s", next.Sub(t0))
	}
	if next := nextDue("two"); next != at(70) {
		t.Fatalf("worker two's next due time = %s, want worker one's hold's end, 70 s", next.Sub(t0))
	}
	refuseClaimAs(t, pool, "two", at(10), "worker one's hold lasts until 70 s")
	refuseClaimAs(t, pool, "two", at(69), "worker one's hold lasts until 70 s")
	back := claimAs(t, pool, "one", at(10))
	if back.ID != first.ID || back.Owner != first.Owner || back.PreviousOwner != "" || back.WaitingWorker != "" ||
		!back.ClaimExpiresAt.Equal(at(40)) || !back.RequestDeadline.Equal(at(70)) {
		t.Fatalf("worker one's claim at its due time = %+v, want its event back under %s, no takeover, held until 40 s with requests until 70 s", back, first.Owner)
	}

	refuseClaimAs(t, pool, "one", at(20), "worker one's pass holds the event with no wait, its claim until 40 s and its requests until 70 s")
	refuseClaimAs(t, pool, "two", at(69), "worker one's pass holds the event, its requests until 70 s")
	if next := nextDue("one"); next != at(70) {
		t.Fatalf("worker one's next due time with its pass holding the event = %s, want its claim's expiry and request deadline, 70 s", next.Sub(t0))
	}

	if err := cancel.Wait(ctx, pool, back.ID, back.Owner, "one", cancel.Progress{NextDueAt: at(80)}, at(100)); err != nil {
		t.Fatalf("worker one's second wait: %v", err)
	}
	refuseClaimAs(t, pool, "two", at(99), "worker one's hold lasts until 100 s")
	taken := claimAs(t, pool, "two", at(100))
	if taken.ID != first.ID || taken.PreviousOwner != first.Owner || taken.Owner == first.Owner || taken.WaitingWorker != "" {
		t.Fatalf("worker two's claim once worker one's hold passed = %+v, want the event taken over from %s under a token of its own", taken, first.Owner)
	}
	if err := cancel.Wait(ctx, pool, first.ID, first.Owner, "one", cancel.Progress{NextDueAt: at(200)}, at(300)); !errors.Is(err, cancel.ErrNotOwner) {
		t.Fatalf("the stalled worker's late wait = %v, want ErrNotOwner", err)
	}
}

// A stopping worker releases every event it left waiting (cancel.ReleaseWaiting): each is open and
// held by no pass, due at its own next due time, and the same statement notifies cancel.Channel
// with the events' repository. It leaves as they stand an event another worker left waiting and
// one its own pass holds with no wait, a claim left to lapse. Release and Decide end a wait too.
func TestAStoppingWorkerReleasesTheEventsItLeftWaiting(t *testing.T) {
	t.Parallel()
	pool, ctx := openPool(t)
	notified := listen(t, pool)
	// A marker of another repository, never due in this test, whose notification follows a step
	// that should notify nothing, so a notification that step made in error comes before it.
	marker := func(guid string) {
		t.Helper()
		m := delivery(guid)
		m.Repo = "acme/gadgets"
		record(t, pool, m, at(1_000_000))
		if got := notified(); got != "acme/gadgets" {
			t.Fatalf("the notification before marker %s = %q, want the marker's own acme/gadgets: the step before it notified in error", guid, got)
		}
	}
	for _, guid := range []string{"guid-a", "guid-b", "guid-c", "guid-d"} {
		record(t, pool, delivery(guid), at(0))
		if got := notified(); got != testRepo {
			t.Fatalf("the notification of %s = %q, want acme/widgets", guid, got)
		}
	}
	waitFor := func(worker string, next int) cancel.Claimed {
		t.Helper()
		held := claimAs(t, pool, worker, at(0))
		if err := cancel.Wait(ctx, pool, held.ID, held.Owner, worker, cancel.Progress{NextDueAt: at(next)}, at(next+60)); err != nil {
			t.Fatalf("worker %s's wait: %v", worker, err)
		}
		return held
	}
	a, b := waitFor("one", 10), waitFor("two", 20)
	lapsing := claimAs(t, pool, "one", at(0))
	d := waitFor("one", 30)
	byGUID := func() map[string]cancel.Event {
		t.Helper()
		events := map[string]cancel.Event{}
		for _, e := range due(t, pool, at(1000)) {
			events[e.GUID] = e
		}
		return events
	}

	if released, err := cancel.ReleaseWaiting(ctx, pool, "one"); err != nil || released != 2 {
		t.Fatalf("worker one's release = %d, %v; want its two waiting events", released, err)
	}
	if got := notified(); got != testRepo {
		t.Fatalf("the release's notification = %q, want acme/widgets", got)
	}
	marker("guid-marker-1")
	events := byGUID()
	for guid, next := range map[string]time.Time{a.GUID: at(10), d.GUID: at(30)} {
		if e := events[guid]; e.Owner != "" || e.WaitingWorker != "" || !e.ClaimExpiresAt.IsZero() || !e.RequestDeadline.IsZero() || e.NextDueAt != next {
			t.Fatalf("%s after worker one's release = %+v, want it held by no pass, due at %s", guid, e, next.Sub(t0))
		}
	}
	if e := events[b.GUID]; e.Owner != b.Owner || e.WaitingWorker != "two" {
		t.Fatalf("%s after worker one's release = %+v, want it still waiting for worker two under %s", b.GUID, e, b.Owner)
	}
	if e := events[lapsing.GUID]; e.Owner != lapsing.Owner || e.WaitingWorker != "" {
		t.Fatalf("%s after worker one's release = %+v, want its pass's claim left to lapse under %s", lapsing.GUID, e, lapsing.Owner)
	}
	if released, err := cancel.ReleaseWaiting(ctx, pool, "one"); err != nil || released != 0 {
		t.Fatalf("worker one's second release = %d, %v; want nothing left to release", released, err)
	}
	marker("guid-marker-2")

	if err := cancel.Release(ctx, pool, b.ID, b.Owner); err != nil {
		t.Fatalf("worker two's release of %s: %v", b.GUID, err)
	}
	if got := notified(); got != testRepo {
		t.Fatalf("the release's notification = %q, want acme/widgets", got)
	}
	if e := byGUID()[b.GUID]; e.Owner != "" || e.WaitingWorker != "" {
		t.Fatalf("%s after its release = %+v, want it held by no pass and waiting for no worker", b.GUID, e)
	}
	if err := cancel.Wait(ctx, pool, lapsing.ID, lapsing.Owner, "one", cancel.Progress{NextDueAt: at(40)}, at(100)); err != nil {
		t.Fatalf("worker one's wait of %s: %v", lapsing.GUID, err)
	}
	if err := cancel.Decide(ctx, pool, lapsing.ID, lapsing.Owner, at(41), cancel.OutcomeKept); err != nil {
		t.Fatalf("worker one's decision of %s: %v", lapsing.GUID, err)
	}
	var waiting *string
	if err := pool.QueryRow(ctx, `select waiting_worker from merge_group_cancel_events where id = $1`, lapsing.ID).Scan(&waiting); err != nil || waiting != nil {
		t.Fatalf("the decided event waits for %v (%v), want no worker", waiting, err)
	}
	if released, err := cancel.ReleaseWaiting(ctx, pool, "one"); err != nil || released != 0 {
		t.Fatalf("worker one's release after its decision = %d, %v; want nothing to release", released, err)
	}
	marker("guid-marker-3")
}

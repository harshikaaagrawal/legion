package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/testwait"
)

// recordedMachineLoginRevocation records, in a transaction of its own, that Dispatch owes the
// broker the revocation of email's machine logins, as a removal does in its own. It is
// storetest.RecordMachineLoginRevocation for this package's own tests, which cannot import
// storetest (it imports this package).
func recordedMachineLoginRevocation(t *testing.T, database *Store, email string) {
	t.Helper()
	ctx := context.Background()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := RecordMachineLoginRevocation(ctx, tx, email); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// claimEndingAfter stages email's claim so the window of the given length from it ends span past
// the database's clock as the staging statement reads it (clock_timestamp()): it sets tried_at to
// that clock, less window, plus span, and answers the window's end, tried_at and window, as the
// database reads it. It is the stage of a window row on the database's clock for Claim's retry
// window and Sendable's (judgedAroundTheCall), and stages afresh what a claim stamped since.
func claimEndingAfter(t *testing.T, database *Store, email string, window, span time.Duration) time.Time {
	t.Helper()
	var end time.Time
	if err := database.Pool.QueryRow(context.Background(), `
		update machine_login_revocations set tried_at = clock_timestamp() + make_interval(secs => $2) - make_interval(secs => $3)
		where email = $1
		returning tried_at + make_interval(secs => $3)
	`, email, span.Seconds(), window.Seconds()).Scan(&end); err != nil {
		t.Fatalf("stage %s's claim so its %s window ends %s past the database's clock: %v", email, window, span, err)
	}
	return end
}

// TestARemovalRecordedAgainIsNotSettledByAnEarlierClaim: a machine-login revocation recorded in a
// removal's transaction is owed from its commit, claimed once within the retry window, and settled
// only at the generation the claim read. A removal recorded again after the claim owes it anew, so
// the earlier claim's settlement writes nothing and the next claim pays it; and the row a claim took
// is not claimed again until the window has passed. Both of Settle's guards refuse the earlier
// claim here: it read the earlier generation, and the removal recorded again holds a recorded_at
// past the claim's time, which the bound refuses even asking no time past the removal (after 0).
// Either guard alone keeps this row passing. The generation alone refuses in
// TestAClaimOfAnEarlierGenerationIsNotSettledAfterTheClockStepsBack, and the bound alone in
// TestAClaimTooSoonAfterItsRemovalIsNotSettled.
//
// The claims of the first generation judge at the instants the row names (judgeAt), from the
// database's clock read once after the removal: the first claim stamps tried_at with it, and the
// row is not claimed again 1 s before the retry window has passed and is 1 s after. The rest judges
// on the database's clock (judgeAt nil, as every deployment runs), which writes the recorded_at of
// the removal recorded again: Settle passes only a claim that came after it. There the row the
// later claim took is claimed again, judged around each call (judgedAroundTheCall): its claim
// staged afresh so the minute's retry window ends a span past the database's clock, Claim takes
// nothing where the clock read just after the call is still before that end, and takes the row
// where the clock read just before the call is at or past it.
//
// Control: Settle without its generation and without its recorded_at bound, and the earlier claim
// settles the later removal and the row fails naming it settled. Settle without only one of them
// leaves this row passing. Claim judging the retry window at now() + interval '1 minute', or
// '1 hour', and the claim around the call fails naming the row claimed where the bracket ends
// before the window does; at now() - interval '1 minute', it fails naming nothing claimed where
// the bracket begins at the window's end or past it.
func TestARemovalRecordedAgainIsNotSettledByAnEarlierClaim(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := openMigratedTestStore(t, latestVersion)
	revocations := NewMachineLoginRevocations(database.Pool)
	const email = "erin@other.example"
	record := func() { recordedMachineLoginRevocation(t, database, " Erin@Other.example ") }

	if owed, _, err := revocations.Owing(ctx, email); err != nil || owed {
		t.Fatalf("Owing(%s) before any removal = %t, %v; want nothing owed", email, owed, err)
	}
	record()
	claimedAt := databaseNow(t, database.Pool)
	revocations.judgeAt = &claimedAt
	// The first claim's window does not decide it: the row was never tried (tried_at is null).
	claimed, err := revocations.Claim(ctx, time.Minute, 5)
	if err != nil || len(claimed) != 1 || claimed[0].Email != email {
		t.Fatalf("Claim after the removal = %+v, %v; want %s's one revocation", claimed, err, email)
	}
	inside, past := claimedAt.Add(time.Minute-time.Second), claimedAt.Add(time.Minute+time.Second)
	revocations.judgeAt = &inside
	if again, err := revocations.Claim(ctx, time.Minute, 5); err != nil || len(again) != 0 {
		t.Fatalf("Claim inside the retry window = %+v, %v; want nothing", again, err)
	}
	revocations.judgeAt = &past
	if again, err := revocations.Claim(ctx, time.Minute, 5); err != nil || len(again) != 1 || again[0].Generation != claimed[0].Generation {
		t.Fatalf("Claim 1 s after the retry window = %+v, %v; want %s's revocation again at generation %d", again, err, email, claimed[0].Generation)
	}
	if _, due, err := revocations.NextDue(ctx, time.Minute); err != nil || !due {
		t.Fatalf("NextDue with a claimed revocation owed = due %t, %v; want due", due, err)
	}

	revocations.judgeAt = nil
	record()
	if settled, err := revocations.Settle(ctx, claimed[0], 0); err != nil || settled {
		t.Fatalf("Settle of the earlier claim after the removal was recorded again = %t, %v; want nothing settled", settled, err)
	}
	if owed, generation, err := revocations.Owing(ctx, email); err != nil || !owed || generation != claimed[0].Generation+1 {
		t.Fatalf("Owing(%s) = %t at generation %d, %v; want owed at %d", email, owed, generation, err, claimed[0].Generation+1)
	}

	// Past the window: tried_at aged two minutes back on the database's clock, so a minute's window
	// has passed whatever time the machine takes, and more time only ages it further.
	if _, err := database.Pool.Exec(ctx, `update machine_login_revocations set tried_at = now() - interval '2 minutes'`); err != nil {
		t.Fatal(err)
	}
	next, err := revocations.Claim(ctx, time.Minute, 5)
	if err != nil || len(next) != 1 || next[0].Generation != claimed[0].Generation+1 {
		t.Fatalf("Claim after the window = %+v, %v; want the later generation", next, err)
	}
	judgedAroundTheCall(t, database.Pool, "Claim on the database's clock", func(span time.Duration) time.Time {
		return claimEndingAfter(t, database, email, time.Minute, span)
	}, func() string {
		again, err := revocations.Claim(ctx, time.Minute, 5)
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		switch {
		case len(again) == 0:
			return "claimed nothing"
		case len(again) == 1 && again[0].Email == email && again[0].Generation == next[0].Generation:
			return "claimed the row"
		}
		return fmt.Sprintf("claimed %+v", again)
	}, "claimed nothing", "claimed the row")
	if settled, err := revocations.Settle(ctx, next[0], 0); err != nil || !settled {
		t.Fatalf("Settle of the later claim = %t, %v; want it settled", settled, err)
	}
	if owed, _, err := revocations.Owing(ctx, email); err != nil || owed {
		t.Fatalf("Owing(%s) after the later claim settled = %t, %v; want nothing owed", email, owed, err)
	}
	if _, due, err := revocations.NextDue(ctx, time.Minute); err != nil || due {
		t.Fatalf("NextDue with nothing owed = due %t, %v; want none", due, err)
	}
}

// TestAClaimOfAnEarlierGenerationIsNotSettledAfterTheClockStepsBack: Settle refuses a claim of an
// earlier generation even where the bound would pass it, the removal recorded since holding a
// recorded_at long enough before the claim's time. A removal recorded again after a claim writes
// clock_timestamp() once it holds the row, after the claim's own write of the row committed, so on
// a clock that only goes forward its recorded_at is past the claim's time and the bound refuses the
// claim too (TestARemovalRecordedAgainIsNotSettledByAnEarlierClaim). Here the database's clock
// stepped back between the claim and the record: the later removal holds a recorded_at two minutes
// before the claim (written directly: every statement of Dispatch and of its runbook that writes
// recorded_at writes clock_timestamp()). So the bound passes, which the same claim at the row's
// generation shows by settling, and the generation alone refuses the earlier claim.
//
// Control: Settle without its generation, and the earlier claim settles the later removal and the
// row fails naming it settled.
func TestAClaimOfAnEarlierGenerationIsNotSettledAfterTheClockStepsBack(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := openMigratedTestStore(t, latestVersion)
	revocations := NewMachineLoginRevocations(database.Pool)
	const email = "erin@other.example"

	recordedMachineLoginRevocation(t, database, email)
	claimed, err := revocations.Claim(ctx, time.Minute, 5)
	if err != nil || len(claimed) != 1 || claimed[0].Email != email {
		t.Fatalf("Claim after the removal = %+v, %v; want %s's one revocation", claimed, err, email)
	}
	recordedMachineLoginRevocation(t, database, email)
	if _, err := database.Pool.Exec(ctx, `update machine_login_revocations set recorded_at = $2::timestamptz - interval '2 minutes' where email = $1`, email, claimed[0].ClaimedAt); err != nil {
		t.Fatal(err)
	}

	if settled, err := revocations.Settle(ctx, claimed[0], time.Minute); err != nil || settled {
		t.Fatalf("Settle of the claim of generation %d, the removal recorded again two minutes before the claim, asking a minute = %t, %v; want nothing settled", claimed[0].Generation, settled, err)
	}
	owed, generation, err := revocations.Owing(ctx, email)
	if err != nil || !owed || generation != claimed[0].Generation+1 {
		t.Fatalf("Owing(%s) = %t at generation %d, %v; want owed at %d", email, owed, generation, err, claimed[0].Generation+1)
	}
	atTheRowsGeneration := claimed[0]
	atTheRowsGeneration.Generation = generation
	if settled, err := revocations.Settle(ctx, atTheRowsGeneration, time.Minute); err != nil || !settled {
		t.Fatalf("Settle of the same claim at the row's generation %d, asking a minute = %t, %v; want it settled, the bound passing", generation, settled, err)
	}
}

// TestAClaimTooSoonAfterItsRemovalIsNotSettled: Settle refuses a claim of the row's own generation
// that came less than after past the removal (ClaimedAt against recorded_at), since the broker may
// still commit, after the claim's list ran, an approve it took before the removal. A claim at once
// after the removal, settled asking a day, writes nothing and leaves the row owed at the claim's
// generation; the same claim asking no time past the removal settles, so the generation passed and
// the bound alone refused. The pass a later slice adds asks about a minute; a day is
// longer than any run's timeout, so no slow run puts the claim past it.
//
// Control: Settle without its recorded_at bound, and the claim at once settles and the row fails
// naming it settled.
func TestAClaimTooSoonAfterItsRemovalIsNotSettled(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := openMigratedTestStore(t, latestVersion)
	revocations := NewMachineLoginRevocations(database.Pool)
	const email = "erin@other.example"

	recordedMachineLoginRevocation(t, database, email)
	claimed, err := revocations.Claim(ctx, time.Minute, 5)
	if err != nil || len(claimed) != 1 || claimed[0].Email != email {
		t.Fatalf("Claim after the removal = %+v, %v; want %s's one revocation", claimed, err, email)
	}

	if settled, err := revocations.Settle(ctx, claimed[0], 24*time.Hour); err != nil || settled {
		t.Fatalf("Settle of a claim %s after the removal, asking a day = %t, %v; want nothing settled", claimed[0].ClaimedAt.Sub(claimed[0].RecordedAt), settled, err)
	}
	if owed, generation, err := revocations.Owing(ctx, email); err != nil || !owed || generation != claimed[0].Generation {
		t.Fatalf("Owing(%s) = %t at generation %d, %v; want owed at the claim's %d", email, owed, generation, err, claimed[0].Generation)
	}
	if settled, err := revocations.Settle(ctx, claimed[0], 0); err != nil || !settled {
		t.Fatalf("Settle of the same claim asking no time past the removal = %t, %v; want it settled, its generation passing", settled, err)
	}
}

// TestARecordOfAMachineLoginRevocationTakesThePersonsApprovalLock: a record of a machine-login
// revocation is ordered after an approval of the person's in flight only under the person's
// approval lock, so it takes that lock itself, whatever its caller took first, and never waits for
// it. A record in a transaction that took no lock holds it until that transaction ends, so an
// approval of the person's meanwhile is ErrMachineLoginApprovalInFlight; a record in the
// transaction that holds it already records at once; and a record while an approval in flight
// holds it is ErrMachineLoginApprovalInFlight at once and records nothing.
//
// Control: RecordMachineLoginRevocation taking no lock, and the approval made while the first
// record's transaction is open takes the lock, named.
func TestARecordOfAMachineLoginRevocationTakesThePersonsApprovalLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := openMigratedTestStore(t, latestVersion)
	const email = "erin@other.example"
	begin := func() pgx.Tx {
		t.Helper()
		tx, err := database.Pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback(ctx) })
		return tx
	}

	removal := begin()
	if err := RecordMachineLoginRevocation(ctx, removal, " Erin@Other.example "); err != nil {
		t.Fatalf("a record in a transaction that took no approval lock = %v, want it recorded", err)
	}
	approval := begin()
	if owed, err := HoldMachineLoginApprovals(ctx, approval, email); !errors.Is(err, ErrMachineLoginApprovalInFlight) {
		t.Fatalf("an approval of erin's while the record's transaction is open = owed %t, %v; want ErrMachineLoginApprovalInFlight, the record holding her approval lock", owed, err)
	}
	if err := RecordMachineLoginRevocation(ctx, removal, email); err != nil {
		t.Fatalf("a second record in the transaction that holds erin's approval lock = %v, want it recorded", err)
	}
	for _, tx := range []pgx.Tx{approval, removal} {
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}

	inFlight := begin()
	if owed, err := HoldMachineLoginApprovals(ctx, inFlight, email); err != nil || owed {
		t.Fatalf("an approval of erin's with nothing owed = owed %t, %v; want it to hold her approval lock", owed, err)
	}
	// The bound only ends a record that waits; one that does not answers at once.
	bounded := testwait.Context(t)
	if err := RecordMachineLoginRevocation(bounded, begin(), email); !errors.Is(err, ErrMachineLoginApprovalInFlight) {
		t.Fatalf("a record while an approval of erin's holds her approval lock = %v, want ErrMachineLoginApprovalInFlight at once", err)
	}
	if err := inFlight.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if owed, _, err := NewMachineLoginRevocations(database.Pool).Owing(ctx, email); err != nil || owed {
		t.Fatalf("Owing(%s) after every record was rolled back or refused = %t, %v; want nothing owed", email, owed, err)
	}
}

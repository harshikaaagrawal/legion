package record

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/store"
)

// The owner's sign-off is owed to the first move into merging of its generation, on the row of
// the acceptance's place (MarkSignedOff, TakeSignOff). The first take of that generation answers
// it owed and every later one nothing; a take inside a transaction that rolls back leaves the
// sign-off owed; a take at another generation answers nothing and clears it; the place's next
// start clears it, and so does the boot's open of a run no start counted. A sign-off of a place
// with no row writes one at the count 0, ended, which the next start counts on from as from none.
// A sign-off the backfill could not prove answers its reason to the first take of its generation
// alone, a rollback leaving it, and a sign-off this release records there makes it owed.
func TestTheSignOffIsOwedToTheFirstMoveIntoMergingOfItsGeneration(t *testing.T) {
	st := migratedStore(t)
	records := NewStore()
	acceptance := StepPlace{Task: "default", Kind: "step", Place: 5}
	at := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	const architect = "legion-legion-legion-1-architect"
	owed := SignOffTaken{Owed: true}
	take := func(what string, generation uint64, want SignOffTaken) {
		t.Helper()
		inTx(t, st, func(tx pgx.Tx) {
			got, err := records.TakeSignOff(t.Context(), tx, "LEGION-1", acceptance, generation)
			if err != nil || got != want {
				t.Fatalf("%s: TakeSignOff at generation %d = %+v, %v; want %+v", what, generation, got, err, want)
			}
		})
	}
	mark := func(generation uint64) {
		t.Helper()
		inTx(t, st, func(tx pgx.Tx) {
			must(t, records.MarkSignedOff(t.Context(), tx, "LEGION-1", acceptance, generation))
		})
	}
	takeRolledBack := func(what string, want SignOffTaken) {
		t.Helper()
		errRolledBack := errors.New("the move's next write failed")
		if err := store.Transact(context.Background(), st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
			got, err := records.TakeSignOff(ctx, tx, "LEGION-1", acceptance, 1)
			if err != nil || got != want {
				t.Fatalf("%s: the take in the move that rolls back = %+v, %v; want %+v", what, got, err, want)
			}
			return errRolledBack
		}); !errors.Is(err, errRolledBack) {
			t.Fatalf("%s: the move's transaction = %v, want it rolled back by %v", what, err, errRolledBack)
		}
	}

	inTx(t, st, func(tx pgx.Tx) { raise(t, tx, "LEGION-1", acceptance, architect, at) })
	take("before any sign-off", 1, SignOffTaken{})
	mark(1)
	takeRolledBack("a sign-off owed", owed)
	take("the move after the rolled-back one", 1, owed)
	take("a second move into merging", 1, SignOffTaken{})

	mark(1)
	take("a move of the next generation", 2, SignOffTaken{})
	take("the sign-off's own generation, after the next one's move", 1, SignOffTaken{})

	// What the backfill writes where the records prove neither owed nor used.
	const reason = "a merger start of this generation is recorded"
	unproved := SignOffTaken{Unproved: reason}
	backfill := func() {
		t.Helper()
		if _, err := st.Pool().Exec(t.Context(), `update step_starts set sign_off_generation = 1, sign_off_unproved = $1
			where issue = 'LEGION-1'`, reason); err != nil {
			t.Fatal(err)
		}
	}
	backfill()
	takeRolledBack("an unproved sign-off", unproved)
	take("the move after the rolled-back one", 1, unproved)
	take("a second move into merging", 1, SignOffTaken{})
	backfill()
	take("a move of the next generation", 2, SignOffTaken{})
	take("the unproved sign-off's own generation, after the next one's move", 1, SignOffTaken{})
	backfill()
	mark(1)
	take("a move after a sign-off this release records over the unproved one", 1, owed)

	mark(1)
	inTx(t, st, func(tx pgx.Tx) { raise(t, tx, "LEGION-1", acceptance, architect, at.Add(time.Hour)) })
	take("a move after the acceptance started again", 1, SignOffTaken{})
	backfill()
	inTx(t, st, func(tx pgx.Tx) { raise(t, tx, "LEGION-1", acceptance, architect, at.Add(2*time.Hour)) })
	take("a move after the acceptance started again over an unproved sign-off", 1, SignOffTaken{})

	mark(1)
	if _, err := st.Pool().Exec(t.Context(), `update step_starts set run = 'uncounted' where issue = 'LEGION-1'`); err != nil {
		t.Fatal(err)
	}
	inTx(t, st, func(tx pgx.Tx) {
		opened, err := records.OpenUncountedStep(t.Context(), tx, "LEGION-1", acceptance, func(starts int64) StepRecord {
			return StepRecord{Task: "default", Step: 5, Kind: "step", Role: "acceptance", Agent: architect, Generation: 1}
		})
		if err != nil || !opened {
			t.Fatalf("the boot's open of the uncounted acceptance = %t, %v; want it opened", opened, err)
		}
	})
	take("a move after the boot opened the acceptance again", 1, SignOffTaken{})

	other := "LEGION-2"
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.MarkSignedOff(t.Context(), tx, other, acceptance, 3))
		got, err := records.StepStarts(t.Context(), tx, other, acceptance)
		if err != nil || got != (StepStart{Run: RunEnded}) {
			t.Fatalf("the sign-off of a place with no row left %+v, %v; want the count 0 with its run ended", got, err)
		}
		if starts := raise(t, tx, other, acceptance, architect, at); starts != 1 {
			t.Fatalf("the next start of that place = %d; want the count 1", starts)
		}
		taken, err := records.TakeSignOff(t.Context(), tx, other, acceptance, 3)
		if err != nil || taken != (SignOffTaken{}) {
			t.Fatalf("a take after that start = %+v, %v; want the sign-off cleared by the start", taken, err)
		}
	})
}

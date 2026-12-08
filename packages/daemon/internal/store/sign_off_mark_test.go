package store

import (
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// The merger's mark of the owner's sign-off is written apart from the claim (MarkClaimSignOff), so
// a machine's write of the claim it holds in memory undoes no mark, and the boot reads it with the
// claim. It is tied to the start row that wrote it, and keeps the merger's entry that row was of:
// it stands while that row is the claim's last start row and the merger's session has been
// neither ready nor in a turn since the row was made.
// A later start row ends it, and so do a ready and a turn. Only a newer row marks the claim, so a
// retry of an older row or of the marked row itself changes nothing, and each answers the mark the
// claim holds whether or not it stands: the machine reads that against the start rows it has run.
// The machine's end of a mark (a failed launch, a start its issue left) reaches the store with its
// next write, which nulls the time and keeps the row, so a retry of that row cannot mark it again,
// and which never ends a newer mark the machine has not read. A retired claim takes the mark of the
// newer start that brings it back and keeps it through that start's admission, which writes the
// claim still retired, and through the launch's write; the move into retired ends the mark and
// keeps its row; and a token of no claim takes none.
func TestASignOffMarkStandsForItsStartRowUntilTheMergersReadyOrTurnOrALaterStart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := migratedStore(t)
	c := tmuxClaim("legion-LEGION-209-merger")
	c.Role = claim.RoleMerger
	c.LastStartRow = 41
	put := func() {
		t.Helper()
		if err := st.PutClaim(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	// Each start row r marks the merger's entry r+100, so the entry the claim holds says which
	// row's mark it kept.
	mark := func(what string, row int64, at time.Time, wantRow int64, wantAt time.Time) {
		t.Helper()
		got, err := MarkClaimSignOff(ctx, st.Pool(), c.Token, row, at, row+100)
		if err != nil {
			t.Fatal(err)
		}
		if got.Row != wantRow || !got.At.Equal(wantAt) || got.Entry != wantRow+100 || got.Claim != c.Token {
			t.Fatalf("%s: a mark of row %d at %s answers %+v, want the claim's mark of row %d at %s of entry %d",
				what, row, at, got, wantRow, wantAt, wantRow+100)
		}
	}
	read := func(what string, wantRow int64, wantAt time.Time, standing bool) {
		t.Helper()
		claims, err := st.Claims(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := claims[0]; got.SignOffMarkRow != wantRow || !got.SignOffMarkAt.Equal(wantAt) || got.SignOffMarkEntry != wantRow+100 ||
			got.SignOffMarked() != standing {
			t.Fatalf("%s: the claim reads the mark of row %d at %s of entry %d, standing %t; want row %d at %s of entry %d, %t",
				what, got.SignOffMarkRow, got.SignOffMarkAt, got.SignOffMarkEntry, got.SignOffMarked(), wantRow, wantAt, wantRow+100, standing)
		}
	}
	put()
	at := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	mark("the sign-off's start", 41, at, 41, at)
	mark("an older row's retry", 40, at.Add(time.Minute), 41, at)
	mark("the same row's retry", 41, at.Add(time.Minute), 41, at)
	put()
	read("a machine's write after the mark", 41, at, true)

	c.LastStartRow = 42
	put()
	read("a later start row", 41, at, false)
	mark("a retry of the marked row after a later start row", 41, at, 41, at)
	read("that retry", 41, at, false)

	next := at.Add(time.Hour)
	c.LastStartRow = 43
	put()
	mark("the next sign-off's start", 43, next, 43, next)
	c.LastReady = next.Add(time.Minute)
	put()
	read("the merger's ready after the mark", 43, next, false)
	mark("a retry of the row after the ready", 43, next, 43, next)

	third := next.Add(time.Hour)
	c.LastStartRow = 44
	put()
	mark("a sign-off's start over a live session", 44, third, 44, third)
	c.LastTurnStart = third.Add(time.Second)
	put()
	read("a turn of the live session after the mark", 44, third, false)

	// A start whose launch failed: the machine ends the mark of the row it read and keeps the row.
	fourth := third.Add(time.Hour)
	c.LastStartRow = 45
	put()
	mark("a sign-off's start whose launch then fails", 45, fourth, 45, fourth)
	c.SignOffMarkRow, c.SignOffMarkAt = 45, time.Time{}
	put()
	read("the machine's end of the mark", 45, time.Time{}, false)
	mark("a retry of the row whose mark ended", 45, fourth, 45, time.Time{})
	read("that retry", 45, time.Time{}, false)

	// The outbox marks a newer row the machine has not read yet; the machine's next write, which
	// still holds the end of the older row, leaves the newer mark standing.
	fifth := fourth.Add(time.Hour)
	c.LastStartRow = 46
	mark("a newer sign-off's start", 46, fifth, 46, fifth)
	put()
	read("a write of the end of the older mark after a newer one", 46, fifth, true)

	c.SignOffMarkRow, c.SignOffMarkAt = 46, fifth
	c.State = supervise.StateRetired
	put()
	read("the retirement", 46, time.Time{}, false)
	var ended bool
	if err := st.Pool().QueryRow(ctx, `select sign_off_mark_row = 46 and sign_off_mark_at is null from claims where token = $1`,
		string(c.Token)).Scan(&ended); err != nil {
		t.Fatal(err)
	}
	if !ended {
		t.Fatal("the retirement left the sign-off mark's time set, or dropped its row")
	}
	c.SignOffMarkAt = time.Time{}

	// The start that brings the retired claim back runs against it (its write of the start row)
	// and marks it, and its admission writes the claim still retired before its launch.
	sixth := fifth.Add(time.Hour)
	c.LastStartRow = 47
	put()
	mark("the sign-off's start of the retired claim", 47, sixth, 47, sixth)
	put()
	read("the admission of the retired claim", 47, sixth, true)
	c.State = supervise.StateLaunching
	put()
	read("the launch that brings the claim back", 47, sixth, true)

	if got, err := MarkClaimSignOff(ctx, st.Pool(), "legion-LEGION-404-merger", 45, at, 145); err != nil || got != (supervise.SignOffMarked{}) {
		t.Fatalf("a mark of a token of no claim answers %+v, %v; want no mark and no error", got, err)
	}
}

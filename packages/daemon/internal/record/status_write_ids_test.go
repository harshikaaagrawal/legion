package record

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/store"
)

// statusWriteRig is a migrated store of its own on which a test records issues, queues one status
// row for each and keeps the identity of the row's write under the lease of the row's claim, as the
// outbox's pre-send does (PutStatusWriteAttempt).
type statusWriteRig struct {
	t       *testing.T
	st      *store.Store
	records *Postgres
	now     time.Time
}

func newStatusWriteRig(t *testing.T) statusWriteRig {
	t.Helper()
	return statusWriteRig{t: t, st: migratedStore(t), records: NewStore(), now: time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)}
}

// record records issue as issueFixture writes it, at the sequence 41, in project.
func (r statusWriteRig) record(key, project string) {
	r.t.Helper()
	issue := issueFixture(key)
	issue.Tree, issue.Project, issue.Parent = key, project, nil
	inTx(r.t, r.st, func(tx pgx.Tx) { must(r.t, r.records.PutIssue(context.Background(), tx, issue)) })
}

// queue queues the next change's todo of issue as a status row due at the rig's now, and answers
// its id. The row is an ordinary status write: what an identity is kept for is the outbox's
// choice, and the store keeps one for any row whose lease holds.
func (r statusWriteRig) queue(issue string) int64 {
	r.t.Helper()
	row, err := NewOutboxRow(issue, OrdinaryStatusWrite("todo", "retro", ""), r.now)
	must(r.t, err)
	var id int64
	inTx(r.t, r.st, func(tx pgx.Tx) {
		id, err = r.records.EnqueueID(context.Background(), tx, row)
		must(r.t, err)
	})
	return id
}

// claim claims row at the rig's now, as a lane does, and answers the claim's lease.
func (r statusWriteRig) claim(row int64) string {
	r.t.Helper()
	var claimed OutboxRow
	var ok bool
	inTx(r.t, r.st, func(tx pgx.Tx) {
		var err error
		claimed, ok, err = r.records.ClaimRow(context.Background(), tx, row, r.now, time.Minute)
		must(r.t, err)
	})
	if !ok {
		r.t.Fatalf("outbox row %d was not claimable at %s", row, r.now)
	}
	return claimed.LeaseToken
}

// put keeps id's attempt under lease and answers whether the store kept it.
func (r statusWriteRig) put(id StatusWriteID, lease string) bool {
	r.t.Helper()
	var kept bool
	inTx(r.t, r.st, func(tx pgx.Tx) {
		var err error
		kept, err = r.records.PutStatusWriteAttempt(context.Background(), tx, id, lease)
		must(r.t, err)
	})
	return kept
}

// bump moves the key round of row's identity under lease and answers whether it moved.
func (r statusWriteRig) bump(row int64, lease string) bool {
	r.t.Helper()
	var bumped bool
	inTx(r.t, r.st, func(tx pgx.Tx) {
		var err error
		bumped, err = r.records.BumpStatusWriteKey(context.Background(), tx, row, lease)
		must(r.t, err)
	})
	return bumped
}

// keep queues a status row of issue, claims it and keeps the identity of its write at readSeq, and
// answers that identity and the claim's lease.
func (r statusWriteRig) keep(issue string, readSeq int64) (StatusWriteID, string) {
	r.t.Helper()
	id := StatusWriteID{WriteID: uuid.NewString(), Issue: issue, OutboxRow: r.queue(issue), ReadSeq: readSeq}
	lease := r.claim(id.OutboxRow)
	if !r.put(id, lease) {
		r.t.Fatalf("the attempt of %s's write at %d was not kept under its row's own lease", issue, readSeq)
	}
	return id, lease
}

// finish finishes row under lease, as the outbox finishes a row whose write landed: the row goes.
func (r statusWriteRig) finish(row int64, lease string) {
	r.t.Helper()
	inTx(r.t, r.st, func(tx pgx.Tx) { must(r.t, r.records.FinishLeasedOutbox(context.Background(), tx, row, lease)) })
}

// match records seq as the sequence of the event of writeID the consumer met.
func (r statusWriteRig) match(writeID string, seq int64) {
	r.t.Helper()
	inTx(r.t, r.st, func(tx pgx.Tx) { must(r.t, r.records.MatchStatusWrite(context.Background(), tx, writeID, seq)) })
}

// ofRow is the identity row kept, nil for none.
func (r statusWriteRig) ofRow(row int64) *StatusWriteID {
	r.t.Helper()
	var id *StatusWriteID
	inTx(r.t, r.st, func(tx pgx.Tx) {
		var err error
		id, err = r.records.StatusWriteOfRow(context.Background(), tx, row)
		must(r.t, err)
	})
	return id
}

// byID is the identity writeID names, nil for none.
func (r statusWriteRig) byID(writeID string) *StatusWriteID {
	r.t.Helper()
	var id *StatusWriteID
	inTx(r.t, r.st, func(tx pgx.Tx) {
		var err error
		id, err = r.records.StatusWriteByID(context.Background(), tx, writeID)
		must(r.t, err)
	})
	return id
}

// The outbox keeps the identity of a next change's write before each request, and only while the
// run that sends it still holds the row: a row dropped, finished or leased by another lane has a
// write that is no longer this run's to send, and an attempt kept for it would name a request
// nobody makes. So each write of an attempt, the first and each later one, and each move of the
// key round, holds only under the lease of the row's live claim (heldUnder, as OutboxLeased reads
// it), and answers false, writing nothing, under any other: no lease at all on a row no run holds,
// another run's lease, the lease of a run that retried the row, and the lease of a run that
// finished it. A later attempt moves the read sequence and keeps the UUID and the round the
// identity holds, and an attempt that names another UUID for the row is refused, since every
// attempt of a row sends the one UUID. The identity of a finished row stands: the outbox never
// deletes one.
func TestAStatusWriteAttemptIsKeptOnlyWhileItsRowsLeaseHolds(t *testing.T) {
	t.Parallel()
	r := newStatusWriteRig(t)
	const issue = "LEGION-401"
	r.record(issue, "LEGION")
	row := r.queue(issue)
	write := uuid.NewString()
	attempt := func(readSeq int64) StatusWriteID {
		return StatusWriteID{WriteID: write, Issue: issue, OutboxRow: row, ReadSeq: readSeq}
	}
	stands := func(why string, want *StatusWriteID) {
		t.Helper()
		if got := r.ofRow(row); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: the identity of outbox row %d = %+v, want %+v", why, row, got, want)
		}
		if want == nil {
			return
		}
		if got := r.byID(write); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: the identity of write %s = %+v, want %+v", why, write, got, want)
		}
	}

	if r.put(attempt(41), "") {
		t.Fatal("an attempt was kept with no lease on a row no run holds")
	}
	stands("no lease on a row no run holds", nil)
	lease := r.claim(row)
	if r.put(attempt(41), "another run's lease") {
		t.Fatal("an attempt was kept under another run's lease")
	}
	stands("another run's lease", nil)

	if !r.put(attempt(41), lease) {
		t.Fatal("the first attempt was not kept under the row's own lease")
	}
	stands("the first attempt", &StatusWriteID{WriteID: write, Issue: issue, OutboxRow: row, ReadSeq: 41})
	if r.bump(row, "another run's lease") {
		t.Fatal("the key round moved under another run's lease")
	}
	if !r.bump(row, lease) {
		t.Fatal("the key round did not move under the row's own lease")
	}
	stands("a refusal that wrote nothing", &StatusWriteID{WriteID: write, Issue: issue, OutboxRow: row, ReadSeq: 41, KeyRound: 1})
	var err error
	inTx(t, r.st, func(tx pgx.Tx) {
		_, err = r.records.PutStatusWriteAttempt(context.Background(), tx, StatusWriteID{WriteID: uuid.NewString(), Issue: issue, OutboxRow: row, ReadSeq: 43}, lease)
	})
	if err == nil || !strings.Contains(err.Error(), write) {
		t.Fatalf("an attempt of the row under another UUID = %v, want a refusal naming the UUID the row keeps, %s", err, write)
	}
	stands("an attempt under another UUID", &StatusWriteID{WriteID: write, Issue: issue, OutboxRow: row, ReadSeq: 41, KeyRound: 1})

	inTx(t, r.st, func(tx pgx.Tx) {
		must(t, r.records.RetryOutbox(context.Background(), tx, row, lease, r.now, "Dispatch answered 503", nil))
	})
	if r.put(attempt(43), lease) || r.bump(row, lease) {
		t.Fatal("the lease of a run that retried the row still kept an attempt or moved the round")
	}
	stands("the lease of a run that retried the row", &StatusWriteID{WriteID: write, Issue: issue, OutboxRow: row, ReadSeq: 41, KeyRound: 1})

	next := r.claim(row)
	if !r.put(attempt(43), next) {
		t.Fatal("a later attempt was not kept under the lease of the row's next run")
	}
	stands("a later attempt", &StatusWriteID{WriteID: write, Issue: issue, OutboxRow: row, ReadSeq: 43, KeyRound: 1})

	r.finish(row, next)
	if r.put(attempt(45), next) || r.bump(row, next) {
		t.Fatal("the lease of a run that finished the row still kept an attempt or moved the round")
	}
	stands("a finished row", &StatusWriteID{WriteID: write, Issue: issue, OutboxRow: row, ReadSeq: 43, KeyRound: 1})

	for _, unknown := range []string{uuid.NewString(), "not-a-uuid", ""} {
		if got := r.byID(unknown); got != nil {
			t.Fatalf("the identity of write %q = %+v, want none", unknown, got)
		}
	}
}

// An issue's write is open while its event may still be one the record has not applied: the
// consumer has not met it (no matched_seq), and the record has not passed its newest attempt (a
// read_seq at or above the record's sequence). Each issue below is recorded at sequence 41 and
// keeps one identity: read at 41, the record's own sequence, and at 44, above it, each is open;
// read at 40, below it, it is not; read at 41 and matched at 43, it is not. A second match leaves
// the first. An issue that keeps no identity has none open, whatever another issue keeps.
func TestAnOpenStatusWriteIsOneTheRecordHasNotPassedOrMatched(t *testing.T) {
	t.Parallel()
	r := newStatusWriteRig(t)
	for _, tc := range []struct {
		name, issue string
		readSeq     int64
		// matched is the sequence the consumer met the write's event at, 0 for none.
		matched int64
		open    bool
	}{
		{name: "read at the record's sequence", issue: "LEGION-411", readSeq: 41, open: true},
		{name: "read above the record's sequence", issue: "LEGION-412", readSeq: 44, open: true},
		{name: "read below the record's sequence", issue: "LEGION-413", readSeq: 40},
		{name: "matched", issue: "LEGION-414", readSeq: 41, matched: 43},
	} {
		r.record(tc.issue, "LEGION")
		id, _ := r.keep(tc.issue, tc.readSeq)
		if tc.matched != 0 {
			r.match(id.WriteID, tc.matched)
			r.match(id.WriteID, tc.matched+4)
			if got := r.ofRow(id.OutboxRow); got == nil || got.MatchedSeq != tc.matched {
				t.Fatalf("%s: the identity after two matches = %+v, want the first match, %d", tc.name, got, tc.matched)
			}
		}
		seq := readIssue(t, r.st, r.records, tc.issue).LastDispatchSeq
		var open bool
		inTx(t, r.st, func(tx pgx.Tx) {
			var err error
			open, err = r.records.OpenStatusWrites(context.Background(), tx, tc.issue, seq)
			must(t, err)
		})
		if open != tc.open {
			t.Errorf("%s: %s, read at %d, with the record at %d, open = %t, want %t", tc.name, tc.issue, tc.readSeq, seq, open, tc.open)
		}
	}
	r.record("LEGION-415", "LEGION")
	inTx(t, r.st, func(tx pgx.Tx) {
		open, err := r.records.OpenStatusWrites(context.Background(), tx, "LEGION-415", 41)
		must(t, err)
		if open {
			t.Error("LEGION-415, which keeps no identity, has one open, want none: another issue's open write is not its own")
		}
	})
}

// The sweep deletes an identity once nothing can need it: its outbox row is gone, so no attempt
// of it will read it, and its issue's record passed its read sequence, so the write's event, if it
// landed, is at or below the record's sequence and arrives outdated. Each issue below is recorded
// at sequence 41 and keeps one identity. The sweep of LEGION deletes the two whose row is gone and
// whose read sequence is below 41, a matched one among them, and leaves the one read at 41, the
// one whose row is still queued, and OTHER's, whose row is gone and whose record passed it: each
// project's daemon sweeps its own. OTHER's own sweep then deletes it, and a second sweep of LEGION
// deletes nothing.
func TestTheSweepDeletesOnlyIdentitiesWhoseRowIsGoneAndWhoseRecordPassedThem(t *testing.T) {
	t.Parallel()
	r := newStatusWriteRig(t)
	kept := map[string]StatusWriteID{}
	for _, tc := range []struct {
		issue, project string
		readSeq        int64
		// matched is the sequence the consumer met the write's event at, 0 for none.
		matched int64
		// queued keeps the row in the outbox; every other row is finished.
		queued bool
	}{
		{issue: "LEGION-421", project: "LEGION", readSeq: 40},
		{issue: "LEGION-422", project: "LEGION", readSeq: 30, matched: 35},
		{issue: "LEGION-423", project: "LEGION", readSeq: 41},
		{issue: "LEGION-424", project: "LEGION", readSeq: 30, queued: true},
		{issue: "OTHER-421", project: "OTHER", readSeq: 10},
	} {
		r.record(tc.issue, tc.project)
		id, lease := r.keep(tc.issue, tc.readSeq)
		if tc.matched != 0 {
			r.match(id.WriteID, tc.matched)
		}
		if !tc.queued {
			r.finish(id.OutboxRow, lease)
		}
		kept[tc.issue] = id
	}
	sweep := func(project string) int64 {
		t.Helper()
		var swept int64
		inTx(t, r.st, func(tx pgx.Tx) {
			var err error
			swept, err = r.records.SweepStatusWrites(context.Background(), tx, project)
			must(t, err)
		})
		return swept
	}
	standing := func() []string {
		t.Helper()
		var issues []string
		for _, issue := range []string{"LEGION-421", "LEGION-422", "LEGION-423", "LEGION-424", "OTHER-421"} {
			if r.byID(kept[issue].WriteID) != nil {
				issues = append(issues, issue)
			}
		}
		return issues
	}

	if swept := sweep("LEGION"); swept != 2 {
		t.Errorf("the sweep of LEGION deleted %d identities, want 2", swept)
	}
	if got, want := standing(), []string{"LEGION-423", "LEGION-424", "OTHER-421"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the identities after the sweep of LEGION are those of %v, want %v", got, want)
	}
	if swept := sweep("OTHER"); swept != 1 {
		t.Errorf("the sweep of OTHER deleted %d identities, want 1", swept)
	}
	if swept := sweep("LEGION"); swept != 0 {
		t.Errorf("a second sweep of LEGION deleted %d identities, want none", swept)
	}
	if got, want := standing(), []string{"LEGION-423", "LEGION-424"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the identities after the sweeps are those of %v, want %v", got, want)
	}
}

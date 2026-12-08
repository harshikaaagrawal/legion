package record

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// StatusWriteID is the identity of the status write that starts an issue's next change, one for
// each outbox row of that write (status_write_ids, migration 20261207052802). The outbox makes the
// UUID the first time the row sends and keeps it for every later attempt of the row; Dispatch
// stores it on the write's own status event, and the consumer matches that event by it, so it
// records the event with no move however far the record moved on before the event came back. The
// outbox commits the identity before each request (Store.PutStatusWriteAttempt), so the consumer
// never meets the event of a write whose identity is not kept. Neither the outbox nor the consumer
// deletes an identity: a finished, refused or dropped row leaves it, so a request that can still
// commit keeps its attribution, and only the sweep (Store.SweepStatusWrites) and the delete of its
// issue take it away.
type StatusWriteID struct {
	// WriteID is the UUID of the write, in its canonical text.
	WriteID string
	// Issue is the issue the row writes.
	Issue string
	// OutboxRow is the id of the outbox row whose write this is. No foreign key holds it: the row
	// goes when it finishes, and the identity stays.
	OutboxRow int64
	// ReadSeq is the sequence of the row's newest attempt: the expected_sequence of its newest
	// request, which fences it on Dispatch.
	ReadSeq int64
	// MatchedSeq is the sequence of the write's event once the consumer met it, 0 until then. The
	// write's events commit behind the fence at ReadSeq, so a match is always above it.
	MatchedSeq int64
	// KeyRound counts the refusals of the row's requests that wrote nothing and are not permanent
	// (Store.BumpStatusWriteKey), so the retry after one goes under a new idempotency key.
	KeyRound int
}

// statusWriteIDColumns is a status_write_ids row as scanStatusWriteID reads it, matched_seq 0 for
// the null of a write the consumer has not met.
const statusWriteIDColumns = `write_id::text, issue, outbox_row, read_seq, coalesce(matched_seq, 0), key_round`

func scanStatusWriteID(row pgx.Row) (*StatusWriteID, error) {
	var id StatusWriteID
	err := row.Scan(&id.WriteID, &id.Issue, &id.OutboxRow, &id.ReadSeq, &id.MatchedSeq, &id.KeyRound)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &id, nil
}

// leaseHolds is the SQL test that the outbox row the bigint parameter row names is held by the
// lease the text parameter lease names, as OutboxLeased reads a lease (heldUnder). An empty token
// is no run's lease: it would match every row no run holds, so it holds none.
func leaseHolds(row, lease string) string {
	return "exists (select 1 from outbox where id = " + row + "::bigint and " + lease + "::text <> '' and " + heldUnder(lease) + ")"
}

// PutStatusWriteAttempt keeps id's attempt: the identity of its outbox row, made with the row's
// first attempt, or its read sequence moved to id.ReadSeq at a later attempt, which keeps the
// UUID, the match and the round the identity holds. It writes only while leaseToken holds the row
// (heldUnder, as OutboxLeased reads it), and answers false, writing nothing, where it does not: the
// row was dropped or finished, or another lane holds it, and its write is no longer this run's to
// send. An attempt under another UUID than the one the row keeps writes nothing and is an error:
// every attempt of a row sends the one UUID its first attempt kept.
func (s *Postgres) PutStatusWriteAttempt(ctx context.Context, tx pgx.Tx, id StatusWriteID, leaseToken string) (bool, error) {
	var kept bool
	err := tx.QueryRow(ctx, `insert into status_write_ids (write_id, issue, outbox_row, read_seq)
		select $1::uuid, $2::text, $3::bigint, $4::bigint
		where `+leaseHolds("$3", "$5")+`
		on conflict (outbox_row) do update set read_seq = excluded.read_seq
		where status_write_ids.write_id = excluded.write_id
		returning true`,
		id.WriteID, id.Issue, id.OutboxRow, id.ReadSeq, leaseToken).Scan(&kept)
	if err == nil {
		return kept, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return false, fmt.Errorf("keep the attempt of %s's status write %s, outbox row %d, at sequence %d: %w",
			id.Issue, id.WriteID, id.OutboxRow, id.ReadSeq, err)
	}
	// Nothing was written: the lease does not hold the row, or the row keeps another UUID.
	var other string
	err = tx.QueryRow(ctx, `select write_id::text from status_write_ids
		where outbox_row = $1::bigint and write_id <> $2::uuid and `+leaseHolds("$1", "$3"),
		id.OutboxRow, id.WriteID, leaseToken).Scan(&other)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read the write outbox row %d keeps: %w", id.OutboxRow, err)
	}
	return false, fmt.Errorf("keep the attempt of %s's status write %s, outbox row %d: the row keeps the write %s, which each of its attempts sends",
		id.Issue, id.WriteID, id.OutboxRow, other)
}

// StatusWriteOfRow is the identity of outbox row row's write, nil where the row kept none.
func (s *Postgres) StatusWriteOfRow(ctx context.Context, tx pgx.Tx, row int64) (*StatusWriteID, error) {
	id, err := scanStatusWriteID(tx.QueryRow(ctx, `select `+statusWriteIDColumns+` from status_write_ids where outbox_row = $1`, row))
	if err != nil {
		return nil, fmt.Errorf("read the status write of outbox row %d: %w", row, err)
	}
	return id, nil
}

// StatusWriteByID is the identity whose UUID writeID names, nil where none does: a writeID that is
// no UUID names none.
func (s *Postgres) StatusWriteByID(ctx context.Context, tx pgx.Tx, writeID string) (*StatusWriteID, error) {
	if _, err := uuid.Parse(writeID); err != nil {
		return nil, nil
	}
	id, err := scanStatusWriteID(tx.QueryRow(ctx, `select `+statusWriteIDColumns+` from status_write_ids where write_id = $1::uuid`, writeID))
	if err != nil {
		return nil, fmt.Errorf("read the status write %s: %w", writeID, err)
	}
	return id, nil
}

// MatchStatusWrite records seq, the sequence of the event of write writeID the consumer met, on the
// identity that has none: a write's event is matched once, and a later delivery of it, or of a
// replay, leaves the first match.
func (s *Postgres) MatchStatusWrite(ctx context.Context, tx pgx.Tx, writeID string, seq int64) error {
	if _, err := tx.Exec(ctx, `update status_write_ids set matched_seq = $2 where write_id = $1::uuid and matched_seq is null`,
		writeID, seq); err != nil {
		return fmt.Errorf("match the status write %s at sequence %d: %w", writeID, seq, err)
	}
	return nil
}

// BumpStatusWriteKey adds one to the round of outbox row row's identity (StatusWriteID.KeyRound)
// while leaseToken holds the row (heldUnder), and answers whether it did: false where the lease no
// longer holds the row or the row kept no identity.
func (s *Postgres) BumpStatusWriteKey(ctx context.Context, tx pgx.Tx, row int64, leaseToken string) (bool, error) {
	tag, err := tx.Exec(ctx, `update status_write_ids set key_round = key_round + 1 where outbox_row = $1::bigint and `+leaseHolds("$1", "$2"),
		row, leaseToken)
	if err != nil {
		return false, fmt.Errorf("move the key round of the status write of outbox row %d: %w", row, err)
	}
	return tag.RowsAffected() == 1, nil
}

// OpenStatusWrites is whether issue has an identity whose write the consumer has not met and
// whose newest attempt the record, at sequence seq, has not passed: no matched_seq, and a read_seq
// at or above seq. The event of such a write may still be one the record has not applied.
func (s *Postgres) OpenStatusWrites(ctx context.Context, tx pgx.Tx, issue string, seq int64) (bool, error) {
	var open bool
	if err := tx.QueryRow(ctx, `select exists (select 1 from status_write_ids where issue = $1 and matched_seq is null and read_seq >= $2)`,
		issue, seq).Scan(&open); err != nil {
		return false, fmt.Errorf("read the open status writes of %s at sequence %d: %w", issue, seq, err)
	}
	return open, nil
}

// SweepStatusWrites deletes each identity of project's issues (issues.project) whose outbox row is
// gone and whose read_seq is below its issue's last_dispatch_seq, and answers how many it deleted.
// The record's sequence moves only to an issue event's sequence or a listing's, and Dispatch
// commits the events of one write together behind its fence at read_seq, so once the record passed
// read_seq the write's event, if it landed, is at or below the record's sequence and arrives
// outdated. It reads from status_write_ids, so its cost grows with the identities kept and not
// with the finished records the project keeps.
func (s *Postgres) SweepStatusWrites(ctx context.Context, tx pgx.Tx, project string) (int64, error) {
	tag, err := tx.Exec(ctx, `delete from status_write_ids as w
		where not exists (select 1 from outbox where outbox.id = w.outbox_row)
		and exists (select 1 from issues where issues.key = w.issue and issues.project = $1 and w.read_seq < issues.last_dispatch_seq)`,
		project)
	if err != nil {
		return 0, fmt.Errorf("sweep the status writes of %s: %w", project, err)
	}
	return tag.RowsAffected(), nil
}

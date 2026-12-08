package store

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/record"
)

// statusWriteIDsVersion is the version of 20261207052802_status_write_ids, the migration this file
// tests, so the test can migrate through everything before it whatever lands beside it. Its header
// carries the way back of the release that keeps the identities of a next change's writes, and
// internal/textcheck's TestTheStatusWriteIDsWayBackIsOneTextInTheHeaderAndTheRollbackFile holds that
// block to the one docs/rollbacks/20261207052802_status_write_ids.md gives. This file reads the
// header alone, so the rollback file stays out of this package's CI filter.
const statusWriteIDsVersion = 20261207052802

// statusWriteIDsRelease names the release whose way back the migration's header carries, as a
// failure to read that block names it.
const statusWriteIDsRelease = "the release that keeps the identities of a next change's writes"

// statusRowKindsBeforeTheIdentities is record.StatusRowKinds as the release before this one lists
// it: every kind of status row but the next change's todo, next-change-todo. It is a copy because
// that release's list is not in the tree. That release refuses a status row whose kind is not
// among them (record.validateOutboxPayload), at every attempt.
var statusRowKindsBeforeTheIdentities = []record.StatusRowKind{"ordinary", "person-handover", "reassert", "hand-over", "close"}

// decodedBeforeTheIdentities is the status write the release before this one reads from row, or
// the error with which it refuses the row: the strict decode of a status row's payload
// (record.DecodeOutboxPayload, DisallowUnknownFields), and a kind among the ones that release
// knows (statusRowKindsBeforeTheIdentities).
func decodedBeforeTheIdentities(row record.OutboxRow) (record.StatusWrite, error) {
	payload, err := record.DecodeOutboxPayload(row)
	if err != nil {
		return record.StatusWrite{}, err
	}
	write, ok := payload.(record.StatusWrite)
	if !ok {
		return record.StatusWrite{}, fmt.Errorf("outbox row %d decodes as %T, not as a status write", row.ID, payload)
	}
	if !slices.Contains(statusRowKindsBeforeTheIdentities, write.Kind) {
		return write, fmt.Errorf("outbox status write has unknown kind %q", write.Kind)
	}
	return write, nil
}

// 20261207052802 creates status_write_ids, which the database before it does not hold (the
// negative control), with the columns, checks and keys of record.StatusWriteID: a read sequence
// below 0, a match at or below the read sequence, a round below 0, a second identity of one outbox
// row or of one UUID, and an identity of an issue the record does not hold are refused, and an
// identity goes with its issue.
//
// The way back, the last paragraph of the header (migrations.WayBack), gives each queued status
// row of the kind next-change-todo of the project that rolls back the kind ordinary, and changes
// nothing else. The rows are written as this release's outbox leaves them when the daemon stops for
// the rollback, as raw JSON, since the kind's constructor is not this migration's: a next change's
// todo of LEGION, which waits on its backoff after two attempts, an ordinary status row and a
// next-change notice of LEGION, and a next change's todo of OTHER; each todo has an identity. The
// block runs for LEGION as an operator runs it, with <PROJECT> replaced, as one exec (the simple
// protocol a psql run uses), twice, since it must run again with no error. Then LEGION's todo reads
// the kind ordinary, and the release before decodes it as the write it queues for a next change;
// every other row, OTHER's todo among them, reads as it was queued; each row keeps its retry state;
// and the table, its identities and the migration's version row stand, so the roll forward applies
// nothing.
//
// The control comes first, on the same rows: the release before refuses each queued todo of the
// kind next-change-todo, so the rows are the ones the way back exists for.
//
// What this cannot show is the earlier daemon running: its binary is not here, so its decode is
// this release's with that release's list of kinds (decodedBeforeTheIdentities).
func TestTheStatusWriteIDsMigrationAndItsWayBack(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := emptyStore(t)
	migrateThrough(t, store, statusWriteIDsVersion-1)
	if tableExists(t, store, "status_write_ids") {
		t.Fatalf("status_write_ids stands before migration %d, want the table that migration creates", statusWriteIDsVersion)
	}
	if _, err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate through the identities of a next change's writes: %v", err)
	}

	for column, want := range map[string]string{
		"write_id":    "uuid nullable=NO default=",
		"issue":       "text nullable=NO default=",
		"outbox_row":  "bigint nullable=NO default=",
		"read_seq":    "bigint nullable=NO default=",
		"matched_seq": "bigint nullable=YES default=",
		"key_round":   "integer nullable=NO default=0",
		"created_at":  "timestamp with time zone nullable=NO default=now()",
	} {
		if got := columnShape(t, store, "status_write_ids", column); got != want {
			t.Errorf("status_write_ids.%s = %q, want %q", column, got, want)
		}
	}
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := store.Pool().Exec(ctx, statement, args...); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	refused := func(what, sqlstate, statement string, args ...any) {
		t.Helper()
		if _, err := store.Pool().Exec(ctx, statement, args...); err == nil || !strings.Contains(err.Error(), sqlstate) {
			t.Fatalf("%s = %v, want SQLSTATE %s", what, err, sqlstate)
		}
	}
	for _, issue := range []struct {
		key, project string
		seq          int64
	}{{"LEGION-208", "LEGION", 12}, {"OTHER-7", "OTHER", 5}, {"LEGION-209", "LEGION", 1}} {
		exec(`insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq)
			values ($1, $1, $2, 'root', 'admitted', 2, 'todo', 'A', $3)`, issue.key, issue.project, issue.seq)
	}
	const identity = `insert into status_write_ids (write_id, issue, outbox_row, read_seq, matched_seq, key_round) values ($1, $2, $3, $4, $5, $6)`
	refused("a read sequence below 0", "23514", identity, "1f0c9a52-6f4e-4d8b-9a07-3c2b8e5d1a40", "LEGION-209", 900, -1, nil, 0)
	refused("a match at the read sequence", "23514", identity, "1f0c9a52-6f4e-4d8b-9a07-3c2b8e5d1a40", "LEGION-209", 900, 4, 4, 0)
	refused("a round below 0", "23514", identity, "1f0c9a52-6f4e-4d8b-9a07-3c2b8e5d1a40", "LEGION-209", 900, 4, nil, -1)
	refused("an identity of an issue the record does not hold", "23503", identity, "1f0c9a52-6f4e-4d8b-9a07-3c2b8e5d1a40", "LEGION-404", 900, 4, nil, 0)
	exec(identity, "1f0c9a52-6f4e-4d8b-9a07-3c2b8e5d1a40", "LEGION-209", 900, 4, 5, 1)
	refused("a second identity of one outbox row", "23505", identity, "6b2d4e18-0a3c-4f57-8e91-d7c5a3b2f604", "LEGION-209", 900, 4, nil, 0)
	refused("a second identity of one UUID", "23505", identity, "1f0c9a52-6f4e-4d8b-9a07-3c2b8e5d1a40", "LEGION-209", 901, 4, nil, 0)
	exec(`delete from issues where key = 'LEGION-209'`)
	if got := rowsAsText(t, store, `select write_id::text from status_write_ids`); len(got) != 0 {
		t.Fatalf("the identities after their issue's delete = %v, want none: an identity goes with its issue", got)
	}

	const nextChangeTodo = `{"kind":"next-change-todo","status":"todo","observedStatus":"retro"}`
	queued := []struct {
		name, kind, issue, payload string
		attempts                   int
		lastError                  string
		// writeID and readSeq are the identity of the row's write, none for an empty writeID.
		writeID string
		readSeq int64
		// rollsBack marks the row the way back for LEGION changes: every other row stays as it
		// was queued.
		rollsBack bool
	}{
		{name: "LEGION's next change's todo", kind: "dispatch_status", issue: "LEGION-208", payload: nextChangeTodo, attempts: 2,
			lastError: "set Dispatch issue LEGION-208 to todo: Dispatch answered 503", writeID: "3d6f0b7e-2c41-4a95-b8e3-5f1a9c0d7e26", readSeq: 12,
			rollsBack: true},
		{name: "LEGION's ordinary status row", kind: "dispatch_status", issue: "LEGION-208", payload: `{"kind":"ordinary","status":"in_progress","observedStatus":"todo"}`},
		{name: "LEGION's next-change notice", kind: "notice", issue: "LEGION-208", payload: `{"kind":"next-change","role":"architect"}`},
		{name: "OTHER's next change's todo", kind: "dispatch_status", issue: "OTHER-7", payload: nextChangeTodo,
			writeID: "9a4c2e71-5b0d-4f38-a6e2-0c7d1b9f3a85", readSeq: 5},
	}
	ids := make([]int64, len(queued))
	for i, q := range queued {
		if err := store.Pool().QueryRow(ctx, `insert into outbox (kind, issue, payload, attempts, next_at, last_error, lease_token)
			values ($1, $2, $3, $4, now(), $5, '') returning id`, q.kind, q.issue, q.payload, q.attempts, q.lastError).Scan(&ids[i]); err != nil {
			t.Fatalf("queue %s: %v", q.name, err)
		}
		if q.writeID != "" {
			exec(identity, q.writeID, q.issue, ids[i], q.readSeq, nil, 0)
		}
		if q.payload != nextChangeTodo {
			continue
		}
		row := record.OutboxRow{ID: ids[i], Kind: record.OutboxKind(q.kind), Issue: q.issue, Payload: []byte(q.payload)}
		if _, err := decodedBeforeTheIdentities(row); err == nil {
			t.Fatalf("the release before decoding %s = nil; the control wants its refusal, or this test cannot see the rows the way back exists for", q.name)
		}
	}
	// standing is each row as the way back must leave it but its payload, each payload as it was
	// queued, and each identity.
	const standing = `select concat_ws(' ', id, kind, issue, attempts, next_at, last_error, lease_token) from outbox order by id`
	const payloads = `select payload::text from outbox order by id`
	const identities = `select concat_ws(' ', write_id, issue, outbox_row, read_seq, coalesce(matched_seq::text, 'unmatched'), key_round) from status_write_ids order by write_id`
	rowsBefore, payloadsBefore, identitiesBefore := rowsAsText(t, store, standing), rowsAsText(t, store, payloads), rowsAsText(t, store, identities)
	if len(identitiesBefore) != 2 {
		t.Fatalf("the identities before the way back = %v, want the two todos'", identitiesBefore)
	}

	block := strings.ReplaceAll(wayBackOf(t, statusWriteIDsVersion, statusWriteIDsRelease), rollingBackProject, "LEGION")
	for run := 1; run <= 2; run++ {
		if _, err := store.Pool().Exec(ctx, block, pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("run %d of the way back the header of migration %d carries, for LEGION: %v", run, statusWriteIDsVersion, err)
		}
		if got := rowsAsText(t, store, standing); !reflect.DeepEqual(got, rowsBefore) {
			t.Errorf("the outbox after way back run %d stands\n%v\nwant every row and its retry state as they were\n%v", run, got, rowsBefore)
		}
		payloadsAfter := rowsAsText(t, store, payloads)
		for i, q := range queued {
			if !q.rollsBack {
				if payloadsAfter[i] != payloadsBefore[i] {
					t.Errorf("%s after way back run %d = %s, want it as it was queued, %s", q.name, run, payloadsAfter[i], payloadsBefore[i])
				}
				continue
			}
			row := record.OutboxRow{ID: ids[i], Kind: record.OutboxKind(q.kind), Issue: q.issue, Payload: []byte(payloadsAfter[i])}
			write, err := decodedBeforeTheIdentities(row)
			if err != nil {
				t.Errorf("the release before refuses %s after way back run %d, and holds every later write of its issue behind it: %v", q.name, run, err)
			} else if want := record.OrdinaryStatusWrite("todo", "retro", ""); !reflect.DeepEqual(write, want) {
				t.Errorf("%s reads %#v after way back run %d, want the ordinary write the release before queues for a next change, %#v", q.name, write, run, want)
			}
		}
		if got := rowsAsText(t, store, identities); !reflect.DeepEqual(got, identitiesBefore) {
			t.Errorf("the identities after way back run %d = %v, want them standing as they were, %v", run, got, identitiesBefore)
		}
		if got := timesRecorded(t, store, statusWriteIDsVersion); got != 1 {
			t.Errorf("the version rows of the migration after way back run %d = %d, want its one row standing", run, got)
		}
	}

	if applied, err := store.Migrate(ctx); err != nil || applied != 0 {
		t.Fatalf("the roll forward applied %d migrations, %v; want none, since the way back leaves the migration recorded", applied, err)
	}
}

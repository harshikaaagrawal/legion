package asof_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// A read at a cut reaches a direct Send's request key through the messages shadow, joined to
// message_send_request_keys by the message's id (asof.CutReadTables). At a cut at or after the
// message's created_at it gives the key, and at a cut before it no row, since the shadow gives no
// message then. That holds on a new database, where the writer stores the message and its key row,
// and on one that a release that ran the first text of 20261204090404 left
// (storetest.OpenAtSendRequestKeyColumn), where that release stored the key in the column of
// messages and the next release's Migrate carries it into the table (20261206082611).
func TestTheAsOfReadOfAMessageGivesItsSendRequestKey(t *testing.T) {
	const (
		id  = "0b6c1b0e-7c55-4b8e-9d3a-6f1e2a4c5d70"
		key = "press-1"
	)
	made := when(t, "2026-11-10T09:00:00Z")
	for _, row := range []struct {
		name string
		// open answers a world holding alice's direct Send id to s1, made at made, under key.
		open func(t *testing.T) world
	}{
		{"on a new database", func(t *testing.T) world {
			// api's createStoredMessage: the message's insert, then its key's, in its transaction.
			w := newWorld(t)
			w.exec(`
				insert into messages (id, issue_key, author, body, target, in_reply_to, replies_to_block, replies_to_quote, replies_to_occurrence, created_at)
				values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
			`, id, nil, w.encode(alice), "Where is the dashboard?", "session:s1", nil, nil, nil, nil, made)
			w.exec(`insert into message_send_request_keys (message_id, send_request_key) values ($1, $2)`, id, key)
			return w
		}},
		{"on a database that ran the column", func(t *testing.T) world {
			// The insert of createStoredMessage in the release holding the column
			// (storetest.SendRequestKeyColumnInsert), then the next release's boot.
			w := world{t: t, database: storetest.OpenAtSendRequestKeyColumn(t)}
			w.exec(storetest.SendRequestKeyColumnInsert,
				id, nil, w.encode(alice), "Where is the dashboard?", "session:s1", nil, nil, nil, nil, made, key)
			if err := w.database.Migrate(context.Background()); err != nil {
				t.Fatalf("migrate the database as the next release's boot does: %v", err)
			}
			return w
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			w := row.open(t)
			for _, cut := range []struct {
				name string
				at   time.Time
				want []string
			}{
				{"at the message's created_at", made, []string{key}},
				{"an hour after it", made.Add(time.Hour), []string{key}},
				{"a microsecond before it", made.Add(-time.Microsecond), []string{}},
			} {
				rows, err := w.database.Pool.Query(asof.WithCut(context.Background(), asof.CutAt(cut.at)), `
					select k.send_request_key from messages m join message_send_request_keys k on k.message_id = m.id where m.id = $1
				`, id)
				got := []string{}
				for _, read := range scanAll(t, rows, err) {
					got = append(got, read["send_request_key"].(string))
				}
				if !slices.Equal(got, cut.want) {
					t.Errorf("the read at a cut %s (%s) gives the keys %q, want %q", cut.name, asof.CutAt(cut.at), got, cut.want)
				}
			}
		})
	}
}

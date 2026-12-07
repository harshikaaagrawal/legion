package main

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/textversions"
	"github.com/sjawhar/envoy/internal/dispatch/textversions/textversionstest"
)

// assertKeywordFillCaughtUp holds the keyword fill the seed ran (settleKeywordFill) to the rows and
// the cursor a server's own fill leaves, and the seed's settle step (settleOwedWork) to refusing a
// fill left behind. The database is run's own, which the seed's own run of the step settled, as
// assertSettleRefusesAnUnmarkedAsk's is: the seed fails where the step refuses. So of the data set
// the seed left, the check reads only what the step's refusal below rests on, the fill's cursor
// (search_text_versions_fill) at the newest seeded event. It then reads every row of the keyword
// table (search_text_versions) whole, empties the table and the cursor as the migrations leave
// them, runs the fill once to its horizon with no rest between its batches
// (textversions.FillToHorizonUnpaced), and must read the same rows, more than none, and the cursor
// at the newest event again. That refill runs the same batches as a server's fill, so the rows it
// writes are a server's fill's rows, and the seed's table, which holds the same rows, is what a
// server's fill writes of the seeded log; and a server started on the seeded database, whose fill
// reads the events above its cursor (textversions.Run), finds none and writes no row. Last it
// moves the cursor back one event, runs the step and puts the cursor back, and the step must have
// refused, naming the table its last check reads (checkKeywordFillCaughtUp). The step returns at
// the first check that refuses, so that refusal says each check before the last passed, and that
// the last refused the cursor moved back. It leaves the table refilled and the cursor where the
// seed left it, so a check after it reads a settled data set.
//
// Negative control: with the keyword fill's step taken out of the seed's steps (seedRun.do), the
// seed fails at its own settle step, which refuses naming search_text_versions_fill.
func assertKeywordFillCaughtUp(t *testing.T, run *seedRun) {
	t.Helper()
	ctx := context.Background()
	database := run.database
	var newest int64
	if err := database.Pool.QueryRow(ctx, `select coalesce(max(id), 0) from events`).Scan(&newest); err != nil {
		t.Fatalf("read the newest event: %v", err)
	}
	if cursor := textversionstest.Cursor(t, database); newest == 0 || cursor != newest {
		t.Fatalf("the seed left the keyword fill's cursor at event %d, want the newest event %d", cursor, newest)
	}

	seeded := keywordRows(t, database)
	if len(seeded) == 0 {
		t.Fatal("the seed's keyword fill wrote no row, so this check compared nothing")
	}
	if _, err := database.Pool.Exec(ctx, `delete from search_text_versions; delete from search_text_versions_fill`); err != nil {
		t.Fatalf("empty the keyword table and its cursor: %v", err)
	}
	if err := textversions.FillToHorizonUnpaced(ctx, database, events.NewHorizon(database.Pool)); err != nil {
		t.Fatalf("the keyword fill refused the seeded log: %v", err)
	}
	if cursor := textversionstest.Cursor(t, database); cursor != newest {
		t.Fatalf("the keyword fill run again from no cursor stands at event %d, want the newest event %d", cursor, newest)
	}
	if refilled := keywordRows(t, database); !slices.Equal(seeded, refilled) {
		at := 0
		for at < min(len(seeded), len(refilled)) && seeded[at] == refilled[at] {
			at++
		}
		first := func(rows []string) string {
			if at < len(rows) {
				return rows[at]
			}
			return "no row"
		}
		t.Fatalf("the seed left %d keyword rows and the fill run again from no cursor wrote %d; at row %d in key order the seed's is %s and the fill's %s",
			len(seeded), len(refilled), at, first(seeded), first(refilled))
	}

	var cursor int64
	if err := database.Pool.QueryRow(ctx, `
		update search_text_versions_fill set event_id = event_id - 1 where id = 1
		returning event_id + 1
	`).Scan(&cursor); err != nil {
		t.Fatalf("move the keyword fill's cursor back one event: %v", err)
	}
	err := run.settleOwedWork(ctx)
	if _, restored := database.Pool.Exec(ctx, `update search_text_versions_fill set event_id = $1 where id = 1`, cursor); restored != nil {
		t.Fatalf("put the keyword fill's cursor back at event %d: %v", cursor, restored)
	}
	if err == nil {
		t.Fatalf("the settle step passed a data set whose keyword fill cursor stands at event %d, before the newest event %d", cursor-1, newest)
	}
	if !strings.Contains(err.Error(), "search_text_versions_fill") {
		t.Errorf("the settle step refused a keyword fill cursor behind the newest event without naming search_text_versions_fill: %v", err)
	}
}

// keywordRows is every row of the keyword table whole, each as its row's text, in the order of its
// primary key (kind, id, event_seq), so two reads compare every column of every row, a column a
// later migration adds among them.
func keywordRows(t *testing.T, database *store.Store) []string {
	t.Helper()
	ctx := context.Background()
	rows, err := database.Pool.Query(ctx, `select v::text from search_text_versions v order by v.kind, v.id, v.event_seq`)
	if err != nil {
		t.Fatalf("read the keyword rows: %v", err)
	}
	read, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("read the keyword rows: %v", err)
	}
	return read
}

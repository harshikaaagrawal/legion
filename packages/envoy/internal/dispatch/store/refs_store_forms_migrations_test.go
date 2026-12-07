package store

import (
	"context"
	"testing"
)

// Every delete from refs_forms_owed relays what it removes into refs_store_forms_owed, whoever
// sends it: the release before this one settles a source's row of the first queue as soon as it
// has indexed the text with the grammar it knows, clears what the Decisions page's relay wrote in
// the statement after it, and knows nothing of the store forms queue, so the row relayed there
// stays. Only a source that still exists is relayed, an issue message needs its issue, a delete
// that removes nothing relays nothing, and a row already owed keeps its enqueued_at.
func TestTheRefsFormsDeleteRelaysToTheStoreFormsQueue(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, latestVersion)
	seedCoreWithADefaultAssignee(t, store)
	fixture := writeRefsGrammarFixture(t, store)
	write := func(what, query string, args ...any) {
		t.Helper()
		if _, err := store.Pool.Exec(ctx, query, args...); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	const queue = "refs_store_forms_owed"
	comment := owedSource{"comment", fixture.comment}
	assertOwedIn(t, store, queue)

	write("delete nothing", `delete from refs_forms_owed where kind = 'comment' and id = $1::uuid and enqueued_at < '2000-01-01'`, fixture.comment)
	assertOwedIn(t, store, queue)

	// The settle the release before makes: the one row, by kind and id, in a statement of its own,
	// and the clear of the Decisions page's queues in the statement after it.
	write("settle the comment as the release before does", `
		with grammar as (delete from refs_grammar_owed where kind = 'comment' and id = $1::uuid)
		delete from refs_forms_owed where kind = 'comment' and id = $1::uuid
	`, fixture.comment)
	write("clear the Decisions page's queues as the release before does", `
		with seed as (delete from refs_decisions_forms_seed_owed where kind = 'comment' and id = $1::uuid)
		delete from refs_decisions_forms_owed where kind = 'comment' and id = $1::uuid
	`, fixture.comment)
	assertOwedIn(t, store, "refs_decisions_forms_owed")
	owed := assertOwedIn(t, store, queue, comment)

	// A row already owed keeps the enqueued_at it holds.
	write("owe the comment again", `insert into refs_forms_owed (kind, id) values ('comment', $1::uuid)`, fixture.comment)
	write("settle it again", `delete from refs_forms_owed where kind = 'comment' and id = $1::uuid`, fixture.comment)
	if at := readOwedIn(t, store, queue)[comment]; !at.Equal(owed[comment]) {
		t.Fatalf("a second settle moved the relayed comment's enqueued_at to %v, want %v", at, owed[comment])
	}

	// A source that is gone, an issue message with no issue, and a row a drain settles for a source
	// that is gone: none is relayed.
	write("drain the queue", `delete from refs_store_forms_owed`)
	var gone string
	if err := store.Pool.QueryRow(ctx, `select gen_random_uuid()::text`).Scan(&gone); err != nil {
		t.Fatalf("draw a uuid: %v", err)
	}
	write("owe the gone sources and the direct message", `
		insert into refs_forms_owed (kind, id) values
			('artifact', $1::uuid), ('ask', $1::uuid), ('comment', $1::uuid), ('message', $1::uuid), ('message', $2::uuid)
	`, gone, fixture.direct)
	write("settle them", `delete from refs_forms_owed where id in ($1::uuid, $2::uuid)`, gone, fixture.direct)
	assertOwedIn(t, store, queue)

	// One statement that deletes every source's row relays each once: the four texts, and not the
	// image, which no trigger owes.
	write("owe every source", `
		insert into refs_forms_owed (kind, id) values
			('artifact', $1::uuid), ('ask', $2::uuid), ('comment', $3::uuid), ('message', $4::uuid)
		on conflict (kind, id) do nothing
	`, fixture.document, fixture.ask, fixture.comment, fixture.message)
	write("settle every row", `delete from refs_forms_owed`)
	assertOwedIn(t, store, queue,
		owedSource{"artifact", fixture.document},
		owedSource{"ask", fixture.ask},
		owedSource{"comment", fixture.comment},
		owedSource{"message", fixture.message})
}

// The drain's reads, exactly as refs.ListOwedAfter runs them on refs.RefsStoreFormsOwed, go through
// the queue's own index in the order the index holds, as the forms queue's do
// (TestTheRefsFormsDrainReadsItsIndexInOrder): no sort, and the read past a cursor bounds that
// index scan with the cursor.
func TestTheRefsStoreFormsDrainReadsItsIndexInOrder(t *testing.T) {
	t.Parallel()
	store := openMigratedTestStore(t, latestVersion)
	requireOwedReadFollowsItsIndex(t, store, "refs_store_forms_owed")
}

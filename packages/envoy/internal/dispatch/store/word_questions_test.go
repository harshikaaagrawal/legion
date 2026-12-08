package store

import (
	"context"
	"slices"
	"testing"
	"time"
)

const wordQuestionsVersion = 20261119050003

type recordRow struct {
	Key, Person, State, Verdict, Day string
	EventID                          int64
	Words                            []string
	AboutWords                       bool
	Attempts                         int
}

func records(t *testing.T, store *Store) []recordRow {
	t.Helper()
	rows, err := store.Pool.Query(context.Background(), `
		select text_key, coalesce(person, ''), state, coalesce(verdict, ''), day::text, coalesce(event_id, 0), words, about_words, attempts
		from word_questions order by id`)
	if err != nil {
		t.Fatalf("read the records: %v", err)
	}
	defer rows.Close()
	var out []recordRow
	for rows.Next() {
		var row recordRow
		if err := rows.Scan(&row.Key, &row.Person, &row.State, &row.Verdict, &row.Day, &row.EventID, &row.Words, &row.AboutWords, &row.Attempts); err != nil {
			t.Fatalf("read a record: %v", err)
		}
		out = append(out, row)
	}
	return out
}

func wordRecordsCursor(t *testing.T, store *Store) *int64 {
	t.Helper()
	var cursor *int64
	if err := store.Pool.QueryRow(context.Background(), `select event_id from word_records_cursor`).Scan(&cursor); err != nil {
		t.Fatalf("read the cursor: %v", err)
	}
	return cursor
}

// 20261119050003 creates the records and the cursor and refuses no row; the cursor starts null,
// a verdict the selection prompt does not give is refused, and a record whose verdict is about
// words says so.
func TestMigrationCreatesTheWordRecords(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openEmptyTestStore(t)
	if err := store.migrate(ctx, migrationsThrough(t, wordQuestionsVersion-1)); err != nil {
		t.Fatalf("migrate through %d: %v", wordQuestionsVersion-1, err)
	}
	if got := censusCount(t, store, wordQuestionsVersion); got != 0 {
		t.Fatalf("census = %d, want 0", got)
	}
	if err := store.migrate(ctx, migrationsThrough(t, wordQuestionsVersion)); err != nil {
		t.Fatalf("migrate through %d: %v", wordQuestionsVersion, err)
	}
	if cursor := wordRecordsCursor(t, store); cursor != nil {
		t.Errorf("cursor = %d, want null before the first pass", *cursor)
	}
	insert := `insert into word_questions (source, text_key, event_id, written_at, day, kind, verdict, state)
		values ('event', $1, 1, now(), current_date, 'comment', $2, 'done')`
	if _, err := store.Pool.Exec(ctx, insert, "event:1", "asks_word_meaning"); err != nil {
		t.Fatalf("insert a record: %v", err)
	}
	if _, err := store.Pool.Exec(ctx, insert, "event:2", "asks_about_weather"); err == nil {
		t.Error("a verdict the prompt does not give was stored")
	}
	if _, err := store.Pool.Exec(ctx, insert, "event:1", "none"); err == nil {
		t.Error("a second record of one text was stored")
	}
	if rows := records(t, store); len(rows) != 1 || !rows[0].AboutWords {
		t.Errorf("records = %+v, want one about words", rows)
	}
}

// Each Define use is a done record of its reader's, made once however often it is recorded, and a
// reader's words read that reader's records alone: each word once, as the reader last wrote it,
// the most recently asked first, before a time where one is given, and a page of them by limit and
// offset with the total of the whole list. Another reader's Define use of the same word neither
// adds to a reader's count of it nor shows among their words.
func TestADefineUseIsItsReadersWordsAndNoOneElses(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, wordQuestionsVersion)
	day := time.Date(2026, 10, 20, 9, 0, 0, 0, time.UTC)
	uses := []DefineUse{
		{DefinitionID: "def-1", Person: "alice", Project: "WCK", Words: []string{"Store"}, Answers: "ask:00000000-0000-0000-0000-000000000001", Model: "stand-in", At: day},
		{DefinitionID: "def-2", Person: "bob", Project: "WCK", Words: []string{"store"}, Answers: "ask:00000000-0000-0000-0000-000000000001", Model: "stand-in", At: day.Add(30 * time.Minute)},
		{DefinitionID: "def-3", Person: "alice", Words: []string{"cursor"}, Answers: "version:00000000-0000-0000-0000-000000000002:3", Model: "stand-in", At: day.Add(time.Hour)},
		{DefinitionID: "def-4", Person: "bob", Words: []string{"horizon"}, At: day.Add(90 * time.Minute)},
		{DefinitionID: "def-5", Person: "alice", Project: "WCK", Words: []string{"store"}, At: day.Add(2 * time.Hour)},
		{DefinitionID: "def-6", Person: "alice", Words: []string{"lane"}, At: day.Add(3 * time.Hour)},
	}
	for _, use := range uses {
		for range 2 {
			if err := store.RecordDefineUse(ctx, store.Pool, use); err != nil {
				t.Fatalf("record %s's Define use %s: %v", use.Person, use.DefinitionID, err)
			}
		}
	}
	rows := records(t, store)
	if len(rows) != len(uses) {
		t.Fatalf("records = %+v, want one for each of the %d Define uses", rows, len(uses))
	}
	for i, row := range rows {
		use := uses[i]
		if row.Key != "define:"+use.DefinitionID || row.Person != use.Person || row.State != WordQuestionDone ||
			row.Verdict != "asks_word_meaning" || !row.AboutWords || row.Day != "2026-10-20" || !slices.Equal(row.Words, use.Words) {
			t.Errorf("record %d = %+v, want %s's done question about %v on 2026-10-20", i, row, use.Person, use.Words)
		}
	}
	var fromDefine int
	if err := store.Pool.QueryRow(ctx, `select count(*) from word_questions where source = $1`, WordQuestionFromDefine).Scan(&fromDefine); err != nil {
		t.Fatalf("count the Define uses' records: %v", err)
	}
	if fromDefine != len(uses) {
		t.Errorf("%d records come from Define, want the %d uses", fromDefine, len(uses))
	}

	sameWords := func(got, want []ReaderWord) bool {
		return slices.EqualFunc(got, want, func(a, b ReaderWord) bool {
			return a.Word == b.Word && a.Times == b.Times && a.Last.Equal(b.Last)
		})
	}
	aliceWords := []ReaderWord{
		{Word: "lane", Times: 1, Last: day.Add(3 * time.Hour)},
		{Word: "store", Times: 2, Last: day.Add(2 * time.Hour)},
		{Word: "cursor", Times: 1, Last: day.Add(time.Hour)},
	}
	bobWords := []ReaderWord{
		{Word: "horizon", Times: 1, Last: day.Add(90 * time.Minute)},
		{Word: "store", Times: 1, Last: day.Add(30 * time.Minute)},
	}
	for login, want := range map[string][]ReaderWord{"alice": aliceWords, "bob": bobWords, "carol": {}} {
		words, err := store.ReaderWords(ctx, login, time.Time{})
		if err != nil {
			t.Fatalf("read %s's words: %v", login, err)
		}
		if !sameWords(words, want) {
			t.Errorf("%s's words = %+v, want %+v", login, words, want)
		}
	}
	before, err := store.ReaderWords(ctx, "alice", day.Add(90*time.Minute))
	if err != nil {
		t.Fatalf("read alice's words before %s: %v", day.Add(90*time.Minute), err)
	}
	if want := []ReaderWord{{Word: "cursor", Times: 1, Last: day.Add(time.Hour)}, {Word: "Store", Times: 1, Last: day}}; !sameWords(before, want) {
		t.Errorf("alice's words before %s = %+v, want %+v", day.Add(90*time.Minute), before, want)
	}

	for _, page := range []struct {
		login         string
		limit, offset int
		want          []ReaderWord
		total         int
	}{
		{"alice", 2, 0, aliceWords[:2], 3},
		{"alice", 2, 2, aliceWords[2:], 3},
		{"alice", 50, 3, []ReaderWord{}, 3},
		{"bob", 1, 1, bobWords[1:], 2},
		{"bob", 50, 2, []ReaderWord{}, 2},
		{"carol", 50, 1, []ReaderWord{}, 0},
	} {
		words, total, err := store.ReaderWordsPage(ctx, page.login, time.Time{}, page.limit, page.offset)
		if err != nil {
			t.Fatalf("read %s's words, %d from %d: %v", page.login, page.limit, page.offset, err)
		}
		if !sameWords(words, page.want) || total != page.total {
			t.Errorf("%s's words, %d from %d = %+v of %d, want %+v of %d", page.login, page.limit, page.offset, words, total, page.want, page.total)
		}
	}
}

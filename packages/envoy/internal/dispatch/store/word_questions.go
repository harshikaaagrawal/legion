package store

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// word_questions.go stores each Define use as a record of the words a person asked about, and
// reads a reader's words from those records. Migration 20261119050003 says what each column holds.
// A word question is a record whose verdict is one of the three about words (about_words): the
// person asked what a word means, said they could not understand the text, or complained about its
// words.

// WordQuestionFromDefine is the source of a person's Define use (RecordDefineUse).
const WordQuestionFromDefine = "define"

// WordQuestionDone is the state of a record with a verdict, which a Define use is from the start.
const WordQuestionDone = "done"

// DefineUse is one Define use: the definition's id, which makes it one record, the person who
// asked, the project of the text, the words they asked about, the agent text they asked about
// ("ask:<id>", "version:<document id>:<number>"), the model that defined them, and when.
type DefineUse struct {
	DefinitionID string
	Person       string
	Project      string
	Words        []string
	Answers      string
	Model        string
	At           time.Time
}

// DefineUseWriter is what RecordDefineUse writes on: a transaction (pgx.Tx), or the pool.
type DefineUseWriter interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// RecordDefineUse records a person's Define use as their question about those words, on q: a done
// record with the verdict asks_word_meaning, so the reader's words read it. A second call for one
// definition records nothing.
//
// The record belongs to the request that made the definition (POST /api/v1/definitions), which
// passes its own transaction as q: the definition and its use commit together or not at all, so a
// repeat under the request's Idempotency-Key, answered KEY_COMMITTED, never finds the definition
// without its use.
func (s *Store) RecordDefineUse(ctx context.Context, q DefineUseWriter, use DefineUse) error {
	if use.DefinitionID == "" || use.Person == "" {
		return errors.New("record a Define use: the definition and the person are required")
	}
	words := use.Words
	if words == nil {
		words = []string{}
	}
	at := cmp.Or(use.At, time.Now())
	if _, err := q.Exec(ctx, `
		insert into word_questions (source, text_key, person, project, written_at, day, answers, verdict, words, model, state, attempts)
		values ('define', 'define:' || $1, $2, nullif($3, ''), $4, ($4 at time zone 'UTC')::date, nullif($5, ''),
			'asks_word_meaning', $6, nullif($7, ''), 'done', 1)
		on conflict (text_key) do nothing`,
		use.DefinitionID, use.Person, use.Project, at, use.Answers, words, use.Model); err != nil {
		return fmt.Errorf("record a Define use: %w", err)
	}
	return nil
}

// ReaderWord is one word a reader asked about: the word as they last wrote it, how many of their
// records name it, and when they last asked.
type ReaderWord struct {
	Word  string    `json:"word"`
	Times int       `json:"times"`
	Last  time.Time `json:"last"`
}

// readerWordsLimit is the most words ReaderWords answers, the ones asked about last.
const readerWordsLimit = 200

// readerWordsAsked is each word of login's ($1) word questions, Define uses included, written
// before $2 where it is not null: the record that names it, when it was written, and where in the
// record's words it stands, so a record that names a word twice is still one record.
const readerWordsAsked = `
	with asked as (
		select q.id, btrim(word) as word, q.written_at, place
		from word_questions q, unnest(q.words) with ordinality as named(word, place)
		where q.person = $1 and q.state = 'done' and q.about_words
			and ($2::timestamptz is null or q.written_at < $2) and btrim(word) <> ''
	)`

// ReaderWords answers the words the person login asked about in their word questions, Define uses
// included, written before before where it is not zero: each word once, however its case differs
// between records, the most recently asked first, readerWordsLimit of them at most.
func (s *Store) ReaderWords(ctx context.Context, login string, before time.Time) ([]ReaderWord, error) {
	words, _, err := s.ReaderWordsPage(ctx, login, before, readerWordsLimit, 0)
	return words, err
}

// ReaderWordsPage is one page of ReaderWords's list, limit words from offset, and total, how many
// words the list holds.
func (s *Store) ReaderWordsPage(ctx context.Context, login string, before time.Time, limit, offset int) (words []ReaderWord, total int, err error) {
	var until *time.Time
	if !before.IsZero() {
		until = &before
	}
	// The count over every word rides on each word of the page, so the page and its total are one
	// reading. A page past the last word holds no word to carry it, and is counted on its own. A
	// word's times counts the records that name it, once each however often or in whatever case a
	// record names it, and its last writing is the latest record's last naming of it.
	rows, err := s.Pool.Query(ctx, readerWordsAsked+`
		select (array_agg(word order by written_at desc, id desc, place desc))[1], count(distinct id)::int,
			max(written_at), count(*) over ()::int
		from asked group by lower(word)
		order by max(written_at) desc, 1 limit $3 offset $4`, login, until, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("read the words a person asked about: %w", err)
	}
	defer rows.Close()
	words = []ReaderWord{}
	for rows.Next() {
		var word ReaderWord
		if err := rows.Scan(&word.Word, &word.Times, &word.Last, &total); err != nil {
			return nil, 0, fmt.Errorf("read the words a person asked about: %w", err)
		}
		words = append(words, word)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read the words a person asked about: %w", err)
	}
	if len(words) == 0 && offset > 0 {
		if err := s.Pool.QueryRow(ctx, readerWordsAsked+`
			select count(distinct lower(word))::int from asked`, login, until).Scan(&total); err != nil {
			return nil, 0, fmt.Errorf("count the words a person asked about: %w", err)
		}
	}
	return words, total, nil
}

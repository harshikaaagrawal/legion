-- 20261119050003_word_questions.up.sql — the records of the words people ask agents about.
--
-- word_questions holds records of words people asked about, and
-- word_records_cursor holds a single-row event cursor. At this head, Dispatch writes only
-- Define-use rows (`source = 'define'`, `state = 'done'`, recorded by store.RecordDefineUse);
-- nothing at this head classifies event rows or advances word_records_cursor. Rewrite and Define
-- read a person's recorded words through store.ReaderWords.
--
-- A row holds no text: event_id names the event a row of source 'event' came from (null for
-- Define-use rows), and answers names the agent text it answers ("ask:<id>", "comment:<id>",
-- "message:<id>", "version:<document id>:<number>"), null where none is recorded. text_key makes
-- each record unique: "define:<definition id>" for a Define use (and "event:<id>" or
-- "broadcast:<id>" for event-sourced rows).
--
-- person is the login of the person who asked about the words, null where none is known. project
-- is the project of the text's issue or document, null for a text on neither. day is the UTC day
-- of written_at.
--
-- state tracks whether a row is pending, done or failed (with attempts, next_attempt_at and
-- last_error for retryable event classification). A done row holds its verdict, model (the model
-- the provider served), and words (the words the person asked about). about_words is true when
-- verdict is one of the three about words ('asks_word_meaning', 'cannot_understand',
-- 'jargon_complaint'), which store.ReaderWords reads.
--
-- word_records_cursor is a singleton table (singleton = true, event_id starting null) reserved
-- for tracking the highest events.id read by an event-classification pass. Nothing at this head
-- moves it.
--
-- Two new tables no earlier release names: nothing existing is read or rewritten, no foreign key
-- reaches another table (an event a test database truncates must not be held by a record), and
-- the release before this one neither reads nor writes them, so this rolls (cmd/dispatch/README.md,
-- "Database migrations") and the census answers 0. Its identifier is a UTC timestamp;
-- `migrationid` requires such a timestamp, not an order: migrations main took since sort after it,
-- and the runner applies every version
-- schema_migrations does not record, so a database that ran those first applies this one at its
-- next boot (internal/dispatch/store/migrate_out_of_order_test.go).
create table word_questions (
  id bigint generated always as identity primary key,
  source text not null check (source in ('event', 'define')),
  text_key text not null unique,
  event_id bigint,
  person text,
  project text,
  written_at timestamptz not null,
  day date not null,
  kind text,
  answers text,
  verdict text check (verdict in (
    'asks_word_meaning', 'cannot_understand', 'jargon_complaint', 'asks_agent_question', 'none'
  )),
  about_words boolean generated always as (
    coalesce(verdict in ('asks_word_meaning', 'cannot_understand', 'jargon_complaint'), false)
  ) stored,
  words text[] not null default '{}',
  model text,
  state text not null default 'pending' check (state in ('pending', 'done', 'failed')),
  attempts int not null default 0,
  next_attempt_at timestamptz not null default now(),
  last_error text,
  created_at timestamptz not null default now(),
  constraint word_questions_event check ((source = 'event') = (event_id is not null)),
  constraint word_questions_verdict check ((state = 'done') = (verdict is not null))
);

-- word_questions_due indexes pending/failed rows by next_attempt_at; word_questions_day indexes
-- rows by UTC day; word_questions_person serves one person's done rows, newest first.
create index word_questions_due on word_questions (next_attempt_at, id) where state <> 'done';
create index word_questions_day on word_questions (day);
create index word_questions_person on word_questions (person, written_at desc) where state = 'done';

create table word_records_cursor (
  singleton boolean primary key default true check (singleton),
  event_id bigint
);
insert into word_records_cursor default values;

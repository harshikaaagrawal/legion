import { resetFakeEnvoy } from "./agents";
import { forgetSessions, quiesceDocuments, resetLogins } from "./api";
import { resetFakeBroker } from "./fake-broker-helpers";
import { resetFakeEmbedder } from "./fake-embedder-helpers";
import { resetFakeGithub } from "./fake-github-helpers";
import { resetFakeModel } from "./fake-model-helpers";
import { harnessProcessCount } from "./harness-processes";
import { measured } from "./measure";
import { controlPort, restoreProcesses } from "./process-control";
import { harnessApplicationName, sql } from "./psql";

// The reset accounts for every table of the schema in one of four groups: it empties each table
// on the list below and each table the closure below reaches from one on it through a foreign
// key (`truncated`); it deletes the rows a scenario wrote from the store's own two tables
// (`storeDeletes`); it writes back the rows of `rewrites`; and it leaves each table of `kept`, for
// the reason written beside the table's name. A table in none of the four is one whose rows a
// scenario would leave to the next, whether or not it holds any now: e2e/reset.e2e.ts reads the
// schema the server migrated and fails naming each such table (`tablesTheResetMisses`).
const tables = [
  "agent_tokens",
  // The read-only personal tokens (migration 20261120023712), a table of their own beside
  // agent_tokens that no foreign key reaches.
  "agent_read_tokens",
  "architecture_sources",
  "legion_current",
  "legion_observations",
  "legion_reads",
  "legion_settings",
  "delivery_settings",
  "delivery_changes",
  // The change log's outbox (migration 20261117100001), whose pending rows a drain moves into
  // delivery_changes: a row a scenario left pending would land in the next scenario's log.
  "delivery_changes_pending",
  "delivery_session_group_members",
  "delivery_session_groups",
  "delivery_run_jobs",
  "delivery_runs",
  "delivery_pull_requests",
  // The deploys a fixture records and each pull request's attribution to one
  // (pull_request_deploys, which references deploys), and the effects of each GitHub delivery the
  // intake applied (applied_deliveries): no foreign key reaches them from the tables above, and a
  // row a scenario left would ship the next scenario's pull request of the same number, or skip a
  // delivery the next scenario sends again.
  "pull_request_deploys",
  "deploys",
  "applied_deliveries",
  // pull_request_heads and check_results are reached by the cascade below (both carry a
  // foreign key into issues); branch_commits carries none, so it is named here.
  "branch_commits",
  "user_issue_state",
  "user_agent_state",
  // The agents a person pinned (migration 20261106215223), a table of its own that no foreign
  // key reaches: a pin a row leaves behind would order the next row's Agents list and put its
  // sessions in the next row's sidebar.
  "user_agent_pin",
  "user_agent_read",
  "user_agent_reply_read",
  "user_agent_thread_dismissed",
  "user_threads",
  "events",
  // Each session's stored title (migration 20261117100008), which a trigger on events writes. No
  // foreign key reaches it, so the closure below does not find it: a title a row stored would
  // otherwise name a session of the same id in the next row's Delivery and Pipeline pages.
  "session_titles",
  // Each (issue, session) pair a session event names, with the first time of the session's
  // events on the issue (migration 20261204124950), which triggers on events keep, as they keep
  // session_titles. The reset below is a DELETE FROM, which fires events_issue_sessions_deleted,
  // so issue_sessions is emptied with events whatever this list says; the entry is a second guard
  // beside that trigger.
  "issue_sessions",
  // Each issue's stored Legion facts, the facts consumer's cursors, the build that last read each
  // project whole (migrations 20261117100000 and 20261117100003), which no foreign key reaches, so
  // the closure below does not find them: a row a scenario stored would show its issue's facts on
  // the board of a later scenario whose issue takes the same key. Each Legion filing
  // (20261117100007) goes with its project too; it is named here beside them.
  "issue_facts",
  "issue_facts_cursor",
  "issue_facts_computed",
  "issue_filings",
  "refs",
  "messages",
  // The request key of each direct Send (migration 20261204090404), a table of its own that no
  // foreign key reaches, so the closure below does not find it: a key a row stored would answer
  // the next row's Send of the same message id.
  "message_send_request_keys",
  "broadcasts",
  "comment_fallback_copies",
  "comments",
  "asks",
  "doc_checkpoints",
  "doc_snapshots",
  "doc_updates",
  "artifact_versions",
  "artifacts",
  "issue_external_links",
  "issues",
  "projects",
  // Each project's delivery-rank setting (migration 20261201141645_project_rank_order), a row of
  // which every project create writes. No foreign key reaches it, so the closure below does not
  // find it: a row a scenario left would refuse the next scenario's create of the same project key
  // with 409 PROJECT_EXISTS.
  "project_rank_orders",
  "people",
  // The cross-project priority and its tuple log (INFRA-2947, migration
  // 20261112024320_priority_nodes). No foreign key reaches either table, so the closure below
  // does not find them and they are named here: a priority a row wrote would otherwise stand
  // in the next row's rail count, and its id would already be taken, since a priority is ended
  // by its state and its node row stays.
  "priority_tuples",
  "priority_nodes",
  // The step records Legion's daemon writes of an issue, and their tuple log (the
  // `workflow_nodes` migration). No foreign key reaches either table, so the closure below does
  // not find them: a step a row wrote would otherwise stand in the next row's Steps tab, under
  // the issue key the next row's issue takes again.
  "workflow_tuples",
  "workflow_nodes",
  // The keyword table of each past version of the searchable text, the marks of its background
  // pass, and its fill's cursor row (the `search_text_versions` and `search_text_versions_spec`
  // migrations). No foreign key reaches any of them, so the closure below does not find them: a
  // row's versions would otherwise answer the next row's search at a past time, under the issue
  // keys the next row's issues take again, a mark would name an issue version of the next row by
  // its key and seq, and the fill's cursor would name a position in the log this reset emptied.
  "search_text_versions",
  "search_text_versions_spec",
  "search_text_versions_fill",
  "user_sessions",
  // The stored projections, queues and memos of the rows above, keyed by an issue key, a
  // priority id, a document's or a text's uuid, a session id, a person or a pull request the fake
  // GitHub seeds again. No foreign key ties them to a table on this list, so the closure below does
  // not find them, and a row one scenario left would stand in a later one's answer under the key
  // that scenario's seed takes again.
  // The `advances` membership of each priority (migration 20261203101732_priority_members), whose
  // recompute runs on an issue's insert under a parent and on a move of its parent, never on a
  // delete: a member one scenario placed under a parent would draw in the next one's work table of
  // the same priority, under the same issue key.
  "priority_members",
  // The search copies and their queues. The reset's own deletes of issues, texts and documents
  // queue rows here, and the second pass below empties them, so search_items and its queue go
  // together: the queue alone would leave the copies its rows were to delete.
  "search_items",
  "search_items_queue",
  "search_term_queue",
  "search_coverage_issues",
  "document_search",
  // Each search a person made, with its opened hits (`on delete cascade`).
  "search_records",
  "embeddings",
  "embedding_issue_sources",
  "embedding_window_states",
  // What each document's references and blocks are owed, and its excerpts' state.
  "reference_excerpt_backoff",
  "reference_excerpt_freshness",
  "reference_excerpt_owed",
  "refs_forms_owed",
  // The Decisions read's live and bootstrap queues carry no foreign key either. The delete of
  // refs_forms_owed relays a source that still exists into the live queue, and the reset's repeat
  // delete pass empties what the relay wrote.
  // kept for one release: decisions-ref-repair
  "refs_decisions_forms_owed",
  // kept for one release: decisions-ref-repair
  "refs_decisions_forms_seed_owed",
  // The queue of the reference forms only this build reads carries no foreign key either, and the
  // delete of refs_forms_owed relays into it as it does into the Decisions read's live queue.
  // kept for one release: store-forms-ref-repair
  "refs_store_forms_owed",
  "refs_grammar_owed",
  "block_grammar_owed",
  "doc_compaction_owed",
  // The kept answers of keyed writes under the logins every scenario reuses, with their steps
  // (`on delete cascade`), which name event ids and last_seq values the reset restarts.
  "request_keys",
  // Who a session is and what it reaches, under the session ids the fake Envoy lists again; the
  // roster's projection goes with it (`on delete cascade`).
  "session_owners",
  "session_projects",
  "session_reached_projects",
  "route_roster",
  // Groups with their members (`on delete cascade`), and the debts and proofs of the people the
  // reset signs in again.
  "access_groups",
  "machine_login_revocations",
  "broker_revocations",
  "dpop_proofs",
  // A question's runs, with their frames and posts (`on delete cascade`).
  "going_requests",
  // What the fake GitHub's repositories, runs and pull requests answered, which the next
  // scenario's fake answers again under the same names.
  "spec_check_results",
  "spec_check_run_reads",
  "commit_holds",
  "commit_pull_reads",
  "deploys",
  "delivery_reconcile_progress",
  "delivery_run_warnings",
  "github_rate_limits",
  "github_read_attempts",
  "pull_request_attribution_moves",
  "pull_request_link_reads",
  "pull_request_reads_owed",
  "pull_request_reviews",
  "pull_request_window_checks",
  "pull_request_window_facts",
  "merge_window_merge_groups",
  "merge_window_passes",
  "merge_window_post_attempts",
  "merge_window_queues",
  "merge_window_repositories",
  "merge_window_verdicts",
  // The merge-group cancel's calls and events (migration 20261206044103_merge_group_cancel): no
  // foreign key reaches them, and a row a scenario left would make the next scenario's merge-group
  // delivery of the same key a repeat, or a run of the same id one already called.
  "merge_group_cancel_calls",
  "merge_group_cancel_events",
  // Keyed by an event id, which the reset restarts.
  "outbox_role_copy_expiries",
  "outbox_role_undelivered_notes",
  "event_horizon",
  "graph_backfill_horizon",
];

// Rewrite's and Define's tables (migrations 20261119050001, 20261119050003 and
// 20261119050006). No foreign key ties writing_check_events or word_questions
// to an issue, and the reader's words route adds up word_questions, so a row that reads it would
// count every earlier row's Define. ask_rewrites and definitions carry a foreign key into asks and
// artifacts, which the closure below follows, and are named beside the other two so this list
// holds every table of the two features. A table the schema lacks is skipped rather than refused:
// the harness also runs against a server of the commit before these tables, whose browser runs
// are the controls of the checks the ask card's specs run (e2e/ask-card-*.e2e.ts). The records
// job's cursor (word_records_cursor) stays, as `kept` says.
const tablesIfPresent = ["writing_check_events", "word_questions", "ask_rewrites", "definitions"];

/** The closure a TRUNCATE ... CASCADE of `tables` would empty, which is the closure the deletes
 *  reach: each table `tables` names, each table of `tablesIfPresent` the schema holds
 *  (`to_regclass` is null for one it lacks), and each table whose foreign key names one already in
 *  it, as the CTE `truncated` of `regclass` rows. packages/envoy/internal/pgmigrate/touched.go
 *  (reachedByForeignKeys) walks the same closure for a migration's truncate. The reset
 *  (`resetDatabaseOnce`) and its schema check (`tablesTheResetMisses`) both read this one text. */
const truncated = `WITH RECURSIVE truncated(rel) AS (
          SELECT unnest(ARRAY[${tables.map(sqlLiteral).join(", ")}]::regclass[] || ARRAY(
            SELECT to_regclass(present.table_name)
              FROM unnest(ARRAY[${tablesIfPresent.map(sqlLiteral).join(", ")}]::text[]) AS present(table_name)
              WHERE to_regclass(present.table_name) IS NOT NULL))
          UNION
          SELECT c.conrelid::regclass
            FROM pg_constraint c JOIN truncated ON c.confrelid = truncated.rel
            WHERE c.contype = 'f'
        )`;

// The node and tuple store (migration 20261109013400), which the closure above never reaches:
// it walks foreign keys from a named table to the tables that reference it, and the key runs the
// other way - `comments`, `document_blocks` and `block_refs` carry it into `graph_nodes` - so
// naming them empties the rows and leaves the nodes those rows project. A reseeded database then
// holds nodes whose rows are gone, which `envoy-dispatch census --store` reads as "a live node no
// row projects". `graph_tuples` carries no foreign key at all. So the two are emptied here
// instead, by a delete of their own, and locked beside the closure's tables so the reset still
// holds every table it empties.
//
// The schema's own nodes stay: migration 20261109051232 seeds one `supertag` node per block type
// and one `attribute` node per attribute, with their base-attribute and `attribute_of` tuples,
// and nothing writes them again until a migration runs. They are the block schema the server
// installs (pmdoc/schemanodes) and the targets `block_pointer_targets` reads for `graph_edges`,
// so a reset that took them would leave the instance with no block type at all. `source_event`
// tells them apart for nothing: the kind does, and that is what these predicates keep.
//
// The lens catalogue stays too (migrations 20261123174710 and 20261123174720): each `lens_kind`
// node with its tuples, its `constrained_by` to its source among them, and each `constraint` node
// at the far end of one of those with its own tuples, so a driver finds the seeded kinds after a
// reset. A constraint under an issue, and a lens's `has_kind` into a kind, go with everything else.
//
// Each entry's `rows` is the one text of the rows the reset takes from its table, which the probe
// counts and the delete takes, so "rows at the start" counts exactly what the delete removes.
const catalogueSources =
  "(SELECT source.to_id FROM graph_tuples source WHERE source.from_kind = 'lens_kind'" +
  " AND source.kind = 'constrained_by' AND source.to_kind = 'constraint')";

const storeDeletes = [
  {
    table: "graph_tuples",
    keep: `from_kind IN ('supertag', 'attribute', 'lens_kind') OR (from_kind = 'constraint' AND from_id IN ${catalogueSources})`,
  },
  {
    table: "graph_nodes",
    keep: `kind IN ('supertag', 'attribute', 'lens_kind') OR (kind = 'constraint' AND id IN ${catalogueSources})`,
  },
].map(({ table, keep }) => ({ table, rows: `${table} WHERE NOT (${keep})` }));

// The singleton rows the reset keeps and writes back to the value their migration seeded, because
// that value names a place in the event log this reset restarts. The suggestion outcome sweep's
// cursor (migration 0154) is the highest event id a pass judged, and a pass reads only the events
// above it (internal/dispatch/api/suggestion_outcomes.go): left where an earlier scenario moved it,
// it would pass over every event of the next one below that id. Its pass needs the row, so it is
// written back rather than deleted, and it is locked beside the tables the reset empties, so a pass
// holding it waits for the reset rather than meeting it in a cycle.
const rewrites = [{ table: "suggestion_outcome_cursor", set: "event_id = NULL" }];

// The tables the reset touches beside the closure: the store's two and the write-backs. The reset
// locks them (`resetDatabaseOnce`), and the schema check counts them as covered
// (`tablesTheResetMisses`).
const scopedTables = [...storeDeletes, ...rewrites].map((entry) => entry.table);

// The tables the reset keeps, each with the reason it stays, which is why none of them is on the
// lists above.
const keptBuildAssets =
  "every server process publishes its build's assets here once, at boot (migration 0136), and in two-process mode each answers the other build's chunks from here: a reset must not delete what the processes published when they started";
const keptFillRecord =
  "the record that a one-time fill is done or still owed, which its migration inserts: without it the fill stops for good and its readers stay on their slow path (internal/dispatch/api/leased_fill.go)";
const keptFillOwed = "holds a fill still owed, which the fill deletes when it ends";
const keptCoverageCounts =
  "the search coverage counts (migration 20261124011834): the reset's own deletes fire their triggers, which write the minus deltas the next fold adds to the counts, so the counts come out equal to the emptied tables; a delete of either would leave the counts holding the rows this reset removed";
const keptQuestionRevisions =
  "a key's kept question-map revision (migration 20261203165018_question_map_revisions): the sum of the key's rows, which rises with each write of what the key names and keeps rising from where it stood when the key is deleted and taken again, as the next scenario takes an issue key or a project key again, since no row is deleted but by a fold. A reader holding a question-map tag, as a page an earlier scenario left open can, is answered unchanged while the revisions the tag holds stand (internal/dispatch/api/question_map_etag.go): emptied, a key taken again would count up from 0 through the revisions an earlier scenario's tag holds";
const kept: Readonly<Record<string, string>> = {
  dashboard_builds: keptBuildAssets,
  dashboard_assets: keptBuildAssets,
  dashboard_build_assets: keptBuildAssets,
  server_processes:
    "the registry of live server processes (migration 0135): a process registers once, at boot, and GET /api/v1/dashboard/builds reads the builds the live ones serve from it",
  server_process_excerpts_owed_by_document:
    "each live server process's registration that it reads the excerpts a document owes from reference_excerpt_owed (migration 20261205112557), written with its server_processes row at boot and kept with it: emptied, every live process would read as a build before it, and each version that owes its document would also set every mention row null (internal/dispatch/processes)",
  server_process_keyword_spec_vectors:
    "each live server process's registration of how it reads the keyword table's issue versions (migration 20261202072449), written with its server_processes row at boot and kept with it: emptied, every live process would read as a build before it, and the keyword table's pass would narrow nothing (internal/dispatch/processes)",
  server_build_announcements:
    "the one announcement of each build the whole fleet serves, a row each time the commit every live server process serves changes (internal/dispatch/startup/started.go): the fleet's, not a scenario's",
  owner_lock_legacy_mark:
    "written by the boot triggers of dashboard_builds and server_processes, both kept (migration 20261115200014_owner_lock_legacy_gate)",
  duty_holds:
    "a live process's leases, keyed by no row a scenario writes: a renewal that finds no row drops the hold (internal/dispatch/duty/hold.go)",
  duty_passes:
    "the period each leased loop of a live process last served, keyed by no row a scenario writes",
  ci_reconcile_passes:
    "a live process's CI reconcile passes, keyed by no row a scenario writes, whose identity a restart would hand to a pass still running (internal/dispatch/cireconcile/passes.go)",
  embedder_active: "a live process's embedder, keyed by no row a scenario writes",
  embeddings_rate_limit:
    "the embedder's token bucket, which the migration seeds and the server only updates (internal/dispatch/embedqueue/claim.go)",
  embeddings_project_key_backfill: keptFillRecord,
  search_items_fill: keptFillRecord,
  priority_members_fill: keptFillRecord,
  priority_members_fields_fill: keptFillRecord,
  issue_resolved_fill: keptFillRecord,
  document_search_backfill:
    "the record of the document search fill, which its migration inserts: without it no process starts (internal/dispatch/store/document_search_fill.go)",
  issue_sessions_fill: keptFillOwed,
  session_titles_backfill: keptFillOwed,
  session_projects_filled: "marks a fill done",
  search_coverage_filled:
    "marks a fill done, without which GET /api/v1/search/coverage answers 503",
  parent_status_fix: "records a boot fix",
  text_tree_rebuild: "records the hourly display-tree fill of each version",
  access_events_scrubbed:
    "a marker no code reads yet (migration 20261116085957_project_access_changes)",
  schema_migrations: "the schema's own rows: boot applies every version it does not hold",
  search_coverage_counts: keptCoverageCounts,
  search_coverage_deltas: keptCoverageCounts,
  text_trees:
    "a cache keyed by the text's own SHA-256, which answers the same text with the same tree whoever wrote it (internal/dispatch/pmdoc/display_json.go)",
  comment_watermarks:
    "its deferred triggers on comments write a list's row again at the reset's commit, so a delete here would not hold; the comment list's validator hashes the issue's created_at for that reason (internal/dispatch/api/comment_queries.go)",
  question_document_revisions: keptQuestionRevisions,
  question_owner_revisions: keptQuestionRevisions,
  question_project_revisions: keptQuestionRevisions,
  question_version_revisions:
    "a document version's kept markdown stamp (migration 20261203165018_question_map_revisions), which rises with each write of the version and keeps rising from where it stood when the version's number is written again after its delete, since no row is deleted but by a fold. The server's process-wide parsed-blocks cache keeps each version it parsed beside its stamp and answers that version from the cache at an equal stamp (internal/dispatch/refs/question_blocks_cache.go), and it outlives the reset: emptied, a version written again would count up from 0 to the stamp the cache holds for the blocks of the version deleted",
  outbox_kept_expiry_cursor:
    "a cursor over the NATS stream, which a bus run keeps across every reset (e2e/harness-bus.ts): emptied, the next read would start at the stream's first notice and record it against the restarted event ids",
  block_index_event_cursors:
    "keeps this build's cursor row across resets. Without that row, cursor initialization starts at a proven horizon and can skip events written after the reset (internal/dispatch/docs/block_index_roll.go)",
  word_records_cursor:
    "the reader's words job's cursor (migration 20261119050003_word_questions): its one row is the migration's own, and no server of this harness runs the job",
};

/** `value` as a SQL string literal, with every quote of its own doubled. psql interpolates no
 *  variable inside a quoted literal, so text reaches Postgres as written. */
export function sqlLiteral(value: string): string {
  return `'${value.replaceAll("'", "''")}'`;
}

export async function insertExternalLink(issueKey: string, url: string): Promise<void> {
  await sql(
    `INSERT INTO issue_external_links (issue_key, url, kind) VALUES (${sqlLiteral(issueKey)}, ${sqlLiteral(url)}, 'url')`
  );
}

export async function setEventCreatedAt(eventId: number, iso: string): Promise<void> {
  await sql(
    `UPDATE events SET created_at = ${sqlLiteral(iso)}::timestamptz WHERE id = ${Number(eventId)}`
  );
}

/** Makes `number` the number the next issue created in `project` takes. The server numbers an
 *  issue from its project's counter and takes no number from a create. */
export async function setNextIssueNumber(project: string, number: number): Promise<void> {
  await sql(
    `UPDATE projects SET next_number = ${Number(number)} WHERE key = ${sqlLiteral(project)}`
  );
}

/** Dates an issue and every event of it back by `interval`, a Postgres interval such as
 *  `12 minutes`. The server stamps every time itself, so a time in the past is fixtured on the
 *  rows: the events' `created_at`, and the issue row's `created_at`, `updated_at` and
 *  `last_event_at`. The last is the trap: it stands beside `last_seq` as the time of the issue's
 *  newest event, and a read that finds the two agree - the priorities read's newest event under a
 *  priority - takes it and never reads the events, so dating the events alone changes nothing
 *  there. */
export async function dateIssueBack(key: string, interval: string): Promise<void> {
  const by = `interval ${sqlLiteral(interval)}`;
  await sql(
    `UPDATE events SET created_at = created_at - ${by} WHERE issue_key = ${sqlLiteral(key)}`,
    `UPDATE issues SET created_at = created_at - ${by}, updated_at = updated_at - ${by}, last_event_at = last_event_at - ${by} WHERE key = ${sqlLiteral(key)}`
  );
}

/** Dates a seeded comment or message: the server stamps `created_at` itself, so two rows in one
 *  second or one millisecond with chosen fractions can only be fixtured on the row. */
export async function setCreatedAt(
  table: "comments" | "messages",
  id: string,
  iso: string
): Promise<void> {
  await sql(
    `UPDATE ${table} SET created_at = ${sqlLiteral(iso)}::timestamptz WHERE id = ${sqlLiteral(id)}::uuid`
  );
}

/** Stamps a verified service token's subject on a seeded comment's author. The API seeder posts
 *  its actor under the shared token and the server drops a body-supplied `service`, so the only
 *  way to fixture a service-authored write is the `comments.author` jsonb itself. */
export async function setCommentAuthorService(commentId: string, service: string): Promise<void> {
  await sql(
    `UPDATE comments SET author = author || jsonb_build_object('service', ${sqlLiteral(service)}) WHERE id = ${sqlLiteral(commentId)}::uuid`
  );
}

/** Marks a newly created fixture issue as pre-creator metadata. */
export async function clearIssueCreator(issueKey: string): Promise<void> {
  await sql(`UPDATE issues SET created_by = 'null'::jsonb WHERE key = ${sqlLiteral(issueKey)}`);
}

/** The table `retireTheServedBuild` and `retireTheStoppedBuild` keep the dashboard_builds values
 *  they change in until a reset puts them back (`restoreRetiredBuildsBlock`): each kept build's
 *  entry chunk, first start, last start and last time live. A table in the stack's database rather
 *  than values in the row's memory, so a row that times out, or whose worker dies, before its
 *  `finally` still leaves them where the next row's reset reads them, in whichever worker it runs;
 *  and a build is written into it only when it is not there yet, so a retry that retires the build
 *  again keeps the values the build had before the first retire, not the retired ones. */
const retiredBuildsTable = "e2e_retired_builds";

/** How long a registry row counts as live after its last heartbeat, in seconds: a copy of
 *  `processes.LiveWindow` (packages/envoy/internal/dispatch/processes/processes.go), which the
 *  servers read. */
export const liveWindowSeconds = 15;

/** The builds the live server processes serve, as `LiveDashboardBuilds` reads them
 *  (`api/dashboard_builds.go`): the dashboard build of each registry row whose heartbeat is inside
 *  the registry's live window. */
const liveBuilds = `SELECT dashboard_build FROM server_processes
          WHERE heartbeat_at > now() - interval '${liveWindowSeconds} seconds' AND dashboard_build <> ''`;

/** PL/pgSQL that keeps, in `retiredBuildsTable`, the values of each dashboard_builds row that
 *  `which` selects and the table does not hold yet, making the table where there is none. */
function keepBuilds(which: string): string {
  const columns = "build, entry, first_started_at, last_started_at, last_live_at";
  return `
      IF to_regclass('public.${retiredBuildsTable}') IS NULL THEN
        CREATE TABLE ${retiredBuildsTable} AS SELECT ${columns} FROM dashboard_builds WITH NO DATA;
      END IF;
      INSERT INTO ${retiredBuildsTable}
        SELECT ${columns} FROM dashboard_builds
        WHERE (${which}) AND build NOT IN (SELECT build FROM ${retiredBuildsTable});`;
}

/** PL/pgSQL that puts back every dashboard_builds value a retire changed and drops the table that
 *  kept them, where there is one. A last start or a last time live written since the retire is
 *  newer than the one kept, and stays: a process started again writes its build's last start, a
 *  process that stopped its last time live, and neither ever moves back. Every reset runs it
 *  (`resetDatabaseOnce`), and a row that retired a build runs it again in its `finally`
 *  (`restoreRetiredBuilds`). */
const restoreRetiredBuildsBlock = `
        IF to_regclass('public.${retiredBuildsTable}') IS NOT NULL THEN
          UPDATE dashboard_builds b SET entry = kept.entry, first_started_at = kept.first_started_at,
              last_started_at = greatest(b.last_started_at, kept.last_started_at),
              last_live_at = greatest(b.last_live_at, kept.last_live_at)
            FROM ${retiredBuildsTable} kept WHERE b.build = kept.build;
          DROP TABLE ${retiredBuildsTable};
        END IF;`;

/**
 * Retires the build this stack serves for every page that opens a live socket after it: the
 * dashboard_builds row of each build a live process serves names another entry chunk and a first
 * start two hours ago, which, with no other build served in the hour, is a retired build to
 * Dispatch (`retiredBuild`, `api/dashboard_builds.go`). The values it changes are kept first, in a
 * table no reset empties, and the next reset puts them back whatever became of the row that
 * retired the build (`retiredBuildsTable`). Answers how many builds it retired.
 */
export async function retireTheServedBuild(): Promise<number> {
  await sql(`DO $$
    BEGIN
      ${keepBuilds(`build IN (${liveBuilds})`)}
      UPDATE dashboard_builds b
        SET entry = '/assets/index-retired-by-e2e.js', first_started_at = now() - interval '2 hours'
        FROM ${retiredBuildsTable} kept WHERE b.build = kept.build;
    END
  $$`);
  return Number(await sql(`SELECT count(*) FROM ${retiredBuildsTable}`));
}

/**
 * Retires every build but the one the live server processes serve, for every page of another
 * build that opens a live socket after it: the fleet then reads as though it had served that one
 * build alone for two hours, as it does once a deploy has ended and the tabs of the build it
 * replaced are still open. It is the retire of a row that stopped every process of the other build
 * (`stopProcess`, e2e/process-control.ts): a process that drains deletes its registry row as it
 * exits, which stamps its build's last time live (migration 20261130115613). The live build keeps
 * its entry chunk and first started two hours before it did, and every other build was last
 * started and last live two hours before it was, so a page that names another build's entry
 * chunk is a page of a retired build to Dispatch (`retiredBuild`, `api/dashboard_builds.go`).
 * Every row it changes is kept first, as `retireTheServedBuild` keeps its own, and the next reset
 * puts them back. It then reads the live registry, and refuses, naming what it read, a registry
 * whose live rows name no build or more than one, and a registry row of another build whose
 * heartbeat is within the hour, which keeps that build served whatever its stamps say. Answers
 * the entry chunk of the one build the live registry names.
 */
export async function retireTheStoppedBuild(): Promise<string> {
  await sql(`DO $$
    BEGIN
      ${keepBuilds("true")}
      UPDATE dashboard_builds SET first_started_at = first_started_at - interval '2 hours'
        WHERE build IN (${liveBuilds});
      UPDATE dashboard_builds
        SET last_started_at = last_started_at - interval '2 hours',
          last_live_at = last_live_at - interval '2 hours'
        WHERE build NOT IN (${liveBuilds});
    END
  $$`);
  const live = (
    await sql(`SELECT coalesce(b.entry, 'build ' || p.dashboard_build || ', which has no row')
      FROM (SELECT DISTINCT dashboard_build FROM server_processes
        WHERE dashboard_build IN (${liveBuilds})) p
      LEFT JOIN dashboard_builds b ON b.build = p.dashboard_build ORDER BY 1`)
  )
    .split("\n")
    .filter((line) => line !== "");
  const [entry] = live;
  if (live.length !== 1 || entry === undefined) {
    throw new Error(
      `the live registry names ${live.length} builds (${live.join(", ") || "none"}), not one, so ` +
        "no build is retired by the fleet serving one build alone"
    );
  }
  const servedWithinTheHour = await sql(`SELECT string_agg(DISTINCT coalesce(b.entry,
        'build ' || p.dashboard_build), ', ')
      FROM server_processes p LEFT JOIN dashboard_builds b ON b.build = p.dashboard_build
      WHERE p.dashboard_build <> '' AND p.dashboard_build NOT IN (${liveBuilds})
        AND p.heartbeat_at >= now() - interval '1 hour'`);
  if (servedWithinTheHour !== "") {
    throw new Error(
      `a registry row of ${servedWithinTheHour} has a heartbeat within the hour, so Dispatch ` +
        "still counts that build as served: its process exited without deleting its row"
    );
  }
  return entry;
}

/** Puts back what `retireTheServedBuild` or `retireTheStoppedBuild` changed, as the next reset
 *  would. */
export async function restoreRetiredBuilds(): Promise<void> {
  await sql(`DO $$ BEGIN ${restoreRetiredBuildsBlock} END $$`);
}

// The reset's delete locks its tables one at a time, in its own order, waiting for each while it
// holds the ones before it. A transaction that reads two of those tables in another order can
// close a cycle with it (the Inbox reads asks before comments, the sidebar issues before
// user_issue_state), and PostgreSQL breaks the cycle by aborting one side: the reset, or a server
// request or sweep. Such a transaction can start at any moment: a page an earlier scenario left
// open refetches whenever the live stream tells it to, and the server runs its own sweeps on
// timers. So before the delete, the reset takes ACCESS EXCLUSIVE on every table it can empty: the
// tables it names, and every table whose foreign keys reach them, which a cascading delete empties
// too. It never waits while it holds one of those locks. Each try takes them all with NOWAIT; when
// one is held, the try lets go of every lock it took and names that table's holders, and the next
// try first waits for that one table while it holds none, so the wait cannot close a cycle. Once
// it holds them all, nothing else touches those tables until the block commits; the reset's other
// locks are on the tables' own sequences, which only an insert into one of those tables advances.
// The wait has no bound of its own (`lock_timeout` 0 for the block): a table that is never let go
// ends the row at the row's own deadline, and the line naming its holders is the reset's last.
//
// A reset its row gave up on is still running (dispatch://INFRA-3149, run 46190736647). At the
// row's deadline Playwright ends the worker, psql goes with it (the exit handler in e2e/psql.ts),
// and PostgreSQL does not see a client that left while one of its statements runs, so that
// statement - the reset's own DO block - runs on, holding every table it locked, and the next
// row's reset meets those locks. So each reset first ends every other backend of its database
// that a harness psql opened (`harnessApplicationName`, e2e/psql.ts): a worker runs one row at a
// time and the reset is its row's first statement, so each such backend is one an earlier row left
// running. A backend under any other name - the Dispatch server's, a person's session - is not
// the reset's to end. A terminate returns once its signal is sent, before the backend has ended.
// The lock loop after it is what waits for it: a backend lets go of its locks only as it ends, so
// a try that meets one of them waits for that table, and holds none while it does. This is the
// one account of the abandoned reset; e2e/psql.ts, e2e/no-browser-rows.ts and the row that stands
// one up, e2e/reset.e2e.ts, point here.
//
// The deletes check foreign keys one row at a time: each row the graph_nodes delete takes is
// looked up in document_blocks, block_refs and comments, one query per row and key. A session
// plans such a query and, from its sixth run, keeps one generic plan for it until something
// invalidates that plan, such as an ANALYZE of the table the query reads. A worker's psql is one
// session for the whole run, so the plan it keeps was made at an earlier reset, when those tables
// held a few rows and a sequential scan was the cheaper plan. The reset after the largest copy
// (e2e/issue-page-n-header.e2e.ts, 45,738 blocks) then reads all of document_blocks once for each
// of the copy's nodes, unless autovacuum has analyzed the table since the copy was written. So the
// block first discards the plans the session keeps (DISCARD PLANS), and each check is planned
// again for the tables as the reset finds them.
//
// The block keeps a record of itself, which nothing but the shard record reads back
// (.github/scripts/dispatch-browser-shard-record.sh). Each phase ends with a line of its own,
// `reset: <phase> …`, with the phase's time, and the first names how many rows each table it
// empties held at its start; a login that may not load auto_explain (below) adds one more, `reset:
// no statement plans: …`. Those lines are raised at LOG, which the server writes to its log (a
// stack's `postgres.log`, which the shard record keeps) at the default `log_min_messages` and does
// not send to psql at the default `client_min_messages`, so the job's log stays lean. The server
// would also write the whole block after each of them, as the `STATEMENT:` of a message it ranks
// at `log_min_error_statement` (ERROR, by default) or above, which LOG is in its log's ranking; the
// block sets that to PANIC for its own transaction where the login may (the harness's own Postgres
// signs in as its superuser), and a login that may not keeps the copies. The lines a reader of a
// row that hangs in its reset needs - the backends it ended or may not end, the table it waits for
// and who holds it - are raised at WARNING, which the server writes to its log and sends to psql as
// it is raised, and e2e/psql.ts copies to the worker's stderr. Where the login may load
// auto_explain, the block loads it, and a statement of the block that runs longer than
// `slowStatementMs` writes its plan, with each trigger's time and calls, into the server's log.

/** How long a statement of the reset runs before auto_explain writes its plan into the server's
 *  log: well past what the statements of a reset after an ordinary row take, which is tens of
 *  milliseconds for the whole block, so only a slow statement is written. A record's threshold,
 *  not a wait: nothing waits for it and no verdict reads it. */
const slowStatementMs = 1000;

/** The elapsed milliseconds since `phase_start`, in the block's own SQL. */
const elapsedMs = "round(1000 * extract(epoch FROM clock_timestamp() - phase_start))";

// One statement: a DO block is a transaction of its own, so the inserts that end it are the ones
// the delete's own transaction makes, and the reset pays psql one round trip rather than the five
// a BEGIN, the block, each insert and a COMMIT paid.
async function resetDatabaseOnce(): Promise<void> {
  await sql(
    `DO $$
      DECLARE
        targets regclass[];
        locked regclass[];
        target regclass;
        logging regclass[];
        refilled boolean;
        emptied regclass[] := '{}';
        passes int := 0;
        deletes text[];
        sequence_name text;
        holds_rows boolean;
        held bigint;
        counts text[] := '{}';
        contended regclass;
        holders text;
        others int[];
        other int;
        ended int[] := '{}';
        tries int := 0;
        restarted int := 0;
        reset_start timestamptz := clock_timestamp();
        phase_start timestamptz := clock_timestamp();
      BEGIN
        -- No copy of this block after each of its LOG lines (the comment above this function).
        -- set_config's third argument makes the setting this transaction's alone, and the block
        -- is one transaction, so the next statement on the session logs as it did before.
        BEGIN
          PERFORM set_config('log_min_error_statement', 'panic', true);
        EXCEPTION WHEN insufficient_privilege THEN
          NULL;
        END;
        -- No wait of this block has a bound of its own, whatever the session set.
        PERFORM set_config('lock_timeout', '0', true);
        -- The foreign-key checks below are planned for the tables as they are now, not run on a
        -- plan an earlier reset left in this session (the comment above this function).
        EXECUTE 'DISCARD PLANS';
        BEGIN
          EXECUTE 'LOAD ''auto_explain''';
          PERFORM set_config('auto_explain.log_min_duration', '${slowStatementMs}', true);
          PERFORM set_config('auto_explain.log_nested_statements', 'on', true);
          PERFORM set_config('auto_explain.log_analyze', 'on', true);
          PERFORM set_config('auto_explain.log_triggers', 'on', true);
        EXCEPTION WHEN insufficient_privilege OR undefined_file THEN
          RAISE LOG 'reset: no statement plans: %', SQLERRM;
        END;
        -- The backends an earlier row left running (the comment above this function).
        SELECT coalesce(array_agg(pid), '{}') INTO others FROM pg_stat_activity
          WHERE datname = current_database() AND pid <> pg_backend_pid()
            AND application_name = ${sqlLiteral(harnessApplicationName)};
        FOREACH other IN ARRAY others LOOP
          BEGIN
            -- False for a pid that ended on its own before the terminate reached it.
            IF pg_terminate_backend(other) THEN
              ended := ended || other;
            END IF;
          EXCEPTION WHEN insufficient_privilege THEN
            -- Another login's backend under this name: the lock loop names it if it holds a table.
            RAISE WARNING 'reset: may not end the backend %: %', other, SQLERRM;
          END;
        END LOOP;
        IF cardinality(ended) > 0 THEN
          RAISE WARNING 'reset: ended the backends % an earlier row left running', ended;
        END IF;
        -- The closure the deletes below reach (truncated, above this function).
        ${truncated}
        SELECT array_agg(rel ORDER BY rel::text) INTO targets FROM truncated;
        -- Every table this block empties, which is the closure plus the store's own two, and every
        -- row it writes back: the locks cover what the scoped deletes and the write-backs below
        -- touch as well, so nothing writes a node or a tuple between the projection's delete and
        -- theirs, and no pass reads a cursor between the log's delete and its write-back.
        locked := targets || ARRAY[${scopedTables.map(sqlLiteral).join(", ")}]::regclass[];
        LOOP
          tries := tries + 1;
          -- A failed try rolls back this block, releasing every lock it took.
          BEGIN
            IF contended IS NOT NULL THEN
              -- PostgreSQL checks a wait for a deadlock after deadlock_timeout (1 s by default);
              -- this wait holds none of the tables' locks, so no cycle can run through it.
              EXECUTE format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE', contended);
            END IF;
            FOREACH target IN ARRAY locked LOOP
              EXECUTE format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE NOWAIT', target);
            END LOOP;
            EXIT;
          EXCEPTION WHEN lock_not_available THEN
            contended := target;
          END;
          -- Every lock mode conflicts with ACCESS EXCLUSIVE, so each granted lock on the table this
          -- try met is one that blocked it. A relation's oid names it within its database alone.
          SELECT string_agg(DISTINCT format('%s (%s, %s, pid %s, %s)',
                   left(regexp_replace(a.query, '\\s+', ' ', 'g'), 120), l.mode, a.state, a.pid,
                   coalesce(nullif(a.application_name, ''), 'no application name')), '; ')
            INTO holders
            FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
            WHERE l.granted AND l.pid <> pg_backend_pid() AND l.relation = contended
              AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database());
          RAISE WARNING 'reset: waiting for % to lock it; held by: %', contended,
            coalesce(holders, 'a transaction that ended before this read');
        END LOOP;
        RAISE LOG 'reset: lock % ms, % tries', ${elapsedMs}, tries;
        phase_start := clock_timestamp();
        -- Unlike TRUNCATE, a DELETE fires the row triggers, and some write another table: the
        -- delivery tables log their own deletions into delivery_changes, a delete of a text's
        -- references or blocks owes refs_forms_owed its source, and a delete of an issue, a
        -- text or a document queues search_items_queue and search_term_queue. So a pass that
        -- emptied a table whose deletion fires one (pg_trigger's tgtype bit 8) probes again.
        -- refs_forms_owed is such a table too (refs_forms_owed_decisions_relay, migration
        -- 20261126040100, and refs_forms_owed_store_relay, migration 20261206140100): each relay
        -- writes its queue only for a source that still exists, so once the sources are gone a
        -- later pass empties what it wrote.
        SELECT coalesce(array_agg(DISTINCT t.tgrelid::regclass), '{}') INTO logging
          FROM pg_trigger t
          WHERE t.tgrelid = ANY (targets::oid[]) AND NOT t.tgisinternal AND (t.tgtype & 8) <> 0;
        LOOP
          -- Almost every row dirties a handful of the closure's tables, and emptying the ones that
          -- hold no rows is most of what a TRUNCATE of all of them cost. Each table is probed
          -- instead, and only the ones holding rows are emptied; on the first pass each of those
          -- is counted as well, for the record.
          deletes := '{}';
          refilled := false;
          FOREACH target IN ARRAY targets LOOP
            EXECUTE format('SELECT EXISTS (SELECT 1 FROM %s)', target) INTO holds_rows;
            IF holds_rows THEN
              IF passes = 0 THEN
                EXECUTE format('SELECT count(*) FROM %s', target) INTO held;
                counts := counts || format('%s=%s', target, held);
              END IF;
              emptied := emptied || target;
              deletes := deletes || format('d%s AS (DELETE FROM %s)', cardinality(deletes), target);
              refilled := refilled OR target = ANY (logging);
            END IF;
          END LOOP;
          IF passes = 0 THEN
${storeDeletes
  .map(
    (entry) =>
      `            SELECT count(*) INTO held FROM ${entry.rows};\n            counts := counts || format('%s=%s', ${sqlLiteral(entry.table)}, held);`
  )
  .join("\n")}
            RAISE LOG 'reset: probe % ms; rows at the start: %', ${elapsedMs},
              coalesce(nullif(array_to_string(counts, ' '), ''), 'none');
            phase_start := clock_timestamp();
          END IF;
          EXIT WHEN cardinality(deletes) = 0;
          -- One statement, because this schema's foreign keys that are neither CASCADE nor SET
          -- NULL are NO ACTION (none is RESTRICT), and a NO ACTION reference is checked at the
          -- end of the statement: every delete is done by then, so no order among them is needed
          -- and a referenced row emptied after its referrers is still fine. Every CTE of a
          -- data-modifying WITH runs, whether the main query reads it or not.
          EXECUTE 'WITH ' || array_to_string(deletes, ', ') || ' SELECT 1';
          RAISE LOG 'reset: delete pass % % ms, % tables', passes + 1, ${elapsedMs},
            cardinality(deletes);
          phase_start := clock_timestamp();
          EXIT WHEN NOT refilled;
          passes := passes + 1;
          IF passes > 3 THEN
            RAISE EXCEPTION 'tables still held rows after % delete passes: %', passes, deletes;
          END IF;
        END LOOP;
        -- The store, after the projections it holds: a node may go only once the rows whose
        -- foreign key names it are gone, which the loop above did. Each delete keeps the rows
        -- the schema migration seeded and takes every row a scenario wrote.
${storeDeletes
  .map(
    (entry) =>
      `        DELETE FROM ${entry.rows};\n        RAISE LOG 'reset: ${entry.table} % ms', ${elapsedMs};\n        phase_start := clock_timestamp();`
  )
  .join("\n")}
${rewrites
  .map(
    (entry) =>
      `        UPDATE ${entry.table} SET ${entry.set};\n        RAISE LOG 'reset: ${entry.table} % ms', ${elapsedMs};\n        phase_start := clock_timestamp();`
  )
  .join("\n")}
        -- What RESTART IDENTITY did, for the tables that were emptied: the sequences their own
        -- columns own (pg_depend's 'a' for a serial, 'i' for an identity column). A DELETE leaves
        -- them where they stood, and the next insert would then collide with a row a trigger
        -- logged under a seq this reset gave back (delivery_changes), so this is not optional.
        FOR sequence_name IN
          SELECT DISTINCT s.oid::regclass::text
            FROM pg_class s
            JOIN pg_depend d ON d.classid = 'pg_class'::regclass AND d.objid = s.oid
              AND d.refclassid = 'pg_class'::regclass AND d.deptype IN ('a', 'i')
            WHERE s.relkind = 'S' AND d.refobjid = ANY (emptied::oid[])
        LOOP
          EXECUTE format('ALTER SEQUENCE %s RESTART', sequence_name);
          restarted := restarted + 1;
        END LOOP;
        RAISE LOG 'reset: sequences % ms, % restarted', ${elapsedMs}, restarted;
        phase_start := clock_timestamp();
        -- The people the scenarios act as, as if each had signed in: the only assignable names.
        INSERT INTO people (email) VALUES ${resetLogins.map((login) => `(${sqlLiteral(login)})`).join(", ")};
        -- And the session a sign-in of each would have created (PgSessionStore.EnsureSession
        -- inserts the row, whose generation column defaults to 0, and only RevokeSessions
        -- advances it), at that same generation 0. The delete above took every \`user_sessions\`
        -- row with it, and the server admits a cookie only at its login's current generation
        -- (identity.CookieIdentity.Login), so without this row a cookie minted before the reset
        -- would meet none and be refused; with it, the cookie e2e/api.ts kept for alice or bob
        -- authenticates again and this scenario pays no sign-in for them (forgetSessions).
        INSERT INTO user_sessions (login, generation) VALUES ${resetLogins
          .map((login) => `(${sqlLiteral(login)}, 0)`)
          .join(", ")};
        -- The builds, as they were before a row retired one (retireTheServedBuild,
        -- retireTheStoppedBuild): this is what puts them back after a row that never reached its
        -- own finally.
        ${restoreRetiredBuildsBlock}
        -- The reset's last line, one per reset that ended, which
        -- .github/scripts/dispatch-browser-shard-record.sh reads: it counts the server's own LOG
        -- lines of these words as the resets and orders them by the block's time, so a change of
        -- the words is a change of that script. (This comment does not spell the line the script
        -- matches, so a copy of the block the server writes cannot match it either.)
        RAISE LOG 'reset: people and sessions % ms; the block % ms', ${elapsedMs},
          round(1000 * extract(epoch FROM clock_timestamp() - reset_start));
      END
    $$`
  );
}

/**
 * Empties every table, after the server has closed every live document and finished the
 * settlements in flight, so the documents the previous scenario had open finish writing before
 * the delete rather than failing against the emptied tables after it. The delete cannot
 * deadlock with whatever else still reaches the database (the comment above resetDatabaseOnce).
 * It also clears the fake Envoy, whose
 * process-local subscriptions outlive an emptied database and otherwise match recycled issue keys,
 * the fake broker, whose seeded credential requests would otherwise reach every later row's
 * Inbox, the fake GitHub, whose installations would otherwise let a later row's reconcile
 * succeed against repositories it never seeded, and the fake embedder, whose counted calls and
 * seeded markers belong to the row that made them; those resets wait on nothing in the database,
 * so they run beside the quiesce and delete, which keep their order. All settle before this
 * returns, a failed one included, so a reset that fails never leaves another running into the
 * next test's.
 * The delete takes `user_sessions` with it and the inserts above put alice's and bob's rows back
 * at generation 0, so their cookies authenticate again and e2e/api.ts keeps those two
 * (`forgetSessions`, which also forgets every other login's and every browser sign-in since the
 * last reset); a context signing in as one of them carries the kept cookie instead of minting
 * (e2e/users.ts).
 *
 * The two sides are the timing fixture's parts `reset-sql` and `reset-fakes` (e2e/measure.ts):
 * the fakes are one part, settled together so one failing still lets the others finish.
 */
export async function resetDatabase(): Promise<void> {
  // In two-process mode a failed row or killed worker can leave one Dispatch process stopped or
  // serving an override web dist, so restore both before quiescing documents across them.
  if (
    harnessProcessCount === 2 &&
    !(process.env.DISPATCH_E2E_REUSE_SERVERS === "1" && controlPort() === undefined)
  ) {
    await restoreProcesses();
  }
  const resets = await Promise.allSettled([
    measured("reset-sql", () => quiesceDocuments().then(resetDatabaseOnce)),
    measured("reset-fakes", async () => {
      const fakes = await Promise.allSettled([
        resetFakeEnvoy(),
        resetFakeBroker(),
        resetFakeGithub(),
        resetFakeEmbedder(),
        resetFakeModel(),
      ]);
      for (const fake of fakes) if (fake.status === "rejected") throw fake.reason;
    }),
  ]);
  for (const reset of resets) if (reset.status === "rejected") throw reset.reason;
  forgetSessions();
}

/**
 * The tables of the schema the server migrated that are in none of the reset's four groups (the
 * comment above `tables`), sorted by name: each base or partitioned table of `public` that is not
 * in the closure the reset empties (`truncated`, walked from `tables` alone, as the reset walks
 * it), not a store table it deletes a scenario's rows from (`storeDeletes`), not written back
 * (`rewrites`) and not kept with its reason (`kept`). Whether a table holds rows now does not
 * matter: an empty table is one the next scenario can write. Each name of the last three groups is
 * read as a `regclass`, as the reset reads the tables it locks, so a name the schema no longer
 * holds fails the read, naming it. e2e/reset.e2e.ts holds the reset to an empty answer.
 */
export async function tablesTheResetMisses(): Promise<string[]> {
  const named = [...scopedTables, ...Object.keys(kept)];
  const missed = await sql(
    `${truncated}
        SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
            AND c.oid NOT IN (SELECT rel::oid FROM truncated)
            AND c.oid <> ALL (ARRAY[${named.map(sqlLiteral).join(", ")}]::regclass[]::oid[])
          ORDER BY c.relname`
  );
  return missed === "" ? [] : missed.split("\n");
}

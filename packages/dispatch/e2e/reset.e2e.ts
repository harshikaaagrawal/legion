/** @stack real
 *  The row stays on the real stack for the reason its exemption in e2e/no-browser-rows.ts gives:
 *  its claim is `resetDatabase()` itself, on the harness's real Dispatch, the database that
 *  server migrated and the psql session a worker holds. */
import { once } from "node:events";

import { harnessApplicationName, spawnPsql, sql } from "./psql";
import { dateIssueBack, resetDatabase, sqlLiteral, tablesTheResetMisses } from "./seed";
import { expect, test } from "./test";

// The reset its row gave up on, which the comment above `resetDatabaseOnce` (e2e/seed.ts) tells
// of. This row stands one up and requires the next reset to end it and empty the database:
//
// - The abandoned reset is a psql under the harness's name (`harnessApplicationName`) that holds
//   ACCESS EXCLUSIVE on agent_read_tokens, the first table the reset locks, inside a statement that
//   does not end on its own: it waits for an advisory lock a second psql holds.
// - That psql is ended with SIGTERM, as the worker's exit ends the harness's own psql, and its
//   backend is read still running its statement.
// - `resetDatabase()` then has to finish, the abandoned backend has to be gone, the holder's
//   backend has to be alive, and a person the row wrote has to be gone with the rest.
//
// The row also holds the reset to the table the events' triggers keep, `issue_sessions` (migration
// 20261204124950): each (issue, session) pair a session event names, with the first time of the
// pair. Before the reset the row writes session events as a scenario's seeds do, a multi-row bare
// `INSERT INTO events` (e2e/scale-seed.ts writes its events the same way), and dates the issue back
// (`dateIssueBack`, an `UPDATE events SET created_at`), and requires the table to equal what
// `events` holds, grouped, after each. After the reset the table has to hold no row, since a pair a
// reset left would stand for a session of an issue the next row writes again under the same key.
//
// And the row holds the reset to every table of the schema the server migrated: each base or
// partitioned table of `public` has to be in one of the reset's four groups (the comment above
// `tables`, e2e/seed.ts), and the row fails naming each table in none, whether or not it holds a
// row (`tablesTheResetMisses`), since a table empty now is one the next row can write.
//
// The holder of the advisory lock is a psql under another name, as a server process or a person's
// session is: the reset may not end it, and it holds no table the reset locks, so it is what keeps
// the abandoned statement running and nothing more. Neither psql's statement names a time: the
// abandoned one ends when the reset ends its backend, and the holder when the row closes its
// stdin, which psql reads as the end of its input. Every query of the row reads this database
// alone, as the reset's own queries do: the server's activity view holds every database's sessions.
//
// Without the reset's terminate the reset waits for agent_read_tokens for as long as the abandoned
// backend lives, which is to the row's deadline, and its last line on the worker's stderr names the
// table and that backend. A terminate that took every backend of the database would take the
// holder's too, which the row reads.
const key = "hashtext('the abandoned reset of e2e/reset.e2e.ts')";
const thisDatabase = "(select oid from pg_database where datname = current_database())";

const pairsIssue = "RSET-1";

/** The statements that write the issue the pairs are of and its events, in one multi-row insert:
 *  two sessions, the first with two events, and a person's event, which names no pair. */
const pairsStatements = [
  "insert into projects (key, name, default_assignee) values ('RSET', 'The reset row', 'alice')",
  `insert into issues (key, project_key, number, title, status, priority, created_by, rank)
    values ('${pairsIssue}', 'RSET', 1, 'The pairs a reset forgets', 'todo', 1,
            '{"kind":"system","id":"e2e-seed"}', 'U')`,
  `insert into events (issue_key, seq, type, actor, payload, notify, created_at) values
    ('${pairsIssue}', 1, 'message.created', '{"kind":"session","id":"reset-row-a"}', '{}', false, now() - interval '3 hours'),
    ('${pairsIssue}', 2, 'message.created', '{"kind":"session","id":"reset-row-a"}', '{}', false, now() - interval '2 hours'),
    ('${pairsIssue}', 3, 'message.created', '{"kind":"session","id":"reset-row-b"}', '{}', false, now() - interval '1 hour'),
    ('${pairsIssue}', 4, 'message.created', '{"kind":"user","id":"alice"}', '{}', false, now())`,
];

/** The pairs `events` holds as the Legion facts read them (legion's `sessionWrote`): the first time
 *  of each (issue, session) pair a session event names. */
const loggedPairs = `select issue_key, actor->>'id' as session_id, min(created_at) as first_at from events
  where issue_key is not null and actor->>'kind' = 'session' and actor->>'id' is not null group by 1, 2`;

/** How many rows `issue_sessions` and the pairs `events` holds differ by, in either direction. */
const pairsDiffer = `select count(*) from (
  (select issue_key, session_id, first_at from issue_sessions except all ${loggedPairs})
  union all
  (${loggedPairs} except all select issue_key, session_id, first_at from issue_sessions)) differing`;

/** Requires `issue_sessions` to equal `events`' pairs, and to hold `pairs` of them. */
async function expectPairsOfTheLog(when: string, pairs: string): Promise<void> {
  expect(await sql(pairsDiffer), `${when}, the rows issue_sessions differs from events by`).toBe(
    "0"
  );
  expect(
    await sql("select count(*) from issue_sessions"),
    `${when}, the pairs issue_sessions holds`
  ).toBe(pairs);
}

test("a reset ends the backend of a reset its row gave up on, then empties the database", async () => {
  const holderName = "dispatch-e2e-reset-row-holder";
  const holder = spawnPsql(holderName);
  const abandoned = spawnPsql();
  // A psql that could not be started is an `error` of its child: held here rather than thrown at
  // the process, and thrown by the first poll, which a started psql answers.
  let spawnError: Error | undefined;
  for (const child of [holder, abandoned]) {
    child.on("error", (error) => {
      spawnError ??= error;
    });
  }
  try {
    await sql("insert into people (email) values ('carol')");
    // Session events written as a seed writes them, and dated back as a scenario dates one: the
    // table the events' triggers keep follows each write.
    await sql(...pairsStatements);
    await expectPairsOfTheLog("after a multi-row insert of session events", "2");
    await dateIssueBack(pairsIssue, "12 hours");
    await expectPairsOfTheLog("after dateIssueBack", "2");
    expect(
      await sql("select count(*) from issue_sessions where first_at > now() - interval '12 hours'"),
      "after dateIssueBack, the pairs whose first time is within the 12 hours it moved them out of"
    ).toBe("0");
    holder.stdin.write(`select pg_advisory_lock(${key});\n`);
    await expect
      .poll(
        () => {
          if (spawnError !== undefined) throw spawnError;
          return sql(
            `select count(*) from pg_locks l join pg_stat_activity a on a.pid = l.pid
              where l.locktype = 'advisory' and l.granted and l.database = ${thisDatabase}
                and a.datname = current_database() and a.application_name = ${sqlLiteral(holderName)}`
          );
        },
        { message: "the holder's psql took its advisory lock" }
      )
      .toBe("1");

    abandoned.stdin.write(
      `begin;\nlock table agent_read_tokens in access exclusive mode;\nselect pg_advisory_lock(${key});\n`
    );
    let pid = "";
    await expect
      .poll(
        async () => {
          pid = await sql(
            `select a.pid from pg_locks l join pg_stat_activity a on a.pid = l.pid
              where l.relation = 'agent_read_tokens'::regclass and l.mode = 'AccessExclusiveLock'
                and l.granted and l.database = ${thisDatabase} and a.datname = current_database()
                and a.application_name = ${sqlLiteral(harnessApplicationName)}
                and a.wait_event_type = 'Lock' and a.wait_event = 'advisory'`
          );
          return pid;
        },
        {
          message:
            "the abandoned reset holds agent_read_tokens inside a statement still running, waiting for the advisory lock",
        }
      )
      .not.toBe("");

    const ended = once(abandoned, "exit");
    abandoned.kill("SIGTERM");
    await ended;
    expect(
      await sql(`select state from pg_stat_activity where pid = ${pid}`),
      `the backend ${pid} goes on with its statement once its psql is gone, as an abandoned reset's does`
    ).toBe("active");

    await resetDatabase();

    await expect
      .poll(() => sql(`select count(*) from pg_stat_activity where pid = ${pid}`), {
        message: `the reset ended the abandoned backend ${pid}`,
      })
      .toBe("0");
    expect(
      await sql(
        `select count(*) from pg_stat_activity
          where datname = current_database() and application_name = ${sqlLiteral(holderName)}`
      ),
      "the reset spared the holder's backend, a session under another name than the harness's"
    ).toBe("1");
    expect(
      await sql("select string_agg(email, ',' order by email) from people"),
      "the reset took the person the row wrote and wrote back the people the scenarios act as"
    ).toBe("alice,bob");
    expect(
      await sql(`select count(*) from events where issue_key = '${pairsIssue}'`),
      "the reset took the events of the issue the row wrote"
    ).toBe("0");
    await expectPairsOfTheLog("after the reset", "0");
    expect(
      await tablesTheResetMisses(),
      "the tables of the migrated schema the reset neither empties, reaches through a foreign key, deletes a scenario's rows from, writes back nor keeps with a reason"
    ).toEqual([]);
  } finally {
    abandoned.kill("SIGTERM");
    // A holder that already exited fired its `exit` before this line, and one that never started
    // fires none, so only a holder still running is waited for.
    if (holder.exitCode === null && holder.signalCode === null && spawnError === undefined) {
      const closed = once(holder, "exit");
      holder.stdin.end();
      await closed;
    }
  }
});

import { expect, setDefaultTimeout, test } from "bun:test";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { restoreEnvironment } from "@legion/test-fixtures/environment";
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories";
import { z } from "zod";
import {
  BUCKET,
  type BucketStandIn,
  StandInArchive,
  serveBucket,
} from "../../../../scripts/sessions/__tests__/archive-stand-in";
import { sessionStoreRead } from "./rebuild";
import { fileRowLimit, SCRIPT_RUN } from "./test-limit";

/**
 * rebuild.ts's read of a case's session, over a session store a stand-in psql answers and a
 * session archive laid out as the archive job copies one (scripts/sessions/archive.ts). The
 * archive job deletes a session group from the store once it is 14 days old and copied, so a case
 * older than that is in the archive alone, and its read must not change when the store's rows go.
 * The pi-legion job has no PostgreSQL server, so psql is a stand-in: it answers the session query
 * as psql 17 answered it on a PostgreSQL 16 server with the read's own flags, a row as its text
 * and a newline and no row as nothing, and logs each call it takes. Every name here is made up,
 * since this repository is public.
 */

/** One psql call of a read: a run of the stand-in, a bun script. A row makes at most three. */
const PSQL_CALL = { ...SCRIPT_RUN, part: "the psql stand-in" };
setDefaultTimeout(fileRowLimit(PSQL_CALL, PSQL_CALL, PSQL_CALL));

const fresh = temporaryDirectories("rebuild-session-archive");
// Each row names the archive itself, or deletes the name: a machine that runs this suite can carry
// an archive of its own in these variables, and a read that inherited one would read it.
restoreEnvironment([
  "SESSION_ARCHIVE",
  "SESSION_ARCHIVE_TIMEOUT_MS",
  "GCE_METADATA_HOST",
  "STORAGE_EMULATOR_HOST",
]);

/**
 * psql as the session store answers it, for the two statements rebuild.ts sends. The directory of
 * the service file the read names (PGSERVICEFILE) is the stand-in store's: `rows.json` holds its
 * rows by path, each its own content and its parts, `psql.log` takes each call, and the file's
 * `dbname=` line is the database `current_database()` answers. A statement it does not know exits
 * 3, so a read that sent another statement fails its row.
 */
const PSQL = String.raw`import { appendFileSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
const service = process.env.PGSERVICEFILE ?? "";
const store = dirname(service);
const argv = process.argv.slice(2);
const statement = await new Response(Bun.stdin.stream()).text();
appendFileSync(join(store, "psql.log"), JSON.stringify({ argv, statement }) + "\n");
const variables = new Map();
for (let at = 0; at < argv.length; at += 1) {
  if (argv[at] !== "--set") continue;
  const [name, ...value] = (argv[at + 1] ?? "").split("=");
  variables.set(name, value.join("="));
}
if (/^\s*SELECT current_database\(\);\s*$/.test(statement)) {
  const database = /^dbname=(.*)$/m.exec(readFileSync(service, "utf8"))?.[1] ?? "";
  process.stdout.write(database + "\n");
} else if (statement.includes("FROM public.omp_session_files WHERE path = :'session_path'")) {
  const rows = JSON.parse(readFileSync(join(store, "rows.json"), "utf8"));
  const row = rows[variables.get("session_path")];
  if (row !== undefined) process.stdout.write(row.content + row.parts.join("") + "\n");
} else {
  process.exit(3);
}
`;

/** The database the store's service entry names, which the archive's manifests are filed under. */
const DATABASE = "legion_sessions_example";
const SESSION_ID = "01a10000-0000-7000-8000-0000000000b1";
const STEM = `2026-11-01T09-00-00-000Z_${SESSION_ID}`;
/** The case's session, launched 2026-11-01, as Oh My Pi names its file. */
const SESSION_PATH = `/example/sessions/${STEM}.jsonl`;
/** The object the archive job copies the session's bytes to. */
const OBJECT = `sessions/legion-example/${STEM}.jsonl`;
const LAST_WRITE_MS = Date.parse("2026-11-01T09:02:00.000Z");

const LINES = [
  JSON.stringify({ type: "session", id: SESSION_ID, timestamp: "2026-11-01T09:00:00.000Z" }),
  JSON.stringify({
    type: "message",
    id: "task",
    timestamp: "2026-11-01T09:00:01.000Z",
    message: { role: "user", content: "Review the café menu change ✓" },
  }),
  JSON.stringify({
    type: "message",
    id: "answer",
    timestamp: "2026-11-01T09:02:00.000Z",
    message: { role: "assistant", content: [{ type: "text", text: "Reviewed." }] },
  }),
];
/** The session's file row, and the part beside it that holds its last record, as a long
 *  session's rows are kept. */
const CONTENT = `${LINES[0]}\n${LINES[1]}\n`;
const PART = `${LINES[2]}\n`;
/** What psql prints for the session's row: its whole text and a newline. */
const PRINTED = `${CONTENT}${PART}\n`;

/** The flags each read-only statement is sent with, after its variables. */
const STATEMENT_FLAGS = [
  "-c",
  "SET LOCAL search_path = pg_catalog, pg_temp",
  "-c",
  "SET LOCAL restrict_nonsystem_relation_kind = 'view, foreign-table'",
  "-c",
  "SET LOCAL row_security = off",
  "-c",
  "SET TRANSACTION READ ONLY",
  "-f",
  "-",
  "--dbname=service=rebuild",
];
/** The session query's call: the one call the read sent before the archive. */
const SESSION_CALL = [
  "-XqwtA",
  "--set=ON_ERROR_STOP=1",
  "--single-transaction",
  "--set",
  `session_path=${SESSION_PATH}`,
  ...STATEMENT_FLAGS,
];
/** The call that asks the store which database it is, over the same service and settings. */
const DATABASE_CALL = [
  "-XqwtA",
  "--set=ON_ERROR_STOP=1",
  "--single-transaction",
  ...STATEMENT_FLAGS,
];

/** One line of the stand-in's log: the call's arguments and the statement it read. */
const LoggedCall = z.object({ argv: z.array(z.string()), statement: z.string() });

interface Row {
  readonly content: string;
  readonly parts: readonly string[];
}

/** A store, an archive and the psql environment the staging command gives the read. */
interface World {
  readonly env: Readonly<Record<string, string>>;
  readonly archive: StandInArchive;
  /** Puts these rows, and only these, in the store. */
  hold(rows: Readonly<Record<string, Row>>): Promise<void>;
  /** Each psql call the reads made, by its arguments, in order. */
  calls(): Promise<string[][]>;
}

async function world(): Promise<World> {
  const dir = fresh();
  const bin = path.join(dir, "bin");
  const store = path.join(dir, "store");
  await mkdir(bin);
  await mkdir(store);
  await writeFile(path.join(bin, "psql"), `#!${process.execPath}\n${PSQL}`, { mode: 0o755 });
  const service = path.join(store, "pg_service.conf");
  await writeFile(service, `[rebuild]\nhost=/example/socket\ndbname=${DATABASE}\n`);
  const pass = path.join(store, "pgpass");
  await writeFile(pass, "", { mode: 0o600 });
  const log = path.join(store, "psql.log");
  await writeFile(log, "");
  const hold = async (rows: Readonly<Record<string, Row>>): Promise<void> => {
    await writeFile(path.join(store, "rows.json"), JSON.stringify(rows));
  };
  await hold({});
  return {
    // The environment main() gives sessionStoreRead: PATH and the two libpq files, nothing more.
    env: { PATH: `${bin}:${process.env.PATH ?? ""}`, PGSERVICEFILE: service, PGPASSFILE: pass },
    archive: new StandInArchive(path.join(dir, "archive")),
    hold,
    calls: async () =>
      (await readFile(log, "utf8"))
        .split("\n")
        .filter(Boolean)
        .map((line) => LoggedCall.parse(JSON.parse(line)).argv),
  };
}

/** The session's whole group copied into `archive`, filed under `database`. */
async function copied(archive: StandInArchive, database = DATABASE): Promise<void> {
  await archive.copy({
    database,
    sessionId: SESSION_ID,
    finishedAtUs: 1,
    generation: 1,
    row: {
      key: SESSION_PATH,
      object: OBJECT,
      content: CONTENT,
      part: PART,
      mtimeMs: LAST_WRITE_MS,
      byteLen: Buffer.byteLength(CONTENT + PART),
    },
  });
}

const SESSION_ROW: Readonly<Record<string, Row>> = {
  [SESSION_PATH]: { content: CONTENT, parts: [PART] },
};

/** The stand-in bucket over `archive`, named in the environment as a pod's is. */
function bucketNamed(archive: StandInArchive): BucketStandIn {
  const bucket = serveBucket(archive);
  process.env.SESSION_ARCHIVE = `gs://${BUCKET}`;
  process.env.GCE_METADATA_HOST = `127.0.0.1:${bucket.port}`;
  process.env.STORAGE_EMULATOR_HOST = `127.0.0.1:${bucket.port}`;
  return bucket;
}

// Catches a read that sends anything beyond the session query where no archive is named, or
// sends that query with other flags: the call list is the one call, flag for flag.
test("with no archive named, the store's row is read with the one call the read sent before", async () => {
  delete process.env.SESSION_ARCHIVE;
  const { env, hold, calls } = await world();
  await hold(SESSION_ROW);
  expect(await sessionStoreRead(SESSION_PATH, env)).toBe(PRINTED);
  expect(await calls()).toEqual([SESSION_CALL]);
});

// The control of the row after it: with the archive holding the copy but no archive named, a
// session whose rows are deleted reads as no row, so the archive read is what gives that row its
// text, and a read that read nothing of the archive cannot pass it.
test("with no archive named, a session whose rows are deleted reads as no row, with that one call", async () => {
  process.env.SESSION_ARCHIVE = "";
  const { env, archive, calls } = await world();
  await copied(archive);
  expect(await sessionStoreRead(SESSION_PATH, env)).toBe("");
  expect(await calls()).toEqual([SESSION_CALL]);
});

// Catches a read that leaves the archive unread, reads it under another database than the one
// the store says it is, or returns its text without the newline psql ends the row with: the read
// after the delete must equal the read before it, byte for byte.
test("a session past 14 days reads the same from a dir: archive with its rows deleted", async () => {
  const { env, archive, hold, calls } = await world();
  process.env.SESSION_ARCHIVE = `dir:${archive.root}`;
  await copied(archive);
  await hold(SESSION_ROW);
  const withRows = await sessionStoreRead(SESSION_PATH, env);
  expect(withRows).toBe(PRINTED);
  await hold({});
  const fromArchive = await sessionStoreRead(SESSION_PATH, env);
  expect(fromArchive).toBe(withRows);
  expect(await calls()).toEqual([SESSION_CALL, SESSION_CALL, DATABASE_CALL]);
});

// The read a pod makes: a gs:// archive, through the metadata server's token and the storage API,
// at the generation the manifest names, within the deadline SESSION_ARCHIVE_TIMEOUT_MS sets.
test("a session past 14 days reads the same from a gs:// archive with its rows deleted", async () => {
  const { env, archive, hold, calls } = await world();
  await copied(archive);
  const bucket = bucketNamed(archive);
  process.env.SESSION_ARCHIVE_TIMEOUT_MS = "10000";
  try {
    await hold(SESSION_ROW);
    const withRows = await sessionStoreRead(SESSION_PATH, env);
    expect(withRows).toBe(PRINTED);
    await hold({});
    expect(await sessionStoreRead(SESSION_PATH, env)).toBe(withRows);
    expect(await calls()).toEqual([SESSION_CALL, SESSION_CALL, DATABASE_CALL]);
    const read = bucket.requests.filter(({ object }) => object === OBJECT);
    expect(read.map(({ query }) => query.get("generation"))).toEqual(["1"]);
  } finally {
    await bucket.stop();
  }
});

// Catches a read that asks the archive for a path the store still holds, or takes the archive's
// copy over the store's row: the store wrote the session again after the copy, and its row wins.
test("a path the store holds is the store's, and the archive is asked nothing", async () => {
  const { env, archive, hold, calls } = await world();
  await copied(archive);
  const bucket = bucketNamed(archive);
  try {
    const later = JSON.stringify({
      type: "message",
      id: "later",
      timestamp: "2026-11-01T09:05:00.000Z",
      message: { role: "user", content: "One more thing." },
    });
    await hold({ [SESSION_PATH]: { content: CONTENT, parts: [PART, `${later}\n`] } });
    expect(await sessionStoreRead(SESSION_PATH, env)).toBe(`${CONTENT}${PART}${later}\n\n`);
    expect(await calls()).toEqual([SESSION_CALL]);
    expect(bucket.requests).toEqual([]);
  } finally {
    await bucket.stop();
  }
});

// Catches a read that makes up text, or fails, where neither the store nor the archive holds the
// path: the store's empty answer stands, so the caller's own refusal (no named task entry) does.
// The archive holds the session under another database only, which is no copy of this store's.
test("a path the archive holds no copy of reads as the store's empty answer", async () => {
  const { env, archive, calls } = await world();
  process.env.SESSION_ARCHIVE = `dir:${archive.root}`;
  await copied(archive, "legion_sessions_elsewhere");
  expect(await sessionStoreRead(SESSION_PATH, env)).toBe("");
  expect(await calls()).toEqual([SESSION_CALL, DATABASE_CALL]);
});

// Catches a read that reads the archive on a deadline nobody set: a SESSION_ARCHIVE_TIMEOUT_MS
// that is no whole, positive number of milliseconds fails the read before the archive is asked.
test("a SESSION_ARCHIVE_TIMEOUT_MS that is no number of milliseconds fails the archive read", async () => {
  const { env, archive } = await world();
  await copied(archive);
  const bucket = bucketNamed(archive);
  process.env.SESSION_ARCHIVE_TIMEOUT_MS = "soon";
  try {
    await expect(sessionStoreRead(SESSION_PATH, env)).rejects.toThrow(
      "SESSION_ARCHIVE_TIMEOUT_MS is no whole number of milliseconds"
    );
    expect(bucket.requests).toEqual([]);
  } finally {
    await bucket.stop();
  }
});

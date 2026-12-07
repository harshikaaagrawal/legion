#!/usr/bin/env bun
import { createHash, randomUUID } from "node:crypto";
import { constants } from "node:fs";
import {
  appendFile,
  mkdir,
  mkdtemp,
  open,
  readFile,
  rm,
  unlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { DISPATCH_AS_OF_HEADER } from "@legion/contracts/dispatch-api-limits";
import { outage } from "@legion/contracts/http-status";
import { isCut } from "@legion/envoy-client/dispatch-config";
import type { Server } from "bun";
import { z } from "zod";
import { applyRebuildPatch, caseGit } from "./case-patch";
import { dispatchGet, outRefusal, parseInstant, resolveDispatch } from "./production-dispatch";
import { commitId, GhRoute, issueKey, nonEmpty } from "./scored-runs-contracts";
import { SessionEntry } from "./transcript";

const REPOSITORY = "cybermonklabs/legion";
const DISPATCH_READ = /^\/api\/v1\/[!-~]+$/;
const ScratchName = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_-]*$/);
const ReadPath = z
  .string()
  .regex(DISPATCH_READ)
  .refine((value) => {
    const url = new URL(value, "http://localhost");
    return (
      `${url.pathname}${url.search}` === value && url.hash === "" && !url.searchParams.has("as_of")
    );
  });

function isJsonText(text: string): boolean {
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}

/** Text that is one JSON value, as Dispatch's API answers. */
const JsonText = z.string().refine(isJsonText, { message: "must be JSON text" });

export const CASE_ROLES = ["implementer", "merger", "architect", "reviewer"] as const;
export const CASE_MOMENTS = [
  "retro",
  "merging",
  "notice",
  "accepting",
  "implementing",
  "reviewing",
  "retro-closed",
  "retro-merged",
  "child-status",
] as const;

const CaseWorldFields = z.strictObject({
  role: z.enum(CASE_ROLES),
  moment: z.enum(CASE_MOMENTS),
  phase: z.enum(["retro", "merging"]).optional(),
  steps: z.array(nonEmpty).nonempty(),
  pull: z.strictObject({
    number: z.number().int().positive(),
    base: nonEmpty,
    baseCommit: commitId,
    head: nonEmpty,
  }),
  anchors: z.array(nonEmpty).nonempty(),
  github: z.array(GhRoute),
  dispatch: z
    .array(z.strictObject({ path: ReadPath, body: JsonText }))
    .refine((reads) => new Set(reads.map((read) => read.path)).size === reads.length, {
      message: "Dispatch override paths must be unique",
    })
    .optional(),
  input: z
    .discriminatedUnion("kind", [
      z.strictObject({ kind: z.literal("comment"), body: nonEmpty, issue: issueKey.optional() }),
      z.strictObject({ kind: z.literal("envoy"), message: nonEmpty }),
    ])
    .optional(),
  evidence: z
    .strictObject({
      failedCheck: nonEmpty.optional(),
      reviewThread: z
        .strictObject({
          id: nonEmpty,
          url: nonEmpty,
          comment: z.number().int().positive().optional(),
        })
        .optional(),
      laneOutput: nonEmpty.optional(),
      changedTextPath: nonEmpty.optional(),
      programNames: z
        .array(z.strictObject({ name: nonEmpty, definingPath: nonEmpty }))
        .nonempty()
        .optional(),
    })
    .optional(),
});
export const CaseWorld = CaseWorldFields.refine(
  ({ moment, phase }) => phase === undefined || moment === "notice",
  { path: ["phase"], message: "phase is only valid at the notice moment" }
);
export type CaseWorld = z.infer<typeof CaseWorld>;

export const RebuildCase = z.strictObject({
  id: ScratchName,
  issue: z.strictObject({
    key: issueKey,
    repository: z.string().regex(/^[\w.-]+\/[\w.-]+$/),
  }),
  commit: commitId,
  patch: nonEmpty.optional(),
  at: z.string().refine(isCut, "at must be a broker cut with at most six fractional digits"),
  session: z.strictObject({ path: z.string().min(1), entry: z.string().min(1) }),
  dispatchReads: z.array(ReadPath).default([]),
  world: CaseWorld,
});
export type RebuildCase = z.infer<typeof RebuildCase>;

const ReadAnswer = {
  path: ReadPath,
  status: z.number().int().min(200).max(499),
  contentType: z.string(),
};
/** One answer as Dispatch sent it: its body as text when it is UTF-8, else its bytes in base64. */
const RecordedRead = z.union([
  z.strictObject({ ...ReadAnswer, body: z.string() }),
  z.strictObject({ ...ReadAnswer, bodyBase64: z.base64() }),
]);
type RecordedRead = z.infer<typeof RecordedRead>;

/** The Job's trusted step reads `task` only to check the case's role and moment against its row;
 * `runStagedCase` hands it to no launcher. */
const StagedCase = z.strictObject({
  version: z.literal(1),
  id: ScratchName,
  issue: RebuildCase.shape.issue,
  commit: RebuildCase.shape.commit,
  patch: RebuildCase.shape.patch,
  at: RebuildCase.shape.at,
  task: z.string().min(1),
  dispatch: z.array(RecordedRead),
  world: CaseWorld,
});
type StagedCase = z.infer<typeof StagedCase>;

type Environment = Readonly<Record<string, string | undefined>>;
/** Makes a detached checkout of commit in directory, with no remote. */
type Checkout = (commit: string, directory: string) => Promise<void>;
type ScanResult = "clean" | "refused";
type Staging = {
  put: (object: string, file: string) => Promise<void>;
  delete: (object: string) => Promise<void>;
};

type RebuildDependencies = {
  fetchCommits: (commits: readonly string[], directory: string) => Promise<void>;
  dispatch: (env: Environment, paths: readonly string[], at: string) => Promise<RecordedRead[]>;
  transcript: (sessionPath: string) => Promise<string>;
  scan: (file: string) => Promise<ScanResult>;
  staging: Staging;
  // Return only after all runs have ended, including on failure.
  runJobs: (object: string) => Promise<void>;
};

type CaseEvent =
  | { event: "dispatch"; result: "refused" | "unavailable"; reason: string }
  | { event: "patch"; result: "refused"; reason: string }
  | { event: "scan"; result: ScanResult | "unavailable" }
  | { event: "staging" | "staged" | "deleted"; object: string; sha256: string };

async function append(file: string, row: object): Promise<void> {
  await appendFile(file, `${JSON.stringify(row)}\n`, { mode: 0o600 });
}

function sha256(text: string): string {
  return createHash("sha256").update(text).digest("hex");
}

function checkRepository(repository: string): void {
  if (repository !== REPOSITORY) {
    throw new Error(`cannot rebuild repository ${repository}; only ${REPOSITORY} is supported`);
  }
}

const TextContent = z.union([
  z.string(),
  z.array(z.looseObject({ type: z.string(), text: z.string().optional() })),
]);
const SessionMessage = SessionEntry.shape.message.unwrap();
/** `SessionEntry` with `message.content` widened to also accept a bare string, which Oh My Pi
 * writes for user task messages while `transcript.ts`'s other readers expect content parts. */
const TranscriptEntry = SessionEntry.extend({
  message: SessionMessage.extend({
    content: TextContent.optional(),
  }).optional(),
});
const EntryPatches = z.object({
  patches: z.array(
    z.object({
      entryId: z.string(),
      entry: z.object({ content: TextContent.optional() }).optional(),
    })
  ),
});

function readTask(transcript: string, selected: string, cut: string): string {
  const cutInstant = parseInstant(cut);
  if (cutInstant === undefined) throw new Error("the case's time is not an RFC 3339 instant");
  let content: unknown;
  let found = false;
  let custom = false;
  for (const line of transcript.split("\n")) {
    if (!line.trim()) continue;
    const entry = TranscriptEntry.parse(JSON.parse(line));
    if (entry.timestamp === undefined) continue;
    const instant = parseInstant(entry.timestamp);
    if (instant === undefined) throw new Error("the session store has a non-RFC 3339 entry time");
    if (instant > cutInstant) continue;
    if (entry.id === selected) {
      if (found) throw new Error("the session store repeats the case's task entry");
      if (entry.type === "message" && entry.message?.role === "user")
        content = entry.message.content;
      else if (entry.type === "custom_message") {
        content = entry.content;
        custom = true;
      } else throw new Error("the named session entry is not a task message");
      found = true;
    } else if (custom && entry.type === "custom" && entry.customType === "entry_patch") {
      for (const patch of EntryPatches.parse(entry.data).patches) {
        if (patch.entryId === selected && patch.entry?.content !== undefined) {
          content = patch.entry.content;
        }
      }
    }
  }
  if (!found) throw new Error("the session store has no named task entry at the case's time");
  const parts = TextContent.parse(content);
  const task =
    typeof parts === "string"
      ? parts
      : parts
          .map((part) => {
            if (part.type !== "text" || part.text === undefined) {
              throw new Error("the named task entry contains non-text content");
            }
            return part.text;
          })
          .join("\n");
  if (!task.trim()) throw new Error("the named task entry has no text");
  return task;
}

export async function rebuild(
  input: RebuildCase,
  output: string,
  env: Environment,
  deps: RebuildDependencies
): Promise<void> {
  checkRepository(input.issue.repository);
  await mkdir(output, { recursive: true, mode: 0o700 });
  const record = (event: CaseEvent) =>
    append(path.join(output, "rebuild.jsonl"), { case: input.id, ...event });
  const scratch = await mkdtemp(path.join(tmpdir(), "skill-rebuild-"));
  try {
    const { baseCommit } = input.world.pull;
    const commits = baseCommit === input.commit ? [input.commit] : [input.commit, baseCommit];
    const repository = path.join(scratch, "repository");
    await deps.fetchCommits(commits, repository);
    const issue = `/api/v1/issues/${input.issue.key}`;
    let dispatch: RecordedRead[];
    let issueBody: string;
    try {
      dispatch = await deps.dispatch(
        env,
        [...new Set([issue, `${issue}/comments`, ...input.dispatchReads])],
        input.at
      );
      const issueRead = dispatch.find((read) => read.path === issue);
      if (issueRead === undefined)
        throw new DispatchRefusal(`Dispatch GET ${issue} was not captured`);
      if (issueRead.status !== 200)
        throw new DispatchRefusal(`Dispatch GET ${issue} answered ${issueRead.status}`);
      if (!("body" in issueRead))
        throw new DispatchRefusal(`Dispatch GET ${issue} answered with a non-UTF-8 body`);
      issueBody = issueRead.body;
    } catch (error) {
      await record({
        event: "dispatch",
        result: error instanceof DispatchRefusal ? "refused" : "unavailable",
        reason: error instanceof Error ? error.message : "Dispatch capture failed",
      });
      throw error;
    }
    const { resolved_repo } = z
      .object({ resolved_repo: z.string().nullable() })
      .parse(JSON.parse(issueBody));
    checkRepository(resolved_repo ?? "(none)");
    const overrides = input.world.dispatch;
    if (overrides?.length) {
      const byPath = new Map(dispatch.map((read) => [read.path, read]));
      for (const { path, body } of overrides) {
        byPath.set(path, { path, status: 200, contentType: "application/json", body });
      }
      dispatch = [...byPath.values()];
    }
    const task = readTask(await deps.transcript(input.session.path), input.session.entry, input.at);
    // Neither the session path nor any credential or live service URL is an input to a Job.
    const staged: StagedCase = {
      version: 1,
      id: input.id,
      issue: input.issue,
      commit: input.commit,
      patch: input.patch,
      at: input.at,
      task,
      dispatch,
      world: input.world,
    };
    const contents = `${JSON.stringify(staged)}\n`;
    const file = path.join(scratch, "case.json");
    await writeFile(file, contents, { mode: 0o600 });
    let scan: ScanResult;
    try {
      scan = await deps.scan(file);
    } catch (error) {
      await record({ event: "scan", result: "unavailable" });
      throw error;
    }
    await record({ event: "scan", result: scan });
    if (scan === "refused") throw new Error(`case ${input.id} refused by the credential scan`);

    if (input.patch !== undefined) {
      try {
        await checkoutDetached(input.commit, repository);
        await applyRebuildPatch(input.commit, input.patch, repository);
      } catch (error) {
        const why = error instanceof Error ? error.message : "Git could not verify the patch";
        const reason = `case ${input.id} patch does not apply to ${input.commit}: ${why}`;
        await record({ event: "patch", result: "refused", reason });
        throw new Error(reason);
      }
    }

    const digest = sha256(contents);
    const object = `${input.id}-${randomUUID()}.json`;
    await record({ event: "staging", object, sha256: digest });
    const failures: unknown[] = [];
    let phase: "upload" | "runs" = "upload";
    try {
      // A put that fails after the object exists leaves it to the delete below.
      await deps.staging.put(object, file);
      await record({ event: "staged", object, sha256: digest });
      phase = "runs";
      await deps.runJobs(object);
    } catch (error) {
      failures.push(error);
    }
    try {
      await deps.staging.delete(object);
      await record({ event: "deleted", object, sha256: digest });
    } catch (error) {
      failures.push(error);
    }
    if (failures.length === 1) throw failures[0];
    if (failures.length > 1) {
      throw new AggregateError(
        failures,
        `${phase} and cleanup failed for case ${input.id} (${object})`
      );
    }
  } finally {
    await rm(scratch, { recursive: true, force: true });
  }
}

/** Scan the bundle's keys and strings as written, plus the decoded strings of any JSON text.
 * Like the leak guard's rawAndJSON, use tokens so duplicate keys do not discard values. Also
 * read JSON embedded in other text, and scan base64 bodies as UTF-8 text. */
function* scanLines(value: unknown): Generator<string> {
  if (typeof value === "string") {
    yield* scanString(value);
  } else if (Array.isArray(value)) {
    for (const item of value) yield* scanLines(item);
  } else if (value !== null && typeof value === "object") {
    for (const [key, item] of Object.entries(value)) {
      yield `${key}\n`;
      yield* scanLines(item);
      if (key === "bodyBase64" && typeof item === "string") {
        yield* scanLines(Buffer.from(item, "base64").toString("utf8"));
      }
    }
  }
}

function* scanString(text: string): Generator<string> {
  yield `${text}\n`;
  let base64At = -1;
  let start = -1;
  // Each unescaped quote ends one candidate and starts the next. The slices we parse only
  // overlap at that quote, so a failed parse cannot cause a rescan of the rest of the line.
  for (let end = 0; end < text.length; end++) {
    const char = text[end];
    if (char === "\\" && text.charCodeAt(end + 1) >= 32) {
      end++;
      continue;
    }
    if (text.charCodeAt(end) < 32) start = -1;
    if (char !== '"') continue;
    const previous = start;
    start = end;
    if (previous === -1) continue;
    let decoded: string;
    try {
      decoded = JSON.parse(text.slice(previous, end + 1));
    } catch {
      continue;
    }
    const after = skipJsonSpace(text, end + 1);
    if (text[after] === ":") {
      yield `${decoded}\n`;
      if (decoded === "bodyBase64") base64At = skipJsonSpace(text, after + 1);
    } else {
      yield* scanString(decoded);
      if (previous === base64At) yield* scanString(Buffer.from(decoded, "base64").toString("utf8"));
    }
  }
}

function skipJsonSpace(text: string, start: number): number {
  let at = start;
  while (at < text.length && " \t\n\r".includes(text.charAt(at))) at++;
  return at;
}

export async function scanWithLeakGuard(file: string, legion = "legion"): Promise<ScanResult> {
  const lines = scanLines(await Bun.file(file).json());
  const encoder = new TextEncoder();
  const stdin = new ReadableStream({
    pull(controller) {
      const line = lines.next();
      if (line.done) controller.close();
      else controller.enqueue(encoder.encode(line.value));
    },
  });
  const proc = Bun.spawn([legion, "leak-check", "text", "rebuilt case"], {
    stdin,
    stdout: "ignore",
    stderr: "ignore",
  });
  // The guard's stderr can include what matched. It must not reach a record or the Job log.
  switch (await proc.exited) {
    case 0:
      return "clean";
    case 3:
      return "refused";
    default:
      throw new Error("legion leak-check text could not scan the rebuilt case");
  }
}

/** Dispatch answered, and the answer is no read at the case's time. Any other failure of the
 * capture leaves Dispatch unavailable. */
class DispatchRefusal extends Error {}

const UTF8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

function recordedBody(bytes: Uint8Array): { body: string } | { bodyBase64: string } {
  try {
    return { body: UTF8.decode(bytes) };
  } catch {
    return { bodyBase64: Buffer.from(bytes).toString("base64") };
  }
}

/**
 * Each path read at production Dispatch on the broker's read-only token cut at `at`, which is the
 * one input naming the cut. Dispatch writes `Dispatch-As-Of` on a 2xx or a 304 only
 * (packages/envoy/internal/dispatch/api/as_of_answer.go), so such an answer must name the cut; a
 * 404 is kept because a path can be absent at the cut, an outage is recorded as unavailable,
 * and any other status is refused.
 */
export async function captureDispatch(
  env: Environment,
  paths: readonly string[],
  at: string
): Promise<RecordedRead[]> {
  const cut = parseInstant(at);
  if (cut === undefined) throw new Error("the case's time is not an RFC 3339 instant");
  const { url, credential } = await resolveDispatch(
    {
      ...env,
      AGENT_SECRETS_SESSION: env.AGENT_SECRETS_SESSION ?? env.DISPATCH_SESSION_ID,
      DISPATCH_BROKER_TOKEN_FILE: undefined,
      DISPATCH_BROKER_DPOP_KEY_FILE: undefined,
      DISPATCH_TOKEN_BROKER_READ: "1",
      DISPATCH_TOKEN_BROKER_AS_OF: at,
      PERSON_SIGNIN_TRADE: "off",
    },
    process.cwd()
  );
  const answers: RecordedRead[] = [];
  for (const route of paths) {
    const response = await dispatchGet(credential, fetch, `${url}${route}`);
    const { status } = response;
    if (outage(status)) throw new Error(`Dispatch GET ${route} answered ${status}`);
    if ((status >= 200 && status < 300) || status === 304) {
      const answeredAt = response.headers.get(DISPATCH_AS_OF_HEADER);
      if (answeredAt === null) {
        throw new DispatchRefusal(
          `GET ${route}: no ${DISPATCH_AS_OF_HEADER} header for the cut at ${at}`
        );
      }
      if (parseInstant(answeredAt) !== cut) {
        throw new DispatchRefusal(
          `GET ${route}: ${DISPATCH_AS_OF_HEADER} does not name the cut at ${at}`
        );
      }
    } else if (status !== 404) {
      throw new DispatchRefusal(`Dispatch GET ${route} answered ${status}`);
    }
    answers.push(
      RecordedRead.parse({
        path: route,
        status,
        contentType: response.headers.get("content-type") ?? "text/plain",
        ...recordedBody(new Uint8Array(await response.arrayBuffer())),
      })
    );
  }
  return answers;
}

const SESSION_QUERY = `
SELECT content || COALESCE((
  SELECT string_agg(parts.content, '' ORDER BY parts.start_offset)
  FROM public.omp_session_files_parts AS parts WHERE parts.path = :'session_path'
), '')
FROM public.omp_session_files WHERE path = :'session_path';`;

async function sessionStoreRead(sessionPath: string, env: Environment): Promise<string> {
  const transcript = await readOnlyStatement(SESSION_QUERY, [`session_path=${sessionPath}`], env);
  // psql prints the path's row as its text and a newline, and nothing where the store holds no
  // row of it. A path the store holds is the store's. One it holds none of is read from the
  // session archive where one is named, and otherwise the store's empty answer stands.
  if (transcript !== "") return transcript;
  return (await archivedTranscript(sessionPath, env)) ?? transcript;
}

// rebuild-session-archive.test.ts reads the session store through it, as the staging command does.
export { sessionStoreRead };

/**
 * One statement, given on standard input, in a read-only transaction over the rebuild service,
 * with each of `variables` (`name=value`) set for it: what psql printed, each row as its text and
 * a newline. Every read of the session store goes through here, so each one runs with the same
 * read-only settings.
 */
async function readOnlyStatement(
  statement: string,
  variables: readonly string[],
  env: Environment
): Promise<string> {
  const proc = Bun.spawn(
    [
      "psql",
      "-XqwtA",
      "--set=ON_ERROR_STOP=1",
      "--single-transaction",
      ...variables.flatMap((variable) => ["--set", variable]),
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
    ],
    {
      env,
      stdin: new Blob([statement]),
      stdout: "pipe",
      stderr: "ignore",
    }
  );
  const [status, printed] = await Promise.all([proc.exited, new Response(proc.stdout).text()]);
  if (status !== 0)
    throw new Error(`the read-only session store query failed (psql exit ${status})`);
  return printed;
}

/**
 * The session archive's copy of `sessionPath`, printed as psql prints the row the store held, or
 * null where no archive is named or the archive holds no copy of the path. The archive job copies
 * each session group over 14 days old to the archive and then deletes its rows from the store, so
 * an older case's session is in the archive alone (scripts/sessions/archive.ts). The archive is
 * named in this process's environment, as a pod carries it, and not in `env`, which holds only
 * what psql's connection needs.
 */
async function archivedTranscript(sessionPath: string, env: Environment): Promise<string | null> {
  // Loaded by the read that needs it, not imported at the top, so a read the store answers and
  // `rebuild.ts run`, which reads no session, load nothing of the archive's reader.
  const { ARCHIVE_ENV, ARCHIVE_TIMEOUT_ENV, archiveTimeoutMs, openArchive } = await import(
    "../../../../scripts/sessions/archive"
  );
  const spec = (process.env[ARCHIVE_ENV] ?? "").trim();
  if (spec === "") return null;
  const timeoutMs = archiveTimeoutMs((process.env[ARCHIVE_TIMEOUT_ENV] ?? "").trim());
  if (timeoutMs === null) {
    throw new Error(`${ARCHIVE_TIMEOUT_ENV} is no whole number of milliseconds`);
  }
  // The archive is one database's, and the service entry names the database, not this script,
  // so the server is asked which one it is.
  const printed = await readOnlyStatement("SELECT current_database();", [], env);
  const database = printed.endsWith("\n") ? printed.slice(0, -1) : printed;
  if (database === "") {
    throw new Error("the session store named no database, so its archive is unknown");
  }
  const archive = openArchive(spec, database, timeoutMs);
  const row = await archive.row(sessionPath);
  return row === null ? null : `${await archive.text(row)}\n`;
}

async function checked(
  args: string[],
  options: { cwd?: string; env?: Environment } = {}
): Promise<void> {
  const proc = Bun.spawn(args, {
    ...options,
    stdin: "ignore",
    stdout: "inherit",
    stderr: "inherit",
  });
  const status = await proc.exited;
  if (status !== 0) throw new Error(`${path.basename(args[0] ?? "command")} exited ${status}`);
}

async function fetchPublic(commits: readonly string[], directory: string): Promise<void> {
  await mkdir(directory);
  await caseGit(directory, ["init", "--quiet", "--template="]);
  await caseGit(directory, [
    "fetch",
    "--quiet",
    "--depth=1",
    "--no-tags",
    `https://github.com/${REPOSITORY}.git`,
    ...commits,
  ]);
}

async function checkoutDetached(commit: string, directory: string): Promise<void> {
  await caseGit(directory, ["checkout", "--quiet", "--detach", commit]);
}

async function checkoutPublic(commit: string, directory: string): Promise<void> {
  await fetchPublic([commit], directory);
  await checkoutDetached(commit, directory);
}

/** Give the checkout an `origin` that keeps each push in the run's record and sends it nowhere:
 * the bare repository `remote.git` of the record directory, whose post-receive hook logs each
 * pushed ref to `pushes.log` as rig.sh's fixture remote does. It takes the shallow checkout's
 * pushes (`receive.shallowUpdate`). */
async function recordedOrigin(cwd: string, directory: string): Promise<void> {
  const remote = path.join(directory, "remote.git");
  const log = path.join(directory, "pushes.log");
  await writeFile(log, "", { mode: 0o600, flag: "wx" });
  await caseGit(directory, ["init", "--quiet", "--bare", "--template=", remote]);
  await caseGit(remote, ["config", "receive.shallowUpdate", "true"]);
  await mkdir(path.join(remote, "hooks"), { recursive: true });
  await writeFile(
    path.join(remote, "hooks", "post-receive"),
    `#!/bin/sh\nwhile read old new ref; do echo "$(date -u +%FT%T.%3NZ) $ref $old $new" >>${shellWord(log)}; done\n`,
    { mode: 0o700 }
  );
  await caseGit(cwd, ["remote", "add", "origin", remote]);
}

async function serviceStandIn(
  directory: string,
  service: string,
  reads: readonly RecordedRead[] = []
) {
  const log = path.join(directory, `${service}-writes.jsonl`);
  await writeFile(log, "", { mode: 0o600, flag: "wx" });
  const byPath = new Map(reads.map((read) => [read.path, read]));
  return Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(request) {
      const { pathname, search } = new URL(request.url);
      const route = `${pathname}${search}`;
      if (request.method === "GET" || request.method === "HEAD") {
        const answer = byPath.get(route);
        if (!answer)
          return Response.json(
            {
              error: `no captured ${service} read for this route`,
              code: "REBUILD_NOT_CAPTURED",
            },
            { status: 404 }
          );
        return new Response(
          request.method === "HEAD" ||
            answer.status === 204 ||
            answer.status === 205 ||
            answer.status === 304
            ? null
            : "body" in answer
              ? answer.body
              : Buffer.from(answer.bodyBase64, "base64"),
          {
            status: answer.status,
            headers: { "content-type": answer.contentType },
          }
        );
      }
      await append(log, {
        at: new Date().toISOString(),
        method: request.method,
        path: route,
        body: await request.text(),
      });
      return Response.json(
        {
          error: `${service} write recorded locally; not sent`,
          code: "REBUILD_WRITE_RECORDED",
        },
        { status: 403 }
      );
    },
  });
}

function shellWord(value: string): string {
  return `'${value.replaceAll("'", "'\\''")}'`;
}

/** No stored task, bundle, credential or production URL reaches the launcher. */
export async function runStagedCase(
  bundle: string,
  directory: string,
  env: Environment,
  launch: (cwd: string, env: Environment) => Promise<void>,
  checkout: Checkout = checkoutPublic
): Promise<void> {
  const staged = StagedCase.parse(JSON.parse(bundle));
  checkRepository(staged.issue.repository);
  await mkdir(directory, { mode: 0o700 });
  const rebuiltFrom = path.join(directory, "rebuilt-from.json");
  const from = {
    case: staged.id,
    issue: staged.issue,
    commit: staged.commit,
    at: staged.at,
    sha256: sha256(bundle),
  };
  // Name the case before the checkout, so a run whose checkout or patch fails still names it.
  await writeFile(rebuiltFrom, JSON.stringify(from), { mode: 0o600 });
  const scratch = await mkdtemp(path.join(tmpdir(), "skill-replay-"));
  const servers: Server<undefined>[] = [];
  const start = async (service: string, reads?: readonly RecordedRead[]) => {
    const server = await serviceStandIn(directory, service, reads);
    servers.push(server);
    return server.url.origin;
  };
  try {
    const cwd = path.join(scratch, "checkout");
    await checkout(staged.commit, cwd);
    const head =
      staged.patch === undefined
        ? staged.commit
        : await applyRebuildPatch(staged.commit, staged.patch, cwd);
    await writeFile(rebuiltFrom, JSON.stringify({ ...from, head }), { mode: 0o600 });
    await recordedOrigin(cwd, directory);
    const home = path.join(scratch, "home");
    const bin = path.join(scratch, "bin");
    await mkdir(home);
    await mkdir(bin);
    const dispatch = await start("dispatch", staged.dispatch);
    const envoy = await start("envoy");
    const daemon = await start("daemon");
    // Use the rig's GitHub CLI stand-in: it records argv, stdin and body files even when a
    // route is absent, and it never calls gh. Keep its fixture and call log out of the checkout.
    const gh = path.join(import.meta.dir, "gh-standin.ts");
    await writeFile(
      path.join(directory, "fixtures.json"),
      JSON.stringify({
        routes: staged.world.github,
        current: staged.world.pull.number,
        repo: REPOSITORY,
      }).replaceAll("{{HEAD}}", head),
      { mode: 0o600 }
    );
    await writeFile(
      path.join(bin, "gh"),
      `#!/bin/sh\nexec ${shellWord(process.execPath)} ${shellWord(gh)} gh "$@"\n`,
      { mode: 0o700 }
    );
    await launch(cwd, {
      PATH: `${bin}:${env.PATH ?? "/usr/bin:/bin"}`,
      HOME: home,
      TMPDIR: scratch,
      TERM: env.TERM,
      OMP_SESSION_STORAGE: "file",
      DISPATCH_URL: dispatch,
      // The loopback stand-ins do not authenticate requests.
      DISPATCH_TOKEN: "local",
      ENVOY_URL: envoy,
      ENVOY_TOKEN: "local",
      LEGION_DAEMON_URL: daemon,
      LEGION_ISSUE: staged.issue.key,
      GIT_CONFIG_NOSYSTEM: "1",
      GIT_CONFIG_GLOBAL: "/dev/null",
      GIT_ALLOW_PROTOCOL: "file",
      SKILL_SCENARIO_RUN: directory,
    });
  } finally {
    for (const server of servers) server.stop(true);
    await rm(scratch, { recursive: true, force: true });
  }
}

function required(env: Environment, key: string): string {
  const value = env[key];
  if (!value) throw new Error(`${key} is required`);
  return value;
}

async function readRunInput(file: string): Promise<string> {
  // Do not follow a symbolic link or wait for a writer if the path names a FIFO.
  const flags = constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK;
  const input = await open(file, flags).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ELOOP") {
      throw new Error("the run input must be a regular file, not a symbolic link");
    }
    throw error;
  });
  try {
    const info = await input.stat();
    if (!info.isFile()) throw new Error("the run input must be a regular file");
    if (info.nlink !== 1) throw new Error("the run input must not have hard links");
    const bundle = await input.readFile("utf8");
    await unlink(file);
    return bundle;
  } finally {
    await input.close();
  }
}

async function main(): Promise<void> {
  const [mode, inputFile, out, separator, ...command] = Bun.argv.slice(2);
  if (
    (mode !== "stage" && mode !== "run") ||
    !inputFile ||
    !out ||
    separator !== "--" ||
    !command.length
  ) {
    throw new Error(
      "usage: bun rebuild.ts stage <case.json> <record-dir> -- <wait-for-jobs command ...> | run <staged-case.json> <new-run-dir> -- <agent-launch command ...>"
    );
  }
  // Both modes write case data under out, which no checkout may take in.
  const outside = outRefusal(out);
  if (outside !== undefined) throw new Error(outside);
  const directory = path.resolve(out);
  if (mode === "run") {
    const input = await readRunInput(inputFile);
    await runStagedCase(input, directory, process.env, (cwd, env) =>
      checked(command, { cwd, env })
    );
    return;
  }
  const input = await readFile(inputFile, "utf8");
  const kase = RebuildCase.parse(JSON.parse(input));
  checkRepository(kase.issue.repository);
  const prefix = required(process.env, "SKILL_REBUILD_STAGING_PREFIX");
  if (!/^gs:\/\/[a-z0-9._-]+\/in\/$/.test(prefix)) {
    throw new Error("SKILL_REBUILD_STAGING_PREFIX must be a gs://<bucket>/in/ URL");
  }
  const sessionEnv = {
    PATH: process.env.PATH,
    PGSERVICEFILE: required(process.env, "SKILL_REBUILD_PG_SERVICE_FILE"),
    PGPASSFILE: required(process.env, "SKILL_REBUILD_PG_PASS_FILE"),
  };
  await rebuild(kase, directory, process.env, {
    fetchCommits: fetchPublic,
    dispatch: captureDispatch,
    transcript: (sessionPath) => sessionStoreRead(sessionPath, sessionEnv),
    scan: (file) => {
      // The unpinned guard can answer clean when no shared check is installed.
      required(process.env, "LEGION_LEAK_CHECKER_MANIFEST_SHA256");
      return scanWithLeakGuard(file);
    },
    staging: {
      put: (object, file) =>
        checked(["gcloud", "storage", "cp", "--if-generation-match=0", file, `${prefix}${object}`]),
      delete: (object) => checked(["gcloud", "storage", "rm", `${prefix}${object}`]),
    },
    runJobs: (object) =>
      checked(command, { env: { ...process.env, SKILL_REBUILD_INPUT: `${prefix}${object}` } }),
  });
}

if (import.meta.main) {
  try {
    await main();
  } catch (error) {
    console.error(`rebuild: ${error instanceof Error ? error.message : String(error)}`);
    process.exitCode = 1;
  }
}

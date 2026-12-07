import {
  type BigIntStats,
  closeSync,
  constants,
  fstatSync,
  openSync,
  readSync,
  statSync,
} from "node:fs";
import { StringDecoder } from "node:string_decoder";
import { DISPATCH_TIMING_GET_ROUTES } from "@legion/contracts/dispatch-api-limits";
import { RUM_MARKS } from "../../web/src/lib/timing-contract";
import { shellQuote } from "../shell-quote";
import { matchDeliveryRequests } from "./expert-path-delivery";
import {
  ACCEPT_WINDOW,
  addIssueAskAttribution,
  DAY,
  type FleetAnnouncement,
  fail,
  inWindow,
  type JournalEvent,
  journalPosition,
  LISTENER_SEND,
  type ListenerRow,
  type LogRow,
  type Mark,
  namedPressLogWindow,
  parseJSON,
  projectFleet,
  projectJournal,
  projectListener,
  projectLoad,
  projectLogArray,
  projectLogLine,
  projectMark,
  projectRequest,
  projectTurn,
  type RequestRow,
  ROUTES,
  type RumScope,
  record,
  stamp,
  TimingError,
  type Turn,
  timestamp,
  transcriptLoadsQuery,
  transcriptQuery,
  type Window,
} from "./expert-path-inputs";
import { validEvidence } from "./expert-path-record";
import type {
  Evidence,
  EvidenceSources,
  Inputs,
  RequestDelivery,
  ReviewedCause,
  Transcript,
} from "./expert-path-schema";

export const sites: Readonly<Record<string, string>> = {
  "datadoghq.com": "app.datadoghq.com",
  "us3.datadoghq.com": "us3.datadoghq.com",
  "us5.datadoghq.com": "us5.datadoghq.com",
  "datadoghq.eu": "app.datadoghq.eu",
  "ap1.datadoghq.com": "ap1.datadoghq.com",
  "ap2.datadoghq.com": "ap2.datadoghq.com",
  "uk1.datadoghq.com": "uk1.datadoghq.com",
  "ddog-gov.com": "app.ddog-gov.com",
  "us2.ddog-gov.com": "us2.ddog-gov.com",
};

export async function file(path: string, name: string): Promise<string> {
  try {
    return await Bun.file(path).text();
  } catch {
    return fail(`Cannot read ${name}.`);
  }
}

function* logChunks(fd: number): Generator<string> {
  const buffer = Buffer.allocUnsafe(64 * 1024);
  const decoder = new StringDecoder("utf8");
  for (;;) {
    const size = readSync(fd, buffer, 0, buffer.length, null);
    if (size === 0) break;
    yield decoder.write(size === buffer.length ? buffer : buffer.subarray(0, size));
  }
  yield decoder.end();
}

function* readLogRows(fd: number): Generator<LogRow> {
  let format: "array" | "lines" | undefined;
  let pending = "";
  // Keep one nonblank line back so only the end of the file loses trailing whitespace.
  let lastLine = "";
  for (let chunk of logChunks(fd)) {
    if (format === undefined) {
      chunk = chunk.trimStart();
      if (chunk === "") continue;
      format = chunk.startsWith("[") ? "array" : "lines";
    }
    if (format === "array") {
      pending += chunk;
      continue;
    }
    let start = 0;
    for (let end = chunk.indexOf("\n"); end !== -1; end = chunk.indexOf("\n", start)) {
      const line = (pending + chunk.slice(start, end)).trimStart();
      if (line !== "") {
        if (lastLine !== "") {
          const row = projectLogLine(lastLine);
          if (row !== undefined) yield row;
        }
        lastLine = line;
      }
      pending = "";
      start = end + 1;
    }
    pending += chunk.slice(start);
  }
  if (format === "array") {
    const rows = projectLogArray(pending.trimEnd());
    // The array iterator already owns the parsed entries; do not retain the source text too.
    pending = "";
    yield* rows;
    return;
  }
  const tail = pending.trim();
  if (lastLine !== "") {
    const row = projectLogLine(tail === "" ? lastLine.trimEnd() : lastLine);
    if (row !== undefined) yield row;
  }
  if (tail !== "") {
    const row = projectLogLine(tail);
    if (row !== undefined) yield row;
  }
}

function sameLogFile(a: BigIntStats, b: BigIntStats): boolean {
  return (
    a.dev === b.dev &&
    a.ino === b.ino &&
    a.size === b.size &&
    a.mtimeNs === b.mtimeNs &&
    a.ctimeNs === b.ctimeNs
  );
}

function readLogFile(path: string): Iterable<LogRow> {
  let original: BigIntStats | undefined;
  return {
    *[Symbol.iterator]() {
      try {
        // Non-blocking open lets the regular-file check reject a pipe without waiting for a writer.
        const fd = openSync(path, constants.O_RDONLY | constants.O_NONBLOCK);
        try {
          const current = fstatSync(fd, { bigint: true });
          if (!current.isFile()) fail("Cannot read the request and listener logs.");
          if (original !== undefined && !sameLogFile(original, current))
            fail("The request and listener log file changed during the report.");
          yield* readLogRows(fd);
          if (
            !sameLogFile(current, fstatSync(fd, { bigint: true })) ||
            !sameLogFile(current, statSync(path, { bigint: true }))
          )
            fail("The request and listener log file changed during the report.");
          original = current;
        } finally {
          closeSync(fd);
        }
      } catch (error) {
        if (error instanceof TimingError) throw error;
        fail("Cannot read the request and listener logs.");
      }
    },
  };
}

export interface Logging {
  project: string;
  location: string;
  bucket: string;
  view: string;
  namespace: string;
}

export interface ReadOptions {
  login: string;
  issues: readonly [string, string];
  window: Window;
  requestWindow: Window;
  logFile: string | undefined;
  logging: Logging | undefined;
  origin: string | undefined;
  withTq: boolean;
  rum: RumScope | undefined;
  provenance: { server: string; merge: string; since: number; proof: string } | undefined;
  causes: string | undefined;
}

// These tools have no reason to inherit the journal bearer, the Datadog token or the broker proxy.
function childEnvironment(command: string): Record<string, string> {
  const env: Record<string, string> = {};
  for (const [name, value] of Object.entries(process.env)) {
    if (
      value !== undefined &&
      (/^(PATH|HOME|USER|LANG|LC_ALL|TMPDIR|XDG_CONFIG_HOME|XDG_CACHE_HOME)$/.test(name) ||
        ((command === "gcloud" || command === "tq") &&
          /^(CLOUDSDK_|GOOGLE_APPLICATION_CREDENTIALS$)/.test(name)) ||
        (command === "tq" && name.startsWith("TRANSCRIPT_STORE_")))
    )
      env[name] = value;
  }
  env.CLOUDSDK_CORE_DISABLE_FILE_LOGGING = "true";
  env.CLOUDSDK_CORE_DISABLE_PROMPTS = "true";
  return env;
}

async function readCommand(argv: string[], source: string, keepWarnings = false) {
  try {
    const proc = Bun.spawn(argv, {
      stdin: "ignore",
      stdout: "pipe",
      stderr: keepWarnings ? "pipe" : "ignore",
      env: childEnvironment(argv[0] ?? ""),
      signal: AbortSignal.timeout(120_000),
    });
    const [out, warnings, exit] = await Promise.all([
      new Response(proc.stdout).text(),
      keepWarnings ? new Response(proc.stderr).text() : "",
      proc.exited,
    ]);
    if (exit === 0) return { out, warnings };
  } catch {
    // Tool output and runtime exceptions may contain private arguments.
  }
  return fail(`${source} failed. Check the tool and its read access.`);
}

async function readAPI(
  url: URL,
  request: RequestInit & { proxy?: false },
  source: string
): Promise<unknown> {
  let response: Response;
  try {
    response = await fetch(url, {
      ...request,
      redirect: "error",
      signal: AbortSignal.timeout(45_000),
    });
  } catch {
    return fail(`${source} did not answer.`);
  }
  if (!response.ok) fail(`${source} returned HTTP ${response.status}.`);
  try {
    return await response.json();
  } catch {
    return fail(`${source} returned invalid JSON.`);
  }
}

const LOG_CAP = 20_000;
const LISTENER_ID_BATCH = 50;
const LISTENER_LOG_CAP = 100;
const LISTENER_READ_CAP = 128;
const LISTENER_FORMAT =
  "--format=json(timestamp,insertId,jsonPayload.time,jsonPayload.msg,jsonPayload.event_id,jsonPayload.target_session,jsonPayload.source,jsonPayload.outcome,jsonPayload.status)";
const PAGE = 1000;
const OVERLAP = 600_000;
function logWindow({ from, to }: Window): string {
  return `timestamp >= ${JSON.stringify(stamp(from))} AND timestamp < ${JSON.stringify(stamp(to))}`;
}

function logNamespace(log: Logging): string {
  return `resource.type="k8s_container" AND resource.labels.namespace_name=${JSON.stringify(log.namespace)}`;
}

function logScope(log: Logging, view: boolean): string[] {
  const project = [`--project=${log.project}`];
  return view
    ? [...project, `--location=${log.location}`, `--bucket=${log.bucket}`, `--view=${log.view}`]
    : project;
}

function logField(field: string, value: string, foldCase = false): string {
  const literal = `${field}=${value}`.replaceAll(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const match = `(^| )${foldCase ? `(?i:${literal})` : literal}( |$)`;
  return `(textPayload =~ ${JSON.stringify(match)} OR jsonPayload.${field}=${JSON.stringify(value)})`;
}

// The text handler writes the route between two fields. Match the bounded literal,
// including any braces in the route template, and let projection check the whole row.
function logRoute(route: string): string {
  return `(textPayload:${JSON.stringify(` route=${route} `)} OR jsonPayload.route=${JSON.stringify(route)})`;
}

function requestMatch(
  routes: readonly string[],
  method: string,
  kind: string,
  status: number
): string {
  return `(${routes.join(" OR ")}) AND ${logField("method", method)} AND ${logField("caller_kind", kind)} AND (${logField("status", String(status))} OR jsonPayload.status=${status})`;
}

type RequestLogGroup = "first-screen" | "supplement" | "telemetry-supplement";

function accessFilter(
  log: Logging,
  window: Window,
  issues: ReadOptions["issues"],
  group: RequestLogGroup
): string {
  const prefix = `${logNamespace(log)} AND ${logWindow(window)} AND (textPayload:"msg=\\"dispatch: request\\"" OR jsonPayload.msg="dispatch: request")`;
  if (group === "first-screen") {
    const reads = [ROUTES.inbox, ROUTES.replies, ROUTES.live].map(logRoute);
    for (const key of issues) reads.push(logField("path", `/api/v1/issues/${key}`, true));
    // Keep this predicate identical to the saved historical first-screen read.
    return `${prefix} AND ((${requestMatch(reads, "GET", "user", 200)}))`;
  }
  // The live messages GET belongs to the first group, even when an Inbox press uses it.
  const timedReads = Object.values(DISPATCH_TIMING_GET_ROUTES);
  const groups = [
    requestMatch(
      timedReads.filter((route) => route !== ROUTES.live).map(logRoute),
      "GET",
      "user",
      200
    ),
    requestMatch([logRoute(ROUTES.askAnswer)], "POST", "user", 200),
    requestMatch(
      [ROUTES.issueComments, ROUTES.live, ROUTES.sendV2].map(logRoute),
      "POST",
      "user",
      201
    ),
    requestMatch([logRoute(ROUTES.accept)], "POST", "session", 200),
    requestMatch([logRoute(ROUTES.acceptV2)], "PUT", "session", 200),
  ];
  if (group === "telemetry-supplement") {
    // Revalidations can supply a press's server time, never a first-screen read.
    groups.push(
      `${requestMatch(timedReads.map(logRoute), "GET", "user", 304)} AND (textPayload:" request_id=" OR jsonPayload.request_id:*)`
    );
  }
  return `${prefix} AND (${groups.map((group) => `(${group})`).join(" OR ")})`;
}

function firstScreenRequest(row: RequestRow, issues: ReadOptions["issues"]): boolean {
  return (
    row.kind === "read" &&
    (row.route === ROUTES.inbox ||
      row.route === ROUTES.replies ||
      row.route === ROUTES.live ||
      (row.route === ROUTES.issue && row.issue !== undefined && issues.includes(row.issue)))
  );
}

function cappedLogMillisecond(entry: unknown, range: Window): number {
  const value = record(entry)?.timestamp;
  // The cursor uses whole milliseconds. Drop extra digits before parsing so they cannot round up.
  const at =
    typeof value === "string" ? timestamp(value.replace(/(\.\d{3})\d{1,6}Z$/, "$1Z")) : undefined;
  if (at === undefined || !inWindow(at, range))
    fail("Cloud Logging returned an invalid envelope timestamp on a capped request page.");
  return at;
}

async function readRequestGroup(
  log: Logging,
  window: Window,
  issues: ReadOptions["issues"],
  group: RequestLogGroup,
  queries: string[],
  projected: RequestRow[]
): Promise<void> {
  const flags = [...logScope(log, true), `--limit=${LOG_CAP}`, "--order=desc", "--format=json"];
  let to = window.to;
  for (let reads = 0; reads < 128; reads++) {
    const range = { from: window.from, to };
    const filter = accessFilter(log, range, issues, group);
    const { out } = await readCommand(
      ["gcloud", "logging", "read", filter, ...flags],
      "Cloud Logging request read"
    );
    const raw = parseJSON(out, "Cloud Logging");
    if (!Array.isArray(raw)) fail("Cloud Logging did not return a request array.");
    let cutoff: number | undefined;
    let kept = raw.length;
    if (raw.length >= LOG_CAP) {
      const oldest = cappedLogMillisecond(raw[kept - 1], range);
      cutoff = oldest + 1;
      if (cutoff >= to)
        fail(
          "Cloud Logging reached 20,000 rows in one millisecond. No complete figures can be reported."
        );
      // Remove the whole oldest millisecond, including entries with different nanoseconds.
      let previous = oldest;
      kept--;
      for (let i = kept - 1; i >= 0; i--) {
        const at = cappedLogMillisecond(raw[i], range);
        if (at < previous)
          fail("Cloud Logging returned capped request rows out of descending timestamp order.");
        previous = at;
        if (at === oldest) kept = i;
      }
    }
    for (let i = 0; i < kept; i++) {
      const row = projectRequest(raw[i]);
      if (row !== undefined && firstScreenRequest(row, issues) === (group === "first-screen")) {
        projected.push(row);
      }
    }
    const count =
      cutoff === undefined
        ? `${kept} returned before exact projection`
        : `${kept} kept before exact projection, capped page cutoff: envelope timestamp >= ${stamp(cutoff)}`;
    queries.push(
      `- Request log (${count}): \`gcloud logging read ${shellQuote(filter)} ${flags.join(" ")}\``
    );
    if (cutoff === undefined) return;
    to = cutoff;
  }
  return fail(
    "The request log needs more than 128 bounded reads. Select a shorter --logs-from window."
  );
}

async function cloudRequests(
  log: Logging,
  window: Window,
  issues: ReadOptions["issues"],
  withRum: boolean,
  queries: string[]
) {
  const projected: RequestRow[] = [];
  await readRequestGroup(log, window, issues, "first-screen", queries, projected);
  await readRequestGroup(
    log,
    window,
    issues,
    withRum ? "telemetry-supplement" : "supplement",
    queries,
    projected
  );
  return projected;
}

function acceptedListenerFilter(log: Logging): string {
  return `${logNamespace(log)} AND resource.labels.container_name="envoy-listener" AND jsonPayload.msg=${JSON.stringify(LISTENER_SEND)} AND jsonPayload.source="dispatch" AND jsonPayload.outcome="accepted" AND jsonPayload.status=200`;
}

async function cloudListeners(
  log: Logging,
  window: Window,
  envelopes: readonly string[],
  queries: string[]
): Promise<ListenerRow[]> {
  const ids = [...new Set(envelopes)].sort();
  if (ids.length === 0) {
    queries.push(
      "- Listener Send log: no matched Send and committed accept supplied an envelope ID."
    );
    return [];
  }
  if (ids.length > LISTENER_ID_BATCH * LISTENER_READ_CAP)
    fail("The listener log needs more than 128 bounded reads. Select a shorter window.");
  const rows: ListenerRow[] = [];
  const flags = [
    ...logScope(log, false),
    `--limit=${LISTENER_LOG_CAP}`,
    "--order=desc",
    LISTENER_FORMAT,
  ];
  const base = `${acceptedListenerFilter(log)} AND ${logWindow(window)}`;
  for (let i = 0; i < ids.length; i += LISTENER_ID_BATCH) {
    const group = ids.slice(i, i + LISTENER_ID_BATCH);
    const exactIDs = group.map((id) => `jsonPayload.event_id=${JSON.stringify(id)}`).join(" OR ");
    const filter = `${base} AND (${exactIDs})`;
    const { out } = await readCommand(
      ["gcloud", "logging", "read", filter, ...flags],
      "Cloud Logging listener Send read"
    );
    const raw = parseJSON(out, "Cloud Logging");
    if (!Array.isArray(raw)) fail("Cloud Logging did not return a listener Send array.");
    if (raw.length >= LISTENER_LOG_CAP)
      fail("A listener Send read reached 100 rows. No complete listener figures can be reported.");
    for (const entry of raw) {
      const row = projectListener(entry);
      if (row !== undefined && group.includes(row.envelope)) rows.push(row);
    }
    queries.push(
      `- Listener Send log (${raw.length} returned before exact projection): \`gcloud logging read ${shellQuote(filter)} ${flags.map(shellQuote).join(" ")}\``
    );
  }
  return rows;
}

async function historicalFleet(log: Logging, { from, to }: Window, queries: string[]) {
  const filter = `${logNamespace(log)} AND ${logWindow({ from: from - 7 * DAY, to })} AND (textPayload:"every live server process serves one build" OR jsonPayload.msg:"every live server process serves one build")`;
  const flags = [...logScope(log, false), "--limit=20", "--order=desc", "--format=json"];
  const { out } = await readCommand(
    ["gcloud", "logging", "read", filter, ...flags],
    "Cloud Logging fleet announcement read"
  );
  const raw = parseJSON(out, "Cloud Logging");
  if (!Array.isArray(raw)) fail("Cloud Logging did not return an announcement array.");
  queries.push(
    `- Newest fleet announcement before the window ends (outside the request view): \`gcloud logging read ${shellQuote(filter)} ${flags.join(" ")}\``
  );
  return raw.map(projectFleet).find((entry) => entry !== undefined);
}

function journalURL(origin: string, pageSize: number, before?: number, after?: number): URL {
  const url = new URL("/api/v2/events", origin);
  url.searchParams.set("sort", after === undefined ? "-id" : "id");
  url.searchParams.set("limit", String(pageSize));
  if (before !== undefined) url.searchParams.set("before", String(before));
  if (after !== undefined) url.searchParams.set("after", String(after));
  return url;
}

async function dispatchReadOptions(): Promise<RequestInit & { proxy?: false }> {
  const token =
    process.env.DISPATCH_TOKEN ||
    (process.env.DISPATCH_TOKEN_FILE
      ? (await file(process.env.DISPATCH_TOKEN_FILE, "DISPATCH_TOKEN_FILE")).trim()
      : "");
  if (!/^[\x21-\x7e]+$/.test(token))
    fail(
      "Set DISPATCH_TOKEN_FILE to a readable file with a Dispatch agent bearer, or set DISPATCH_TOKEN."
    );
  return {
    method: "GET",
    headers: { Authorization: `Bearer ${token}` },
    // The Datadog grant's airlock applies only to its service, never to this bearer.
    ...(process.env.DATADOG_DISPATCH_RUM_READ?.startsWith("agent-secrets-placeholder-")
      ? { proxy: false }
      : {}),
  };
}

async function readAskIssues(
  origin: string,
  issues: ReadOptions["issues"],
  request: RequestInit & { proxy?: false },
  queries: string[]
): Promise<ReadonlyMap<string, string>> {
  const askIssues = new Map<string, string>();
  for (const issue of issues) {
    const url = new URL(`/api/v1/issues/${issue}/asks?state=all`, origin);
    addIssueAskAttribution(
      await readAPI(url, request, "Dispatch issue ask list"),
      issue,
      askIssues
    );
    queries.push(`- Issue ask attribution: GET ${url.href}. Used only \`id\` and \`issue_key\`.`);
  }
  return askIssues;
}

async function readJournal(
  origin: string,
  { from, to }: Window,
  request: RequestInit & { proxy?: false },
  queries: string[]
) {
  const events: JournalEvent[] = [];
  const relevantFrom = from - OVERLAP;
  const relevantTo = to + ACCEPT_WINDOW + OVERLAP;
  let before: number | undefined;
  let newest: number | undefined;
  let latestTime = -Infinity;
  let oldestTime = Infinity;
  let oldPages = 0;
  let pages = 0;
  let exhausted = false;
  while (oldPages < 2) {
    ++pages;
    const url = journalURL(origin, PAGE, before);
    const body = record(await readAPI(url, request, "Dispatch event journal"));
    if (!Array.isArray(body?.items) || body.items.length > PAGE)
      fail("Dispatch did not return a supported event page.");
    let pageMax = -Infinity;
    for (const raw of body.items) {
      const pos = journalPosition(raw);
      if (before !== undefined && pos.id >= before)
        fail("Dispatch event pagination did not move backward.");
      newest ??= pos.id;
      before = pos.id;
      oldestTime = Math.min(oldestTime, pos.at);
      latestTime = Math.max(latestTime, pos.at);
      pageMax = Math.max(pageMax, pos.at);
      if (pos.at >= relevantFrom && pos.at < relevantTo) {
        const event = projectJournal(raw, pos);
        if (event) events.push(event);
      }
    }
    if (body.items.length < PAGE) {
      exhausted = true;
      break;
    }
    oldPages = pageMax < relevantFrom ? oldPages + 1 : 0;
  }
  const observedThrough = newest === undefined ? undefined : latestTime;
  const ids = newest === undefined ? "none" : `${before} through ${newest}`;
  const stop = exhausted
    ? "The scan exhausted the journal and read the complete retained records for the selected window."
    : "Two consecutive full pages were older than the requested start minus a ten-minute overlap.";
  const times =
    observedThrough === undefined
      ? "No event timestamps were returned."
      : `The scanned timestamps span ${stamp(oldestTime)} to ${stamp(observedThrough)}.`;
  queries.push(
    `- Event log: GET ${journalURL(origin, PAGE, newest === undefined ? undefined : newest + 1).href}. Follow \`before=<smallest ID>\`. Read ${pages} page(s), IDs ${ids}. ${stop} ${times} Event timestamps are not ordered by ID.`,
    "- Journal delivery rows select Sends by creation time in the row window. An accept can fall after the selected end. Censoring uses the latest scanned event timestamp, not the selected end. An eligible Send counts as censored if no first-attempt user-turn accept falls within 60 s and the scan found a timestamp more than 60 s after the Send."
  );
  return { events, observedThrough };
}

// Freshness diagnostics are not data rows. Keep only host IDs from recognized forms. Any other
// warning means a matching transcript row cannot establish that the store was current.
function freshness(warnings: string, stale: Set<string>, unknown: Set<string>): boolean {
  let unrecognized = false;
  for (const line of warnings.split(/\r?\n/)) {
    if (line.trim() === "") continue;
    const lastLoads =
      /^tq: warning: last load from (.+); the store does not have the newer lines of those hosts$/.exec(
        line
      )?.[1];
    if (lastLoads !== undefined) {
      for (const item of lastLoads.split(", ")) {
        const host =
          /^([A-Za-z0-9][A-Za-z0-9_.-]*) \d+(?:\.\d+)? (?:second|minute|hour|day|week|month|year)s? ago$/.exec(
            item
          )?.[1];
        if (host === undefined) unrecognized = true;
        else stale.add(host);
      }
      continue;
    }
    const host =
      /(?:^|\bhost\s+|(?:warning|note):\s+)["']?([A-Za-z0-9][A-Za-z0-9_.-]*)["']?(?=\s+(?:is\s+)?(?:stale|last load|has no|not |has never|was last)|:\s*(?:stale|last load|no load))/i.exec(
        line
      )?.[1];
    if (!host || !/\b(?:stale|last load|no load|has never|not in|not expected)\b/i.test(line))
      unrecognized = true;
    else if (/\b(?:no load|has never|not in|not expected)\b/i.test(line)) unknown.add(host);
    else stale.add(host);
  }
  return unrecognized;
}

async function readTranscripts(
  events: readonly JournalEvent[],
  window: Window,
  observedEnd: number,
  queries: string[]
): Promise<Transcript> {
  const sessions = [
    ...new Set(
      events
        .filter((event) => event.kind === "accept" && inWindow(event.at, window))
        .map((event) => event.session)
    ),
  ].sort();
  const turns: Turn[] = [];
  const stale = new Set<string>();
  const warnedStale = new Set<string>();
  const unknown = new Set<string>();
  let unknownWarning = false;
  const chunk = 100;
  for (let i = 0; i < sessions.length; i += chunk) {
    const query = transcriptQuery(sessions.slice(i, i + chunk), window);
    const { out, warnings } = await readCommand(
      ["tq", "--format", "JSONEachRow", "sql", query],
      "Transcript user-turn read",
      true
    );
    unknownWarning = freshness(warnings, warnedStale, unknown) || unknownWarning;
    for (const line of out.split(/\r?\n/)) {
      if (line.trim() !== "") turns.push(projectTurn(parseJSON(line, "Transcript query")));
    }
    queries.push(`- Transcript user turns: \`tq --format JSONEachRow sql ${shellQuote(query)}\``);
  }
  if (sessions.length === 0)
    queries.push(
      "- Transcript user turns: no observed user-turn acceptance supplied a session to query."
    );
  const hosts = [...new Set([...turns.map(({ host }) => host), ...warnedStale, ...unknown])].sort();
  const lastLoad = new Map<string, number>();
  for (let i = 0; i < hosts.length; i += chunk) {
    const group = hosts.slice(i, i + chunk);
    const query = transcriptLoadsQuery(group);
    const { out, warnings } = await readCommand(
      ["tq", "--format", "JSONEachRow", "sql", query],
      "Transcript freshness read",
      true
    );
    unknownWarning = freshness(warnings, warnedStale, unknown) || unknownWarning;
    for (const line of out.split(/\r?\n/)) {
      if (line.trim() === "") continue;
      const { host, at } = projectLoad(parseJSON(line, "Transcript freshness query"));
      if (!group.includes(host) || lastLoad.has(host))
        fail("The transcript freshness query returned an unexpected host.");
      lastLoad.set(host, at);
    }
    queries.push(
      `- Transcript host freshness: \`tq --format JSONEachRow sql ${shellQuote(query)}\``
    );
  }
  for (const host of hosts) {
    const at = lastLoad.get(host);
    if (at === undefined) unknown.add(host);
    else if (at < observedEnd - 1_800_000) stale.add(host);
  }
  return { turns, stale, unknown, warnedStale, loadedAt: lastLoad, unknownWarning };
}

function rumQuery(scope: RumScope, mark?: Mark): string {
  const action =
    mark === undefined
      ? `(${RUM_MARKS.map((name) => JSON.stringify(name)).join(" OR ")})`
      : JSON.stringify(mark.name);
  const custom = mark === undefined ? " @action.type:custom" : "";
  const id = mark?.action ? ` @action.id:${mark.action}` : "";
  const request = mark?.requestId ? ` @context.request_id:${mark.requestId}` : "";
  return `@type:action${custom} @application.id:${scope.application} env:${scope.environment} version:${JSON.stringify(scope.build.toLowerCase())} @context.web_build:${JSON.stringify(scope.build)} @action.target.name:${action}${id}${request}`;
}

function rumLink(scope: RumScope, window: Window, mark?: Mark): URL {
  const url = new URL(`https://${sites[scope.site]}/rum/explorer`);
  url.searchParams.set("query", rumQuery(scope, mark));
  url.searchParams.set("from_ts", String(window.from));
  url.searchParams.set("to_ts", String(window.to));
  url.searchParams.set("live", "false");
  return url;
}

async function readRum(scope: RumScope, window: Window, queries: string[]): Promise<Mark[]> {
  const token = process.env.DATADOG_DISPATCH_RUM_READ;
  if (!token || !/^[\x21-\x7e]+$/.test(token))
    fail("Run --rum under the DATADOG_DISPATCH_RUM_READ broker grant.");
  const marks = new Map<string, Mark>();
  const url = new URL(`https://api.${scope.site}/api/v2/rum/events/search`);
  for (let from = window.from; from < window.to; from += DAY) {
    const to = from + DAY;
    const filter = { from: stamp(from), to: stamp(to), query: rumQuery(scope) };
    const cursors = new Set<string>();
    let returned = 0;
    let matched = 0;
    let cursor: string | undefined;
    do {
      const response = record(
        await readAPI(
          url,
          {
            method: "POST",
            headers: {
              Authorization: `Bearer ${token}`,
              Accept: "application/json",
              "Content-Type": "application/json",
            },
            body: JSON.stringify({ filter, sort: "timestamp", page: { limit: PAGE, cursor } }),
          },
          "Datadog RUM search"
        )
      );
      const meta = record(response?.meta);
      if (
        meta?.status !== "done" ||
        (meta.warnings !== undefined &&
          (!Array.isArray(meta.warnings) || meta.warnings.length > 0)) ||
        !Array.isArray(response?.data)
      ) {
        fail("Datadog RUM returned incomplete results or warnings. No timing record was written.");
      }
      returned += response.data.length;
      for (const entry of response.data) {
        const mark = projectMark(entry, scope);
        if (mark && inWindow(mark.at, { from, to })) {
          ++matched;
          if (!marks.has(mark.id)) marks.set(mark.id, mark);
        }
      }
      const next = record(meta.page)?.after;
      if (
        next !== undefined &&
        (typeof next !== "string" || next === "" || cursors.has(next) || cursors.size >= 255)
      ) {
        fail("Datadog RUM pagination did not finish within its bound.");
      }
      cursor = typeof next === "string" ? next : undefined;
      if (cursor !== undefined) cursors.add(cursor);
    } while (cursor !== undefined);
    queries.push(
      `- [Datadog RUM actions for ${stamp(from).slice(0, 10)}](<${rumLink(scope, { from, to }).href}>): ${matched} of ${returned} results matched the exact app, environment, asset, view and day. POST ${url.href}: \`${JSON.stringify(filter)}\``
    );
  }
  return [...marks.values()];
}

function logExplorerURL(log: Logging, filter: string, at: number): string {
  const range = `${stamp(at - 60_000)}/${stamp(at + 60_000)}`;
  return `https://console.cloud.google.com/logs/query;query=${encodeURIComponent(filter)};timeRange=${encodeURIComponent(range)}?project=${log.project}`;
}

function evidenceSources(opts: ReadOptions): EvidenceSources {
  return {
    request({ at, handlerTime, insertId, loggedAt, method, requestId, route }): Evidence {
      const id = `request:${insertId ?? requestId ?? `${method}:${route}@${handlerTime}`}`;
      const { logging } = opts;
      if (!logging || !insertId || !loggedAt) return { id };
      return {
        id,
        url: () => {
          const filter = `${logNamespace(logging)} AND timestamp=${JSON.stringify(loggedAt)} AND insertId=${JSON.stringify(insertId)} AND ${logRoute(route)}`;
          return logExplorerURL(logging, filter, at);
        },
      };
    },
    listener(row: ListenerRow): Evidence {
      const id = `listener:${row.envelope}:${row.session}`;
      const { logging } = opts;
      const { loggedAt, insertId } = row;
      const at = timestamp(loggedAt);
      if (logging === undefined || at === undefined) return { id };
      return {
        id,
        url: () => {
          const entry = insertId === undefined ? "" : ` AND insertId=${JSON.stringify(insertId)}`;
          const filter = `${acceptedListenerFilter(logging)} AND timestamp=${JSON.stringify(loggedAt)}${entry} AND jsonPayload.event_id=${JSON.stringify(row.envelope)} AND jsonPayload.target_session=${JSON.stringify(row.session)}`;
          return logExplorerURL(logging, filter, at);
        },
      };
    },
    journal(event: JournalEvent): Evidence {
      const id = `event:${event.id}`;
      const { origin } = opts;
      return origin === undefined
        ? { id }
        : { id, url: () => journalURL(origin, 1, undefined, event.id - 1).href };
    },
    rum(mark: Mark): Evidence {
      const id = `rum:${mark.id}`;
      const { rum } = opts;
      if (!rum || (!mark.action && !mark.requestId)) return { id };
      return {
        id,
        url: () => rumLink(rum, { from: mark.at - 1000, to: mark.at + 1000 }, mark).href,
      };
    },
    transcript(turn: Turn): Evidence {
      return { id: `transcript:${turn.session}:${turn.host}:${turn.seq}@${stamp(turn.at)}` };
    },
  };
}

async function readCauses(path?: string): Promise<ReviewedCause[]> {
  if (path === undefined) return [];
  const raw = parseJSON(await file(path, "the reviewed-cause file"), "The reviewed-cause file");
  if (!Array.isArray(raw)) fail("The reviewed-cause file must be a JSON array.");
  const used = new Set<string>();
  return raw.map((item) => {
    const row = record(item);
    if (
      typeof row?.row !== "string" ||
      typeof row.sample !== "string" ||
      typeof row.cause !== "string" ||
      typeof row.evidence !== "string" ||
      !validEvidence(row.evidence) ||
      used.has(row.row)
    ) {
      return fail(
        "Each reviewed cause needs a unique row, ranked sample, specific cause and HTTPS evidence link."
      );
    }
    used.add(row.row);
    return { row: row.row, sample: row.sample, cause: row.cause, evidence: row.evidence };
  });
}

interface SourceInputs {
  input: Inputs;
  pairs: RequestDelivery[];
  queries: string[];
  requestReadWindow: Window;
  fleet: FleetAnnouncement | undefined;
}

export async function readSourceInputs(opts: ReadOptions): Promise<SourceInputs> {
  const reviewed = await readCauses(opts.causes);
  if (opts.provenance) {
    await readCommand(
      ["git", "merge-base", "--is-ancestor", opts.provenance.merge, opts.provenance.server],
      "Local verification that the server build contains the merge"
    );
  }
  const queries: string[] = [];
  const marks = opts.rum === undefined ? [] : await readRum(opts.rum, opts.window, queries);
  const requestReadWindow =
    opts.rum === undefined
      ? opts.requestWindow
      : {
          from: namedPressLogWindow(opts.window).from,
          to: Math.min(Date.now(), opts.window.to + ACCEPT_WINDOW),
        };
  let requests: Iterable<RequestRow>;
  let deliveryRequests: Iterable<RequestRow>;
  let listeners: ListenerRow[] = [];
  const mayReadAskLists = opts.rum === undefined && opts.origin !== undefined;
  let hasAskAnswer = false;
  if (opts.logFile !== undefined) {
    const logs = readLogFile(opts.logFile);
    const localListeners = listeners;
    function* localRequests(firstPass: boolean): Generator<RequestRow> {
      for (const row of logs) {
        if (!("kind" in row)) {
          if (firstPass) localListeners.push(row);
          continue;
        }
        if (
          firstPass &&
          mayReadAskLists &&
          !hasAskAnswer &&
          row.askId !== undefined &&
          inWindow(row.at, opts.requestWindow)
        ) {
          hasAskAnswer = true;
        }
        yield row;
      }
    }
    if (opts.rum === undefined) {
      // The first scan supplies delivery candidates and decides whether to read ask lists.
      // Replay requests only after attribution is available.
      deliveryRequests = localRequests(true);
      requests = { [Symbol.iterator]: () => localRequests(false) };
    } else {
      // Post-roll collectors need the request rows for the exact browser joins.
      const collected = [...localRequests(true)];
      deliveryRequests = collected;
      requests = collected;
    }
    queries.push(
      "- Request and listener Send logs: local file passed with `--log-file`. No Cloud Logging read."
    );
  } else if (opts.logging !== undefined) {
    const collected = await cloudRequests(
      opts.logging,
      requestReadWindow,
      opts.issues,
      opts.rum !== undefined,
      queries
    );
    deliveryRequests = collected;
    requests = collected;
    hasAskAnswer =
      mayReadAskLists &&
      collected.some((row) => row.askId !== undefined && inWindow(row.at, opts.requestWindow));
  } else return fail("Select a request log source.");
  const pairs = matchDeliveryRequests(deliveryRequests, opts.requestWindow, opts.rum?.build);
  if (opts.logging !== undefined) {
    // A listener can log completion after the acceptance request starts or the Send exits.
    const listenerWindow = {
      from: opts.requestWindow.from,
      to: Math.min(Date.now(), requestReadWindow.to + ACCEPT_WINDOW),
    };
    const envelopes = pairs.flatMap(({ send }) => send.envelope ?? []);
    listeners = await cloudListeners(opts.logging, listenerWindow, envelopes, queries);
  }
  const fleet =
    opts.provenance || opts.logging === undefined
      ? undefined
      : await historicalFleet(opts.logging, opts.window, queries);
  const dispatchRequest = opts.origin === undefined ? undefined : await dispatchReadOptions();
  const journal =
    opts.origin === undefined || dispatchRequest === undefined
      ? undefined
      : await readJournal(opts.origin, opts.window, dispatchRequest, queries);
  const events = journal?.events ?? [];
  const transcript = opts.withTq
    ? await readTranscripts(
        events,
        {
          from: opts.window.from,
          to: Math.min(Date.now(), opts.window.to + ACCEPT_WINDOW + OVERLAP),
        },
        opts.window.to,
        queries
      )
    : undefined;
  const askIssues =
    opts.origin !== undefined && dispatchRequest !== undefined && hasAskAnswer
      ? await readAskIssues(opts.origin, opts.issues, dispatchRequest, queries)
      : undefined;
  return {
    input: {
      window: opts.window,
      requestWindow: opts.requestWindow,
      login: opts.login,
      issues: opts.issues,
      build: opts.rum?.build,
      requests,
      askIssues,
      listeners,
      events,
      journalObservedThrough: journal?.observedThrough,
      transcript,
      marks,
      sources: evidenceSources(opts),
      reviewed,
    },
    pairs,
    queries,
    requestReadWindow,
    fleet,
  };
}

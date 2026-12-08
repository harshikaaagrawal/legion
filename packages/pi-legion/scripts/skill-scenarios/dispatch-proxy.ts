#!/usr/bin/env bun
/**
 * The proxy between a run's agents and the run's own Dispatch server. Each request goes to the
 * upstream server as it came, its method, path, query, headers and body, and its answer comes back
 * as the server gave it, its status, headers and body, compressed or not. The one exception is the
 * read of earlier plans: with `--plans`, `GET /api/v1/projects/<project>/plans` is answered, whatever
 * its query, with the recorded answer of a real Dispatch (the plan ratings proof's capture), every
 * whole key of the key map replaced by its value. That request never reaches the upstream server.
 * `/api/v1/issues`, a plans read of another project and every other request go through.
 *
 * Every request appends one line, `{at, method, path, query, status}` (`DispatchProxyLine`), to the
 * log: the run's record of what the agents asked of Dispatch. `query` is the raw query without its
 * `?`, and `""` for none.
 * With `--writes`, a second log starts empty and records requests other than GET and HEAD
 * (`DispatchWriteLine`). It keeps the JSON body or bounded multipart text, the refusal code or
 * success id, and the credential class. A cookie counts as another credential even with the
 * run's bearer. A successful document edit also keeps its returned markdown and new questions.
 * The logs never keep a credential header or a parsed cookie value.
 * Reading a gzipped answer for evidence does not change the bytes returned to the client.
 *
 * The recording's source is `plans-answer.source` beside `<answer>` (`PlansAnswerSource`): the
 * commit it was captured at, the sha256 of the recorded body, and the map from its project key and
 * issue keys to the run's. The proxy refuses to start, exit 2 naming what is wrong, unless the
 * recording is held to its source as scored-runs-contracts.ts's readRecordedPlans holds it: its
 * sha256 is the source's (both sums named), it is a plans answer in JSON, and the map takes the
 * recording's project to `<project>` and each of its issues to a key of `<project>`. A key is
 * replaced where it is whole (mapRecordedKeys: no letter, digit, `-` or `_` stands beside it), so
 * a key that begins another (`P-1` and `P-12`) replaces only itself. Only the strings that hold a
 * key are written again; every other byte of the recording is served as recorded.
 *
 * Usage: `bun dispatch-proxy.ts <port> <upstream> <log> [--plans <answer> <project> | --writes <token file> <writes log>]`
 * Prints `listening on http://127.0.0.1:<port>` once the socket is open (port 0: the kernel's
 * pick).
 */
import { appendFile, readFile, writeFile } from "node:fs/promises";
import { isDispatchDocumentEdit } from "./dispatch-routes";
import {
  Bet2518Reads,
  type DispatchProxyLine,
  type DispatchWriteLine,
  mapRecordedKeys,
  type RecordedPlansFiles,
  readRecordedPlans,
} from "./scored-runs-contracts";

const USAGE =
  "usage: bun dispatch-proxy.ts <port> <upstream> <log> [--plans <answer> <project> | --writes <token file> <writes log>] [--reads <exact-get-overrides.json>]";

function refuse(message: string): never {
  console.error(`dispatch-proxy: ${message}`);
  process.exit(2);
}

const [portArg, upstreamArg, logFile, ...rest] = Bun.argv.slice(2);
if (portArg === undefined || upstreamArg === undefined || logFile === undefined) refuse(USAGE);
let reads = Bet2518Reads.parse([]);
const readsAt = rest.indexOf("--reads");
if (readsAt >= 0) {
  if (readsAt !== rest.length - 2) refuse(USAGE);
  reads = Bet2518Reads.parse(JSON.parse(await readFile(rest[readsAt + 1]!, "utf8")));
  rest.splice(readsAt, 2);
}
if (rest.length !== 0 && (rest.length !== 3 || !["--plans", "--writes"].includes(rest[0] ?? "")))
  refuse(USAGE);
/** The upstream server's root, with no trailing `/`, which each request's path follows. */
const upstream = upstreamArg.replace(/\/+$/, "");
if (!URL.canParse(upstream)) refuse(`the upstream ${upstreamArg} is no URL; ${USAGE}`);

/** The JSON string tokens of a JSON text: each one whole, its quotes and escapes as written. */
const STRING_TOKEN = /"(?:[^"\\]|\\.)*"/g;

/**
 * The recorded answer with every whole key of `keyMap` replaced by its value (mapRecordedKeys).
 * Each JSON string of `raw` that holds a key is decoded, its keys replaced, and encoded again;
 * every other string, and every byte between strings, stays as recorded.
 */
function mapKeys(raw: string, keyMap: Readonly<Record<string, string>>): string {
  return raw.replace(STRING_TOKEN, (token) => {
    const text: unknown = JSON.parse(token);
    if (typeof text !== "string") return token;
    const mapped = mapRecordedKeys(text, keyMap);
    return mapped === text ? token : JSON.stringify(mapped);
  });
}

/** The plans read the proxy answers, and the body it answers it with; undefined without
 *  `--plans`. */
const plans = rest[0] === "--plans" ? recordedPlans(rest[1] ?? "", rest[2] ?? "") : undefined;

async function writeLog(tokenFile: string, file: string) {
  if (file === logFile || file === tokenFile) refuse("the writes log must be a separate file");
  const token = (await readFile(tokenFile, "utf8")).trim();
  if (token === "") refuse("the writes log needs a nonempty token file");
  await writeFile(file, "");
  return { token, file };
}

const writes = rest[0] === "--writes" ? await writeLog(rest[1] ?? "", rest[2] ?? "") : undefined;

function recordedPlans(
  answerFile: string,
  project: string
): { readonly path: string; readonly body: string } {
  let recording: RecordedPlansFiles;
  try {
    recording = readRecordedPlans(answerFile, project);
  } catch (error) {
    refuse(`the recording ${error instanceof Error ? error.message : String(error)}`);
  }
  return {
    path: `/api/v1/projects/${encodeURIComponent(project)}/plans`,
    body: mapKeys(recording.raw.toString("utf8"), recording.source.keyMap),
  };
}

/** Headers of one hop that a proxy does not hand on, and `host`, which names the proxy. */
const HOP_HEADERS = [
  "connection",
  "keep-alive",
  "proxy-connection",
  "transfer-encoding",
  "upgrade",
  "te",
  "trailer",
  "host",
];

/** The upstream server's answer to `request`, as it gave it. */
async function forward(request: Request, url: URL, body?: ArrayBuffer): Promise<Response> {
  const headers = new Headers(request.headers);
  for (const name of HOP_HEADERS) headers.delete(name);
  let answered: Response;
  try {
    answered = await fetch(`${upstream}${url.pathname}${url.search}`, {
      method: request.method,
      headers,
      body,
      redirect: "manual",
      decompress: false,
    });
  } catch (error) {
    return Response.json(
      { error: `the proxy could not reach the run's Dispatch at ${upstream}: ${error}` },
      { status: 502 }
    );
  }
  // The body goes back as the server sent it, compressed or not, with its encoding header; its
  // length goes with the hop's own headers, since the streamed body is framed again.
  const back = new Headers(answered.headers);
  for (const name of [...HOP_HEADERS, "content-length"]) back.delete(name);
  return new Response(answered.body, {
    status: answered.status,
    statusText: answered.statusText,
    headers: back,
  });
}

const escaped = (text: string) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

/** Match literal credentials or their URL-escaped spellings, including mixed escapes. Longer
 * values go first in case one contains the other. */
function credentialRedactor(tokens: string[]) {
  tokens.sort((a, b) => b.length - a.length);
  const alternatives = tokens.map((token) =>
    Array.from(token, (c) => {
      const literal = escaped(c);
      if (c.charCodeAt(0) > 0x7f) return literal;
      const hex = c.charCodeAt(0).toString(16).padStart(2, "0");
      return `(?:${literal}|%${hex.replace(/[a-f]/g, (h) => `[${h}${h.toUpperCase()}]`)})`;
    }).join("")
  );
  const pattern = new RegExp(alternatives.join("|"), "g");
  return (text: string) => text.replace(pattern, "[redacted]");
}

interface RequestCredential {
  credential: DispatchWriteLine["credential"];
  hasCookie: boolean;
  redact: (text: string) => string;
}

function requestCredential(request: Request, own: string): RequestCredential {
  const bearer = /^Bearer[ \t]+([A-Za-z0-9._~+/-]+=*)$/i.exec(
    request.headers.get("authorization") ?? ""
  )?.[1];
  const cookie = request.headers.get("cookie");
  const hasCookie = cookie !== null && cookie.trim() !== "";
  const tokens = [own];
  if (bearer !== undefined && bearer !== own) tokens.push(bearer);
  if (hasCookie) {
    for (const part of cookie.split(";")) {
      const equals = part.indexOf("=");
      if (equals < 0) continue;
      const raw = part.slice(equals + 1).trim();
      const value = raw.startsWith('"') && raw.endsWith('"') ? raw.slice(1, -1) : raw;
      if (value !== "" && !tokens.includes(value)) tokens.push(value);
    }
  }
  const credential: DispatchWriteLine["credential"] =
    hasCookie || (bearer !== undefined && bearer !== own)
      ? "other"
      : bearer === own
        ? "own"
        : "none";
  return { credential, hasCookie, redact: credentialRedactor(tokens) };
}

type Json = DispatchWriteLine["body"];
const decoder = new TextDecoder("utf-8", { fatal: true });
const fileDecoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

// Bound the whole replay (including part metadata) before asking Bun to parse it.
const MULTIPART_EVIDENCE_LIMIT = 1024 * 1024;
type Multipart = NonNullable<DispatchWriteLine["multipart"]>;

async function multipartEvidence(
  contentType: string,
  body: ArrayBuffer,
  redact: (text: string) => string
): Promise<Multipart> {
  if (body.byteLength > MULTIPART_EVIDENCE_LIMIT) return { parts: [], incomplete: "cut" };
  const boundary = /;\s*boundary\s*=\s*(?:"([^"]+)"|([^;\s]+))/i.exec(contentType);
  const marker = boundary?.[1] ?? boundary?.[2];
  if (marker === undefined) return { parts: [], incomplete: "malformed" };
  let raw: string;
  try {
    // Bun can replace invalid UTF-8 in scalar fields before returning them.
    raw = fileDecoder.decode(body);
  } catch {
    return { parts: [], incomplete: "non-text" };
  }
  if (new Uint8Array(body).some((n) => (n < 32 && n !== 9 && n !== 10 && n !== 13) || n === 127))
    return { parts: [], incomplete: "non-text" };
  try {
    const form = await new Response(body, { headers: { "Content-Type": contentType } }).formData();
    // Bun rejects truncation, but silently drops parts with no name. Compare with the wire's
    // part count rather than treating a partial parse as complete evidence.
    const partBoundary = new RegExp(`^--${escaped(marker)}[\\t ]*\\r?\\n`, "gm");
    const headerEnd = /\r?\n\r?\n/g;
    let expected = 0;
    for (const part of raw.matchAll(partBoundary)) {
      expected++;
      const start = part.index + part[0].length;
      headerEnd.lastIndex = start;
      const end = headerEnd.exec(raw)?.index;
      // Go decodes quoted-printable transfer bodies, while Bun presents those bytes as-is.
      // They are not a trustworthy readback of the text Dispatch consumed.
      if (end === undefined || /^Content-Transfer-Encoding:/im.test(raw.slice(start, end)))
        return { parts: [], incomplete: "malformed" };
    }
    const parts: Multipart["parts"] = [];
    for (const [name, value] of form) {
      if (name.trim() === "") return { parts: [], incomplete: "malformed" };
      if (typeof value === "string") {
        parts.push({ name: redact(name), text: redact(value) });
      } else {
        parts.push({
          name: redact(name),
          filename: redact(value.name),
          text: redact(fileDecoder.decode(await value.arrayBuffer())),
        });
      }
    }
    if (parts.length === 0 || parts.length !== expected)
      return { parts: [], incomplete: "malformed" };
    return { parts };
  } catch {
    return { parts: [], incomplete: "malformed" };
  }
}

function parseJson(bytes: ArrayBuffer | undefined, gzip = false): Json {
  if (bytes === undefined) return null;
  try {
    return JSON.parse(decoder.decode(gzip ? Bun.gunzipSync(new Uint8Array(bytes)) : bytes)) as Json;
  } catch {
    return null;
  }
}

function redactJson(value: Json, redact: (text: string) => string): Json {
  if (typeof value === "string") return redact(value);
  if (Array.isArray(value)) return value.map((item) => redactJson(item, redact));
  if (value !== null && typeof value === "object")
    return Object.fromEntries(
      Object.entries(value).map(([key, item]) => [redact(key), redactJson(item, redact)])
    );
  return value;
}

function jsonField(value: Json, key: string): Json {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value[key] ?? null)
    : null;
}

function editEvidence(answer: Json, redact: (text: string) => string): DispatchWriteLine["edit"] {
  const written = jsonField(answer, "written");
  const advice = jsonField(answer, "advice");
  const decisionBlocksAdded = jsonField(advice, "decision_blocks_added");
  if (
    typeof written !== "string" ||
    typeof decisionBlocksAdded !== "number" ||
    !Number.isSafeInteger(decisionBlocksAdded) ||
    decisionBlocksAdded < 0
  )
    return undefined;
  const checks = jsonField(advice, "decision_block_checks");
  const addedQuestions: string[] = [];
  if (Array.isArray(checks)) {
    for (const check of checks) {
      const question = jsonField(check, "question");
      if (typeof question === "string" && question.trim() !== "")
        addedQuestions.push(redact(question));
    }
  }
  return { written: redact(written), decisionBlocksAdded, addedQuestions };
}

async function recordWrite(
  file: string,
  request: Request,
  line: DispatchProxyLine,
  isEdit: boolean,
  credentials: RequestCredential,
  body: ArrayBuffer,
  response: Response
): Promise<void> {
  const { credential, redact } = credentials;
  const bytes = response.body === null ? undefined : await response.clone().arrayBuffer();
  const answer = parseJson(
    bytes,
    response.headers.get("content-encoding")?.toLowerCase() === "gzip"
  );
  const code = response.ok ? null : jsonField(answer, "code");
  const answerId = response.ok
    ? (jsonField(jsonField(answer, "artifact"), "id") ?? jsonField(answer, "id"))
    : null;
  const contentType = request.headers.get("content-type") ?? "";
  const multipart = /^\s*multipart\/form-data(?:\s*;|$)/i.test(contentType)
    ? await multipartEvidence(contentType, body, redact)
    : undefined;
  const evidence: DispatchWriteLine = {
    ...line,
    credential,
    body: multipart === undefined ? redactJson(parseJson(body), redact) : null,
    multipart,
    code: typeof code === "string" && code !== "" ? redact(code) : null,
    answerId: typeof answerId === "string" && answerId !== "" ? redact(answerId) : null,
    edit: response.ok && isEdit ? editEvidence(answer, redact) : undefined,
  };
  await appendFile(file, `${JSON.stringify(evidence)}\n`);
}

const server = Bun.serve({
  hostname: "127.0.0.1",
  port: Number(portArg),
  // A Dispatch read can wait on the server longer than Bun's default of ten idle seconds.
  idleTimeout: 0,
  async fetch(request) {
    const url = new URL(request.url);
    const body =
      request.method === "GET" || request.method === "HEAD"
        ? undefined
        : await request.arrayBuffer();
    const override = request.method === "GET"
      ? reads.find((read) => read.path === url.pathname && read.query === url.search.slice(1))
      : undefined;
    const response = override
      ? Response.json(override.body, { status: override.status })
      : plans !== undefined && request.method === "GET" && url.pathname === plans.path
        ? new Response(plans.body, { headers: { "Content-Type": "application/json" } })
        : await forward(request, url, body);
    const line: DispatchProxyLine = {
      at: new Date().toISOString(),
      method: request.method,
      path: url.pathname,
      query: url.search.replace(/^\?/, ""),
      status: response.status,
    };
    if (writes !== undefined && (body !== undefined || request.headers.has("cookie"))) {
      const credentials = requestCredential(request, writes.token);
      const { redact, hasCookie } = credentials;
      const safe = { ...line, path: redact(line.path), query: redact(line.query) };
      await appendFile(logFile, `${JSON.stringify(hasCookie ? safe : line)}\n`);
      if (body !== undefined)
        await recordWrite(
          writes.file,
          request,
          safe,
          isDispatchDocumentEdit(line.method, line.path),
          credentials,
          body,
          response
        );
    } else {
      await appendFile(logFile, `${JSON.stringify(line)}\n`);
    }
    return response;
  },
});

console.log(`listening on http://127.0.0.1:${server.port}`);

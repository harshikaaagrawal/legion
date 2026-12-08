import { readFileSync } from "node:fs";
import { DISPATCH_AS_OF_ABSENT_HEADER, parseAsOfAbsent } from "@legion/contracts";

const PRODUCER_COMMIT = "0d1dbd8b19ef7fbd0911654cf2b0534aa8dabaa3";
export const BASE_COMMIT = "ad514705991b18e8d0997ff5c80fca92e62a7c39";

export const SCENARIO_NAMES = ["bytes", "picture", "typeless"] as const;
export type ScenarioName = (typeof SCENARIO_NAMES)[number];

export const READER_CASES = [
  "bytes-latest",
  "bytes-version",
  "typeless-latest",
  "bytes-issue",
  "picture-issue",
  "typeless-issue",
  "project-list",
  "inbox",
] as const;
export type ReaderCase = (typeof READER_CASES)[number];

/** An HTTP answer, without JSON parsing or UTF-8 decoding of its body. */
export interface Exchange {
  readonly commit: string;
  readonly source: string;
  readonly method: string;
  readonly route: string;
  readonly request_body_base64: string;
  readonly request_headers: readonly [string, string][];
  readonly status: number;
  readonly status_text: string;
  readonly http_version: string;
  readonly headers: readonly string[];
  readonly body_base64: string;
}

export interface Scenario {
  readonly project: string;
  readonly issue: string;
  readonly primary: string;
  readonly artifact: string;
  readonly slug: string;
  readonly name: string;
  readonly data: string;
}

/** One invocation of the supplied bundle, including every byte on both streams. */
export interface ReaderRun {
  readonly argv: readonly string[];
  readonly dispatch_url: string;
  readonly code: number;
  readonly signal: string | null;
  readonly stdout_base64: string;
  readonly stderr_base64: string;
  readonly picture_lines: readonly string[];
  readonly requests: readonly string[];
  readonly exchanges: readonly number[];
}

export interface Capture {
  readonly format: 1;
  readonly database: string;
  readonly server: {
    readonly commit: string;
    readonly binary_sha256: string;
    readonly web_index_sha256: string;
    readonly health: number;
  };
  readonly base_reader: { readonly commit: string; readonly bundle_sha256: string };
  readonly cut: string;
  readonly scenarios: Readonly<Record<ScenarioName, Scenario>>;
  readonly seeds: readonly {
    readonly helper: string;
    readonly statement: string;
    readonly rows: readonly string[];
    readonly parameters: readonly unknown[];
  }[];
  readonly exchanges: readonly Exchange[];
  readonly reads: Readonly<Record<string, number>>;
  readonly runs: Readonly<Record<string, ReaderRun>>;
}

const REGENERATE =
  "KIND_AT_CUT_BASE_BUILD=<stamped-base-build-dir> LEGION_PROOF_DEADLINE_MS=<epoch-ms> " +
  "DISPATCH_TEST_DATABASE_URL=<test-postgres-url> bash packages/envoy-client/test/kind-at-cut/capture.sh " +
  "--server <stamped-build-dir> --out <dir>";

/** An error that states `problem`, then the command that captures the answers again. */
function regenerationError(problem: string, options?: ErrorOptions): Error {
  return new Error(`${problem}. Regenerate with:\n${REGENERATE}`, options);
}

export function loadCaptureFile(path: string | URL): Capture {
  let capture: Capture;
  try {
    capture = JSON.parse(readFileSync(path, "utf8")) as Capture;
  } catch (cause) {
    throw regenerationError(`Cannot read real kind-at-cut capture ${path}`, { cause });
  }
  if (capture.format !== 1 || capture.base_reader.commit !== BASE_COMMIT) {
    throw regenerationError(`Capture ${path} has another format or base reader`);
  }
  if (capture.exchanges.some((exchange) => exchange.commit !== capture.server.commit)) {
    throw regenerationError(`Capture ${path} mixes serving commits`);
  }
  const health = capture.exchanges[capture.server.health];
  if (
    health === undefined ||
    health.route !== "/healthz" ||
    health.status !== 200 ||
    jsonBody<{ commit: string }>(health).commit !== capture.server.commit
  ) {
    throw regenerationError(`Capture ${path} has no matching /healthz build marker`);
  }
  for (const name of READER_CASES) {
    if (capture.runs[name] === undefined) {
      throw regenerationError(`Capture ${path} has no base command ${name}`);
    }
  }
  return capture;
}

/** No missing-data skip and no hand-authored answer is permitted for these regressions. */
export function loadCapture(which: "producer" | "base"): Capture {
  const path = new URL(`./captured/${which}.json`, import.meta.url);
  const capture = loadCaptureFile(path);
  const wanted = which === "producer" ? PRODUCER_COMMIT : BASE_COMMIT;
  if (capture.server.commit !== wanted) {
    throw regenerationError(`Capture ${path} is from ${capture.server.commit}, not ${wanted}`);
  }
  return capture;
}

export function bytesOf(exchange: Exchange): Buffer<ArrayBuffer> {
  return Buffer.from(exchange.body_base64, "base64");
}

export function jsonBody<T>(exchange: Exchange): T {
  return JSON.parse(bytesOf(exchange).toString("utf8")) as T;
}

export function headerOf(exchange: Exchange, name: string): string | undefined {
  const values: string[] = [];
  for (let index = 0; index < exchange.headers.length; index += 2) {
    if (exchange.headers[index]?.toLowerCase() === name.toLowerCase()) {
      values.push(exchange.headers[index + 1] ?? "");
    }
  }
  return values.length === 0 ? undefined : values.join(",");
}

export function absentOf(exchange: Exchange): string[] {
  return parseAsOfAbsent(headerOf(exchange, DISPATCH_AS_OF_ABSENT_HEADER));
}

export function answer(capture: Capture, label: string): Exchange {
  const index = capture.reads[label];
  const exchange = index === undefined ? undefined : capture.exchanges[index];
  if (exchange === undefined) throw regenerationError(`Capture has no read ${label}`);
  return exchange;
}

export function outputOf(run: ReaderRun): { code: number; stdout: string; stderr: string } {
  return {
    code: run.code,
    stdout: Buffer.from(run.stdout_base64, "base64").toString("utf8"),
    stderr: Buffer.from(run.stderr_base64, "base64").toString("utf8"),
  };
}

export function pictureLines(stdout: string): string[] {
  return stdout
    .split("\n")
    .filter(
      (line) =>
        line === "Pictures:" || line.startsWith("- image ") || line.startsWith("- not shown:")
    );
}

/** Query order and percent-escape spelling do not change an HTTP request's parameters. */
function routeKey(method: string, route: string): string {
  const url = new URL(route, "http://dispatch.test");
  url.searchParams.sort();
  return `${method} ${url.pathname}${url.search}`;
}

function responseOf(exchange: Exchange): Response {
  const headers = new Headers();
  for (let index = 0; index < exchange.headers.length; index += 2) {
    headers.append(exchange.headers[index] ?? "", exchange.headers[index + 1] ?? "");
  }
  return new Response(
    exchange.status === 204 || exchange.status === 304 ? null : bytesOf(exchange),
    {
      status: exchange.status,
      statusText: exchange.status_text,
      headers,
    }
  );
}

/** Prefer the actual command's exchanges. Explicit route captures cover reverted readers too. */
export function replay(
  capture: Capture,
  runName?: string
): {
  readonly fetch: typeof fetch;
  readonly requests: string[];
  exchange(method: string, route: string): Exchange;
} {
  if (runName !== undefined && capture.runs[runName] === undefined) {
    throw regenerationError(`Capture has no command ${runName}`);
  }
  const indexes = [
    ...(runName === undefined ? [] : (capture.runs[runName]?.exchanges ?? [])),
    ...Object.values(capture.reads),
    ...capture.exchanges.map((_, index) => index),
  ];
  const recorded = new Map<string, Exchange>();
  for (const index of indexes) {
    const exchange = capture.exchanges[index];
    if (exchange === undefined || exchange.method !== "GET") continue;
    const key = routeKey(exchange.method, exchange.route);
    if (!recorded.has(key)) recorded.set(key, exchange);
  }
  const lookup = (method: string, route: string): Exchange => {
    const key = routeKey(method, route);
    const exchange = recorded.get(key);
    if (exchange === undefined) {
      throw regenerationError(`No captured HTTP response for ${key}`);
    }
    return exchange;
  };
  const requests: string[] = [];
  const fetchImpl = (async (input: string | URL | Request, init?: RequestInit) => {
    const request = new Request(input, init);
    const url = new URL(request.url);
    requests.push(`${request.method} ${url.pathname}${url.search}`);
    return responseOf(lookup(request.method, `${url.pathname}${url.search}`));
  }) as typeof fetch;
  return { fetch: fetchImpl, requests, exchange: lookup };
}

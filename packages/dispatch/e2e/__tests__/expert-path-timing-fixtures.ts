import { fileURLToPath } from "node:url";
import { DISPATCH_TIMING_GET_ROUTES } from "@legion/contracts/dispatch-api-limits";
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories";
import {
  type JournalEvent,
  type ListenerRow,
  type Mark,
  projectJournal,
  projectMark,
  projectRequest,
  projectTurn,
  type RequestRow,
  ROUTES,
  stamp,
  type Turn,
} from "../../scripts/expert-path/expert-path-inputs";
import type { ReportRow, Step } from "../../scripts/expert-path/expert-path-schema";
import { AGENT_LIVE_PATH, ISSUE_PATH } from "../../web/src/app-route-paths";

export const window = {
  from: Date.parse("2026-01-02T00:00:00Z"),
  to: Date.parse("2026-01-03T00:00:00Z"),
};
export const login = "person@example.test";
export const other = "second@example.test";
export const issues = ["EXAMPLE-12", "EXAMPLE-34"] as const;
export const build = "/assets/index-Example.js";
export const scope = {
  application: "12345678-0000-4000-8000-123456789abc",
  environment: "sample",
  build,
  site: "datadoghq.com",
};
export const live = AGENT_LIVE_PATH;
export const issue = ISSUE_PATH;
export const dirs = temporaryDirectories("expert-path-timing");
const script = fileURLToPath(
  new URL("../../scripts/expert-path/expert-path-timing.ts", import.meta.url)
);
export const NO_EXTERNAL_IO = `globalThis.fetch = () => { throw new Error("Unexpected external fetch"); };
Bun.spawn = () => { throw new Error("Unexpected external command"); };
`;

export function required<T>(value: T | undefined): T {
  if (value === undefined)
    throw new Error("The fixture did not match the reader's source projection.");
  return value;
}

export function uuid(value: number): string {
  return `00000000-0000-4000-8000-${String(value).padStart(12, "0")}`;
}

export function markEnvelope(
  id: string,
  at: number,
  name: string,
  view: string,
  user: string,
  context: Record<string, unknown>
) {
  return {
    type: "rum",
    id,
    attributes: {
      tags: [`env:${scope.environment}`, `version:${build.toLowerCase()}`],
      timestamp: stamp(at),
      attributes: {
        type: "action",
        application: { id: scope.application },
        usr: { id: user },
        view: { name: view },
        action: { id: uuid(1), target: { name }, type: "custom" },
        context: { web_build: build, ...context },
      },
    },
  };
}

export function userTurn(session: string, at: number, seq = 1, host = "host-example"): Turn {
  return projectTurn({
    session_id: session,
    host,
    seq: String(seq),
    ts_ms: String(at),
    role: "user",
    kind: "user",
  });
}

export function journal(
  id: number,
  at: number,
  type: string,
  session: string,
  message: string,
  user: string,
  attempt = 1
): JournalEvent {
  return required(
    projectJournal({
      id,
      created_at: stamp(at),
      type,
      issue_key: null,
      actor:
        type === "message.created" ? { kind: "user", id: user } : { kind: "session", id: session },
      payload:
        type === "message.created"
          ? {
              id: message,
              target: `session:${session}`,
              broadcast_id: null,
              body: "private example",
            }
          : {
              message_id: message,
              session_id: session,
              target: `session:${session}`,
              attempt,
              delivery: "steer",
              accepted_as: "user_turn",
            },
    })
  );
}

export const evidence = {
  request: (row: RequestRow) => ({ id: `request:${row.insertId ?? row.at}` }),
  listener: (row: ListenerRow) => ({ id: `listener:${row.envelope}:${row.session}` }),
  journal: (row: JournalEvent) => ({ id: `event:${row.id}` }),
  rum: (row: Mark) => ({ id: `rum:${row.id}` }),
  transcript: (row: Turn) => ({ id: `turn:${row.seq}` }),
};

export const firstScreens = [
  ["inbox-first", "dispatch.first-screen", "/", undefined, 10],
  ["issue-a-first", "dispatch.first-screen", issue, issues[0], 30],
  ["issue-b-first", "dispatch.first-screen", issue, issues[1], 50],
  ["live-first", "dispatch.first-screen", live, undefined, 70],
] as const;

export const inboxPressRoutes = Object.values(DISPATCH_TIMING_GET_ROUTES);

export const namedPresses = [
  ["inbox-open", "dispatch.inbox.open", "/", ROUTES.ask, "GET", 200, 20, undefined],
  ["issue-a-answer", "dispatch.issue.answer", issue, ROUTES.askAnswer, "POST", 200, 40, issues[0]],
  [
    "issue-a-comment",
    "dispatch.issue.comment",
    issue,
    ROUTES.issueComments,
    "POST",
    201,
    60,
    issues[0],
  ],
  ["issue-b-answer", "dispatch.issue.answer", issue, ROUTES.askAnswer, "POST", 200, 70, issues[1]],
  [
    "issue-b-comment",
    "dispatch.issue.comment",
    issue,
    ROUTES.issueComments,
    "POST",
    201,
    95,
    issues[1],
  ],
  ["live-send", "dispatch.agent-live.send", live, ROUTES.live, "POST", 201, 110, undefined],
] as const;

const commonPressRanks = [
  ["configured", 20, 10.5, 18, 20],
  ["all", 40, 20.5, 36, 40],
] as const;
// The last three columns are the sample numbers at the median, p90 and maximum.
export const pressRanks = {
  "inbox-open": commonPressRanks,
  "issue-a-answer": commonPressRanks,
  "issue-a-comment": [
    ["configured", 20, 10.5, 18, 20],
    ["all", 38, 19.5, 35, 38],
  ],
  "issue-b-answer": [
    ["configured", 22, 11.5, 20, 22],
    ["all", 39, 20, 36, 39],
  ],
  "issue-b-comment": [
    ["configured", 21, 12, 20, 22],
    ["all", 37, 20, 35, 38],
  ],
  "live-send": commonPressRanks,
} as const;

export function pressServerBase(step: (typeof namedPresses)[number][0]): number {
  if (step === "issue-b-answer") return 35;
  if (step === "issue-b-comment") return 45;
  return 10;
}

export function pressExamples(
  n: number,
  inboxRoute: (typeof inboxPressRoutes)[number] = ROUTES.ask
) {
  const at = window.from + 5000 * n;
  return namedPresses.flatMap(
    ([step, name, view, defaultRoute, method, status, offset, key], i) => {
      if (
        (step === "issue-a-comment" && n > 38) ||
        (step === "issue-b-answer" && n > 39) ||
        (step === "issue-b-comment" && (n === 1 || n > 38))
      )
        return [];
      const user = n <= (key === issues[1] ? 22 : 20) ? login : other;
      const send = step === "live-send";
      const route = step === "inbox-open" ? inboxRoute : defaultRoute;
      const requestId = uuid(1000 + 100 * i + n);
      const serverMs = send ? 80 : pressServerBase(step) + n;
      const pressView = view === "/" && n % 2 === 0 ? "/credentials/*" : view;
      const mark = markEnvelope(`${step}-${n}`, at + offset + n, name, pressView, user, {
        issue_key: key,
        request_id: requestId,
        request_route: route,
        request_ms: send ? 90 : serverMs + 5,
        duration_ms: offset + n,
        press_to_mark_ms: offset + n,
        press_view: pressView,
        render_source: "element",
        event_duration_ms: 8 + n,
        input_delay_ms: 1,
        processing_ms: 2,
        presentation_ms: 5 + n,
      });
      return [
        {
          step,
          issueKey: key,
          mark,
          request: {
            timestamp: stamp(at + serverMs),
            insertId: `press-${step}-${n}`,
            jsonPayload: {
              msg: "dispatch: request",
              caller: user,
              caller_kind: "user",
              method,
              status,
              route,
              path: route
                .replace("{id}", uuid(2000 + 100 * i + n))
                .replace("{key}", key ?? required(issues[n % 2]))
                .replace("{session_id}", `session-${n}`),
              elapsed_ms: serverMs,
              web_build: build,
              request_id: requestId,
              message_id: send ? uuid(n) : undefined,
            },
          },
        },
      ];
    }
  );
}

export function allSteps() {
  const events: JournalEvent[] = [];
  const requests: RequestRow[] = [];
  const askIssues = new Map<string, string>();
  const marks: Mark[] = [];
  const turns: Turn[] = [];
  for (let n = 1; n <= 40; ++n) {
    const at = window.from + 5000 * n;
    const user = n <= 20 ? login : other;
    const message = uuid(n);
    const session = `session-${n}`;
    const inbox = n % 2 === 0 ? "/credentials/*" : "/";
    for (const [step, name, view, key, start] of firstScreens) {
      marks.push(
        required(
          projectMark(
            markEnvelope(`${step}-${n}`, at, name, view === "/" ? inbox : view, user, {
              duration_ms: start + n,
              issue_key: key,
              render_source: "element",
            }),
            scope
          )
        )
      );
    }
    for (const example of pressExamples(n)) {
      const mark = required(projectMark(example.mark, scope));
      const request = required(projectRequest(example.request));
      marks.push(mark);
      requests.push(request);
      if (request.askId !== undefined) askIssues.set(request.askId, required(mark.issue));
    }
    requests.push(
      required(
        projectRequest({
          msg: "dispatch: request",
          method: "POST",
          elapsed_ms: 20,
          status: 200,
          time: stamp(at + 60),
          caller: session,
          caller_kind: "session",
          route: ROUTES.accept,
          path: `/api/v1/messages/${message}/deliveries/1/accept`,
        })
      )
    );
    events.push(journal(3 * n, at + 5, "message.created", session, message, user));
    events.push(journal(3 * n + 1, at + 55, "message.delivery", session, message, user));
    events.push(journal(3 * n + 2, at + 50, "message.accepted", session, message, user));
    turns.push(userTurn(session, at + 70));
    marks.push(
      required(
        projectMark(
          markEnvelope(`send-${n}`, at + 85, "dispatch.send", n === 1 ? issue : live, user, {
            message_id: message,
            request_attempts: 1,
            send_view: live,
            duration_ms: n,
          }),
          scope
        )
      )
    );
    marks.push(
      required(
        projectMark(
          markEnvelope(`display-${n}`, at + 120, "dispatch.display", live, user, {
            published_at_ms: at,
            relayed_at_ms: at + 10,
            round_trip_ms: 20,
            arrival_to_draw_ms: n,
            duration_ms: 9999,
            render_source: "element",
          }),
          scope
        )
      )
    );
  }
  return {
    window,
    login,
    issues,
    build,
    requests,
    askIssues,
    listeners: [],
    events,
    marks,
    sources: evidence,
    journalObservedThrough: window.to,
    transcript: {
      turns,
      stale: new Set<string>(),
      unknown: new Set<string>(),
      unknownWarning: false,
    },
  };
}

export function figures(
  rows: readonly ReportRow[],
  step: Step,
  cohort: "all" | "configured",
  part = "Whole step"
) {
  const { count, median, p90, max } = required(
    rows.find((row) => row.step === step && row.part === part && row.cohort === cohort)
  );
  return { count, median, p90, max };
}

export async function cli(
  args: string[],
  env: Record<string, string | undefined> = {
    PATH: process.env.PATH,
    DISPATCH_URL: "https://must-not-connect.example.test",
  },
  preload?: string
) {
  const argv = [process.execPath, ...(preload ? ["--preload", preload] : []), script, ...args];
  const proc = Bun.spawn(argv, {
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
    env,
  });
  const [status, stdout, stderr] = await Promise.all([
    proc.exited,
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
  ]);
  return { status, stdout, stderr };
}

export const scopeFlags = ["--login", login, "--issue-a", issues[0], "--issue-b", issues[1]];
export const readFlags = [...scopeFlags, "--from", stamp(window.from), "--to", stamp(window.to)];
export const cloudFlags = [
  "--logging-project=fixture-project",
  "--logging-location=global",
  "--logging-bucket=fixture-bucket",
  "--logging-view=fixture-view",
];

export function fixtureAccessFilters(from: string, to: string) {
  const route = (value: string) =>
    `(textPayload:" route=${value} " OR jsonPayload.route="${value}")`;
  const term = (field: string, value: string, fold = false) => {
    const literal = `${field}=${value}`.replaceAll(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const pattern = `(^| )${fold ? `(?i:${literal})` : literal}( |$)`;
    return `(textPayload =~ ${JSON.stringify(pattern)} OR jsonPayload.${field}="${value}")`;
  };
  const match = (clauses: string[], method: string, caller: string, status: number, extra = "") =>
    `((${clauses.join(" OR ")}) AND ${term("method", method)} AND ${term("caller_kind", caller)} AND (${term("status", String(status))} OR jsonPayload.status=${status})${extra})`;
  const prefix =
    `resource.type="k8s_container" AND resource.labels.namespace_name="dispatch" AND timestamp >= "${from}" AND timestamp < "${to}" AND ` +
    '(textPayload:"msg=\\"dispatch: request\\"" OR jsonPayload.msg="dispatch: request") AND';
  const firstScreen = match(
    [ROUTES.inbox, ROUTES.replies, ROUTES.live]
      .map(route)
      .concat(issues.map((key) => term("path", `/api/v1/issues/${key}`, true))),
    "GET",
    "user",
    200
  );
  const supplement = [
    match(
      [ROUTES.ask, ROUTES.issueComments, ROUTES.issueMessages, ROUTES.artifactComments].map(route),
      "GET",
      "user",
      200
    ),
    match([route(ROUTES.askAnswer)], "POST", "user", 200),
    match([ROUTES.issueComments, ROUTES.live, ROUTES.sendV2].map(route), "POST", "user", 201),
    match([route(ROUTES.accept)], "POST", "session", 200),
    match([route(ROUTES.acceptV2)], "PUT", "session", 200),
  ];
  const revalidation = match(
    inboxPressRoutes.map(route),
    "GET",
    "user",
    304,
    ' AND (textPayload:" request_id=" OR jsonPayload.request_id:*)'
  );
  return {
    first: `${prefix} (${firstScreen})`,
    supplement: `${prefix} (${supplement.join(" OR ")})`,
    telemetrySupplement: `${prefix} (${supplement.join(" OR ")} OR ${revalidation})`,
  };
}

export function postRollFlags(origin: string, merge: string, serverBuild: string): string[] {
  return [
    ...scopeFlags,
    "--rum",
    "--rum-site",
    scope.site,
    "--rum-application",
    scope.application,
    "--rum-environment",
    scope.environment,
    "--browser-build",
    build,
    "--server-build",
    serverBuild,
    "--merge",
    merge,
    "--fleet-since",
    stamp(window.from),
    "--release-proof",
    "https://release.example.test/proof",
    "--to",
    stamp(window.to),
    "--dispatch-url",
    origin,
    "--tq",
  ];
}

export function timingRow(markdown: string, title: string, part: string, cohort: string): string {
  return required(
    markdown.split("\n").find((line) => line.startsWith(`| ${title} | ${part} | ${cohort} |`))
  );
}

export function requestText(n: number): string {
  return `time=${stamp(window.from + n)} level=INFO msg="dispatch: request" method=GET route=${ROUTES.inbox} path=${ROUTES.inbox} caller_kind=user caller=${login} address=203.0.113.5 user_agent="test method=POST secret-example" status=200 elapsed_ms=${n} db_ms=3 web_build=${build}`;
}

export const deliveryParts = [
  "Send request entry to accept request entry",
  "Send request entry to stream store",
  "Stream store to estimated plugin receipt",
  "Plugin receipt to client accept",
  "Stream store to listener Send completion",
] as const;

export function deliveryRow(
  markdown: string,
  part: (typeof deliveryParts)[number],
  cohort: "Configured login" | "All people"
): string {
  return timingRow(markdown, "Message delivery", part, cohort);
}

export function withoutDeliverySplits(markdown: string): string {
  return markdown
    .split("\n")
    .filter(
      (line) => !deliveryParts.some((part) => line.startsWith(`| Message delivery | ${part} |`))
    )
    .join("\n");
}

export function deliveryLogs(
  n: number,
  overrides: Partial<Record<"send" | "accept" | "listener", Record<string, unknown>>> = {}
) {
  const at = window.from + 5000 * n;
  const message = uuid(n);
  const session = `session-${n}`;
  const envelope = n.toString(16).padStart(32, "0");
  const send = {
    insertId: `send-${n}`,
    timestamp: stamp(at + 150),
    jsonPayload: {
      msg: "dispatch: request",
      route: ROUTES.sendV2,
      path: `/api/v2/agents/${session}/messages`,
      method: "POST",
      caller_kind: "user",
      caller: n <= 20 ? login : other,
      status: 201,
      elapsed_ms: 150,
      web_build: build,
      message_id: message,
      envoy_envelope_id: envelope,
      ...overrides.send,
    },
  };
  const accept = {
    insertId: `accept-${n}`,
    timestamp: stamp(at + 69 + 3 * n).replace(/Z$/, "500000Z"),
    jsonPayload: {
      msg: "dispatch: request",
      route: ROUTES.accept,
      path: `/api/v1/messages/${message}/deliveries/1/accept`,
      method: "POST",
      caller_kind: "session",
      caller: session,
      status: 200,
      elapsed_ms: 9,
      message_id: message,
      envoy_stored_at: stamp(at + 30 + n).replace(/Z$/, "250000Z"),
      plugin_receipt_to_accept_ms: n + 5.25,
      ...overrides.accept,
    },
  };
  const listener = {
    insertId: `listener-${n}`,
    // Listener completion is 5 ms after the estimated plugin receipt.
    timestamp: stamp(at + 60 + 2 * n).replace(/Z$/, "250000Z"),
    jsonPayload: {
      msg: "listener send",
      event_id: envelope,
      target_session: session,
      source: "dispatch",
      outcome: "accepted",
      status: 200,
      payload_summary: "private example method=POST status=200 event_id=fake",
      ...overrides.listener,
    },
  };
  return [send, accept, listener] as const;
}

export function slogLine({
  timestamp,
  jsonPayload,
}: {
  timestamp: string;
  jsonPayload: Record<string, unknown>;
}): string {
  return Object.entries({ time: timestamp, ...jsonPayload })
    .filter(([, value]) => value !== undefined)
    .map(([key, value]) => `${key}=${JSON.stringify(value)}`)
    .join(" ");
}

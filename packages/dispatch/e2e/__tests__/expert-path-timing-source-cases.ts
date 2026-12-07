import { expect, test } from "bun:test";
import { chmod } from "node:fs/promises";
import { join } from "node:path";
import {
  ACCEPT_WINDOW,
  logsFromFile,
  projectRequest,
  ROUTES,
  stamp,
} from "../../scripts/expert-path/expert-path-inputs";
import { checkRecord } from "../../scripts/expert-path/expert-path-record";
import { makeReport } from "../../scripts/expert-path/expert-path-report";
import { DATABASE_PART } from "../../scripts/expert-path/expert-path-schema";
import {
  cli,
  cloudFlags,
  deliveryLogs,
  deliveryParts,
  deliveryRow,
  dirs,
  evidence,
  fixtureAccessFilters,
  inboxPressRoutes,
  issues,
  login,
  NO_EXTERNAL_IO,
  namedPresses,
  other,
  postRollFlags,
  pressExamples,
  pressRanks,
  pressServerBase,
  readFlags,
  requestText,
  required,
  scopeFlags,
  slogLine,
  timingRow,
  uuid,
  window,
  withoutDeliverySplits,
} from "./expert-path-timing-fixtures";

test("file-only CLI preserves historical ranks and timing coverage across log formats", async () => {
  const directory = dirs();
  const lines = Array.from({ length: 20 }, (_, i) => requestText(i === 18 ? 18 : i + 1));
  lines[0] = required(lines[0]).replace("db_ms=3", "db_ms=0 db_wait_ms=0");
  lines[1] = required(lines[1]).replace("db_ms=3 ", "");
  lines.push(
    requestText(0).replace(`caller=${login}`, `caller=${other}`).replace("db_ms=3", "db_ms=0"),
    requestText(30).replace(`caller=${login}`, `caller=${other}`).replace("db_ms=3", "db_wait_ms=0")
  );
  const entries = lines.map((textPayload, i) => ({
    insertId: i === 17 ? "Z" : i === 18 ? "a" : `fixture-${i}`,
    textPayload,
    timestamp: stamp(window.from + 100 + i),
  }));
  const local = join(directory, "requests.log");
  const jsonLines = join(directory, "requests.jsonl");
  const cloud = join(directory, "logging.json");
  const offline = join(directory, "no-external-io.js");
  await Promise.all([
    Bun.write(offline, NO_EXTERNAL_IO),
    Bun.write(local, lines.join("\n")),
    Bun.write(cloud, `\n${JSON.stringify(entries, null, 2)}\n`),
  ]);
  const serialized = entries.map((entry, i) =>
    JSON.stringify(i === 0 ? { ...entry, ignored: "secret-exampleé".repeat(70_000) } : entry)
  );
  await Bun.write(jsonLines, `\uFEFF\r\n  ${serialized.join("\r\n\r\n  ")}`);
  const [slogRun, arrayRun, lineRun] = await Promise.all([
    cli([...readFlags, "--log-file", local], undefined, offline),
    cli([...readFlags, "--log-file", cloud], undefined, offline),
    cli([...readFlags, "--log-file", jsonLines], undefined, offline),
  ]);
  for (const run of [slogRun, arrayRun, lineRun]) {
    expect(run.status).toBe(0);
    expect(run.stderr).toBe("");
    const part = `Server GET ${ROUTES.inbox}`;
    const configured = timingRow(run.stdout, "Inbox first screen", part, "Configured login");
    const all = timingRow(run.stdout, "Inbox first screen", part, "All people");
    expect(configured).toContain("| 20 | 10.5 | 18 | 20 | Request log:");
    expect(configured).toContain(
      "Database time present in 19 of 20. Pool wait present in 1 of 20."
    );
    expect(all).toContain("| 22 | 10.5 | 18 | 30 | Request log:");
    expect(all).toContain("Database time present in 20 of 22. Pool wait present in 2 of 22.");
    if (run === slogRun) {
      const fallback = `Ranked sample: request:GET:${ROUTES.inbox}@${stamp(window.from + 18)}`;
      expect(configured).toContain(fallback);
      expect(all).toContain(fallback);
    } else {
      // These rows tie on elapsed and handler time; localeCompare orders "a" before "Z".
      expect(configured).toContain("Ranked sample: request:a |");
      expect(all).toContain("Ranked sample: request:Z |");
    }
    expect(run.stdout).not.toContain("203.0.113.5");
    expect(run.stdout).not.toContain("secret-example");
    expect(run.stdout).not.toContain("- Event log:");
    checkRecord(run.stdout);
  }
  expect(lineRun.stdout).toBe(arrayRun.stdout);
  // The handler exit time in the Go line, not ingestion time, also survives the envelope.
  expect(logsFromFile(await Bun.file(cloud).text()).requests.map(({ at }) => at)).toEqual(
    logsFromFile(await Bun.file(local).text()).requests.map(({ at }) => at)
  );
  const report = makeReport({
    ...logsFromFile(lines.join("\n")),
    window,
    login,
    issues,
    events: [],
    marks: [],
    sources: evidence,
  });
  expect(
    report.rows.find(
      (row) => row.step === "inbox-first" && row.part === `Server GET ${ROUTES.inbox}`
    )?.requestCoverage
  ).toEqual({ database: 19, pool: 1 });
  expect(
    projectRequest(lines[0]?.replace(`route=${ROUTES.inbox}`, `route=${ROUTES.inbox}/read`))
  ).toBeUndefined();
  const structured = projectRequest({
    timestamp: stamp(window.from + 29),
    jsonPayload: {
      msg: "dispatch: request",
      method: "GET",
      route: ROUTES.issue,
      path: `/api/v1/issues/${issues[1]}`,
      caller: login,
      caller_kind: "user",
      status: 200,
      elapsed_ms: 17,
      credential: "secret-example",
    },
  });
  expect(structured).toMatchObject({
    at: window.from + 29,
    elapsed: 17,
    db: undefined,
    dbWait: undefined,
  });
  expect(JSON.stringify(structured)).not.toContain("secret-example");
});

test("historical replay skips out-of-window asks and refuses a replaced local file", async () => {
  const directory = dirs();
  const path = join(directory, "private-requests.log");
  const replacement = join(directory, "replacement.log");
  const preload = join(directory, "journal.js");
  const origin = "http://127.0.0.1:1234";
  const answer = required(pressExamples(1).find(({ step }) => step === "issue-a-answer")).request;
  const logs = `${requestText(1)}\n${slogLine({ ...answer, timestamp: stamp(window.from - 1) })}`;
  await Promise.all([
    Bun.write(path, logs),
    Bun.write(replacement, logs),
    Bun.write(
      preload,
      `import { renameSync } from "node:fs";
Bun.spawn = () => { throw new Error("Unexpected external command"); };
globalThis.fetch = (url) => {
  if (url.href !== "${origin}/api/v2/events?sort=-id&limit=1000") {
    throw new Error("Unexpected fetch: out-of-window answers must not read ask lists");
  }
  if (process.env.REPLACE_LOG) renameSync(${JSON.stringify(replacement)}, ${JSON.stringify(path)});
  return Response.json({ items: [] });
};
`
    ),
  ]);
  const flags = [...readFlags, "--log-file", path, "--dispatch-url", origin];
  const env = { DISPATCH_TOKEN: "fixture-journal" };
  const stable = await cli(flags, env, preload);
  expect(stable.status).toBe(0);
  expect(stable.stderr).toBe("");
  checkRecord(stable.stdout);
  expect(await cli(flags, { ...env, REPLACE_LOG: "1" }, preload)).toEqual({
    status: 2,
    stdout: "",
    stderr: "The request and listener log file changed during the report.\n",
  });
});

test("file-only CLI refuses invalid JSON and unreadable logs without printing raw input", async () => {
  const directory = dirs();
  const badLine = join(directory, "bad-line.jsonl");
  const badArray = join(directory, "bad-array.json");
  const missing = join(directory, "private-missing-path.log");
  const offline = join(directory, "no-external-io.js");
  await Promise.all([
    Bun.write(badLine, `${requestText(1)}\n{"secret-example":\n${requestText(2)}\n`),
    Bun.write(badArray, '\n [ {"secret-example": ]'),
    Bun.write(offline, NO_EXTERNAL_IO),
  ]);
  const invalidJSON = "The log file returned invalid JSON.\n";
  const cases = [
    [badLine, invalidJSON],
    [badArray, invalidJSON],
    [missing, "Cannot read the request and listener logs.\n"],
  ] as const;
  await Promise.all(
    cases.map(async ([path, stderr]) => {
      expect(await cli([...readFlags, "--log-file", path], undefined, offline)).toEqual({
        status: 2,
        stdout: "",
        stderr,
      });
    })
  );
});

test("historical journal CLI follows descending cursors past 64 pages", async () => {
  const directory = dirs();
  const origin = "http://127.0.0.1:8766";
  const log = join(directory, "requests.log");
  const preload = join(directory, "journal-fixture.js");
  const session = "session-history";
  const target = `session:${session}`;
  const message = uuid(1);
  const sentAt = stamp(window.from + 100);
  const latest = stamp(window.from + 1000);
  const delivery = [
    {
      id: 2,
      created_at: stamp(window.from + 110),
      type: "message.accepted",
      actor: { kind: "session", id: session },
      payload: {
        target,
        session_id: session,
        message_id: message,
        attempt: 1,
        accepted_as: "user_turn",
      },
    },
    {
      id: 1,
      created_at: sentAt,
      type: "message.created",
      actor: { kind: "user", id: login },
      payload: { target, id: message },
    },
  ];
  await Promise.all([
    Bun.write(log, "[]"),
    Bun.write(
      preload,
      `${NO_EXTERNAL_IO}
const head = 64_002;
let next = head;
globalThis.fetch = async (url, options) => {
  const before = next === head ? "" : "&before=" + (next + 1);
  if (next < 2 || url.href !== "${origin}/api/v2/events?sort=-id&limit=1000" + before || options?.method !== "GET") {
    throw new Error("Unexpected journal request");
  }
  if (next === 2) {
    next = 0;
    return Response.json({ items: ${JSON.stringify(delivery)} });
  }
  const top = next;
  next -= 1000;
  return Response.json({ items: Array.from({ length: 1000 }, (_, i) => ({
    id: top - i,
    created_at: "${latest}",
  })) });
};
`
    ),
  ]);
  const run = await cli(
    [...readFlags, "--dispatch-url", origin, "--log-file", log],
    { DISPATCH_TOKEN: "fixture-journal" },
    preload
  );
  expect(run.status).toBe(0);
  expect(run.stderr).toBe("");
  expect(run.stdout).toContain(
    "Read 65 page(s), IDs 1 through 64002. The scan exhausted the journal"
  );
  expect(run.stdout).toContain(`The scanned timestamps span ${sentAt} to ${latest}.`);
  expect(timingRow(run.stdout, "Message delivery", DATABASE_PART, "Configured login")).toContain(
    `| ${stamp(window.from)} to ${stamp(window.to)} | 1 | — | — | — |`
  );
  const whole = timingRow(run.stdout, "Message delivery", "Whole step", "Configured login");
  for (const field of [
    "dispatch.send",
    "message_id",
    "envoy_stored_at",
    "plugin_receipt_to_accept_ms",
    "relayedAt",
    "reply display, not browser-to-accept",
  ]) {
    expect(whole).toContain(field);
  }
  checkRecord(run.stdout);
});

test("listener Cloud Logging reads exact envelope batches and refuses a capped result", async () => {
  const directory = dirs();
  const gcloud = join(directory, "gcloud");
  const git = join(directory, "git");
  const preload = join(directory, "source-fixtures.js");
  const local = join(directory, "delivery.json");
  const merge = "1".repeat(40);
  const serverBuild = "2".repeat(40);
  const origin = "http://127.0.0.1:8766";
  const entries = Array.from({ length: 52 }, (_, i) => {
    const n = i + 1;
    return deliveryLogs(
      n,
      n % 2 === 0
        ? {
            send: { route: ROUTES.live, path: `/api/v1/agents/session-${n}/messages` },
            accept: {
              route: ROUTES.acceptV2,
              method: "PUT",
              path: `/api/v2/messages/${uuid(n)}/deliveries/1/state`,
            },
          }
        : {}
    );
  });
  const requests = entries.flatMap((entry) => entry.slice(0, 2));
  const listeners = entries.map(([, , listener]) => listener);
  const requestFilters = fixtureAccessFilters(
    stamp(window.from - 20_000),
    stamp(window.to + ACCEPT_WINDOW)
  );
  const predicates = [
    'resource.labels.namespace_name="dispatch"',
    'resource.labels.container_name="envoy-listener"',
    'jsonPayload.msg="listener send"',
    'jsonPayload.source="dispatch"',
    'jsonPayload.outcome="accepted"',
    "jsonPayload.status=200",
    `timestamp >= "${stamp(window.from)}"`,
    `timestamp < "${stamp(window.to + 2 * ACCEPT_WINDOW)}"`,
  ];
  await Bun.write(
    gcloud,
    `#!${process.execPath}
const [resource, action, filter, ...flags] = process.argv.slice(2);
if (resource !== "logging" || action !== "read") process.exit(1);
if (flags.includes("--view=fixture-view")) {
  if (filter === ${JSON.stringify(requestFilters.first)}) console.log("[]");
  else if (filter === ${JSON.stringify(requestFilters.telemetrySupplement)}) {
    console.log(${JSON.stringify(JSON.stringify(requests))});
  } else process.exit(1);
} else {
  if (flags.some((flag) => flag.includes("payload_summary")) || filter.includes("payload_summary")) process.exit(1);
  if (!["--project=fixture-project", "--limit=100", "--order=desc",
    "--format=json(timestamp,insertId,jsonPayload.time,jsonPayload.msg,jsonPayload.event_id,jsonPayload.target_session,jsonPayload.source,jsonPayload.outcome,jsonPayload.status)"
  ].every((flag) => flags.includes(flag))) process.exit(1);
  if (flags.some((flag) => flag.startsWith("--view="))) process.exit(1);
  const required = ${JSON.stringify(predicates)};
  if (!required.every((term) => filter.includes(term))) process.exit(1);
  const group = Array.from(filter.matchAll(/jsonPayload\\.event_id="([0-9a-f]{32})"/g), ([, id]) => id);
  const rows = ${JSON.stringify(listeners)}.filter(({ jsonPayload }) => group.includes(jsonPayload.event_id));
  if (![2, 50].includes(group.length) || group.length !== rows.length) process.exit(1);
  console.log(JSON.stringify(process.env.CLOUDSDK_FIXTURE_CAPPED ? Array(100).fill(rows[0]) : rows));
}
`
  );
  await Bun.write(
    git,
    `#!${process.execPath}
if (process.argv.slice(2).join(" ") !== "merge-base --is-ancestor ${merge} ${serverBuild}") process.exit(1);
`
  );
  await Promise.all([chmod(gcloud, 0o755), chmod(git, 0o755)]);
  // Intercept the CLI's source reads before they can reach any network, even on a regression.
  await Bun.write(
    preload,
    `globalThis.fetch = async (url, options) => {
  if (url.href === "https://api.datadoghq.com/api/v2/rum/events/search" && options?.method === "POST") {
    return Response.json({ data: [], meta: { status: "done" } });
  }
  if (url.href === "${origin}/api/v2/events?sort=-id&limit=1000" && options?.method === "GET") {
    return Response.json({ items: [] });
  }
  throw new Error("Unexpected fixture fetch");
};
`
  );
  await Bun.write(local, JSON.stringify([...requests, ...listeners]));
  const post = postRollFlags(origin, merge, serverBuild);
  const args = [...post, ...cloudFlags];
  const env = {
    PATH: directory,
    DATADOG_DISPATCH_RUM_READ: "fixture-rum",
    DISPATCH_TOKEN: "fixture-journal",
  };
  const [run, fileRun] = await Promise.all([
    cli(args, env, preload),
    cli([...post, "--log-file", local], env, preload),
  ]);
  expect(run.status).toBe(0);
  expect(run.stderr).toBe("");
  expect(run.stdout).toContain("https://release.example.test/proof");
  expect(run.stdout).toMatch(/^- Request log \(104\b/m);
  expect(fileRun.status).toBe(0);
  expect(fileRun.stderr).toBe("");
  expect(fileRun.stdout).toContain("https://release.example.test/proof");
  for (const part of deliveryParts) {
    for (const cohort of ["Configured login", "All people"] as const) {
      expect(deliveryRow(fileRun.stdout, part, cohort).split("|").slice(6, 10)).toEqual(
        deliveryRow(run.stdout, part, cohort).split("|").slice(6, 10)
      );
    }
  }
  expect(run.stdout).not.toContain("payload_summary");
  expect(run.stdout).not.toContain("private example");
  const queries = run.stdout.split("\n").filter((line) => line.startsWith("- Listener Send log ("));
  expect(queries.map((line) => Number(/\((\d+)\b/.exec(line)?.[1]))).toEqual([50, 2]);
  const ranked = deliveryRow(run.stdout, deliveryParts[4], "All people");
  expect(ranked).toContain("| 52 | 56.5 | 77 | 82 |");
  const rankedFilter = decodeURIComponent(ranked);
  expect(rankedFilter).toContain('insertId="listener-47"');
  expect(rankedFilter).toContain('jsonPayload.target_session="session-47"');
  expect(rankedFilter).toContain(`textPayload:" route=${ROUTES.sendV2} "`);
  expect(rankedFilter).toContain('jsonPayload.event_id="0000000000000000000000000000002f"');
  checkRecord(run.stdout);
  checkRecord(fileRun.stdout);
  const missingSplits = withoutDeliverySplits(run.stdout);
  expect(() => checkRecord(missingSplits)).toThrow("missing Send request entry");
  expect(() => checkRecord(missingSplits.replace("Timing report format: 4.\n\n", ""))).toThrow(
    "Unsupported timing report format."
  );
  const capped = await cli(args, { ...env, CLOUDSDK_FIXTURE_CAPPED: "1" }, preload);
  expect(capped.status).toBe(2);
  expect(capped.stderr).toContain("A listener Send read reached 100 rows.");
  expect(capped.stdout).toBe("");
});

test("Cloud Logging CLI keeps complete milliseconds and rereads the capped millisecond", async () => {
  const directory = dirs();
  const gcloud = join(directory, "gcloud");
  const boundary = window.from + 12_345;
  const cutoff = stamp(boundary + 1);
  const logStamp = (ms: number, submillisecond = "000000") =>
    `${stamp(ms).slice(0, -1)}${submillisecond}Z`;
  const entry = (n: number, timestamp: string) => ({
    insertId: `fixture-${n}`,
    textPayload: requestText(n),
    timestamp,
  });
  const newer = Array.from({ length: 10 }, (_, i) => entry(20 - i, logStamp(boundary + 1)));
  const tied = ["999999", "700000", "100000"].map((fraction, i) =>
    entry(10 - i, logStamp(boundary, fraction))
  );
  const older = Array.from({ length: 7 }, (_, i) => entry(7 - i, logStamp(boundary - 1)));
  const padding = 20_000 - newer.length - 2; // Leave room for two of the three tied rows.
  const ignored = {
    textPayload: `${requestText(1)} aborted=true`,
    timestamp: logStamp(boundary + 1),
  };
  const first = fixtureAccessFilters(stamp(window.from), stamp(window.to));
  const capped = fixtureAccessFilters(stamp(window.from), cutoff);
  await Bun.write(
    gcloud,
    `#!${process.execPath}
const [resource, action, filter, ...flags] = process.argv.slice(2);
if (resource !== "logging" || action !== "read") process.exit(1);
if (flags.includes("--limit=20") && !flags.some((flag) => flag.startsWith("--view="))) {
  console.log("[]");
} else if (filter === ${JSON.stringify(first.supplement)}) {
  console.log("[]");
} else {
  if (!["--view=fixture-view", "--order=desc", "--limit=20000", "--format=json"].every((flag) => flags.includes(flag))) process.exit(1);
  if (filter !== ${JSON.stringify(first.first)} && filter !== ${JSON.stringify(capped.first)}) process.exit(1);
  const range = /timestamp >= "([^"]+)" AND timestamp < "([^"]+)"/.exec(filter);
  if (range === null) process.exit(1);
  const [, from, to] = range.map((at) => at.replace(/Z$/, "000000Z"));
  const entries = [
    ...${JSON.stringify(newer)},
    ...Array(${padding}).fill(${JSON.stringify(ignored)}),
    ...${JSON.stringify([...tied, ...older])},
  ];
  console.log(JSON.stringify(entries.filter(({ timestamp }) => from <= timestamp && timestamp < to).slice(0, 20000)));
}
`
  );
  await chmod(gcloud, 0o755);
  const run = await cli([...readFlags, ...cloudFlags], { PATH: directory });
  expect(run.status).toBe(0);
  expect(run.stderr).toBe("");
  expect(run.stdout).toContain("| 20 | 10.5 | 18 | 20 | Request log:");
  const queries = run.stdout.split("\n").filter((line) => line.startsWith("- Request log ("));
  expect(queries.map((line) => Number(/\((\d+)\b/.exec(line)?.[1]))).toEqual([19998, 10, 0]);
  expect(queries[0]).toContain(`envelope timestamp >= ${cutoff}`);
  expect(queries[0]).toContain(`timestamp < "${stamp(window.to)}"`);
  expect(queries[1]).toContain(`timestamp >= "${stamp(window.from)}" AND timestamp < "${cutoff}"`);
  expect(queries[2]).toContain(`timestamp < "${stamp(window.to)}"`);
  expect(run.stdout).not.toContain("secret-example");
  checkRecord(run.stdout);
});

test("Cloud and file reads time exact press joins and attribute historical issue endpoints separately", async () => {
  const directory = dirs();
  const origin = "http://127.0.0.1:8766";
  const merge = "1".repeat(40);
  const server = "2".repeat(40);
  const postExamples = Array.from({ length: 40 }, (_, i) =>
    pressExamples(i + 1, ROUTES.live)
  ).flat();
  // Revalidate the configured login's p90 Inbox press on a route the first screen also reads.
  const postRequests = postExamples.map(({ request }) =>
    request.insertId === "press-inbox-open-18"
      ? { ...request, jsonPayload: { ...request.jsonPayload, status: 304 } }
      : request
  );
  const revalidation = required(postRequests.find(({ jsonPayload }) => jsonPayload.status === 304));
  const askLists = Object.fromEntries(
    issues.map((key) => [
      `${origin}/api/v1/issues/${key}/asks?state=all`,
      postExamples.flatMap(({ issueKey, request }) =>
        request.jsonPayload.route === ROUTES.askAnswer && issueKey === key
          ? [
              {
                id: request.jsonPayload.path.split("/")[4],
                issue_key: key,
                question: "private ask text",
              },
            ]
          : []
      ),
    ])
  );
  const answer = required(
    postRequests.find(({ jsonPayload }) => jsonPayload.route === ROUTES.askAnswer)
  );
  const historicalRequests = [
    ...postRequests.filter(({ jsonPayload }) => jsonPayload.method === "POST"),
    ...inboxPressRoutes.flatMap((route) =>
      Array.from({ length: 40 }, (_, i) => required(pressExamples(i + 1, route)[0]).request)
    ),
    ...[uuid(9001), uuid(9002), "private-not-an-id"].map((id, i) => ({
      ...answer,
      jsonPayload: {
        ...answer.jsonPayload,
        path: `/api/v1/asks/${id}/answer`,
        caller: i === 1 ? other : login,
      },
    })),
  ].map(({ timestamp, jsonPayload }, i) => ({
    timestamp,
    insertId: `historical-${i}`,
    jsonPayload: {
      ...jsonPayload,
      request_id: undefined,
      message_id: undefined,
      web_build: undefined,
      body: "private request body",
    },
  }));
  const historyFilters = fixtureAccessFilters(stamp(window.from), stamp(window.to));
  const postFilters = fixtureAccessFilters(
    stamp(window.from - 20_000),
    stamp(window.to + ACCEPT_WINDOW)
  );
  const isSharedRead = ({
    jsonPayload,
  }: {
    jsonPayload: { method: string; route: string; status: number };
  }) =>
    jsonPayload.method === "GET" && jsonPayload.route === ROUTES.live && jsonPayload.status === 200;
  const responses = {
    [historyFilters.first]: historicalRequests.filter(isSharedRead),
    [historyFilters.supplement]: historicalRequests.filter((entry) => !isSharedRead(entry)),
    [postFilters.first]: postRequests.filter(isSharedRead),
    [postFilters.telemetrySupplement]: postRequests.filter((entry) => !isSharedRead(entry)),
  };
  const gcloud = join(directory, "gcloud");
  const git = join(directory, "git");
  const preload = join(directory, "source-fixtures.js");
  const offline = join(directory, "no-external-io.js");
  const postFile = join(directory, "post.log");
  const historicalFile = join(directory, "history.log");
  await Promise.all([
    Bun.write(
      gcloud,
      `#!${process.execPath}
const [resource, action, filter, ...flags] = process.argv.slice(2);
if (resource !== "logging" || action !== "read") process.exit(1);
if (!flags.includes("--view=fixture-view") && flags.includes("--limit=20") && filter.includes("every live server process serves one build")) {
  console.log("[]");
} else {
  if (!["--view=fixture-view", "--order=desc", "--limit=20000", "--format=json"].every((flag) => flags.includes(flag))) process.exit(1);
  const responses = ${JSON.stringify(responses)};
  if (!Object.hasOwn(responses, filter)) process.exit(1);
  console.log(JSON.stringify(responses[filter]));
}
`
    ),
    Bun.write(
      git,
      `#!${process.execPath}
if (process.argv.slice(2).join(" ") !== "merge-base --is-ancestor ${merge} ${server}") process.exit(1);
`
    ),
    Bun.write(
      preload,
      `let postRoll = false;
const askLists = ${JSON.stringify(askLists)};
const [a, b] = Object.keys(askLists);
globalThis.fetch = async (url, options) => {
  if (url.href === "https://api.datadoghq.com/api/v2/rum/events/search" && options?.method === "POST") {
    postRoll = true;
    const query = JSON.parse(options.body).filter.query;
    if (!${JSON.stringify(namedPresses.map(([, name]) => `"${name}"`))}.every((name) => query.includes(name))) throw new Error("Missing press name");
    return Response.json({ data: ${JSON.stringify(postExamples.map(({ mark }) => mark))}, meta: { status: "done" } });
  }
  if (url.href === "${origin}/api/v2/events?sort=-id&limit=1000" && options?.method === "GET") {
    return Response.json({ items: [] });
  }
  if (Object.hasOwn(askLists, url.href)) {
    if (postRoll || options?.method !== "GET" || options.headers.Authorization !== "Bearer fixture-journal") {
      throw new Error("Unexpected issue ask read");
    }
    if (url.href === b) {
      const [first] = askLists[b];
      switch (process.env.ASK_LIST_FIXTURE) {
        case "malformed": return Response.json([{ ...first, id: "private-not-an-id" }]);
        case "wrong-issue": return Response.json([{ ...first, issue_key: "${issues[0]}" }]);
        case "conflict": return Response.json([{ ...first, id: askLists[a][0].id }]);
      }
    }
    return Response.json(askLists[url.href]);
  }
  throw new Error("Unexpected fixture fetch");
};
`
    ),
    Bun.write(offline, NO_EXTERNAL_IO),
    Bun.write(postFile, postRequests.map(slogLine).join("\n")),
    Bun.write(
      historicalFile,
      [
        ...historicalRequests,
        { ...revalidation, jsonPayload: { ...revalidation.jsonPayload, web_build: undefined } },
      ]
        .map(slogLine)
        .join("\n")
    ),
  ]);
  await Promise.all([chmod(gcloud, 0o755), chmod(git, 0o755)]);
  const post = postRollFlags(origin, merge, server);
  const historical = [
    ...scopeFlags,
    "--from",
    stamp(window.from + 600_000),
    "--logs-from",
    stamp(window.from),
    "--to",
    stamp(window.to),
  ];
  const env = {
    PATH: directory,
    DATADOG_DISPATCH_RUM_READ: "fixture-rum",
    DISPATCH_TOKEN: "fixture-journal",
  };
  const [postCloud, postLocal] = await Promise.all([
    cli([...post, ...cloudFlags], env, preload),
    cli([...post, "--log-file", postFile], env, preload),
  ]);
  const [historyCloud, historyLocal, fileOnly] = await Promise.all([
    cli([...historical, "--dispatch-url", origin, ...cloudFlags], env, preload),
    cli([...historical, "--dispatch-url", origin, "--log-file", historicalFile], env, preload),
    cli([...historical, "--log-file", historicalFile], { ...env, DISPATCH_URL: origin }, offline),
  ]);
  for (const run of [postCloud, postLocal, historyCloud, historyLocal, fileOnly]) {
    expect(run.status).toBe(0);
    expect(run.stderr).toBe("");
    for (const secret of [
      uuid(2001),
      uuid(2101),
      uuid(9001),
      "private request body",
      "private ask text",
      "private-not-an-id",
    ]) {
      expect(run.stdout).not.toContain(secret);
    }
    checkRecord(run.stdout);
  }
  for (const run of [historyCloud, historyLocal]) {
    expect(run.stdout).toContain(`Issue A: ${issues[0]}`);
    expect(run.stdout).toContain(`Issue B: ${issues[1]}`);
  }
  const history = {
    ...logsFromFile(await Bun.file(historicalFile).text()),
    window: { from: window.from + 600_000, to: window.to },
    requestWindow: window,
    login,
    issues,
    events: [],
    marks: [],
    sources: evidence,
  };
  const askIssues = new Map<string, string>();
  for (const list of Object.values(askLists)) {
    for (const ask of list) askIssues.set(required(ask.id), ask.issue_key);
  }
  expect(makeReport({ ...history, askIssues }).coverage.historicalAskAnswers).toEqual({
    listsRead: true,
    counts: {
      configured: { requests: 43, unassigned: 1 },
      all: { requests: 81, unassigned: 2 },
    },
  });
  expect(makeReport(history).coverage.historicalAskAnswers).toEqual({
    listsRead: false,
    counts: {
      configured: { requests: 43, unassigned: 43 },
      all: { requests: 81, unassigned: 81 },
    },
  });
  const titles = {
    "inbox-open": "Inbox open row",
    "issue-a-answer": "Issue A answer ask",
    "issue-a-comment": "Issue A post comment",
    "issue-b-answer": "Issue B answer ask",
    "issue-b-comment": "Issue B post comment",
    "live-send": "Agent live Send",
  };
  for (const [step, , , route, method, , offset] of namedPresses) {
    const base = pressServerBase(step);
    for (const [group, n, median, p90, last] of pressRanks[step]) {
      const cohort = group === "configured" ? "Configured login" : "All people";
      const title = titles[step];
      const postRoute = step === "inbox-open" ? ROUTES.live : route;
      const endpointFigures =
        step === "live-send" ? [n, 80, 80, 80] : [n, base + median, base + p90, base + last];
      const ranked = required(
        postRequests.find(({ insertId }) => insertId === `press-${step}-${p90}`)
      );
      for (const [part, figures] of [
        ["Whole step", [n, offset + median, offset + p90, offset + last]],
        [`Server ${method} ${postRoute}`, endpointFigures],
      ] as const) {
        const cloudRow = timingRow(postCloud.stdout, title, part, cohort);
        const fileRow = timingRow(postLocal.stdout, title, part, cohort);
        expect(cloudRow).toContain(`| ${figures.join(" | ")} |`);
        expect(fileRow.split("|").slice(1, 10)).toEqual(cloudRow.split("|").slice(1, 10));
        const evidence = decodeURIComponent(cloudRow);
        expect(evidence).toContain(`insertId="${ranked.insertId}"`);
        expect(evidence).toContain(`@context.request_id:${ranked.jsonPayload.request_id}`);
      }
      for (const endpoint of step === "inbox-open" ? inboxPressRoutes : [route]) {
        const part = `Server ${method} ${endpoint}`;
        const cloudRow = timingRow(historyCloud.stdout, title, part, cohort);
        const fileRow = timingRow(historyLocal.stdout, title, part, cohort);
        expect(cloudRow).toContain(`| ${endpointFigures.join(" | ")} |`);
        expect(cloudRow).toContain(
          `| Unattributed | ${stamp(window.from)} to ${stamp(window.to)} |`
        );
        expect(fileRow.split("|").slice(1, 10)).toEqual(cloudRow.split("|").slice(1, 10));
        const offlineRow = timingRow(fileOnly.stdout, title, part, cohort);
        if (route === ROUTES.askAnswer) {
          expect(offlineRow).toContain("| 0 | — | — | — |");
        } else {
          expect(offlineRow.split("|").slice(1, 10)).toEqual(cloudRow.split("|").slice(1, 10));
        }
      }
      expect(timingRow(historyCloud.stdout, title, "Whole step", cohort)).toContain(
        "| 0 | — | — | — |"
      );
    }
  }
  for (const run of [postCloud, postLocal]) {
    expect(
      timingRow(run.stdout, "Agent live first screen", "Server GET session messages", "All people")
    ).toContain("| 39 | 31 | 47 | 50 |");
  }
  for (const run of [historyCloud, historyLocal]) {
    expect(
      timingRow(run.stdout, "Agent live first screen", "Server GET session messages", "All people")
    ).toContain("| 40 | 30.5 | 46 | 50 |");
  }
  expect(deliveryRow(historyCloud.stdout, deliveryParts[0], "All people")).toContain(
    "| 0 | — | — | — |"
  );
  for (const variant of ["malformed", "wrong-issue", "conflict"]) {
    const run = await cli(
      [...historical, "--dispatch-url", origin, "--log-file", historicalFile],
      { ...env, ASK_LIST_FIXTURE: variant },
      preload
    );
    expect(run.status).toBe(2);
    expect(run.stderr).not.toContain("private-not-an-id");
    expect(run.stdout).toBe("");
  }
});

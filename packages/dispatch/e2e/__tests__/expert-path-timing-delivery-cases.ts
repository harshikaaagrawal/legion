import { expect, test } from "bun:test";
import { join } from "node:path";
import { displayMilliseconds } from "../../scripts/expert-path/expert-path-browser";
import { deliveryMatches } from "../../scripts/expert-path/expert-path-delivery";
import {
  logsFromFile,
  projectMark,
  ROUTES,
  stamp,
} from "../../scripts/expert-path/expert-path-inputs";
import { checkRecord, renderReport } from "../../scripts/expert-path/expert-path-record";
import { makeReport } from "../../scripts/expert-path/expert-path-report";
import {
  allSteps,
  build,
  cli,
  deliveryLogs,
  deliveryParts,
  deliveryRow,
  dirs,
  evidence,
  figures,
  issues,
  journal,
  live,
  login,
  markEnvelope,
  readFlags,
  required,
  scope,
  slogLine,
  userTurn,
  uuid,
  window,
} from "./expert-path-timing-fixtures";

test("Send joins by message and session; an eligible Send without accept stays a 60 s bound", () => {
  const input = allSteps();
  const at = window.from + 400_000;
  const session = "session-censored";
  const message = uuid(50);
  input.events.push(journal(200, at, "message.created", session, message, login));
  input.events.push(journal(201, at + 2, "message.delivery", session, message, login));
  input.events.push(journal(202, at - 100, "message.accepted", session, message, login));
  input.events.push(journal(203, at + 20, "message.accepted", "other-session", message, login));
  input.events.push(journal(204, at + 15, "message.accepted", session, uuid(51), login));
  input.events.push(journal(205, at + 70_000, "message.accepted", session, message, login, 2));
  input.marks.push(
    required(
      projectMark(
        markEnvelope("unrelated-send", at + 80, "dispatch.send", live, login, {
          message_id: uuid(51),
          duration_ms: 8,
          request_attempts: 1,
          send_view: live,
        }),
        scope
      )
    )
  );
  const matches = deliveryMatches(input.events, window.to, input.transcript);
  expect(matches[0]).toMatchObject({
    status: "accepted",
    accept: { id: 5 },
    turn: { session: "session-1" },
  });
  expect(matches.find((row) => row.send.message === message)).toMatchObject({
    status: "censored",
    late: true,
    accept: undefined,
  });
  const { rows, coverage } = makeReport(input);
  expect(figures(rows, "delivery", "configured").count).toBe(20);
  expect(coverage.journal.configured).toMatchObject({
    sends: 21,
    accepted: 20,
    censored: 1,
    late: 1,
  });
  expect(coverage.transcript.configured).toMatchObject({ accepts: 20, matched: 20, unknown: 0 });
  expect(coverage.send?.configured).toEqual({
    marks: 21,
    matched: 20,
    multipleAttempts: 0,
    unmatched: 1,
  });
});

test("a Send answered off-page uses its press route but multiple HTTP attempts give no time", () => {
  const input = allSteps();
  const send = required(input.marks.find((mark) => mark.id === "send-1"));
  expect(send.view).toBe(live);
  const { rows, coverage } = makeReport({
    ...input,
    marks: input.marks.map((mark) => (mark === send ? { ...mark, requestAttempts: 2 } : mark)),
  });
  expect(figures(rows, "delivery", "configured").count).toBe(19);
  expect(figures(rows, "delivery", "configured", "Browser press to Send request").count).toBe(19);
  expect(figures(rows, "delivery", "configured", "Accept to transcript user turn").count).toBe(20);
  expect(coverage.send?.configured).toEqual({
    marks: 20,
    matched: 19,
    multipleAttempts: 1,
    unmatched: 0,
  });
});

test("the same first transcript row cannot time two accepts; stale and unknown hosts give no time", () => {
  const input = allSteps();
  const accepted = required(input.events.find((row) => row.kind === "accept"));
  const overlap = journal(
    300,
    accepted.at + 1,
    "message.accepted",
    accepted.session,
    uuid(90),
    login
  );
  const otherTurn = required(input.transcript.turns[1]);
  input.transcript.stale.add(otherTurn.host);
  // Only the second session uses the stale host.
  input.transcript.turns[0] = userTurn(accepted.session, accepted.at + 20, 1, "current");
  const matches = deliveryMatches([...input.events, overlap], window.to, input.transcript);
  expect(matches[0]?.turn).toBe("ambiguous");
  expect(matches[1]?.turn).toBe("stale");
  const noCoverage = deliveryMatches(input.events, window.to, { ...input.transcript, turns: [] });
  expect(noCoverage[0]?.turn).toBe("unknown");
});

test("display recomputes publish, relay, half round trip and draw and counts missing publish apart", () => {
  const input = allSteps();
  const at = window.from + 500;
  const display = required(input.marks.find((mark) => mark.name === "dispatch.display"));
  expect(displayMilliseconds(display)).toBe(21);
  for (const [reason, user] of [
    ["missing_publish", login],
    ["missing_relay", login],
    ["missing_rtt", "other@example.test"],
    ["invalid_timing", login],
    ["unrecognized", login],
  ] as const) {
    input.marks.push(
      required(
        projectMark(
          markEnvelope(reason, at, "dispatch.display-missing", live, user, { reason, count: 1 }),
          scope
        )
      )
    );
  }
  const frameBound = { ...display, at, id: "frame-bound", render: "frame_bound" as const };
  input.marks.push(frameBound);
  expect(displayMilliseconds({ ...display, published: undefined })).toBeUndefined();
  const summary = makeReport(input);
  const { rows, coverage } = summary;
  expect(figures(rows, "display", "configured").count).toBe(20);
  expect(figures(rows, "display", "configured", "Draw estimate").count).toBe(1);
  expect(figures(rows, "display", "configured", "Arrival to draw").count).toBe(20);
  expect(figures(rows, "display", "configured", "Arrival to draw estimate").count).toBe(1);
  expect(coverage.display?.configured).toEqual({
    marks: 25,
    observed: 20,
    bounded: 1,
    excluded: 4,
    missingPublish: 1,
    missingRelay: 1,
    missingRoundTrip: 0,
    invalid: 1,
    unrecognized: 1,
  });
  expect(coverage.display?.all).toMatchObject({ marks: 46, excluded: 5, missingRoundTrip: 1 });
  checkRecord(renderReport(summary, [], []));
});

test("delivery log parts rank exact evidence for both cohorts with no transcript", async () => {
  const entries = Array.from({ length: 40 }, (_, i) =>
    deliveryLogs(
      i + 1,
      i === 19 ? { listener: { time: "2026-01-01T19:01:40.100750001-05:00" } } : {}
    )
  ).flat();
  const invalid = deliveryLogs(21, {
    listener: { time: "2026-02-30T19:01:45.102750001-05:00" },
  })[2];
  entries.push({ ...invalid, insertId: "invalid-calendar" });
  const raw = entries.map(slogLine);
  const directory = dirs();
  const local = join(directory, "delivery.log");
  const structured = join(directory, "delivery.json");
  await Bun.write(local, raw.join("\n"));
  await Bun.write(structured, JSON.stringify(entries));
  const [textRun, jsonRun] = await Promise.all([
    cli([...readFlags, "--log-file", local]),
    cli([...readFlags, "--log-file", structured]),
  ]);
  // Accept entry is 60.5 + 3n, store is 30.25 + n and estimated receipt is 55.25 + 2n.
  // The offset on listener 20 crosses midnight and adds 0.500001 ms to its interval.
  // The two middle listener intervals for all people are then 50.500001 and 51 ms.
  const expectedFigures = [
    [92, 114.5, 120.5, 122, 168.5, 180.5],
    [40.75, 48.25, 50.25, 50.75, 66.25, 70.25],
    [35.5, 43, 45, 45.5, 61, 65],
    [15.75, 23.25, 25.25, 25.75, 41.25, 45.25],
    [40.5, 48, 50.500001, 50.7500005, 66, 70],
  ];
  for (const run of [textRun, jsonRun]) {
    expect(run.status).toBe(0);
    expect(run.stderr).toBe("");
    expect(run.stdout).not.toContain("- Transcript user turns:");
    expect(run.stdout).not.toContain("private example");
    expect(run.stdout).not.toContain("payload_summary");
    checkRecord(run.stdout);
    for (const [i, part] of deliveryParts.entries()) {
      const [expertMedian, expertP90, expertMax, allMedian, allP90, allMax] = required(
        expectedFigures[i]
      );
      expect(deliveryRow(run.stdout, part, "Configured login")).toContain(
        `| 20 | ${expertMedian} | ${expertP90} | ${expertMax} |`
      );
      expect(deliveryRow(run.stdout, part, "All people")).toContain(
        `| 40 | ${allMedian} | ${allP90} | ${allMax} |`
      );
    }
  }
  const ranked = deliveryRow(jsonRun.stdout, deliveryParts[4], "Configured login");
  expect(ranked).toContain(
    "request:send-18, request:accept-18, listener:00000000000000000000000000000012:session-18"
  );
  const estimated = deliveryRow(jsonRun.stdout, deliveryParts[2], "All people");
  expect(estimated).toContain("request:send-36, request:accept-36");
  expect(estimated).not.toContain("listener:");
});

test("a keyed replay cannot time delivery when the original Send is outside the log window", () => {
  const [original, accept, listener] = deliveryLogs(1);
  const v1Replay = slogLine({
    timestamp: original.timestamp,
    jsonPayload: {
      ...original.jsonPayload,
      route: ROUTES.live,
      path: "/api/v1/agents/session-1/messages",
      message_id: undefined,
      envoy_envelope_id: undefined,
    },
  });
  const v2Replay = JSON.stringify({
    ...original,
    jsonPayload: { ...original.jsonPayload, message_id: undefined, envoy_envelope_id: undefined },
  });
  const outsideWindow = { ...original, timestamp: stamp(window.from - 1) };
  for (const replay of [v1Replay, v2Replay]) {
    const rest = [replay, JSON.stringify(accept), JSON.stringify(listener)];
    const cases = [
      { lines: rest, count: 0 },
      { lines: [JSON.stringify(outsideWindow), ...rest], count: 0 },
      { lines: [JSON.stringify(original), ...rest], count: 1 },
    ];
    for (const { lines, count } of cases) {
      const { rows } = makeReport({
        ...logsFromFile(lines.join("\n")),
        window,
        login,
        issues,
        build,
        events: [],
        marks: [],
        sources: evidence,
      });
      for (const part of deliveryParts) {
        expect(figures(rows, "delivery", "all", part).count).toBe(count);
      }
    }
  }
});

test("delivery log coverage counts absent, invalid, and unjoined evidence without inventing time", () => {
  const absent = deliveryLogs(1, {
    accept: { envoy_stored_at: undefined, plugin_receipt_to_accept_ms: undefined },
  });
  const partial = deliveryLogs(2, { accept: { plugin_receipt_to_accept_ms: undefined } });
  const malformed = deliveryLogs(3, { accept: { plugin_receipt_to_accept_ms: "8.25" } });
  const badOrder = deliveryLogs(4, { accept: { plugin_receipt_to_accept_ms: 1000 } });
  const wrongEnvelope = deliveryLogs(5, {
    listener: { event_id: "ffffffffffffffffffffffffffffffff" },
  });
  const wrongSession = deliveryLogs(6, { listener: { target_session: "other-session" } });
  const duplicateListener = deliveryLogs(7);
  const noEnvelope = deliveryLogs(8, { send: { envoy_envelope_id: undefined } });
  const listenerBeforeStore = deliveryLogs(9, {
    listener: { time: stamp(window.from + 5000 * 9) },
  });
  const acceptBeforeSend = deliveryLogs(10, { accept: { elapsed_ms: 200 } });
  const notCommitted = deliveryLogs(11, { accept: { message_id: undefined } });
  const wrongAcceptSession = deliveryLogs(12, { accept: { caller: "other-session" } });
  const wrongAcceptMessage = deliveryLogs(13, { accept: { message_id: uuid(1) } });
  const wrongBuild = deliveryLogs(14, { send: { web_build: "/assets/index-other.js" } });
  const duplicateSend = deliveryLogs(15);
  const laterAttempt = deliveryLogs(16, {
    accept: { path: `/api/v1/messages/${uuid(16)}/deliveries/2/accept` },
  });
  const accepted = deliveryLogs(21);
  const repeatedAccept = deliveryLogs(21, { accept: { message_id: undefined } });
  const { requests, listeners } = logsFromFile(
    JSON.stringify([
      ...absent,
      ...partial,
      ...malformed,
      ...badOrder,
      ...wrongEnvelope,
      ...wrongSession,
      ...duplicateListener,
      { ...duplicateListener[2], insertId: "duplicate-listener" },
      ...noEnvelope,
      ...listenerBeforeStore,
      ...acceptBeforeSend,
      ...notCommitted,
      ...wrongAcceptSession,
      ...wrongAcceptMessage,
      ...wrongBuild,
      ...duplicateSend,
      { ...duplicateSend[0], insertId: "duplicate-send" },
      ...laterAttempt,
      ...accepted,
      repeatedAccept[1],
    ])
  );
  const { rows, coverage } = makeReport({
    window,
    login,
    issues,
    build,
    requests,
    listeners,
    events: [],
    marks: [],
    sources: evidence,
  });
  const counts = {
    pairs: 10,
    missingTiming: 1,
    malformedTiming: 2,
    badOrder: 3,
    noEnvelope: 1,
    missingListener: 1,
    unmatchedListener: 1,
    ambiguousListener: 1,
  };
  expect(coverage.deliveryLogs.configured).toEqual(counts);
  expect(coverage.deliveryLogs.all).toEqual({ ...counts, pairs: 11 });
  for (const [i, part] of deliveryParts.entries()) {
    const count = required([9, 5, 5, 5, 1][i]);
    const missingFigures = { median: undefined, p90: undefined, max: undefined };
    expect(figures(rows, "delivery", "configured", part)).toEqual({ count, ...missingFigures });
    expect(figures(rows, "delivery", "all", part)).toEqual({ count: count + 1, ...missingFigures });
  }
  expect(figures(rows, "delivery", "all").count).toBe(0);
});

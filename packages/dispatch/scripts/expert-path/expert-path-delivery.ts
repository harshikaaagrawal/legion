import { AGENT_LIVE_PATH } from "../../web/src/app-route-paths";
import { TIMING_MARK } from "../../web/src/lib/timing-contract";
import {
  ACCEPT_WINDOW,
  inWindow,
  type JournalEvent,
  type ListenerRow,
  logElapsed,
  type Mark,
  type RequestRow,
  type Turn,
  type Window,
} from "./expert-path-inputs";
import {
  BUILD_UNKNOWN,
  type ByCohort,
  byCohort,
  CLOCK_UNKNOWN,
  COHORTS,
  type Collect,
  DATABASE_PART,
  DELIVERY_LOG_PARTS,
  type DeliveryLogCoverage,
  type Inputs,
  type JournalCoverage,
  PRIMARY,
  type RequestDelivery,
  SEND_PARTS,
  type SendCoverage,
  type Transcript,
  type TranscriptCoverage,
  TURN_PART,
} from "./expert-path-schema";

type TurnMatch = Turn | "unmatched" | "ambiguous" | "stale" | "unknown";

interface JournalDelivery {
  send: Send;
  accept: Accept | undefined;
  receipt: Receipt | undefined;
  status: keyof Omit<JournalCoverage, "sends" | "late">;
  late: boolean;
  turn: TurnMatch | undefined;
}

type Send = Extract<JournalEvent, { kind: "send" }>;
type Receipt = Extract<JournalEvent, { kind: "receipt" }>;
type Accept = Extract<JournalEvent, { kind: "accept" }>;
interface Thread {
  sends: Send[];
  receipts: Receipt[];
  accepts: Accept[];
}

function append<K, V>(map: Map<K, V[]>, key: K, value: V): void {
  const previous = map.get(key);
  if (previous === undefined) map.set(key, [value]);
  else previous.push(value);
}

// Keyed replies carry no Send telemetry. Two distinct original candidates are still ambiguous.
// The accept's message_id, not the 200 or the ID in the URL, proves a new commit.
export function matchDeliveryRequests(
  requests: Iterable<RequestRow>,
  window: Window,
  build: string | undefined
): RequestDelivery[] {
  const sends = new Map<string, RequestRow | null>();
  const accepts = new Map<string, RequestRow | null>();
  for (const row of requests) {
    const side = row.kind === "send" ? sends : row.committed ? accepts : undefined;
    if (side === undefined || !row.message || !row.session) continue;
    const key = `${row.message}/${row.session}`;
    side.set(key, side.has(key) ? null : row);
  }
  const pairs: RequestDelivery[] = [];
  for (const [key, send] of sends) {
    const accept = accepts.get(key);
    if (
      !send ||
      !accept ||
      (build !== undefined && send.build !== build) ||
      (send.build !== undefined && accept.build !== undefined && send.build !== accept.build)
    )
      continue;
    const at = send.at - send.elapsed;
    if (inWindow(at, window)) pairs.push({ send, accept, at });
  }
  return pairs;
}

// Use the first row strictly after the accept in that session, unless another accept could
// share it. Include accepts outside the Send cohort. This estimates timing, not message identity.
function matchTurns(accepts: readonly Accept[], transcript?: Transcript) {
  const result = new Map<number, TurnMatch>();
  if (transcript === undefined) return result;
  const bySession = new Map<string, Turn[]>();
  for (const row of transcript.turns) append(bySession, row.session, row);
  for (const list of bySession.values()) list.sort((a, b) => a.at - b.at || a.seq - b.seq);
  const acceptTimes = new Map<string, Set<number>>();
  for (const { session, at } of accepts) {
    const times = acceptTimes.get(session);
    if (times === undefined) acceptTimes.set(session, new Set([at]));
    else times.add(at);
  }
  const competing = new Map<Turn, Accept[]>();
  for (const accept of accepts) {
    const turns = bySession.get(accept.session);
    // Find the first row strictly after the accept. A same-millisecond turn cannot prove order.
    let low = 0;
    let high = turns?.length ?? 0;
    while (low < high) {
      const mid = Math.floor((low + high) / 2);
      if ((turns?.[mid]?.at ?? Infinity) <= accept.at) low = mid + 1;
      else high = mid;
    }
    const next = turns?.[low];
    const load = next === undefined ? undefined : transcript.loadedAt?.get(next.host);
    if (
      next !== undefined &&
      (load === undefined ? transcript.stale.has(next.host) : load < next.at)
    ) {
      result.set(accept.id, "stale");
    } else if (transcript.unknownWarning || (next && transcript.unknown.has(next.host))) {
      result.set(accept.id, "unknown");
    } else if (
      turns?.[low - 1]?.at === accept.at ||
      (next && (turns?.[low + 1]?.at === next.at || acceptTimes.get(accept.session)?.has(next.at)))
    ) {
      result.set(accept.id, "ambiguous");
    } else if (next !== undefined) {
      append(competing, next, accept);
    } else {
      const known = turns?.[0]?.host;
      result.set(
        accept.id,
        known === undefined || transcript.unknown.has(known)
          ? "unknown"
          : transcript.stale.has(known)
            ? "stale"
            : "unmatched"
      );
    }
  }
  for (const [row, owners] of competing) {
    for (const accept of owners) result.set(accept.id, owners.length === 1 ? row : "ambiguous");
  }
  return result;
}

export function deliveryMatches(
  events: readonly JournalEvent[],
  observedThrough?: number,
  transcript?: Transcript
): JournalDelivery[] {
  const threads = new Map<string, Thread>();
  const accepts: Accept[] = [];
  for (const event of events) {
    let thread = threads.get(event.message);
    if (thread === undefined) {
      thread = { sends: [], receipts: [], accepts: [] };
      threads.set(event.message, thread);
    }
    if (event.kind === "send") thread.sends.push(event);
    else if (event.kind === "receipt") thread.receipts.push(event);
    else {
      accepts.push(event);
      thread.accepts.push(event);
    }
  }
  const turns = matchTurns(accepts, transcript);
  return [...threads.values()].flatMap((thread) => {
    const send = thread.sends[0];
    if (send === undefined || thread.sends.length !== 1) return [];
    const uniqueAccepts = thread.accepts.filter(
      (row) => row.session === send.session && row.at >= send.at
    );
    const accept =
      uniqueAccepts.length === 1 && uniqueAccepts[0]?.attempt === 1 ? uniqueAccepts[0] : undefined;
    const firstReceipts = thread.receipts.filter(
      (row) =>
        row.session === send.session &&
        row.at >= send.at &&
        row.at <= send.at + ACCEPT_WINDOW &&
        row.attempt === 1
    );
    const receipt = firstReceipts.length === 1 ? firstReceipts[0] : undefined;
    const eligible = accept !== undefined || receipt?.mode === "aside" || receipt?.mode === "steer";
    const matched =
      accept !== undefined && accept.at - send.at <= ACCEPT_WINDOW && receipt?.mode !== "btw";
    const late =
      uniqueAccepts.some((row) => row.attempt > 1 || row.at > send.at + ACCEPT_WINDOW) ||
      thread.receipts.some(
        (row) => row.session === send.session && row.attempt > 1 && row.at >= send.at
      );
    const mature = observedThrough !== undefined && send.at + ACCEPT_WINDOW < observedThrough;
    const status: JournalDelivery["status"] = matched
      ? "accepted"
      : uniqueAccepts.length > 1 || (accept && receipt?.mode === "btw")
        ? "conflicting"
        : eligible
          ? mature
            ? "censored"
            : "notObserved"
          : receipt?.mode === "btw"
            ? "btw"
            : "unknownMode";
    return [
      {
        send,
        accept: matched ? accept : undefined,
        receipt,
        status,
        late,
        turn: matched && accept ? turns.get(accept.id) : undefined,
      },
    ];
  });
}

export function collectDeliveryLogs(
  input: Inputs,
  pairs: readonly RequestDelivery[],
  collect: Collect
): ByCohort<DeliveryLogCoverage> {
  const requestWindow = input.requestWindow ?? input.window;
  const byEnvelope = new Map<string, ListenerRow[]>();
  for (const row of input.listeners) append(byEnvelope, row.envelope, row);
  const coverage = byCohort<DeliveryLogCoverage>(() => ({
    pairs: 0,
    missingTiming: 0,
    malformedTiming: 0,
    badOrder: 0,
    noEnvelope: 0,
    missingListener: 0,
    unmatchedListener: 0,
    ambiguousListener: 0,
  }));
  const builds = new Set(pairs.map(({ send }) => send.build ?? BUILD_UNKNOWN));
  if (pairs.length === 0) builds.add(input.build ?? BUILD_UNKNOWN);
  for (const build of builds) {
    for (const [part, source] of Object.values(DELIVERY_LOG_PARTS)) {
      collect(
        "delivery",
        part,
        build,
        `${source}. No usable timing in the selected logs.`,
        undefined,
        requestWindow
      );
    }
  }
  for (const { send, accept, at } of pairs) {
    const build = send.build ?? BUILD_UNKNOWN;
    const counts =
      send.caller === input.login ? [coverage.all, coverage.configured] : [coverage.all];
    const { acceptTiming } = accept;
    const sendToAccept =
      logElapsed(accept.handlerTime, send.handlerTime) + send.elapsed - accept.elapsed;
    const candidates = send.envelope === undefined ? undefined : byEnvelope.get(send.envelope);
    let listener: ListenerRow | undefined;
    let ambiguous = false;
    if (candidates !== undefined) {
      for (const candidate of candidates) {
        if (candidate.session !== send.session) continue;
        if (listener !== undefined) {
          ambiguous = true;
          listener = undefined;
          break;
        }
        listener = candidate;
      }
    }
    for (const count of counts) {
      ++count.pairs;
      if (acceptTiming === "missing") ++count.missingTiming;
      if (acceptTiming === "malformed") ++count.malformedTiming;
      if (send.envelope === undefined) ++count.noEnvelope;
      else if (candidates === undefined) ++count.missingListener;
      else if (ambiguous) ++count.ambiguousListener;
      else if (listener === undefined) ++count.unmatchedListener;
    }

    let badOrder = sendToAccept < 0;
    if (!badOrder) {
      const evidence = [input.sources.request(send), input.sources.request(accept)];
      const sample = { at, login: send.caller, evidence };
      const add = ([part, source]: readonly [string, string], ms: number, ref?: ListenerRow) =>
        collect(
          "delivery",
          part,
          build,
          source,
          {
            ...sample,
            ms,
            evidence: ref === undefined ? evidence : [...evidence, input.sources.listener(ref)],
          },
          requestWindow
        );
      add(DELIVERY_LOG_PARTS.total, sendToAccept);
      if (typeof acceptTiming === "object") {
        const { storedAt, receiptToAccept } = acceptTiming;
        const storeFromExit = logElapsed(storedAt, send.handlerTime);
        const sendToStore = storeFromExit + send.elapsed;
        const storeWithinSend = sendToStore >= 0 && storeFromExit <= 0;
        const storeToAccept = logElapsed(accept.handlerTime, storedAt) - accept.elapsed;
        const storeToReceipt = storeToAccept - receiptToAccept;
        if (!storeWithinSend || storeToReceipt < 0) badOrder = true;
        else {
          add(DELIVERY_LOG_PARTS.store, sendToStore);
          add(DELIVERY_LOG_PARTS.receipt, storeToReceipt);
          add(DELIVERY_LOG_PARTS.accept, receiptToAccept);
        }
        if (listener !== undefined && storeWithinSend && storeToAccept >= 0) {
          const storeToListener = logElapsed(listener.completedAt, storedAt);
          if (storeToListener < 0) badOrder = true;
          else add(DELIVERY_LOG_PARTS.listener, storeToListener, listener);
        }
      }
    }
    if (badOrder) for (const count of counts) ++count.badOrder;
  }
  return coverage;
}

function countJournalMatch(
  journal: JournalCoverage,
  transcript: TranscriptCoverage,
  match: JournalDelivery
): void {
  ++journal.sends;
  if (match.late) ++journal.late;
  ++journal[match.status];
  if (match.accept === undefined) return;
  ++transcript.accepts;
  const { turn } = match;
  if (typeof turn === "object") ++transcript.matched;
  else ++transcript[turn ?? "unknown"];
}

export function collectJournalDelivery(input: Inputs, collect: Collect) {
  const matches = deliveryMatches(input.events, input.journalObservedThrough, input.transcript);
  const deliveries = new Map<string, JournalDelivery>();
  const journal = byCohort<JournalCoverage>(() => ({
    sends: 0,
    accepted: 0,
    censored: 0,
    notObserved: 0,
    unknownMode: 0,
    btw: 0,
    conflicting: 0,
    late: 0,
  }));
  const transcript = byCohort<TranscriptCoverage>(() => ({
    accepts: 0,
    matched: 0,
    ambiguous: 0,
    unmatched: 0,
    stale: 0,
    unknown: 0,
  }));
  collect(
    "delivery",
    DATABASE_PART,
    CLOCK_UNKNOWN,
    "Dispatch event log: no matched events in selected input"
  );
  collect(
    "delivery",
    TURN_PART,
    CLOCK_UNKNOWN,
    "Transcript metadata and event log: no user turns for a session-and-time estimate"
  );
  for (const match of matches) {
    const { send, accept, turn } = match;
    deliveries.set(send.message, match);
    if (!inWindow(send.at, input.window)) continue;
    countJournalMatch(journal.all, transcript.all, match);
    if (send.login === input.login)
      countJournalMatch(journal.configured, transcript.configured, match);
    if (accept === undefined) continue;
    const evidence = [input.sources.journal(send), input.sources.journal(accept)];
    const sample = { at: send.at, login: send.login, evidence };
    collect(
      "delivery",
      DATABASE_PART,
      CLOCK_UNKNOWN,
      "Dispatch event log: two timestamps on its database clock",
      { ...sample, ms: accept.at - send.at }
    );
    if (typeof turn === "object") {
      collect(
        "delivery",
        TURN_PART,
        CLOCK_UNKNOWN,
        "Transcript metadata and event log: session-and-time estimate of elapsed time across clocks",
        {
          ...sample,
          ms: turn.at - accept.at,
          evidence: [...evidence, input.sources.transcript(turn)],
        }
      );
    }
  }
  const hosts = input.transcript;
  const transcriptHosts =
    hosts === undefined
      ? undefined
      : {
          stale: hosts.stale,
          unknown: hosts.unknown,
          warnedStale: hosts.warnedStale,
          unknownWarning: hosts.unknownWarning,
        };
  return { deliveries, journal, transcript, transcriptHosts };
}

function collectSendEstimate(
  input: Inputs,
  collect: Collect,
  mark: Mark,
  match: JournalDelivery | undefined,
  request: RequestRow | undefined,
  answer: RequestRow | undefined
): boolean {
  const { send, accept, turn } = match ?? {};
  if (
    !send ||
    !accept ||
    !request ||
    !answer ||
    request.caller !== mark.login ||
    send.login !== mark.login ||
    request.session !== send.session ||
    answer.session !== send.session ||
    request.build !== mark.build ||
    mark.view !== AGENT_LIVE_PATH ||
    mark.requestAttempts !== 1 ||
    mark.elapsed === undefined ||
    mark.elapsed <= 0 ||
    typeof turn !== "object"
  )
    return false;
  // The request line is written on exit, and accept can finish before Send exits. Use the
  // reconstructed Send entry and the acceptance event, not a sum of overlapping handlers.
  const start = request.at - request.elapsed;
  if (
    !inWindow(start, input.window) ||
    send.at < start ||
    send.at > request.at ||
    accept.at < answer.at - answer.elapsed ||
    accept.at > answer.at ||
    Math.abs(mark.at - request.at) > ACCEPT_WINDOW
  )
    return false;
  const evidence = [
    input.sources.rum(mark),
    input.sources.request(request),
    input.sources.request(answer),
    input.sources.journal(send),
    input.sources.journal(accept),
    input.sources.transcript(turn),
  ];
  const sample = { at: start, login: mark.login, evidence };
  collect(
    "delivery",
    PRIMARY,
    mark.build,
    "RUM, request and event logs, and transcript: Send-to-turn session-and-time estimate across clocks",
    { ...sample, ms: mark.elapsed + (turn.at - start) }
  );
  collect("delivery", SEND_PARTS.pressToRequest, mark.build, `RUM ${TIMING_MARK.send}`, {
    ...sample,
    ms: mark.elapsed,
  });
  collect("delivery", SEND_PARTS.handler, mark.build, "Request log: handler elapsed milliseconds", {
    ...sample,
    ms: request.elapsed,
  });
  collect(
    "delivery",
    SEND_PARTS.pressToAccept,
    mark.build,
    "RUM and request/event log: Dispatch acceptance before the session user turn",
    { ...sample, ms: mark.elapsed + (accept.at - start) }
  );
  return true;
}

export function collectSend(
  input: Inputs,
  marks: readonly Mark[],
  deliveries: ReadonlyMap<string, JournalDelivery>,
  collect: Collect
): ByCohort<SendCoverage> | undefined {
  if (input.build === undefined) return;
  const sendRequests = new Map<string, RequestRow[]>();
  const acceptRequests = new Map<string, RequestRow[]>();
  for (const row of input.requests) {
    if (row.kind === "send" && row.message) append(sendRequests, row.message, row);
    if (row.kind === "accept" && row.message) append(acceptRequests, row.message, row);
  }
  const sendMarkCount = new Map<string, number>();
  for (const mark of marks) {
    if (mark.name === TIMING_MARK.send && mark.message)
      sendMarkCount.set(mark.message, (sendMarkCount.get(mark.message) ?? 0) + 1);
  }
  const coverage = byCohort<SendCoverage>(() => ({
    marks: 0,
    matched: 0,
    multipleAttempts: 0,
    unmatched: 0,
  }));
  for (const mark of marks) {
    if (mark.name !== TIMING_MARK.send) continue;
    const { message } = mark;
    let bucket: "matched" | "multipleAttempts" | "unmatched" = "unmatched";
    if (mark.view === AGENT_LIVE_PATH && message && (mark.requestAttempts ?? 0) > 1) {
      bucket = "multipleAttempts";
    } else if (message && sendMarkCount.get(message) === 1) {
      const sends = sendRequests.get(message);
      const accepts = acceptRequests.get(message);
      if (
        collectSendEstimate(
          input,
          collect,
          mark,
          deliveries.get(message),
          sends?.length === 1 ? sends[0] : undefined,
          accepts?.length === 1 ? accepts[0] : undefined
        )
      ) {
        bucket = "matched";
      }
    }
    for (const cohort of COHORTS) {
      if (cohort === "configured" && mark.login !== input.login) continue;
      ++coverage[cohort].marks;
      ++coverage[cohort][bucket];
    }
  }
  return coverage;
}

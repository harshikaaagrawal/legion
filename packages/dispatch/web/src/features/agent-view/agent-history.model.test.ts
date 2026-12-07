import { expect, test } from "bun:test";
import {
  AGENT_STREAM_TRANSCRIPT_SEQ,
  type AgentStreamFrame,
  type AgentStreamReplay,
  type AgentStreamReplayNeededFrame,
} from "@legion/contracts";

import * as reducer from "./agent-history";
import { applyFrame, EMPTY_CONVERSATION } from "./conversation";

const {
  acceptHistoryPage,
  acceptHistoryReplay,
  anchorPendingGap,
  beginHistoryPage,
  EMPTY_HISTORY,
  finishHistoryProbe,
  pauseHistory,
  rejectHistoryPage,
} = reducer;

type HistoryPageRead = reducer.HistoryPageRead;
type HistoryPress = reducer.HistoryPress;
type Transcript = Parameters<typeof acceptHistoryReplay>[0];
type Turn = Extract<AgentStreamFrame, { kind: "message" }>;
type ToolResult = Extract<AgentStreamFrame, { kind: "tool-result" }>;
type JournalRecord = Turn | ToolResult;

// One chain of append-only records, two host types, and at most eight events after mounting.
// A host publishes its journal a group at a time, in the order the session writes it, and puts each
// record into its ring, and into the transcript a page reads, only when it publishes it (`record`
// in pi-shared's `agent-stream.ts`), at the place its conversation order gives it
// (`placeRecords`); every reply reads what it holds in host order, by (at, tie). The turns journal
// is six turns, one per group. The records journal adds a batch of tool results and a steered
// message that the host sorts before the results and publishes after them, as Oh My Pi does: a
// reply taken before the steered message is published shows its neighbours side by side, and the
// message sorts between them once published. The follow-up journal adds a user message stamped
// while a tool runs and written after the next turn, as Oh My Pi writes a follow-up when the run
// would end: the host places it after that turn, so it sorts after every turn it published before.
// A replay can fit the ring or only its newest record. Each host has a fixed page size, in records;
// one plugin answers every page with no record and the other of two cursors.
// An outage event includes 0–2 offline writes before the next (separate) connection; a cut is a
// write whose link drops before the group's last live frame; a relay end drops the subscription,
// which the socket sends again at once.
// A restarted history-capable host keeps records without publishing them until a watch arms it.
// Reads settle in one event; auto and manual reads race for the same slot as in the hook.
const MAX_TURNS = 6;
const MAX_EVENTS = 8;
const MAX_RECORD_EVENTS = 8;
const MAX_WALK_EVENTS = 30;
function turnFrame(id: string, at: number): Turn {
  return {
    kind: "message",
    message: { at, id, parts: [{ text: id, type: "text" }], role: "user", streaming: false },
    seq: AGENT_STREAM_TRANSCRIPT_SEQ,
    v: 1,
  };
}

function assistantTurn(id: string, at: number, calls: readonly string[] = []): Turn {
  const turn = turnFrame(id, at);
  return {
    ...turn,
    message: {
      ...turn.message,
      parts:
        calls.length === 0
          ? turn.message.parts
          : calls.map((toolCallId) => ({
              argsText: "{}",
              toolCallId,
              toolName: "read",
              type: "tool-call",
            })),
      role: "assistant",
    },
  };
}

function toolResult(toolCallId: string, at: number): ToolResult {
  return {
    kind: "tool-result",
    result: { at, isError: false, output: `output ${toolCallId}`, toolCallId, toolName: "read" },
    seq: AGENT_STREAM_TRANSCRIPT_SEQ,
    v: 1,
  };
}

const bit = (at: number) => 1 << (at - 1);
const has = (mask: number, at: number) => (mask & bit(at)) !== 0;
// Processes number frames in disjoint ranges; the attachment itself takes the first number.
const sequence = (records: number, epoch: number, rank: number) => epoch * (records + 1) + rank;

const replayState = [
  { kind: "turn", running: true, seq: 21_001, stoppable: true, turnId: "running", v: 1 },
  {
    kind: "settings",
    model: "model/one",
    models: ["model/one"],
    reported: true,
    seq: 21_002,
    thinking: null,
    v: 1,
  },
  { contextWindow: 100, kind: "context", seq: 21_003, tokens: 20, v: 1 },
  { commands: [{ name: "compact", source: "builtin" }], kind: "commands", seq: 21_004, v: 1 },
] as const satisfies readonly AgentStreamFrame[];

/**
 * The host's conversation order (`ConversationOrder` in pi-shared's `agent-stream-history.ts`),
 * over records in the order the session writes them, which is the order the host publishes them
 * in. A user message stamped before the newest turn written before it takes that turn's `at` plus
 * one, so it sorts after every turn the host published before it; an assistant message counts as a
 * turn and keeps its stamp; a tool result neither moves nor counts; a moved message counts. The
 * host gives each record that one place live, in replays, in pages and in a restart's restore. The
 * model's stamps are whole milliseconds apart, so no tie decides a place.
 */
function placeRecords(written: readonly JournalRecord[]): JournalRecord[] {
  let newest: number | undefined;
  return written.map((frame) => {
    if (frame.kind === "tool-result") return frame;
    const { message } = frame;
    const at =
      message.role === "user" && newest !== undefined && message.at < newest
        ? newest + 1
        : message.at;
    newest = Math.max(newest ?? at, at);
    return at === message.at ? frame : { ...frame, message: { ...message, at } };
  });
}

/** The records the session wrote, `written`, in host order, by the place the host gave each
 *  (`placeRecords`), and the host index of each written record. Each frame is numbered in the
 *  order the session wrote it, as the host numbers what it publishes. */
function inHostOrder(written: readonly JournalRecord[]) {
  const placed = placeRecords(written.map((frame, index) => ({ ...frame, seq: index + 1 })));
  const records = [...placed].sort(
    (left, right) =>
      (left.kind === "message" ? left.message.at : left.result.at) -
      (right.kind === "message" ? right.message.at : right.result.at)
  );
  return { hostIndex: placed.map((frame) => records.indexOf(frame)), records };
}

interface Journal {
  readonly name: "turns" | "records" | "follow-up";
  /** Host order, by (at, tie), as a page or a restored ring reads the records from the session's
   *  transcript. A record's 1-based position in it is its position in the host's order. */
  readonly transcript: readonly JournalRecord[];
  /** Each publisher epoch's ring copies, in host order, numbered in the order the publisher sends
   *  them. */
  readonly stream: readonly (readonly JournalRecord[])[];
  /** The publication count after each group; a write publishes one whole group. */
  readonly ends: readonly number[];
  /** Each group's records, by host index, in the order the host publishes them. */
  readonly groups: readonly (readonly number[])[];
  /** Host indices in the order the host publishes them. */
  readonly order: readonly number[];
  /** Bit i, by publication count: the host has published record i, so its ring and its transcript
   *  hold it. */
  readonly published: readonly number[];
  /** Bit i: the host publishes record i after a record it sorts before. */
  readonly lateMask: number;
  /** Bit i: record i is a follow-up, a user message stamped before a turn the session wrote
   *  before it. */
  readonly followUps: number;
  /** The 1-based position of each turn, by id. */
  readonly positions: ReadonlyMap<string, number>;
  /** The index of the turn that called each result, by the result's index. */
  readonly callers: ReadonlyMap<number, number>;
  /** Bit i: record i is a turn. */
  readonly turnMask: number;
  /** Frames a replay carries after its records; they hold no journal position. */
  readonly state: readonly AgentStreamFrame[];
}

/** `written` in the order the session writes it; `sizes` counts the records of each group, which
 *  the host publishes in that order. */
function buildJournal(
  name: Journal["name"],
  written: readonly JournalRecord[],
  sizes: readonly number[],
  state: readonly AgentStreamFrame[]
): Journal {
  const { hostIndex, records } = inHostOrder(written);
  const groups = sizes.map((size, group) => {
    const first = sizes.slice(0, group).reduce((total, each) => total + each, 0);
    return hostIndex.slice(first, first + size);
  });
  const order = groups.flat();
  const rank: number[] = [];
  const published = [0];
  let lateMask = 0;
  for (const [offset, index] of order.entries()) {
    rank[index] = offset + 1;
    published.push(published[offset] | bit(index + 1));
    if (published[offset] >= bit(index + 1)) lateMask |= bit(index + 1);
  }
  let followUps = 0;
  let newestStamp: number | undefined;
  for (const [index, frame] of written.entries()) {
    if (frame.kind === "tool-result") continue;
    const { at, role } = frame.message;
    if (role === "user" && newestStamp !== undefined && at < newestStamp) {
      followUps |= bit(hostIndex[index] + 1);
    }
    newestStamp = Math.max(newestStamp ?? at, at);
  }
  const ends: number[] = [];
  for (const group of groups) ends.push((ends.at(-1) ?? 0) + group.length);
  const positions = new Map<string, number>();
  const calls = new Map<string, number>();
  const callers = new Map<number, number>();
  let turnMask = 0;
  for (const [index, frame] of records.entries()) {
    if (frame.kind === "tool-result") {
      const caller = calls.get(frame.result.toolCallId);
      if (caller !== undefined) callers.set(index, caller);
      continue;
    }
    positions.set(frame.message.id, index + 1);
    turnMask |= bit(index + 1);
    for (const part of frame.message.parts) {
      if (part.type === "tool-call") calls.set(part.toolCallId, index);
    }
  }
  return {
    callers,
    ends,
    followUps,
    groups,
    lateMask,
    name,
    order,
    positions,
    published,
    state,
    // Epoch 1 is the initial publisher. Every event in a walk can restart it.
    stream: Array.from({ length: MAX_WALK_EVENTS + 2 }, (_, epoch) =>
      records.map((frame, index) => ({
        ...frame,
        seq: sequence(records.length, epoch, rank[index]),
      }))
    ),
    transcript: records.map((frame) => ({ ...frame, seq: AGENT_STREAM_TRANSCRIPT_SEQ })),
    turnMask,
  };
}

const turnsJournal = buildJournal(
  "turns",
  Array.from({ length: MAX_TURNS }, (_, index) => turnFrame(`t${index + 1}`, index + 1)),
  Array.from({ length: MAX_TURNS }, () => 1),
  []
);
// Oh My Pi stamps a steered message when it is queued and writes it after the tool batch: the
// host sorts s1 after t2's tool call and before r1 and r2, and publishes it after them.
const recordsJournal = buildJournal(
  "records",
  [
    turnFrame("t1", 1_000),
    assistantTurn("t2", 2_000, ["r1", "r2"]),
    toolResult("r1", 2_011),
    toolResult("r2", 2_012),
    turnFrame("s1", 2_005),
    assistantTurn("t3", 3_000),
  ],
  [1, 1, 2, 1, 1],
  replayState
);
// Oh My Pi stamps a follow-up when it is queued, here while t2's tool runs, and writes it when the
// run would end, after t3: the host places f1 just after t3, the newest turn it wrote before it, so
// f1 sorts after every turn the host published before it. Stamped, it would sort before t3.
const followUpJournal = buildJournal(
  "follow-up",
  [
    turnFrame("t1", 1_000),
    assistantTurn("t2", 2_000, ["r1"]),
    toolResult("r1", 2_011),
    assistantTurn("t3", 3_000),
    turnFrame("f1", 2_020),
    assistantTurn("t4", 4_000),
  ],
  [1, 1, 2, 1, 1],
  []
);
const journals = {
  "follow-up": followUpJournal,
  records: recordsJournal,
  turns: turnsJournal,
} as const;

interface Host {
  readonly journal: Journal;
  readonly pageable: boolean;
  /** A faulty plugin answers every page with no record and the other of two cursors. */
  readonly pager: "journal" | "alternating";
  readonly pageSize: number;
  /** How many records the host has published, in publication order. */
  readonly count: number;
  readonly epoch: number;
  /** The publication count this publisher's ring starts at; 0 once restored. */
  readonly ringStart: number;
  readonly watched: boolean;
  readonly unwatchedThrough?: number;
}

/** The index of the next group the host writes; the journal's group count once it wrote all. */
const nextGroup = ({ count, journal }: Host) => journal.ends.indexOf(count) + 1;

function append(host: Host, groups: number): Host {
  if (groups === 0) return host;
  const end = host.journal.ends[nextGroup(host) + groups - 1];
  return host.watched
    ? { ...host, count: end }
    : {
        ...host,
        count: end,
        unwatchedThrough: sequence(host.journal.transcript.length, host.epoch, end),
      };
}

/** Bit i: the host holds record i. */
const publishedMask = ({ count, journal }: Host) => journal.published[count];

/** The 1-based host positions of the records `mask` names, in host order. */
function positionsOf(mask: number): number[] {
  const found: number[] = [];
  for (let rest = mask; rest !== 0; rest &= rest - 1) found.push(32 - Math.clz32(rest & -rest));
  return found;
}

/** The host position of the newest record the host holds, by host order; 0 when it holds none. */
const newest = (host: Host) => 32 - Math.clz32(publishedMask(host));

/**
 * A record published now sorts between two records the host already holds, so the record after it
 * no longer follows the record a reply showed before it: that proof ends, as the host's own order
 * says. `since` is the publication count before the write.
 */
function unprove(proof: number, host: Host, since: number): number {
  const { order, published } = host.journal;
  const held = publishedMask(host);
  const fresh = held & ~published[since];
  let kept = proof;
  for (const index of order.slice(since, host.count)) {
    // The first record held before this write that sorts after the new one.
    const following = held & ~fresh & -(bit(index + 1) << 1);
    kept &= ~(following & -following);
  }
  return kept;
}

function armingNotice(host: Host): AgentStreamReplayNeededFrame | undefined {
  if (host.watched || host.unwatchedThrough === undefined) return;
  return { kind: "replay-needed", seq: host.unwatchedThrough, v: 1 };
}

// Only the host translates these tokens. A cursor names the host index of the record it was issued
// before; a tail cursor has no fixed position; a restart invalidates every kind. The reducer gets
// the token and frames, not the ordinal boundary.
const cursor = (host: Host, before: number | "tail" | "a" | "b") => `${host.epoch}:${before}`;
type PageAnswer =
  | { readonly kind: "expired" | "transient" }
  | {
      readonly kind: "page";
      readonly earlier: string | undefined;
      readonly frames: readonly JournalRecord[];
      /** The 1-based host positions of `frames`. */
      readonly positions: readonly number[];
      /** The position of the record after the cursor, which the page's last record precedes. */
      readonly upperEdge: number | undefined;
    };
function page(host: Host, before: string, transient: boolean): PageAnswer {
  const [epoch, upper] = before.split(":");
  if (Number(epoch) !== host.epoch) return { kind: "expired" };
  if (transient) return { kind: "transient" };
  if (host.pager === "alternating") {
    const other = upper === "a" ? "b" : "a";
    return {
      earlier: cursor(host, other),
      frames: [],
      kind: "page",
      positions: [],
      upperEdge: undefined,
    };
  }
  // The records the host holds before the cursor, from its ring and its transcript as they stand
  // now: a record published since the cursor was issued sorts among them.
  const below = positionsOf(publishedMask(host)).filter(
    (at) => upper === "tail" || at <= Number(upper)
  );
  const positions = below.slice(Math.max(0, below.length - host.pageSize));
  const ring = host.journal.stream[host.epoch];
  const restored = host.journal.published[host.ringStart];
  const frames = positions.map((at) =>
    has(restored, at) ? host.journal.transcript[at - 1] : ring[at - 1]
  );
  const first = positions[0];
  return {
    earlier: first === undefined || first === 1 ? undefined : cursor(host, first - 1),
    frames,
    kind: "page",
    positions,
    upperEdge: upper === "tail" ? undefined : Number(upper) + 1,
  };
}

type Link = "down" | "waiting" | "live";
interface Mount {
  readonly actual: Transcript;
  readonly replays: number;
  readonly link: Link;
  /** Bit i: the view received record i. */
  readonly delivered: number;
  /**
   * The host's ledger of proof, held only while the connection that delivered it lasts. Bit 1
   * proves the start; each later bit i proves that record i follows the record the host holds just
   * before it: one reply of this connection delivered the two side by side, or a page ended at that
   * record before its cursor's record i. A record published later sorts between two records, and
   * the proof of the one after it ends then (`unprove`); every end of the connection ends them all
   * (`endConnection`).
   */
  readonly proof: number;
  readonly expired: readonly string[];
  readonly handledUnwatchedThrough: number;
  /**
   * The run of reads in flight or last answered, as the host saw it: a press starts one, and an
   * automatic read goes on with it when it reads the cursor the run's last page gave (`next`). It
   * ends at a page that gives no cursor or one the run already read, at a failed read and at every
   * end of the connection.
   */
  readonly reads: { readonly cursors: readonly string[]; readonly next: string } | undefined;
}
interface State {
  readonly host: Host;
  readonly mount: Mount | undefined;
}
const freshMount: Mount = {
  actual: { conversation: EMPTY_CONVERSATION, history: EMPTY_HISTORY },
  delivered: 0,
  expired: [],
  handledUnwatchedThrough: 0,
  link: "down",
  proof: 0,
  reads: undefined,
  replays: 0,
};

type PageControl = { disabled: boolean; error: boolean; read: HistoryPageRead };
interface Controls {
  readonly gaps: readonly (
    | { id: string; kind: "unavailable" | "waiting" }
    | ({ id: string; kind: "gap" } & PageControl)
  )[];
  readonly top:
    | ({ kind: "page" } & PageControl)
    | { kind: "waiting"; disabled: true }
    | { kind: "unavailable" }
    | undefined;
}

// Adapter: read exactly the controls the hook exposes. The fallback is the reviewed hook's
// top selector, so running this file at that revision tests behavior, not export availability.
function controls({
  actual: { conversation, history },
  link,
}: Pick<Mount, "actual" | "link">): Controls {
  // The hook holds every control while a read is loading and while a press still reads on.
  const disabled =
    link !== "live" ||
    history.beforeReplay !== undefined ||
    history.top.kind === "loading" ||
    history.loadingGap !== undefined ||
    history.top.kind === "probe" ||
    topReadDue(history) !== undefined;
  function legacyTop() {
    const top = history.top.kind === "loading" ? history.top.page : history.top;
    if (top.kind === "page" || top.kind === "error") {
      return {
        error: top.kind === "error",
        kind: "page" as const,
        read: { cursor: top, kind: "top" } satisfies HistoryPageRead,
      };
    }
    if (top.kind === "unsupported" || (top.kind === "probe" && top.previous === "unsupported")) {
      return { kind: "unavailable" as const };
    }
  }
  const top =
    reducer.historyTopControl === undefined
      ? legacyTop()
      : reducer.historyTopControl(history, conversation.messages.length > 0);
  const gaps = history.gaps.map((gap) => ({
    id: gap.newer.id,
    ...(gap.kind !== "gap"
      ? { kind: gap.kind }
      : {
          disabled,
          error: gap.error,
          kind: gap.kind,
          read: { cursor: gap, kind: "gap" } satisfies HistoryPageRead,
        }),
  }));
  return { gaps, top: top?.kind === "page" ? { ...top, disabled } : top };
}

// The read a top press still owes, through the namespace as `historyTopControl` is: at a revision
// without the export, a case fails on the oracle's assertions, not on a missing function.
const topReadDue = (history: Transcript["history"]): HistoryPageRead | undefined =>
  reducer.dueTopRead?.(history);

/**
 * Whether a retry press answered with a dead page asks for a fresh replay, judged on the state its
 * read began on (`beginHistoryPage`), as the hook judges it. Through the namespace, as `dueTopRead`
 * is: the reviewed head's export took only the read and its answer, so this file still runs there
 * and fails on the oracle's assertions.
 */
function replayNeeded(
  begun: Transcript["history"],
  read: HistoryPageRead,
  earlier: string | undefined
): boolean {
  const { pageNeedsReplay } = reducer;
  if (pageNeedsReplay === undefined) return false;
  if (pageNeedsReplay.length >= 3) return pageNeedsReplay(begun, read, earlier);
  const reviewed = pageNeedsReplay as unknown as (
    read: HistoryPageRead,
    earlier: string | undefined
  ) => boolean;
  return reviewed(read, earlier);
}

/** The hook issues a press's next top read by itself whenever it could start a read. */
const dueRead = ({ actual: { history }, link }: Pick<Mount, "actual" | "link">) =>
  link === "live" && history.beforeReplay === undefined ? topReadDue(history) : undefined;

const select = (view: Controls, target: string) =>
  target === "top" ? view.top : view.gaps.find(({ id }) => id === target);

/** Every record the host holds after `first` up to `last` follows the one it holds before it. */
function provesPath(
  first: number,
  last: number,
  proved: (at: number) => boolean,
  held: (at: number) => boolean
): boolean {
  for (let at = first + 1; at <= last; at += 1) {
    if (held(at) && !proved(at)) return false;
  }
  return true;
}

// Oracle: only host order, delivered frames and continuity demonstrated on the wire.
// It never takes a replay count, cursor learned by the reducer, or expected gap from the view.
function oracle({ host, mount }: State, view: Controls): string | undefined {
  if (mount === undefined) return;
  const { delivered, proof } = mount;
  const { transcript } = host.journal;
  const { messages: shown, results } = mount.actual.conversation;
  const held = publishedMask(host);
  // The hook disables every control while it owes a press's next top read.
  const topDue = dueRead(mount) !== undefined;
  let size = 0;
  let shownResults = 0;
  let previous: number | undefined;
  let missingTurn = false;
  let matchedMarks = 0;
  for (const at of positionsOf(held)) {
    const frame = transcript[at - 1];
    if (!has(delivered, at)) {
      missingTurn ||= frame.kind === "message";
      continue;
    }
    if (frame.kind === "tool-result") {
      shownResults += 1;
      if (!Bun.deepEquals(results[frame.result.toolCallId], frame.result)) {
        return `delivered result ${frame.result.toolCallId} is not shown`;
      }
      continue;
    }
    const { id } = frame.message;
    if (shown[size]?.id !== id) return `expected retained turn ${id} at index ${size}`;
    size += 1;
    let mark: Controls["gaps"][number] | undefined;
    for (const gap of view.gaps) {
      if (gap.id !== id) continue;
      if (mark !== undefined) return "duplicate inline line";
      mark = gap;
      matchedMarks += 1;
    }
    if (previous !== undefined && missingTurn) {
      if (mark === undefined) {
        // The order check above matched every shown turn so far to the host's.
        return `actual hole between ${shown[size - 2].id} and ${id} has no inline line`;
      }
      // Every answered replay on the pageable host supplies a cursor if its suffix leaves a hole.
      if (mount.link === "live") {
        if (host.pageable && (mark.kind !== "gap" || (mark.disabled && !topDue))) {
          return `actual hole before ${id} has no enabled inline control after the replay`;
        }
        if (!host.pageable && mark.kind !== "unavailable") {
          return `actual hole before ${id} has no unavailable notice from the cursorless host`;
        }
      }
    }
    if (
      mark !== undefined &&
      (previous === undefined ||
        provesPath(
          previous,
          at,
          (edge) => has(proof, edge),
          (edge) => has(held, edge)
        ))
    ) {
      return `inline line before ${id} remains after continuity was proved`;
    }
    if (previous === undefined) {
      if (missingTurn && view.top === undefined)
        return `older turns exist before ${id}, but no top line`;
      if (missingTurn && mount.link === "live" && host.pageable && view.top?.kind !== "page") {
        return `older turns exist before ${id}, but the host's replay left no top control`;
      }
      if (at === 1 && has(proof, 1) && view.top !== undefined) {
        return "top control at the proven first turn";
      }
    }
    previous = at;
    missingTurn = false;
  }
  if (shown.length !== size) return "extra or duplicate turn";
  if (Object.keys(results).length !== shownResults) return "extra or duplicate result";
  if (matchedMarks !== view.gaps.length) return "inline line not attached to a delivered turn";
}

/**
 * A reply delivers its records, which the host gives side by side in its order as it stands now:
 * each one after the first follows the one before it, and a page's last record precedes the record
 * after its cursor (`upperEdge`). Bit 1 proves the start.
 */
function deliver(
  mount: Mount,
  positions: readonly number[],
  startProved: boolean,
  upperEdge?: number
): Mount {
  let { delivered, proof } = mount;
  for (const [offset, at] of positions.entries()) {
    delivered |= bit(at);
    if (offset > 0 || (at === 1 && startProved)) proof |= bit(at);
  }
  if (positions.length > 0 && upperEdge !== undefined) proof |= bit(upperEdge);
  return { ...mount, delivered, proof };
}

/**
 * Every end of the view's connection: the view pauses as a new subscription, as the hook does, and
 * every proof the ledger holds ends with the connection that delivered it, since the host can
 * publish a record while no connection carries it live and sort it between two records a reply
 * showed side by side. The run of reads ends too.
 */
function endConnection(mount: Mount, link: Link): Mount {
  return {
    ...mount,
    actual: { ...mount.actual, history: pauseHistory(mount.actual, true) },
    link,
    proof: 0,
    reads: undefined,
  };
}

type Replay = "tail" | "ring" | "restore" | "restore-tail";
type Action =
  | { kind: "write" | "cut" | "ended" | "sleep" | "wake" | "re-arm" }
  | { kind: "drop"; count: number }
  | { kind: "restart"; restored: boolean }
  | { kind: "connect"; replay: Replay | "none" }
  | { kind: "answer"; replay: Replay }
  | { kind: "read"; source: "press" | "auto"; target: string; transient: boolean };

function* actions({ host, mount }: State, view: Controls | undefined): Iterable<Action> {
  const left = host.journal.ends.length - nextGroup(host);
  if (left > 0) yield { kind: "write" };
  if (mount === undefined) {
    yield { kind: "wake" };
    return;
  }
  yield { kind: "sleep" };
  yield { kind: "restart", restored: false };
  if (host.pageable) yield { kind: "restart", restored: true };
  if (mount.link === "down") yield { kind: "connect", replay: "none" };
  if (mount.link !== "down") yield { kind: "re-arm" };
  if (mount.link !== "live") {
    const replays: Replay[] = ["tail", "ring"];
    if (host.pageable && host.ringStart > 0) replays.push("restore", "restore-tail");
    for (const replay of replays) {
      yield mount.link === "down" ? { kind: "connect", replay } : { kind: "answer", replay };
    }
  }
  if (mount.link !== "down") {
    for (let count = 0; count <= 2 && count <= left; count += 1) {
      yield { count, kind: "drop" };
    }
    if (left > 0 && host.watched && host.journal.groups[nextGroup(host)].length > 1) {
      yield { kind: "cut" };
    }
    yield { kind: "ended" };
  }
  if (view === undefined) return;
  const auto = view.gaps.find((gap) => gap.kind === "gap" && !gap.disabled && !gap.error);
  if (auto !== undefined) {
    yield { kind: "read", source: "auto", target: auto.id, transient: false };
    if (auto.kind === "gap" && auto.read.cursor.before.startsWith(`${host.epoch}:`)) {
      yield { kind: "read", source: "auto", target: auto.id, transient: true };
    }
  }
  // A press reads on by itself, as the hook does, until a page adds a turn or reaches the start.
  const due = dueRead(mount);
  if (due !== undefined) {
    yield { kind: "read", source: "auto", target: "top", transient: false };
    if (due.cursor.before.startsWith(`${host.epoch}:`)) {
      yield { kind: "read", source: "auto", target: "top", transient: true };
    }
  }
  for (const target of ["top", ...view.gaps.map(({ id }) => id)]) {
    const control = select(view, target);
    if (control?.kind !== "page" && control?.kind !== "gap") continue;
    if (control.disabled) continue;
    yield { kind: "read", source: "press", target, transient: false };
    // An expired cursor cannot also suffer a transient failure in this host.
    if (control.read.cursor.before.startsWith(`${host.epoch}:`)) {
      yield { kind: "read", source: "press", target, transient: true };
    }
  }
}

const actionName = (action: Action): string => {
  switch (action.kind) {
    case "answer":
    case "connect":
      return `${action.kind} ${action.replay}`;
    case "drop":
      return `drop +${action.count}`;
    case "restart":
      return action.restored ? "restart restored" : "restart empty";
    case "read":
      return `${action.source} ${action.target}${action.transient ? " transient" : ""}`;
    default:
      return action.kind;
  }
};

interface Run {
  readonly coverage: Set<string>;
  readonly fail: (reason: string) => never;
}

const position = (journal: Journal, id: string, run: Run) =>
  journal.positions.get(id) ?? run.fail(`no turn ${id} in the journal`);

const hasError = (control: Controls["top"] | Controls["gaps"][number]) =>
  (control?.kind === "page" || control?.kind === "gap") && control.error;

/**
 * A read the session answered shows no error, except one the view already showed elsewhere and,
 * for a dead read whose interval host order has not proved, the error of its own dead cursor
 * (`allowedDeadCursor`).
 */
function checkNoNewError(
  previous: Controls,
  after: Controls,
  requested: string,
  read: "gap" | "top",
  run: Run,
  allowedDeadCursor?: string
) {
  const keptOtherError = (control: Controls["top"] | Controls["gaps"][number], before: string) =>
    before !== requested &&
    (control?.kind === "page" || control?.kind === "gap") &&
    control.error &&
    control.read.cursor.before === before;
  if (
    after.top?.kind === "page" &&
    after.top.error &&
    after.top.read.cursor.before !== allowedDeadCursor &&
    !keptOtherError(previous.top, after.top.read.cursor.before)
  ) {
    run.fail(`${read} page at ${requested} introduced a top error`);
  }
  for (const gap of after.gaps) {
    if (
      gap.kind === "gap" &&
      gap.error &&
      gap.read.cursor.before !== allowedDeadCursor &&
      !keptOtherError(select(previous, gap.id), gap.read.cursor.before)
    ) {
      run.fail(`${read} page at ${requested} left an error before ${gap.id}`);
    }
  }
}

/**
 * A gap or pending read the session answered. A read that gave a new older cursor adds no error
 * and, until it fulfills its interval, leaves an enabled continuation at that cursor. A dead read,
 * one that gave no older cursor or one its run already read (its own among them), adds no error
 * but its own cursor's, and that only while host order has not proved its interval; it shows that
 * error while it has not fulfilled its interval. A page that gave no older cursor or its own back
 * answers the next read of that cursor the same, so no control may offer it without an error,
 * which the hook would read again by itself for ever. A cursor that went round answers on: the
 * place that read it shows the error while it still offers it, so its run asks no more, and a new
 * run that reads it meets its own repeat.
 */
function checkGapPage(
  previous: Controls,
  after: Controls,
  requested: string,
  earlier: string | undefined,
  repeated: boolean,
  proved: boolean,
  fulfilled: boolean,
  run: Run
) {
  const visible = [after.top, ...after.gaps];
  if (earlier === undefined || repeated) {
    checkNoNewError(previous, after, requested, "gap", run, proved ? undefined : requested);
    const dead = visible.flatMap((control) =>
      (control?.kind === "page" || control?.kind === "gap") &&
      control.read.cursor.before === requested
        ? [control]
        : []
    );
    if ((earlier === undefined || earlier === requested) && dead.some(({ error }) => !error)) {
      run.fail(
        `gap page at ${requested} reached a dead cursor, but a control offers it without an error`
      );
    }
    if (!fulfilled && !dead.some(({ error }) => error)) {
      run.fail(
        `gap page at ${requested} neither fulfilled its interval nor showed an error for a dead cursor`
      );
    } else if (repeated && dead.length > 0 && !dead.some(({ error }) => error)) {
      run.fail(`gap page at ${requested} gave back ${earlier}, which its run read, with no error`);
    }
    return;
  }

  checkNoNewError(previous, after, requested, "gap", run);
  if (
    !fulfilled &&
    !visible.some(
      (control) =>
        (control?.kind === "page" || control?.kind === "gap") &&
        !control.disabled &&
        !control.error &&
        control.read.cursor.before === earlier
    )
  ) {
    run.fail(`gap page at ${requested} left no usable continuation at ${earlier}`);
  }
}

// R1 for every press of the top control, as for a gap, whatever cursor the press reads: the top's
// own, a pending line's or a line's (dispatch://LINUX-2507/comment/4a3fdd29-882a-4697-a70e-f4cde61b8202,
// point 2). A read the session answered shows no error, and the press reads on until a page adds a
// turn or reaches the session's first record; a read that failed shows its error where the caller
// checks it. Within one press, a page that gives back a cursor the press has already read, its own
// among them, stops the press with the error at the place it read (point 3). A dead end of a
// line's cursor stops the press as it stops the line's own read (`checkGapPage`); `proved` and
// `fulfilled` judge that line's interval.
function checkTopPage(
  previous: Controls,
  after: Controls,
  history: Transcript["history"],
  read: HistoryPageRead,
  earlier: string | undefined,
  addedTurn: boolean,
  repeated: boolean,
  proved: boolean,
  fulfilled: boolean,
  run: Run
) {
  const requested = read.cursor.before;
  const due = topReadDue(history);
  if (earlier === undefined || repeated) {
    if (due !== undefined) {
      run.fail(
        `top page at ${requested} ${repeated ? `gave back ${earlier}, which its press read,` : "reached the first record,"} but the press reads on`
      );
    }
    if (read.kind !== "top") {
      checkGapPage(previous, after, requested, earlier, repeated, proved, fulfilled, run);
    } else if (!repeated) {
      checkNoNewError(previous, after, requested, "top", run);
    } else {
      checkNoNewError(previous, after, requested, "top", run, requested);
      if (
        after.top?.kind !== "page" ||
        !after.top.error ||
        after.top.read.cursor.before !== requested
      ) {
        run.fail(
          `top page at ${requested} gave back ${earlier}, which its press read, but no error`
        );
      }
    }
    return;
  }
  checkNoNewError(previous, after, requested, "top", run);
  if (addedTurn) {
    if (due !== undefined)
      run.fail(`top page at ${requested} added a turn, but the press reads on`);
    if (
      after.top?.kind !== "page" ||
      after.top.disabled ||
      after.top.error ||
      after.top.read.cursor.before !== earlier
    ) {
      run.fail(`top page at ${requested} added a turn but left no usable top at ${earlier}`);
    }
    return;
  }
  run.coverage.add(read.kind === "top" ? "top read on" : "top read on through a line's cursor");
  if (due?.cursor.before !== earlier) {
    run.fail(
      `top page at ${requested} added no turn, but the press does not read on at ${earlier}`
    );
  }
  if (after.top?.kind !== "page" || after.top.error) {
    run.fail(`top page at ${requested} reads on without a top line free of errors`);
  }
}

function receiveFrame(actual: Transcript, frame: AgentStreamFrame): Transcript {
  const conversation = applyFrame(actual.conversation, frame);
  const history =
    conversation.messages === actual.conversation.messages
      ? actual.history
      : anchorPendingGap(actual.history, conversation);
  return { conversation, history };
}

/** Live frames deliver records but prove no adjacency, in whatever order they arrive. */
function publish(mount: Mount, host: Host, order: readonly number[]): Mount {
  let { actual, delivered } = mount;
  for (const index of order) {
    actual = receiveFrame(actual, host.journal.stream[host.epoch][index]);
    delivered |= bit(index + 1);
  }
  return { ...mount, actual, delivered };
}

/** Coverage of a replay's or page's records, which the host cuts at record boundaries. */
function coverReply(
  run: Run,
  journal: Journal,
  reply: "replay" | "page",
  positions: readonly number[]
) {
  if (reply === "replay" && journal.state.length > 0) {
    run.coverage.add(positions.length === 0 ? "state-only replay" : "replay with state frames");
  }
  if (positions.length === 0) return;
  if (positions.every((at) => journal.transcript[at - 1].kind === "tool-result")) {
    run.coverage.add(`results-only ${reply}`);
  }
  if (positions.some((at, offset) => offset > 0 && at > positions[offset - 1] + 1)) {
    run.coverage.add(`${reply} joins two records a later record sorts between`);
  }
  const inside = (index: number) => positions.includes(index + 1);
  for (const [index, caller] of journal.callers) {
    if (inside(index) !== inside(caller)) {
      run.coverage.add(`${reply} splits a call from its results`);
      return;
    }
  }
}

/** `press` names the control a person pressed; a read the hook makes by itself names none. */
function startRead(
  mount: Pick<Mount, "actual" | "link">,
  read: HistoryPageRead,
  press: HistoryPress | undefined,
  run: Run
): Transcript {
  const actual = {
    ...mount.actual,
    history: beginHistoryPage(mount.actual.history, read, press),
  };
  const loading = controls({ ...mount, actual });
  if (
    (loading.top?.kind === "page" && !loading.top.disabled) ||
    loading.gaps.some((gap) => gap.kind === "gap" && !gap.disabled)
  ) {
    run.fail("a second history read is enabled while the first is loading");
  }
  return actual;
}

// The hook intercepts this live frame before applying any conversation frames. It changes
// subscriptions, not chains. The watermark neither delivers a turn nor proves adjacency.
function hearNotice(
  mount: Mount,
  notice: AgentStreamReplayNeededFrame | undefined,
  run: Run
): Mount {
  if (notice === undefined) return mount;
  if (notice.seq <= mount.handledUnwatchedThrough) {
    run.coverage.add("replay covered queued notice");
    return mount;
  }
  run.coverage.add("replay requested by notice");
  return { ...endConnection(mount, "waiting"), handledUnwatchedThrough: notice.seq };
}

// A read's interval runs from the last turn the view showed below the read's anchor (`lower`) up
// to the anchor (`last`): the gap's newer turn, or the host's newest record for a pending read. The
// read has fulfilled its interval once every record the host holds there, turn or tool result, has
// reached the view, and has proved it once host order joins each record there to the one before
// (`provesPath`). An empty interval (a pending read at the host's newest record) is fulfilled, and
// proved, once the page reaches that record.
// Fulfilled removes only the duty to continue: no further read can deliver anything there, so the
// read owes no continuation, and while a record there is missing it must leave a usable
// continuation or, when its page gives no new older cursor, show its error. Fulfilled does not
// forbid that error. The view cannot know that every record there arrived until host order proves
// it: a record there, such as a gap's newer turn, can have come live, and live arrival proves no
// edge. So a dead read whose interval is not proved may keep its own cursor's error, and a line
// left without one would be read again by the hook for ever. Proof is also the whole-view oracle's
// rule: a line stays while a turn is missing and goes once host order proves the path. These rules
// read only the host's ledger, never the view or the reducer's history.
function fulfills(
  lower: number,
  last: number,
  covers: boolean,
  delivered: (at: number) => boolean,
  held: (at: number) => boolean
): boolean {
  if (lower === last) return covers;
  for (let at = lower + 1; at <= last; at += 1) {
    if (held(at) && !delivered(at)) return false;
  }
  return true;
}

/**
 * Records published since `since` out of the order of their stamps. One that sorts before a record
 * the host published earlier, as Oh My Pi's steered message does: live, it arrives out of host
 * order; lost, it leaves a turn the view cannot place without a reply. A follow-up, stamped before
 * a turn written before it, which the host places after that turn.
 */
function coverLate(run: Run, host: Host, since: number, live: boolean) {
  const { followUps, lateMask, published, turnMask } = host.journal;
  const fresh = publishedMask(host) & ~published[since];
  if ((fresh & followUps) !== 0) {
    run.coverage.add(live ? "follow-up published live" : "follow-up published in an outage");
  }
  const late = fresh & lateMask;
  if (late === 0) return;
  if (live) run.coverage.add("live frames out of host order");
  else if ((late & turnMask) !== 0) run.coverage.add("steered message lost in an outage");
}

function step(state: State, action: Action, view: Controls | undefined, run: Run): State {
  let { host, mount } = state;
  switch (action.kind) {
    case "sleep":
      return { host, mount: undefined };
    case "wake":
      run.coverage.add("sleep/wake");
      return { host, mount: freshMount };
    case "write": {
      const order = host.journal.groups[nextGroup(host)];
      const since = host.count;
      host = append(host, 1);
      const offline = mount === undefined || mount.link === "down";
      coverLate(run, host, since, !offline && host.watched);
      if (mount === undefined || offline) {
        run.coverage.add("offline turn");
        return { host, mount };
      }
      mount = { ...mount, proof: unprove(mount.proof, host, since) };
      if (!host.watched) {
        run.coverage.add("unwatched turn");
        return { host, mount };
      }
      run.coverage.add("live turn");
      return { host, mount: publish(mount, host, order) };
    }
    default:
      if (mount === undefined) return run.fail("event requires a mount");
  }
  switch (action.kind) {
    case "drop": {
      run.coverage.add(action.count === 0 ? "outage without offline turns" : "offline turn");
      const since = host.count;
      host = append(host, action.count);
      coverLate(run, host, since, false);
      return { host, mount: endConnection(mount, "down") };
    }
    case "cut": {
      // The link drops inside a write: the group's last live frame never arrives.
      const order = host.journal.groups[nextGroup(host)];
      const lost = host.journal.transcript[order[order.length - 1]];
      host = append(host, 1);
      run.coverage.add(lost.kind === "message" ? "live turn lost" : "live result lost");
      return { host, mount: endConnection(publish(mount, host, order.slice(0, -1)), "down") };
    }
    case "ended":
      // The relay drops the subscription, and the socket sends it again at once.
      run.coverage.add("relay ended");
      return { host, mount: endConnection(mount, "waiting") };
    case "restart":
      if (mount.link === "live") run.coverage.add(actionName(action));
      // The new publisher does not push a replay to an already open subscription, and keeps what
      // it records unpublished until a watch arms it: the connection that delivered the ledger's
      // proofs has ended, although the view hears of it only at the notice.
      return {
        host: {
          ...host,
          epoch: host.epoch + 1,
          ringStart: action.restored ? 0 : host.count,
          unwatchedThrough: host.pageable
            ? sequence(host.journal.transcript.length, host.epoch + 1, 0)
            : undefined,
          // Keep the cursorless shape's existing behavior; it has no notice protocol.
          watched: !host.pageable,
        },
        mount: { ...mount, proof: 0 },
      };
    case "re-arm": {
      const notice = armingNotice(host);
      if (notice === undefined) run.coverage.add("ordinary re-arm");
      if (host.watched) return state;
      return { host: { ...host, watched: true }, mount: hearNotice(mount, notice, run) };
    }
    case "connect":
    case "answer": {
      // The relay watches before asking for a reply. If the reply wins, its watermark
      // covers the notice queued on the live subject; if not, a watch can deliver the
      // notice before that reply (re-arm), or the request can remain unanswered.
      const notice = armingNotice(host);
      if (!host.watched) host = { ...host, watched: true };
      const actual =
        action.kind === "connect"
          ? { ...mount.actual, history: pauseHistory(mount.actual) }
          : mount.actual;
      if (action.replay === "none") {
        run.coverage.add("no replay");
        return { host, mount: hearNotice({ ...mount, actual, link: "waiting" }, notice, run) };
      }
      if (action.replay.startsWith("restore")) host = { ...host, ringStart: 0 };
      // The ring holds what this publisher published or restored, in host order as it stands now.
      const ring = positionsOf(publishedMask(host) & ~host.journal.published[host.ringStart]);
      const positions =
        action.replay === "tail" || action.replay === "restore-tail" ? ring.slice(-1) : ring;
      const records = positions.map((at) => host.journal.stream[host.epoch][at - 1]);
      const first = positions[0];
      const earlier = !host.pageable
        ? undefined
        : first === undefined
          ? host.count === 0
            ? null
            : cursor(host, "tail")
          : first === 1
            ? null
            : cursor(host, first - 1);
      const reply: AgentStreamReplay = {
        // State frames follow the records and hold no journal position.
        frames: [...records, ...host.journal.state],
        session_id: "model",
        v: 1,
        ...(earlier === undefined ? {} : { earlier }),
        ...(host.unwatchedThrough === undefined ? {} : { unwatchedThrough: host.unwatchedThrough }),
      };
      const shape = `${records.length === 0 ? "empty" : "nonempty"} ${earlier === null ? "null" : earlier === undefined ? "absent" : "cursor"}`;
      run.coverage.add(shape);
      coverReply(run, host.journal, "replay", positions);
      const replays = mount.replays + 1;
      const through = reply.unwatchedThrough ?? 0;
      const retained =
        through > mount.handledUnwatchedThrough
          ? { ...actual, history: pauseHistory(actual, true) }
          : actual;
      const next = acceptHistoryReplay(
        retained,
        reply.frames,
        reply.earlier,
        replays,
        true,
        undefined
      );
      // A replay stops the read in flight, so the run ends.
      const replayed = deliver(
        {
          ...mount,
          actual:
            earlier === undefined
              ? { ...next, history: finishHistoryProbe(next.history, host.pageable) }
              : next,
          expired: [],
          handledUnwatchedThrough: Math.max(mount.handledUnwatchedThrough, through),
          link: "live",
          reads: undefined,
          replays,
        },
        positions,
        reply.earlier === null
      );
      if (mount.expired.length > 0) {
        const replied = controls(replayed);
        for (const target of mount.expired) {
          const control = select(replied, target);
          if (
            (control?.kind === "page" || control?.kind === "gap") &&
            !control.read.cursor.before.startsWith(`${host.epoch}:`)
          ) {
            run.fail(`${target} still uses an expired cursor after the new host answered`);
          }
        }
        run.coverage.add("expired request answered by fresh host");
      }
      return { host, mount: hearNotice(replayed, notice, run) };
    }
    case "read": {
      if (view === undefined) return run.fail("read requires controls");
      const { target, source } = action;
      let read: HistoryPageRead;
      if (source === "auto" && target === "top") {
        read = dueRead(mount) ?? run.fail("no top read is due");
      } else {
        const control = select(view, target);
        if ((control?.kind !== "page" && control?.kind !== "gap") || control.disabled) {
          return run.fail(`no enabled control at ${target}`);
        }
        read = control.read;
      }
      const { journal } = host;
      const { actual, delivered, proof, replays } = mount;
      const { before } = read.cursor;
      const press = source === "auto" ? undefined : target === "top" ? "top" : "line";
      const cursors =
        press === undefined && mount.reads?.next === before
          ? [...mount.reads.cursors, before]
          : [before];
      const busy = startRead(mount, read, press, run);
      const response = page(host, before, action.transient);
      let resubscribe = false;
      let provedEmpty = false;
      let repeated = false;
      if (response.kind === "page") {
        const { earlier, frames, positions, upperEdge } = response;
        coverReply(run, journal, "page", positions);
        repeated = earlier !== undefined && cursors.includes(earlier);
        if (repeated) {
          run.coverage.add(
            `${target === "top" ? "top press" : `${source} line`} stopped at a repeated cursor`
          );
        }
        mount = deliver(
          {
            ...mount,
            actual: acceptHistoryPage(busy, read, frames, earlier, replays),
            reads: earlier === undefined || repeated ? undefined : { cursors, next: earlier },
          },
          positions,
          positions[0] === 1,
          upperEdge
        );
        // The requested interval can already be empty. A successful reply that proves it
        // empty must clear its line rather than leave a permanent "Could not load" error.
        const gap = read.kind === "gap" ? read.cursor.newer.id : target;
        const edge = gap === "top" ? 1 : position(journal, gap, run);
        provedEmpty = !has(proof, edge) && has(mount.proof, edge) && has(mount.delivered, edge);
        resubscribe = replayNeeded(busy.history, read, earlier);
      } else {
        const rejected = rejectHistoryPage(
          actual.history,
          read,
          response.kind === "expired",
          replays
        );
        resubscribe = rejected.resubscribe;
        mount = {
          ...mount,
          actual: {
            ...actual,
            history: anchorPendingGap(rejected.history, actual.conversation),
          },
          reads: undefined,
        };
      }
      if (response.kind === "transient" && mount.expired.includes(target)) {
        run.coverage.add("transient answer after an expired cursor");
      }
      const outcome =
        response.kind !== "page"
          ? response.kind
          : delivered !== mount.delivered
            ? "page"
            : "duplicate";
      run.coverage.add(`${source} ${target === "top" ? "top" : "inline"} ${outcome}`);
      if (provedEmpty && outcome === "duplicate") run.coverage.add(`${source} proved adjacency`);
      const afterView = controls(mount);
      const after = select(afterView, target);
      // The host answers an expired cursor before anything else, so a page or a transient failure
      // shows that the cursor read is live, and so is the cursor a page gives: the read's own
      // control, and every control that now holds one of those cursors, owes no replacement at a
      // later replay.
      if (response.kind !== "expired" && mount.expired.length > 0) {
        const live = [before, response.kind === "page" ? response.earlier : undefined];
        mount = {
          ...mount,
          expired: mount.expired.filter((expired) => {
            const control = select(afterView, expired);
            return (
              expired !== target &&
              !(
                (control?.kind === "page" || control?.kind === "gap") &&
                live.includes(control.read.cursor.before)
              )
            );
          }),
        };
      }
      if (response.kind === "page") {
        // A read of a line's cursor, by the line or by the top control, has an interval: the
        // visible anchor selects it, and the host ledger, not the cursor's metadata, finds the
        // shown turn before it.
        let proved = false;
        let fulfilled = false;
        if (read.kind !== "top") {
          const last =
            read.kind === "gap" ? position(journal, read.cursor.newer.id, run) : newest(host);
          let lower = read.kind === "gap" ? last - 1 : last;
          while (lower > 0 && !(has(delivered, lower) && has(journal.turnMask, lower))) lower -= 1;
          const covers = response.positions.includes(lower);
          const held = publishedMask(host);
          const { delivered: reached, proof: proven } = mount;
          proved =
            lower > 0 &&
            (lower === last
              ? covers
              : provesPath(
                  lower,
                  last,
                  (at) => has(proven, at),
                  (at) => has(held, at)
                ));
          fulfilled =
            lower > 0 &&
            fulfills(
              lower,
              last,
              covers,
              (at) => has(reached, at),
              (at) => has(held, at)
            );
        }
        if (target === "top") {
          // Every press of the top control, whatever cursor it reads.
          const addedTurn = (mount.delivered & ~delivered & journal.turnMask) !== 0;
          checkTopPage(
            view,
            afterView,
            mount.actual.history,
            read,
            response.earlier,
            addedTurn,
            repeated,
            proved,
            fulfilled,
            run
          );
        } else {
          checkGapPage(view, afterView, before, response.earlier, repeated, proved, fulfilled, run);
        }
      } else if (!hasError(after)) {
        run.fail(`${outcome} at ${target} showed no retry error`);
      }
      if (response.kind === "expired") {
        if (read.kind === "top") {
          run.coverage.add("expired direct top");
          // The client cannot read the epoch from an opaque token. Try a different candidate
          // once; without a new replay, a second expired answer must request one.
          const triedReplacement = mount.expired.includes("top");
          if (
            !resubscribe &&
            (triedReplacement ||
              after?.kind !== "page" ||
              after.read.cursor.before === read.cursor.before)
          ) {
            run.fail("expired top neither tried a different cursor nor requested a fresh replay");
          }
          if (triedReplacement) run.coverage.add("expired replacement requested replay");
        }
        if (!mount.expired.includes(target))
          mount = { ...mount, expired: [...mount.expired, target] };
      }
      // The view starts this resubscribe itself, which ends the connection as any other end does.
      if (resubscribe) mount = endConnection(mount, "waiting");
      return { host, mount };
    }
  }
  return run.fail("unknown event");
}

// The exhaustive walk also reaches each fixed trace within its event bound.
const witnesses = [
  ...[1, MAX_TURNS].map((pageSize) => ({
    events:
      "connect tail,restart empty,write,press top,answer tail,auto t3 transient,drop +1,connect tail,press top",
    lastRead: { gapBefore: "t3" as const, gapEnd: 3, topEnd: 2 },
    name: `R7 the top's own cursor proves adjacency (page size=${pageSize})`,
    outcome: pageSize === 1 ? "press top duplicate" : "press top page",
    pageSize,
    provedBefore: 3,
  })),
  {
    events:
      "connect tail,drop +1,connect tail,restart empty,press top,answer tail,press top,auto top",
    name: "R6 the top page proves adjacency across an inline cursor",
    outcome: "press top duplicate",
    pageSize: 1,
    provedBefore: 3,
  },
  {
    events: "connect ring,restart empty,write,re-arm,answer ring,write",
    name: "R6 re-arm replays a turn recorded while the open view was unwatched",
    outcome: "replay requested by notice",
    pageSize: MAX_TURNS,
    finalTurns: ["t1", "t2", "t3", "t4"],
  },
  {
    events: "connect ring,restart empty,write,re-arm,write,answer tail",
    name: "R6 a bounded re-arm replay leaves a usable gap before the next live turn",
    outcome: "replay requested by notice",
    pageSize: 1,
    finalTurns: ["t1", "t2", "t4"],
    gapBefore: "t4",
    waitingBefore: "t4",
  },
  {
    events: "connect tail,restart empty,write,restart empty,re-arm,write,answer tail",
    name: "a first watch recovers history left unwatched across two publisher restarts",
    outcome: "replay requested by notice",
    pageSize: 1,
    finalTurns: ["t2", "t4"],
    gapBefore: "t4",
    waitingBefore: "t4",
  },
  {
    events: "connect none,write,restart empty,write,write,answer tail",
    name: "a bounded retry accounts for live turns shown after the first replay timed out",
    outcome: "replay covered queued notice",
    pageSize: 1,
    finalTurns: ["t3", "t5"],
    gapBefore: "t5",
  },
  {
    events: "connect tail,write,drop +0,connect tail,restart empty,press top,re-arm,answer tail",
    name: "a re-arm replay replaces an untried alternate for an expired top cursor",
    outcome: "expired request answered by fresh host",
    pageSize: 1,
  },
  {
    events: "restart empty,connect tail,restart empty,write,re-arm,write",
    initialTurns: 0,
    name: "re-arm revokes the start proved by an earlier empty replay",
    outcome: "replay requested by notice",
    pageSize: MAX_TURNS,
    waitingTop: true,
  },
  {
    events: "connect tail,restart empty,re-arm,write,restart empty,write,write,answer tail",
    name: "a replay covering a newer notice pauses at the latest displayed turn",
    outcome: "replay covered queued notice",
    pageSize: 1,
    finalTurns: ["t2", "t3", "t5"],
    gapBefore: "t5",
  },
  {
    events: "connect tail,drop +0,restart empty,connect ring,press top,press top,auto top",
    name: "R4 expired top, empty tail already delivered",
    outcome: "auto top page",
    pageSize: 1,
  },
  {
    events: "connect tail,restart empty,press top,answer ring,press top",
    name: "R4 expired top, watch supplies empty tail",
    outcome: "expired request answered by fresh host",
    pageSize: 1,
  },
  {
    events:
      "connect tail,drop +2,connect tail,auto t4 transient,restart empty,press t4,answer ring",
    name: "R4 expired inline walk renews its cursor on an empty reply",
    outcome: "expired request answered by fresh host",
    pageSize: 1,
  },
  {
    events: "restart empty,connect ring,drop +0,connect restore",
    name: "R4 empty tail replaced by the first turn",
    outcome: "nonempty null",
    pageSize: MAX_TURNS,
  },
  {
    events: "restart empty,connect ring,drop +0,connect restore-tail,press top",
    name: "R4 empty tail replaced by a bounded replay",
    outcome: "press top page",
    pageSize: 1,
  },
  {
    events: "connect none,write,drop +2,connect tail,press top",
    name: "R4 missing first replay, then an actual hole",
    outcome: "press top page",
    pageSize: 1,
  },
  {
    events: "connect tail,drop +2,restart empty,connect ring,press top,press top",
    name: "R5 tail read through the top anchors the missing interval",
    outcome: "press top page",
    pageSize: 1,
  },
  {
    events: "connect ring,drop +0,restart empty,connect ring,write,auto t3",
    name: "R5 duplicate automatic read proves adjacency",
    outcome: "auto proved adjacency",
    pageSize: MAX_TURNS,
  },
  {
    events:
      "connect tail,drop +2,connect tail,auto t4 transient,restart restored,press top,answer tail",
    name: "R5 expired top with a failed inline gap",
    outcome: "expired request answered by fresh host",
    pageSize: 1,
  },
  {
    events: "connect none,write",
    name: "R5 older turns before any replay",
    outcome: "live turn",
    pageSize: 1,
  },
  {
    events: "connect ring,drop +1,connect none,write,answer tail,auto t4",
    name: "a live turn after a replay timeout marks the retained gap and later fills it",
    outcome: "auto inline page",
    pageSize: MAX_TURNS,
    waitingBefore: "t4",
  },
  // Every press of the top reads on (dispatch://LINUX-2507/comment/4a3fdd29-882a-4697-a70e-f4cde61b8202,
  // point 2). The press reads the pending line's tail and gets [t4], which the view holds, with an
  // older cursor; it shows no error and reads on by itself to t3. Before that rule the press
  // stopped at the first page.
  {
    events: "write,connect none,write,restart empty,drop +0,connect tail,press top,auto top",
    name: "every press of the top reads on: a duplicate pending tail reads on to the next turn without an error",
    outcome: "auto top page",
    pageSize: 1,
    pendingBeforePress: true,
    readOn: { after: 7, end: 3 },
    topEnd: 2,
  },
  {
    events: "connect tail,write,drop +0,connect tail,restart empty,press top,press top",
    name: "both opaque top candidates expired, so the second failure requests replay",
    outcome: "expired replacement requested replay",
    pageSize: 1,
  },
  // The press after a restart moves the top to the replay's replacement cursor, and a transient
  // answer there shows that the host reads it. The view has not seen that cursor expire, so the
  // replay after the next restart owes the top no replacement.
  {
    events:
      "connect tail,restart restored,re-arm,answer tail,press top,press top transient,drop +0,restart restored,connect tail",
    name: "a top cursor whose last answer was transient owes no replacement at the next replay",
    outcome: "transient answer after an expired cursor",
    pageSize: 1,
  },
  {
    events: "connect tail,drop +1,connect none,write,drop +0",
    initialTurns: 0,
    name: "the first live turn after an empty replay and an outage has a waiting top",
    outcome: "live turn",
    pageSize: MAX_TURNS,
    waitingTop: true,
  },
  // Review thread PRRT_kwDORFy7ds7AKJ9w: the press gets [t3], which the view holds, with an
  // older cursor. It shows no error and reads on by itself to t2.
  {
    events: "restart empty,connect tail,write,press top,auto top",
    name: "review thread AKJ9w: a top press answered with a held turn and an older cursor reads on (turns, page size=1)",
    outcome: "auto top page",
    pageSize: 1,
    readOn: { after: 4, end: 2, kind: "top" },
  },
  // Review thread PRRT_kwDORFy7ds7AKJ8o: r1 and r2 arrive live, the outage loses s1, which the
  // host sorts before them, and the reconnect's replay holds r2 alone. s1 keeps a line until a
  // page delivers it. The host now holds a record only once it publishes it, so s1 is a write of
  // its own, after the batch's, and the outage that loses it is one that publishes it.
  ...[1, 2].map((pageSize) => ({
    closed: true,
    events: `connect ring,write,drop +1,connect tail,write,auto t3,${pageSize === 1 ? "auto t3," : ""}auto s1`,
    finalTurns: ["t1", "t2", "s1", "t3"],
    journal: "records" as const,
    name: `the host holds a record once it publishes it: a steered message lost in an outage keeps its line until a page delivers it (records, page size=${pageSize})`,
    outcome: "auto proved adjacency",
    pageSize,
  })),
  // Review thread PRRT_kwDORFy7ds7AKJ8o, round 10: the view opens during the batch, before s1 is
  // published, so its replay gives t2 and r1 side by side; the outage publishes s1, which sorts
  // between them, and t3. The reconnect's replay holds t3 alone, and the automatic read gives
  // results the view holds. The proof of t2 before r1 ended with the connection that gave it, so
  // the line stays.
  ...[1, 2].map((pageSize) => ({
    events: "write,connect ring,drop +2,connect tail,auto t3",
    finalTurns: ["t1", "t2", "t3"],
    gapBefore: "t3",
    journal: "records" as const,
    name: `R11 review thread AKJ8o: a replay during the batch proves no edge after the outage, so the line stays (records, page size=${pageSize})`,
    outcome: "auto inline duplicate",
    pageSize,
  })),
  // Review thread PRRT_kwDORFy7ds7AKJ9w, round 10: r1, r2 and s1 arrive live before any replay;
  // after a restart the state-only replay leaves a pending line after s1, which the top control
  // reads. One press reads on through the results the view holds to t2, with no second press and
  // no error.
  {
    events:
      "connect none,write,write,restart empty,drop +0,connect tail,press top,auto top,auto top,auto top",
    finalTurns: ["t2", "s1"],
    journal: "records" as const,
    name: "R11 review thread AKJ9w: one press of the top reads a pending line's cursor on to the next turn (records, page size=1)",
    outcome: "auto top page",
    pageSize: 1,
    pendingBeforePress: true,
    readOn: { after: 7, end: 4, kind: "pending" },
    topEnd: 1,
  },
  // A faulty plugin answers each page with no record and the other of two cursors. The press
  // reads on from the top's cursor to 1:a and 1:b, and stops with the error when 1:a comes back,
  // making no further request (dispatch://LINUX-2507/comment/4a3fdd29-882a-4697-a70e-f4cde61b8202,
  // point 3).
  {
    events: "connect tail,press top,auto top,auto top",
    name: "R11 pages that alternate two cursors: a press of the top stops with an error after the repeat",
    outcome: "top press stopped at a repeated cursor",
    pageSize: 1,
    pager: "alternating" as const,
    stoppedAt: "top",
  },
  // The same plugin under a line's automatic reads: 1:3, then 1:a, then 1:b, which gives 1:a back.
  {
    events: "connect tail,drop +2,connect tail,auto t4,auto t4,auto t4",
    name: "R11 pages that alternate two cursors: a line's automatic read stops with an error after the repeat",
    outcome: "auto line stopped at a repeated cursor",
    pageSize: 1,
    pager: "alternating" as const,
    stoppedAt: "t4",
  },
  // Every press of the top reads on: r1, r2 and s1 arrive live before any replay; after a restart
  // a state-only replay leaves a pending line after s1, and a press reads [r1, r2] from its tail
  // cursor, which the view holds. It reads on by itself to [t2, s1], at and below the line's older
  // turn, which adds t2 and shows no error. Before that rule the press stopped at [r1, r2] and the
  // line's automatic read got [t2, s1].
  {
    events: "connect none,write,write,restart empty,answer tail,press top,auto top",
    finalTurns: ["t2", "s1"],
    journal: "records" as const,
    name: "every press of the top reads on: an answered page at or below a pending line's older turn adds no error (records, page size=2)",
    outcome: "auto top page",
    pageSize: 2,
  },
  // The same press, with t3 arriving live while it reads on: the line from s1 to t3 takes the
  // pending cursor, and the press's read on gets [t2, s1]. The line's automatic read reaches the
  // session's first record with [t1]. Host order now joins t1 through r2, but nothing to t3, which
  // came live, so the line keeps its own error. A press reads the same page again and, since no
  // page can prove more there, asks for a fresh replay. Its pages prove that r2 precedes t3 and
  // close the line.
  {
    closed: true,
    events:
      "connect none,write,write,restart empty,answer tail,press top,write,auto top,auto t3,press t3,answer tail,auto t3,auto t3",
    finalTurns: ["t1", "t2", "s1", "t3"],
    journal: "records" as const,
    name: "every press of the top reads on: a retry of a line no page can prove asks for a fresh replay, which closes it (records, page size=2)",
    outcome: "auto proved adjacency",
    pageSize: 2,
  },
  // The implementer's trace of round 12 in the follow-up journal: t3 arrives live, and the outage
  // publishes f1, queued while t2's tool ran, and then t4. The host places f1 just after t3, so the
  // reconnect's replay, which holds t4 alone, leaves a line before t4 that marks f1's place, and the
  // line's own reads deliver f1 and close it. Stamped, f1 would sort before t3, which the view
  // already shows, with no line.
  ...[1, 2].map((pageSize) => ({
    closed: true,
    events: `connect ring,write,drop +2,connect tail,auto t4${pageSize === 1 ? ",auto f1" : ""}`,
    finalTurns: ["t1", "t2", "t3", "f1", "t4"],
    journal: "follow-up" as const,
    name: `a follow-up published in an outage after the turn it was queued before keeps a line until a page delivers it (follow-up, page size=${pageSize})`,
    outcome: pageSize === 1 ? "auto proved adjacency" : "auto inline page",
    pageSize,
  })),
] as const;

function start(
  journal: Journal,
  pageable: boolean,
  pageSize: number,
  count: number,
  pager: Host["pager"] = "journal"
): State {
  return {
    // The initial publisher has already been armed; only its replay carries the watermark.
    host: {
      count,
      epoch: 1,
      journal,
      pageable,
      pageSize,
      pager,
      ringStart: 0,
      watched: true,
      ...(pageable && { unwatchedThrough: sequence(journal.transcript.length, 1, 0) }),
    },
    mount: freshMount,
  };
}

function newRun(trace: string[]): Run {
  return {
    coverage: new Set<string>(),
    fail: (reason) => {
      throw new Error(`${reason}\n${trace.map((event, i) => `${i + 1}. ${event}`).join("\n")}`);
    },
  };
}

function inspect(state: State, run: Run): Controls | undefined {
  if (state.mount === undefined) return;
  const view = controls(state.mount);
  const failure = oracle(state, view);
  if (failure !== undefined) run.fail(failure);
  return view;
}

function toolJournal(
  nextId: "a60" | "a100",
  resultCount = 60,
  steered = false
): readonly JournalRecord[] {
  const user = turnFrame("u10", 10_000);
  const caller = turnFrame("a20", 20_000);
  const next = turnFrame(nextId, Number(nextId.slice(1)) * 1_000);
  // Oh My Pi stamps a steered message when it is queued and publishes it after the tool batch:
  // the host sorts U before the results, and its number follows theirs.
  const steer = turnFrame("U", caller.message.at + 5);
  const firstResultAt = caller.message.at + (steered ? 11 : 1);
  const results = Array.from(
    { length: resultCount },
    (_, index): ToolResult => ({
      kind: "tool-result",
      result: {
        at: firstResultAt + index,
        isError: false,
        output: `output ${index + 1}`,
        toolCallId: `r${index + 1}`,
        toolName: "read",
      },
      seq: firstResultAt + index,
      v: 1,
    })
  );
  return [
    { ...user, seq: user.message.at },
    {
      ...caller,
      message: {
        ...caller.message,
        parts: results.map(({ result: { toolCallId, toolName } }) => ({
          argsText: "{}",
          toolCallId,
          toolName,
          type: "tool-call",
        })),
        role: "assistant",
      },
      seq: caller.message.at,
    },
    ...(steered ? [{ ...steer, seq: firstResultAt + resultCount }] : []),
    ...results,
    { ...next, message: { ...next.message, role: "assistant" }, seq: next.message.at },
  ];
}

// This host cuts a journal at record boundaries, as the publisher's byte cap does. State
// frames are appended to a replay after the cut and have no position in the journal. It holds
// every record before `end` but the `late` ones it has not yet published (`publish`), and each
// reply reads only what it holds, in host order as it stands then.
function journalWalk(
  records: readonly JournalRecord[],
  pageBreaks: readonly string[] = [],
  late: readonly string[] = []
) {
  const trace: string[] = [];
  const run = newRun(trace);
  const ids = records.map((frame) =>
    frame.kind === "message" ? frame.message.id : frame.result.toolCallId
  );
  const positions = new Map(ids.map((id, index) => [id, index]));
  const indexOf = (id: string) => positions.get(id) ?? run.fail(`no journal record ${id}`);
  const pageStarts = [0, ...pageBreaks.map(indexOf)];
  const token = (index: number) => `before:${ids[index]}`;
  const beforeIndex = new Map(ids.map((_, index) => [token(index), index]));
  const unpublished = new Set(late.map(indexOf));
  const held = (index: number) => index < end && !unpublished.has(index);
  const delivered = new Set<number>();
  // An edge at i proves that record i follows the record the host holds just before it: one
  // reply of this connection delivered both side by side, or a page ended at that record before
  // its cursor's record i. Seeing both records in different replies is not enough, and neither is
  // live arrival in that order: Oh My Pi publishes a steered message after results the host sorts
  // it before. A record published later sorts between two records and ends the edge of the one
  // after it, and every replay begins a new connection, which ends every edge. State frames prove
  // none.
  const edges = new Set<number>();
  // The run of reads, as the exhaustive walk's host records it (`Mount.reads`).
  let reads: { readonly cursors: readonly string[]; readonly next: string } | undefined;
  let actual = freshMount.actual;
  let replays = 0;
  let end = 0;

  const view = () => controls({ actual, link: "live" });
  const heldBetween = (start: number, stop: number) =>
    Array.from({ length: stop - start }, (_, offset) => start + offset).filter(held);
  function inspectJournal() {
    const turns: Turn["message"][] = [];
    const results: Record<string, ToolResult["result"]> = {};
    const { gaps, top } = view();
    let previous: number | undefined;
    for (const [index, frame] of records.entries()) {
      if (!delivered.has(index)) continue;
      if (frame.kind === "tool-result") {
        results[frame.result.toolCallId] = frame.result;
        continue;
      }
      turns.push(frame.message);
      if (previous === undefined) {
        if (top === undefined && heldBetween(0, index).some((i) => records[i].kind === "message")) {
          run.fail(`older turns exist before ${frame.message.id}, but no top line`);
        }
      } else {
        let continuous = true;
        let missingTurn = false;
        for (const i of heldBetween(previous + 1, index + 1)) {
          continuous &&= edges.has(i);
          missingTurn ||= records[i].kind === "message" && !delivered.has(i);
        }
        const marked = gaps.some(({ id }) => id === frame.message.id);
        if (continuous && marked)
          run.fail(`inline line before ${frame.message.id} remains after continuity was proved`);
        if (missingTurn && !marked) run.fail(`missing turn before ${frame.message.id} has no line`);
      }
      previous = index;
    }
    // `firstSequence` is the view's record of when it first saw a turn (`applyFrame`), not part
    // of the turn the host's journal holds.
    expect(
      actual.conversation.messages.map(({ firstSequence: _seenAt, ...message }) => message)
    ).toEqual(turns);
    expect(actual.conversation.results).toEqual(results);
  }

  function deliverReply(indices: readonly number[]) {
    for (const [offset, index] of indices.entries()) {
      delivered.add(index);
      if (offset > 0) edges.add(index);
    }
  }

  /** The host publishes a record it sorts between two it holds: the one after it loses its edge. */
  function publishRecord(index: number) {
    unpublished.delete(index);
    const following = heldBetween(index + 1, end)[0];
    if (following !== undefined) edges.delete(following);
  }

  function enabledRead(target: string): HistoryPageRead {
    const control = select(view(), target);
    if ((control?.kind !== "page" && control?.kind !== "gap") || control.disabled) {
      return run.fail(`no enabled control at ${target}`);
    }
    return control.read;
  }

  // A stalled host answers with no records and the cursor it was given. `fromTop`: the top
  // control's read, a press of it or the read it reads on to.
  function answer(
    read: HistoryPageRead,
    request: string,
    press: HistoryPress | undefined,
    fromTop: boolean,
    whileInFlight?: () => void,
    stalled = false
  ) {
    const beforeView = view();
    const { before } = read.cursor;
    trace.push(`${request} [${before}]`);
    const upper = beforeIndex.get(before);
    const stop = before === "tail" ? end : (upper ?? run.fail(`unknown cursor ${before}`));
    const start = stalled
      ? stop
      : pageStarts.reduce((previous, cut) => (cut < stop ? cut : previous), 0);
    const anchor = read.kind === "gap" ? indexOf(read.cursor.newer.id) : undefined;
    let lower = (anchor ?? records.length) - 1;
    while (lower >= 0 && (records[lower].kind !== "message" || !delivered.has(lower))) {
      lower -= 1;
    }
    const cursors =
      press === undefined && reads?.next === before ? [...reads.cursors, before] : [before];
    actual = startRead({ actual, link: "live" }, read, press, run);
    // A page can be selected before the live frame that positions the pending gap.
    whileInFlight?.();
    const previous = whileInFlight === undefined ? beforeView : view();
    const indices = heldBetween(start, stop);
    const earlier = stalled ? before : start === 0 ? undefined : token(start);
    const repeated = earlier !== undefined && cursors.includes(earlier);
    reads = earlier === undefined || repeated ? undefined : { cursors, next: earlier };
    const addedTurn = indices.some(
      (index) => records[index].kind === "message" && !delivered.has(index)
    );
    trace.push(`page [${ids[start]}, ${ids[stop] ?? "end"})`);
    actual = acceptHistoryPage(
      actual,
      read,
      indices.map((index) => records[index]),
      earlier,
      replays
    );
    deliverReply(indices);
    if (upper !== undefined && indices.length > 0) edges.add(upper);
    inspectJournal();
    const after = view();
    // As `fulfills` and the proof of the exhaustive walk decide.
    let last = anchor ?? end - 1;
    while (last >= 0 && !held(last)) last -= 1;
    const covers = indices.includes(lower);
    const proved =
      lower >= 0 &&
      (lower === last ? covers : provesPath(lower, last, (edge) => edges.has(edge), held));
    const fulfilled =
      lower >= 0 && fulfills(lower, last, covers, (index) => delivered.has(index), held);
    if (fromTop) {
      checkTopPage(
        previous,
        after,
        actual.history,
        read,
        earlier,
        addedTurn,
        repeated,
        proved,
        fulfilled,
        run
      );
    } else {
      checkGapPage(previous, after, before, earlier, repeated, proved, fulfilled, run);
    }
  }

  return {
    replay(first: string | undefined, next?: string, tail: readonly AgentStreamFrame[] = []) {
      trace.push(`replay ${first ?? "state only"} up to ${next ?? "end"}`);
      end = next === undefined ? records.length : indexOf(next);
      const start = first === undefined ? end : indexOf(first);
      const earlier = start === 0 ? null : start === end ? "tail" : token(start);
      const indices = heldBetween(start, end);
      // Each replay begins a new connection: the last one's edges end, and so does its run.
      edges.clear();
      reads = undefined;
      actual = acceptHistoryReplay(
        { ...actual, history: pauseHistory(actual, true) },
        [...indices.map((index) => records[index]), ...tail],
        earlier,
        ++replays,
        true,
        undefined
      );
      deliverReply(indices);
      inspectJournal();
    },
    live(id: string) {
      trace.push(`live ${id}`);
      const index = indexOf(id);
      end = Math.max(end, index + 1);
      publishRecord(index);
      actual = receiveFrame(actual, records[index]);
      delivered.add(index);
      inspectJournal();
    },
    /** An end of the connection before any replay answers: the view pauses as a new
     *  subscription, as the hook does, and the connection's edges and its run end with it. */
    disconnect() {
      trace.push("end");
      edges.clear();
      reads = undefined;
      actual = { ...actual, history: pauseHistory(actual, true) };
      inspectJournal();
    },
    /** A late record the host publishes while no connection carries it live, as in an outage; the
     *  host holds it from then on, wherever it places it. */
    publish(id: string) {
      trace.push(`publish ${id}`);
      const index = indexOf(id);
      end = Math.max(end, index + 1);
      publishRecord(index);
      inspectJournal();
    },
    /** A press of the top control, or the automatic read of a line. */
    read(target: string, whileInFlight?: () => void) {
      const top = target === "top";
      answer(enabledRead(target), `request ${target}`, top ? "top" : undefined, top, whileInFlight);
    },
    /** The read the hook issues by itself while a press of the top control reads on. */
    readOn(whileInFlight?: () => void) {
      const due = topReadDue(actual.history) ?? run.fail("no top read is due");
      answer(due, "read on", undefined, true, whileInFlight);
    },
    stall(target: string) {
      const top = target === "top";
      answer(enabledRead(target), `stall ${target}`, top ? "top" : undefined, top, undefined, true);
    },
    get conversation() {
      return actual.conversation;
    },
    get history() {
      return actual.history;
    },
    view,
  };
}

test("R8 a results-only page keeps the replay's position until it reaches the retained turn", () => {
  const walk = journalWalk(toolJournal("a100"), ["r22"]);
  walk.replay("u10", "r1");
  walk.replay("r40");
  expect(walk.view().gaps).toMatchObject([{ error: false, id: "a100", kind: "gap" }]);
  walk.read("a100"); // r22–r39, strictly before the replay's first result.
  expect(select(walk.view(), "a100")).toMatchObject({ read: { cursor: { before: "before:r22" } } });
  walk.read("a100"); // u10, a20, r1–r21, reaching the older turn without passing it.
  expect(walk.view().gaps).toEqual([]);
});

test("R8 the first live message positions a results-only replay's cursor", () => {
  const walk = journalWalk(toolJournal("a60"));
  walk.replay("u10", "r1");
  walk.replay("r40", "a60");
  walk.live("a60");
  expect(walk.view().gaps).toMatchObject([{ error: false, id: "a60", kind: "gap" }]);
  walk.read("a60");
  expect(walk.view().gaps).toEqual([]);
});

test("the assistant's tool calls can be fetched after their results", () => {
  const walk = journalWalk(toolJournal("a60"), ["r22"]);
  walk.replay("u10", "a20");
  walk.replay("r40", "a60", replayState);
  walk.live("a60");
  walk.read("a60");
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a60"]);
  walk.read("a60");
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20", "a60"]);
  expect(walk.view()).toEqual({ gaps: [], top: undefined });
});

// Every press of the top reads on (dispatch://LINUX-2507/comment/4a3fdd29-882a-4697-a70e-f4cde61b8202,
// point 2): the press reads the pending line's cursor, gets r22–r39 and reads on by itself while a60
// arrives live. Before that rule the press stopped and a second press read the rest.
test("every press of the top reads on: a live message positions a pending line's read on after a results-only page", () => {
  const walk = journalWalk(toolJournal("a60"), ["r22"]);
  walk.live("a20"); // The first subscription delivered a live turn but no replay.
  walk.replay("r40", "a60", replayState);
  walk.read("top");
  walk.readOn(() => {
    walk.live("a60");
    expect(walk.view().gaps).toMatchObject([{ disabled: true, id: "a60", kind: "gap" }]);
  });
  expect(walk.view()).toEqual({ gaps: [], top: undefined });
});

test("a state-only replay does not position a tail read before the next live message", () => {
  const walk = journalWalk(toolJournal("a60"));
  walk.live("a20");
  walk.replay(undefined, "a60", replayState);
  const [turn, settings, context, commands] = replayState;
  expect(walk.conversation).toMatchObject({ commands: commands.commands, context, settings, turn });
  walk.read("top", () => walk.live("a60"));
  expect(walk.view().gaps).toMatchObject([{ id: "a60", kind: "gap" }]);
  walk.read("a60"); // This answer contains a60 and proves the interval.
  expect(walk.view()).toEqual({ gaps: [], top: undefined });
});

// R1 (dispatch://LINUX-2507/comment/32508407-1ef2-47d8-802f-4cc632804ad9): a read the session
// answered adds its page and shows no error; an error shows only for a read that failed. The hook
// reads a gap that has no error by itself and stops at an error (useAgentStream.ts:441-458).
test("a page of tool results moves the gap on without an error", () => {
  const walk = journalWalk(toolJournal("a100"), ["r22"]);
  walk.replay("u10", "r1");
  walk.replay("r40");
  walk.read("a100"); // r22–r39: tool results only, new to the view.
  expect(select(walk.view(), "a100")).toMatchObject({
    error: false,
    read: { cursor: { before: "before:r22" } },
  });
  walk.read("a100");
  expect(walk.view().gaps).toEqual([]);
});

test("a page of results the view already holds closes the gap it proves, without an error", () => {
  const walk = journalWalk(toolJournal("a60"), ["r22"]);
  walk.replay("u10", "r1");
  // The view stays open while the batch's results stream live, then reconnects; the reconnect's
  // replay starts inside the batch, where the live stream stopped. Live arrival proves no edge.
  for (let index = 1; index <= 39; index += 1) walk.live(`r${index}`);
  walk.replay("r40");
  expect(select(walk.view(), "a60")).toMatchObject({ error: false, kind: "gap" });
  // The automatic read gets r22–r39, which the view holds. It proves the edges up to r40 but not
  // the one after a20, so the gap moves on without an error.
  walk.read("a60");
  expect(select(walk.view(), "a60")).toMatchObject({ error: false, kind: "gap" });
  // The gap's own control reads the rest, with no new replay, and proves the interval.
  walk.read("a60");
  expect(walk.view().gaps).toEqual([]);
});

test("a result from a disconnected replay advances the gap without proving continuity", () => {
  const walk = journalWalk(toolJournal("a60", 2), ["r1"]);
  walk.replay("u10", "a20");
  walk.replay("r1", "r2"); // This replay did not carry the missing a20.
  walk.replay("r2");
  walk.read("a60"); // The page gives only the already-held r1.
  expect(select(walk.view(), "a60")).toMatchObject({
    disabled: false,
    error: false,
    kind: "gap",
    read: { cursor: { before: "before:r1" } },
  });
  walk.read("a60");
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20", "a60"]);
  expect(walk.view().gaps).toEqual([]);
});

// Review thread PRRT_kwDORFy7ds7AKJ8o (dispatch://LINUX-2507/comment/4df06745-b65a-4f87-bd33-e1382fa378a8):
// only frames one replay or one page delivered side by side prove two records adjacent. Oh My Pi
// publishes the steered U after the results the host sorts it before, so live order proves nothing.
test("review thread AKJ8o: a steered message lost in an outage keeps its line until a page delivers it", () => {
  const walk = journalWalk(toolJournal("a60", 60, true), ["r22"], ["U"]);
  walk.replay("u10", "U"); // [u10, a20], earlier null.
  for (let index = 1; index <= 39; index += 1) walk.live(`r${index}`);
  walk.publish("U"); // Published after the batch, during the outage: U is never live.
  walk.replay("r40"); // The outage ends: [r40–r60, a60], cursor before:r40.
  walk.read("a60"); // The automatic read: r22–r39, cursor before:r22.
  expect(select(walk.view(), "a60")).toMatchObject({
    error: false,
    kind: "gap",
    read: { cursor: { before: "before:r22" } },
  });
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20", "a60"]);
  walk.read("a60"); // The next automatic read: u10, a20, U, r1–r21.
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20", "U", "a60"]);
  expect(walk.view().gaps).toEqual([]);
});

// Review thread PRRT_kwDORFy7ds7AKJ9w: a top read the session answered shows no error. The press
// reads on until a page adds a turn or reaches the session's first record.
test("review thread AKJ9w: a top press answered with tool results and an older cursor reads on to the turn", () => {
  const walk = journalWalk(toolJournal("a100", 40), ["r10"]);
  walk.replay("r30"); // [r30–r40, a100], cursor before:r30.
  walk.read("top"); // r10–r29 and cursor before:r10: no turn.
  expect(walk.view().top).toMatchObject({
    error: false,
    kind: "page",
    read: { cursor: { before: "before:r10" }, kind: "top" },
  });
  expect(topReadDue(walk.history)).toMatchObject({
    cursor: { before: "before:r10" },
    kind: "top",
  });
  walk.readOn(); // u10, a20, r1–r9.
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20", "a100"]);
  expect(walk.view()).toEqual({ gaps: [], top: undefined });
});

// Review thread PRRT_kwDORFy7ds7AKJ8o, round 10 (dispatch://LINUX-2507/comment/4a3fdd29-882a-4697-a70e-f4cde61b8202,
// point 1): a proof that two records are adjacent holds only within the connection in which one
// reply delivered them side by side. The view opens during the batch, before the steered U is
// published, so its replay gives a20 and r1 side by side; the outage publishes r40–r60, U, which
// the host sorts between a20 and r1, and a100.
test("R11 review thread AKJ8o: a replay during the batch proves no edge after the outage, so the line stays", () => {
  const walk = journalWalk(toolJournal("a100", 60, true), ["r22"], ["U"]);
  walk.replay("u10", "r40"); // [u10, a20, r1–r39], earlier null: U is not published yet.
  walk.publish("U"); // The outage: r40–r60, U and a100 are published.
  walk.replay("r40"); // [r40–r60, a100], cursor before:r40.
  expect(select(walk.view(), "a100")).toMatchObject({ error: false, kind: "gap" });
  walk.read("a100"); // The automatic read: r22–r39, cursor before:r22.
  expect(select(walk.view(), "a100")).toMatchObject({
    error: false,
    kind: "gap",
    read: { cursor: { before: "before:r22" } },
  });
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20", "a100"]);
  walk.read("a100"); // u10, a20, U, r1–r21.
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20", "U", "a100"]);
  expect(walk.view().gaps).toEqual([]);
});

// The reviewer's variant: the reconnect's replay starts lower, inside what the view holds. Nothing
// this connection delivered joins it to a20, so it draws the line.
test("R11 review thread AKJ8o: a reconnect replay that starts lower draws the line", () => {
  const walk = journalWalk(toolJournal("a100", 60, true), ["r22"], ["U"]);
  walk.replay("u10", "r40"); // [u10, a20, r1–r39], earlier null: U is not published yet.
  walk.publish("U"); // The outage: r40–r60, U and a100 are published.
  walk.replay("r30"); // [r30–r60, a100], cursor before:r30.
  expect(select(walk.view(), "a100")).toMatchObject({
    error: false,
    kind: "gap",
    read: { cursor: { before: "before:r30" } },
  });
  walk.read("a100"); // The automatic read: r22–r29, cursor before:r22.
  expect(select(walk.view(), "a100")).toMatchObject({
    error: false,
    kind: "gap",
    read: { cursor: { before: "before:r22" } },
  });
  walk.read("a100"); // u10, a20, U, r1–r21.
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20", "U", "a100"]);
  expect(walk.view().gaps).toEqual([]);
});

// Review thread PRRT_kwDORFy7ds7AKJ9w, round 10 (dispatch://LINUX-2507/comment/4a3fdd29-882a-4697-a70e-f4cde61b8202,
// point 2): every press of the top reads on, whatever cursor it reads. a20 arrives live before the
// first replay, so the top control reads the pending line's cursor.
test("R11 review thread AKJ9w: a press of the top reads a pending line's cursor on through tool results, with no second press and no error", () => {
  const walk = journalWalk(toolJournal("a60"), ["r22"]);
  walk.live("a20"); // Before the first replay.
  walk.replay("r40", "a60"); // [r40–r60], cursor before:r40.
  expect(walk.view().top).toMatchObject({
    disabled: false,
    error: false,
    kind: "page",
    read: { cursor: { before: "before:r40" }, kind: "pending" },
  });
  walk.read("top"); // The press: r22–r39, cursor before:r22, no turn.
  expect(walk.view().top).toMatchObject({
    error: false,
    kind: "page",
    read: { cursor: { before: "before:r22" } },
  });
  expect(topReadDue(walk.history)).toMatchObject({ cursor: { before: "before:r22" } });
  walk.readOn(); // u10, a20, r1–r21: the session's first turn.
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20"]);
  expect(walk.view()).toEqual({ gaps: [], top: undefined });
});

test("a page that gives back the cursor it read shows the error, at the top and at a gap", () => {
  const top = journalWalk(toolJournal("a100", 40), ["r10"]);
  top.replay("r30");
  top.stall("top");
  expect(top.view().top).toMatchObject({
    error: true,
    read: { cursor: { before: "before:r30" }, kind: "top" },
  });
  expect(topReadDue(top.history)).toBeUndefined();

  const gap = journalWalk(toolJournal("a100"), ["r22"]);
  gap.replay("u10", "r1");
  gap.replay("r40");
  gap.stall("a100");
  expect(select(gap.view(), "a100")).toMatchObject({
    error: true,
    read: { cursor: { before: "before:r40" } },
  });
});

/** An assistant turn that calls `count` tools, then their results `step` milliseconds apart,
 *  numbered from `first`, in the order the session writes them. */
function toolBatch(id: string, at: number, first: number, count: number, step = 1) {
  const results = Array.from({ length: count }, (_, index) =>
    toolResult(`r${first + index}`, at + step * (index + 1))
  );
  const calls = results.map(({ result }) => result.toolCallId);
  return [assistantTurn(id, at, calls), ...results];
}

/** The view's automatic reads, as the hook makes them: each reads the first line that offers its
 *  cursor without an error, until none does. The session answers every one of them, so none may
 *  leave an error on the top or on a line. */
function readLinesUntilStopped(walk: { view(): Controls; read(target: string): void }) {
  for (let reads = 0; reads < 10; reads += 1) {
    const line = walk.view().gaps.find((gap) => gap.kind === "gap" && !gap.disabled && !gap.error);
    if (line === undefined) return;
    walk.read(line.id);
    const { gaps, top } = walk.view();
    const errors = [top, ...gaps].filter(hasError);
    expect(errors).toEqual([]);
  }
  throw new Error("the automatic reads did not stop");
}

// The implementer's trace of round 12: a run shows a20, its results and a100–a150 live. F, a
// follow-up queued while a20's tools ran, is stamped between r60 and a100, and Oh My Pi writes it
// when the run would end, after a150, while no connection carries it; the next run then writes more
// than one replay holds. The host places F just after a150 (`placeRecords`), so the reconnect's
// replay, which starts inside the next run, leaves a line after a150 that marks F's place until the
// line's reads deliver it. Stamped, F would sort between a20 and a100, which the view shows side by
// side, with no line.
test("a follow-up published during an end after the turns it was queued before keeps a line until a page delivers it", () => {
  const later = [100, 110, 120, 130, 140, 150].map((at) => `a${at}`);
  const walk = journalWalk(
    inHostOrder([
      turnFrame("u10", 10_000),
      ...toolBatch("a20", 20_000, 1, 60),
      ...later.map((id) => assistantTurn(id, Number(id.slice(1)) * 1_000)),
      turnFrame("F", 20_065),
      ...toolBatch("a200", 200_000, 61, 20),
      assistantTurn("a300", 300_000),
    ]).records,
    ["a150", "r61"],
    ["F"]
  );
  walk.replay("u10", "a20"); // [u10], earlier null.
  walk.live("a20");
  for (let index = 1; index <= 60; index += 1) walk.live(`r${index}`);
  for (const id of later) walk.live(id);
  walk.publish("F"); // The connection has ended; the next run is written after F.
  walk.replay("r70"); // The reconnect: [r70–r80, a300], cursor before:r70.
  expect(select(walk.view(), "a300")).toMatchObject({ disabled: false, error: false, kind: "gap" });
  readLinesUntilStopped(walk); // r61–r69, then a150, F and a200.
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual([
    "u10",
    "a20",
    ...later,
    "F",
    "a200",
    "a300",
  ]);
  expect(walk.view()).toEqual({ gaps: [], top: undefined });
});

// The reviewer's trace of review thread PRRT_kwDORFy7ds7AQeVI: the line before a100 holds a cursor
// a replay gave before F, a follow-up queued while a20's tools ran, was published, and F is
// published during an end. Stamped, F would sort between r60 and a100, inside the line and above
// every cursor its reads take, so a first turn the last connection proved after the line's cursor,
// a100, would close the line with F unshown. The host places F after a200, the newest turn it
// published before it, so the reconnect's replay shows F. The end drops the line's walk with that
// first turn (`pauseHistory`): the line waits for the reconnect's replay, and its reads walk down
// from that replay's cursor through a100, which proves the line in this connection, and close it.
test("review thread AQeVI: a follow-up published during an end shows, and the line's automatic reads close it with no error and no press", () => {
  const walk = journalWalk(
    inHostOrder([
      turnFrame("u10", 10_000),
      ...toolBatch("a20", 20_000, 1, 60),
      ...toolBatch("a100", 100_000, 61, 1),
      assistantTurn("a200", 200_000),
      turnFrame("F", 20_065),
    ]).records,
    ["r22"],
    ["F"]
  );
  walk.replay("u10", "r1"); // [u10, a20], earlier null.
  walk.replay("r40"); // [r40–r60, a100, r61, a200], cursor before:r40: F is not published yet.
  expect(select(walk.view(), "a100")).toMatchObject({
    error: false,
    kind: "gap",
    read: { cursor: { before: "before:r40" } },
  });
  walk.publish("F"); // During the end.
  walk.replay("a200"); // The reconnect's replay: [a200, F], cursor before:a200.
  readLinesUntilStopped(walk); // From before:a200: r22–r61, then u10, a20 and r1–r21.
  expect(walk.conversation.messages.map(({ id }) => id)).toEqual([
    "u10",
    "a20",
    "a100",
    "a200",
    "F",
  ]);
  expect(walk.view()).toEqual({ gaps: [], top: undefined });
});

// A steered message is stamped when it is queued, here among a20's results, and written after the
// batch; the host keeps its stamp, since a20 is the newest turn (`placeRecords`). The view's first
// replay holds records alone, r40–r45, so its line after a20 knows no first turn, and a press reads
// r22–r39, which moves that line's cursor to before:r22. The connection ends; U2, between r30 and
// r31, and a100 are published, and a100 arrives live before the reconnect's replay. Kept across the
// end, the cursor before:r22 would sit below U2, where no read of it reaches, and tied to the
// replay's before:r40 it would take a100 as its first turn and close the line with U2 unshown. Every
// end drops a line's walk (`pauseHistory`), so the line before a100 waits for the reconnect's replay
// and its reads walk down from that replay's cursor, before:r40, through U2 (and U1), and close it.
for (const steered of [["U2"], ["U1", "U2"]]) {
  test(`steered ${steered.join(" and ")}, stamped among a batch's results and published during an end, show once the line's automatic reads close it with no error`, () => {
    const walk = journalWalk(
      inHostOrder([
        turnFrame("u10", 10_000),
        ...toolBatch("a20", 20_000, 1, 60, 2),
        ...(steered.includes("U1") ? [turnFrame("U1", 20_021)] : []),
        turnFrame("U2", 20_061),
        assistantTurn("a100", 100_000),
      ]).records,
      ["r22"],
      steered
    );
    walk.live("a20"); // Before the first replay.
    walk.replay("r40", "r46"); // [r40–r45], cursor before:r40, while the batch runs.
    walk.read("top"); // The press reads the pending line's cursor: r22–r39, cursor before:r22.
    walk.disconnect();
    for (const id of steered) walk.publish(id);
    walk.live("a100"); // The next connection's first frame, before its replay.
    walk.replay("r40"); // [r40–r60, a100], cursor before:r40.
    readLinesUntilStopped(walk); // r22–r39 with U2, then u10, a20 and r1–r21 (with U1).
    expect(walk.conversation.messages.map(({ id }) => id)).toEqual([
      "u10",
      "a20",
      ...steered,
      "a100",
    ]);
    expect(walk.view()).toEqual({ gaps: [], top: undefined });
  });
}

for (const witness of witnesses) {
  test(witness.name, () => {
    const trace: string[] = [];
    const run = newRun(trace);
    let state = start(
      journals["journal" in witness ? (witness.journal ?? "turns") : "turns"],
      true,
      witness.pageSize,
      ("initialTurns" in witness ? witness.initialTurns : undefined) ?? 2,
      "pager" in witness ? witness.pager : "journal"
    );
    let view = inspect(state, run);
    const events = witness.events.split(",");
    for (const [index, event] of events.entries()) {
      trace.push(event);
      const action = [...actions(state, view)].find((candidate) => actionName(candidate) === event);
      if (action === undefined) return run.fail(`witness event not enabled: ${event}`);
      if ("lastRead" in witness && index === events.length - 1) {
        const { gapBefore, gapEnd, topEnd } = witness.lastRead;
        expect(view?.top).toMatchObject({
          read: { cursor: { before: cursor(state.host, topEnd) }, kind: "top" },
        });
        expect(view && select(view, gapBefore)).toMatchObject({
          read: { cursor: { before: cursor(state.host, gapEnd) }, kind: "gap" },
        });
        expect(has(state.mount?.proof ?? 0, witness.provedBefore)).toBe(false);
      }
      if ("pendingBeforePress" in witness && event === "press top") {
        expect(view?.top).toMatchObject({ disabled: false, read: { kind: "pending" } });
      }
      state = step(state, action, view, run);
      view = inspect(state, run);
      if (
        "readOn" in witness &&
        witness.readOn !== undefined &&
        index + 1 === witness.readOn.after
      ) {
        expect(view?.top).toMatchObject({ error: false, kind: "page" });
        expect(state.mount && topReadDue(state.mount.actual.history)).toMatchObject({
          cursor: { before: cursor(state.host, witness.readOn.end) },
          ...("kind" in witness.readOn && { kind: witness.readOn.kind }),
        });
      }
      if (
        "waitingBefore" in witness &&
        action.kind === "write" &&
        `t${state.host.count}` === witness.waitingBefore
      ) {
        expect(view?.gaps).toContainEqual({ id: witness.waitingBefore, kind: "waiting" });
      }
    }
    if ("waitingTop" in witness) expect(view?.top).toEqual({ disabled: true, kind: "waiting" });
    if ("topEnd" in witness && witness.topEnd !== undefined) {
      expect(view?.top).toMatchObject({
        disabled: false,
        error: false,
        kind: "page",
        read: { cursor: { before: cursor(state.host, witness.topEnd) }, kind: "top" },
      });
    }
    if ("stoppedAt" in witness && witness.stoppedAt !== undefined) {
      // The run stopped with the error at the place it read, and the hook asks for nothing more.
      expect(view && select(view, witness.stoppedAt)).toMatchObject({ error: true });
      expect(state.mount && topReadDue(state.mount.actual.history)).toBeUndefined();
      const reads = [...actions(state, view)].filter(
        (action) => action.kind === "read" && action.source === "auto"
      );
      expect(reads).toEqual([]);
    }
    if ("provedBefore" in witness && witness.provedBefore !== undefined) {
      expect(has(state.mount?.proof ?? 0, witness.provedBefore)).toBe(true);
    }
    if ("finalTurns" in witness && witness.finalTurns !== undefined) {
      const turnIds = state.mount?.actual.conversation.messages.map(({ id }) => id);
      expect(turnIds).toEqual([...witness.finalTurns]);
    }
    if ("gapBefore" in witness && witness.gapBefore !== undefined) {
      const gap = view && select(view, witness.gapBefore);
      expect(gap).toMatchObject({ disabled: false, error: false, kind: "gap" });
    }
    if ("closed" in witness) expect(view?.gaps).toEqual([]);
    expect(run.coverage).toContain(witness.outcome);
  });
}

// Compare the entire product state. Walk shortest prefixes first, so the first visit has
// enough events left to cover every suffix of later visits. Also expand fixed witness paths.
function stateKey(): (state: State) => string {
  // History and conversation are immutable and shared across many host/wire states.
  const byObject = new WeakMap<object, number>();
  const byValue = new Map<string, number>();
  function id(value: object): number {
    const cached = byObject.get(value);
    if (cached !== undefined) return cached;
    const encoded = JSON.stringify(value, (_key, part: unknown) =>
      part instanceof Set ? [...part] : part
    );
    const valueId = byValue.get(encoded) ?? byValue.size;
    byValue.set(encoded, valueId);
    byObject.set(value, valueId);
    return valueId;
  }
  return ({ host: { journal: _journal, ...host }, mount }) => {
    if (mount === undefined) return JSON.stringify(host);
    const { actual, ...wire } = mount;
    return JSON.stringify([host, wire, id(actual.history), id(actual.conversation)]);
  };
}

interface Profile {
  readonly journal: Journal;
  readonly pageable: boolean;
  readonly pageSize: number;
  readonly count: number;
  readonly pager: Host["pager"];
}

const profiles: readonly Profile[] = [
  { count: 2, journal: turnsJournal, pageSize: 1, pageable: true, pager: "journal" },
  { count: 2, journal: turnsJournal, pageSize: MAX_TURNS, pageable: true, pager: "journal" },
  { count: 0, journal: turnsJournal, pageSize: MAX_TURNS, pageable: true, pager: "journal" },
  { count: 2, journal: turnsJournal, pageSize: 1, pageable: false, pager: "journal" },
  { count: 0, journal: turnsJournal, pageSize: 1, pageable: false, pager: "journal" },
  { count: 2, journal: turnsJournal, pageSize: 1, pageable: true, pager: "alternating" },
  { count: 2, journal: recordsJournal, pageSize: 1, pageable: true, pager: "journal" },
  { count: 2, journal: recordsJournal, pageSize: 2, pageable: true, pager: "journal" },
  { count: 2, journal: recordsJournal, pageSize: 1, pageable: false, pager: "journal" },
  { count: 2, journal: followUpJournal, pageSize: 1, pageable: true, pager: "journal" },
  { count: 2, journal: followUpJournal, pageSize: 1, pageable: false, pager: "journal" },
];

function profileName({ count, journal, pageSize, pageable, pager }: Profile): string {
  if (pager === "alternating") return `pages that alternate two cursors, initial turns=${count}`;
  return journal === turnsJournal
    ? `pageable=${pageable}, page size=${pageSize}, initial turns=${count}`
    : `${journal.name} journal, pageable=${pageable}, page size=${pageSize}, initial records=${count}`;
}

for (const profile of profiles) {
  const { count, journal, pageSize, pageable, pager } = profile;
  const name = profileName(profile);
  const bound = journal === turnsJournal ? MAX_EVENTS : MAX_RECORD_EVENTS;
  test(`exhaustive history up to ${bound} events (${name})`, () => {
    const trace: string[] = [];
    const run = newRun(trace);
    const { coverage } = run;
    const reached = new Set<string>();
    const seen = new Set<string>();
    const key = stateKey();
    const checked = Array<number>(bound).fill(0);
    const required = pageable
      ? witnesses
          .filter(
            (witness) =>
              witness.pageSize === pageSize &&
              ("initialTurns" in witness ? witness.initialTurns : 2) === count &&
              ("journal" in witness ? witness.journal : "turns") === journal.name &&
              ("pager" in witness ? witness.pager : "journal") === pager
          )
          .map(({ name, events }) => ({ name, path: events.split(",") }))
          .filter(({ path }) => path.length <= bound)
      : [];
    interface Branch {
      state: State;
      view: Controls | undefined;
      events: string[];
      candidates: typeof required;
    }
    const initial = start(journal, pageable, pageSize, count, pager);
    let frontier: Branch[] = [
      { candidates: required, events: [], state: initial, view: inspect(initial, run) },
    ];
    seen.add(key(initial));
    for (let depth = 0; depth < bound; depth += 1) {
      const following: Branch[] = [];
      for (const { candidates, events, state, view } of frontier) {
        trace.length = 0;
        trace.push(...events);
        for (const action of actions(state, view)) {
          const event = actionName(action);
          const next =
            candidates.length === 0
              ? candidates
              : candidates.filter(({ path }) => path[depth] === event);
          trace.push(event);
          const updated = step(state, action, view, run);
          const updatedView = inspect(updated, run);
          checked[depth] += 1;
          for (const witness of next) {
            if (witness.path.length === trace.length) reached.add(witness.name);
          }
          if (depth + 1 < bound) {
            const id = key(updated);
            if (next.length > 0 || !seen.has(id)) {
              seen.add(id);
              following.push({
                candidates: next,
                events: [...trace],
                state: updated,
                view: updatedView,
              });
            }
          }
          trace.pop();
        }
      }
      frontier = following;
    }
    expect([...reached].sort()).toEqual(required.map(({ name }) => name).sort());
    if (pageable) {
      expect(coverage).toContain("ordinary re-arm");
      expect(coverage).toContain("unwatched turn");
      expect(coverage).toContain("replay requested by notice");
      expect(coverage).toContain("replay covered queued notice");
    } else {
      expect(coverage).not.toContain("replay requested by notice");
      expect(coverage).not.toContain("replay covered queued notice");
    }
    expect(coverage).toContain(pageable ? "nonempty cursor" : "nonempty absent");
    expect(coverage).toContain(pageable ? "nonempty null" : "empty absent");
    expect(coverage).toContain("no replay");
    expect(coverage).toContain("sleep/wake");
    expect(coverage).toContain("offline turn");
    expect(coverage).toContain("live turn");
    expect(coverage).toContain("outage without offline turns");
    expect(coverage).toContain("relay ended");
    if (pager === "alternating") {
      // R3's bound: a press and a line's automatic reads each stop at the repeated cursor.
      expect(coverage).toContain("top press stopped at a repeated cursor");
      expect(coverage).toContain("auto line stopped at a repeated cursor");
    } else if (journal === turnsJournal) {
      if (pageable && count === 0) expect(coverage).toContain("empty null");
      if (pageable && count === 2 && pageSize === MAX_TURNS) {
        expect(coverage).toContain("auto proved adjacency");
      }
      if (pageable && count === 2 && pageSize === 1) {
        expect(coverage).toContain("empty cursor");
        expect(coverage).toContain("restart restored");
        expect(coverage).toContain("restart empty");
        expect(coverage).toContain("expired request answered by fresh host");
        expect(coverage).toContain("expired direct top");
        for (const control of ["top", "inline"]) {
          for (const outcome of ["page", "duplicate", "transient", "expired"]) {
            expect(coverage).toContain(`press ${control} ${outcome}`);
            expect(coverage).toContain(`auto ${control} ${outcome}`);
          }
        }
        expect(coverage).toContain("top read on");
        expect(coverage).toContain("top read on through a line's cursor");
      }
    } else if (journal === followUpJournal) {
      // The host places the follow-up after the turn it was queued before, so no record it
      // publishes sorts before one it published earlier.
      expect(coverage).not.toContain("live frames out of host order");
      expect(coverage).toContain("follow-up published live");
      expect(coverage).toContain("follow-up published in an outage");
      expect(coverage).toContain("replay splits a call from its results");
      if (pageable) {
        expect(coverage).toContain("page splits a call from its results");
        expect(coverage).toContain("top read on");
        expect(coverage).toContain("auto inline page");
        expect(coverage).toContain("auto proved adjacency");
      }
    } else {
      expect(coverage).toContain("live frames out of host order");
      expect(coverage).toContain("steered message lost in an outage");
      expect(coverage).toContain("replay joins two records a later record sorts between");
      expect(coverage).toContain("replay with state frames");
      expect(coverage).toContain("state-only replay");
      expect(coverage).toContain("results-only replay");
      expect(coverage).toContain("replay splits a call from its results");
      if (pageable) {
        expect(coverage).toContain("results-only page");
        expect(coverage).toContain("page splits a call from its results");
        expect(coverage).toContain("top read on");
        expect(coverage).toContain("top read on through a line's cursor");
        expect(coverage).toContain("auto top page");
        expect(coverage).toContain("auto top duplicate");
        expect(coverage).toContain("auto inline page");
        expect(coverage).toContain("auto inline duplicate");
        expect(coverage).toContain("auto proved adjacency");
      }
      if (pageSize > 1) {
        expect(coverage).toContain("page joins two records a later record sorts between");
      }
    }
    console.log(
      `Checked prefixes by depth, with identical suffixes reused (${name}): ${checked.join(", ")}`
    );
  });
}

// Each list's walks together reach every behaviour its profiles require (`requireCoverage` below).
// A new event or a new host changes every walk, so a change to either picks its seeds again.
const seededPaths = [
  [17, 20],
  [113, 22],
  [271, 24],
  [577, 26],
  [1021, 27],
  [1747, 28],
  [2713, 29],
  [4093, MAX_WALK_EVENTS],
  [346946, MAX_WALK_EVENTS],
  [1957, MAX_WALK_EVENTS], // A press of the top that reads a line's cursor reads on.
] as const;

// The records journal's walks: an inline page, a lost steered message, live frames out of host
// order, a reply that joins two records the steered message later sorts between, and a top press
// that reads on.
const recordSeededPaths = [
  [1, MAX_WALK_EVENTS],
  [51, MAX_WALK_EVENTS],
  [77, MAX_WALK_EVENTS],
  [82, MAX_WALK_EVENTS],
  [108, MAX_WALK_EVENTS],
  [162, MAX_WALK_EVENTS],
  [324, MAX_WALK_EVENTS],
  [341, MAX_WALK_EVENTS],
  [381, MAX_WALK_EVENTS],
  [16, MAX_WALK_EVENTS],
  [1932, MAX_WALK_EVENTS],
] as const;

// The faulty plugin's walks: a press and a line's automatic reads each meet a repeated cursor.
const alternatingSeededPaths = [
  [1, MAX_WALK_EVENTS], // A transient top press, and a duplicate one that reads on.
  [117, MAX_WALK_EVENTS], // A top press stopped at a repeated cursor; a transient line press.
  [271, MAX_WALK_EVENTS], // A transient automatic line read.
  [319, MAX_WALK_EVENTS], // A line's automatic reads stopped at a repeated cursor; duplicate reads.
] as const;

// The follow-up journal's walks: a follow-up published live and one published in an outage, an
// inline page, and a top press that reads on through a line's cursor.
const followUpSeededPaths = [
  [93, MAX_WALK_EVENTS], // A follow-up lost in an outage; a top press page.
  [26, MAX_WALK_EVENTS], // A follow-up published live.
  [2234, MAX_WALK_EVENTS], // A top press read on through a line's cursor, proving adjacency.
  [2256, MAX_WALK_EVENTS], // A line's page, and its expired cursor answered by a fresh host.
] as const;

function seededIndex(seed: number): (length: number) => number {
  let bits = seed;
  return (length) => {
    // xorshift32: the action choices do not depend on Bun's test-order seed.
    bits ^= bits << 13;
    bits ^= bits >>> 17;
    bits ^= bits << 5;
    return (bits >>> 0) % length;
  };
}

for (const profile of profiles) {
  const { count, journal, pageSize, pageable, pager } = profile;
  const name = profileName(profile);
  const paths =
    pager === "alternating"
      ? alternatingSeededPaths
      : journal === turnsJournal
        ? seededPaths
        : journal === recordsJournal
          ? recordSeededPaths
          : followUpSeededPaths;
  test(`seeded history walks (${name})`, () => {
    const coverage = new Set<string>();
    const traces: string[] = [];
    const reads: string[] = [];
    for (const [seed, length] of paths) {
      const choose = seededIndex(seed);
      const trace: string[] = [];
      const traceText = () =>
        `${name}, seed=${seed}, ${length} events\n${trace.map((event, i) => `${i + 1}. ${event}`).join("\n")}`;
      const run: Run = {
        coverage: new Set(),
        fail: (reason) => {
          throw new Error(reason);
        },
      };
      const requested: string[] = [];
      try {
        let state = start(journal, pageable, pageSize, count, pager);
        let view = inspect(state, run);
        for (let i = 0; i < length; i += 1) {
          const enabled = [...actions(state, view)];
          const action = enabled[choose(enabled.length)];
          let event = actionName(action);
          const control =
            action.kind === "read" && view !== undefined ? select(view, action.target) : undefined;
          if (control?.kind === "page" || control?.kind === "gap") {
            event += ` [${control.read.cursor.before}]`;
            requested.push(event);
          }
          trace.push(event);
          state = step(state, action, view, run);
          view = inspect(state, run);
        }
      } catch (error) {
        throw new Error(`${traceText()}\n${error}`, { cause: error });
      }
      traces.push(traceText());
      if (requested.length > 0) reads.push(`${seed}: ${requested.join(", ")}`);
      for (const dimension of run.coverage) coverage.add(dimension);
    }
    const requireCoverage = (...dimensions: string[]) => {
      if (!dimensions.some((dimension) => coverage.has(dimension))) {
        throw new Error(`Missing ${dimensions.join(" or ")}\n${traces.join("\n\n")}`);
      }
    };
    requireCoverage("relay ended");
    if (pager === "alternating") {
      requireCoverage("top press stopped at a repeated cursor");
      requireCoverage("auto line stopped at a repeated cursor");
      requireCoverage("replay requested by notice");
    } else if (pageable) {
      requireCoverage("press top page");
      requireCoverage("auto inline page", "press inline page", "auto proved adjacency");
      requireCoverage("replay requested by notice");
      // A page of the whole journal adds a turn or reaches the first record at once.
      if (pageSize < MAX_TURNS) requireCoverage("top read on through a line's cursor");
    } else {
      requireCoverage("nonempty absent");
      requireCoverage("ordinary re-arm");
      if (reads.length > 0) throw new Error(`Cursorless host read a page\n${traces.join("\n\n")}`);
    }
    if (journal === recordsJournal) {
      requireCoverage("live frames out of host order");
      requireCoverage("steered message lost in an outage");
      requireCoverage("replay joins two records a later record sorts between");
      requireCoverage("results-only replay", "results-only page");
      requireCoverage("replay with state frames");
      if (pageable) {
        requireCoverage("page splits a call from its results");
        requireCoverage("top read on");
      }
    }
    if (journal === followUpJournal) {
      requireCoverage("follow-up published live");
      requireCoverage("follow-up published in an outage");
    }
    console.log(`Seeded reads (${name}): ${reads.join("; ") || "none"}`);
    console.log(`Seeded coverage (${name}): ${[...coverage].sort().join("; ")}`);
  });
}

import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import {
  AGENT_STREAM_HISTORY_CURSOR_BYTES,
  AGENT_STREAM_LIMITS,
  AGENT_STREAM_PROTOCOL,
  AGENT_STREAM_TRUNCATION_SUFFIX,
  type AgentStreamFrame,
  type AgentStreamHistoryPage,
  type AgentStreamPart,
  compareAgentStreamHistoryPosition,
} from "@legion/contracts";

type MaterializeHistoryMessage<M, Body> = (message: M) => Promise<Body>;

export interface AgentStreamHistoryRead<M, Body = M> {
  /** Host messages or index entries supplying just the metadata needed to select a page. */
  readonly messages: Iterable<M>;
  readonly dispatchMessageIdOf?: (message: Body) => string | undefined;
  /** Opens a body reader for one bounded selection, and returns undefined if it becomes stale. */
  readonly withMessageBodies: <T>(
    use: (materialize: MaterializeHistoryMessage<M, Body>) => Promise<T>
  ) => Promise<T | undefined>;
}

export interface AgentStreamHistorySource<M, Body = M> {
  /** Read the attached session's transcript, not a path or session selected by the cursor.
   *  Return undefined if the source is no longer current or cannot be read. */
  readonly read: () =>
    | AgentStreamHistoryRead<M, Body>
    | undefined
    | Promise<AgentStreamHistoryRead<M, Body> | undefined>;
}

export interface OrderedHistoryEntry {
  readonly key: string;
  readonly at: number;
  historyTie?: string;
}

export interface TranscriptEntry<M> extends OrderedHistoryEntry {
  readonly raw: M;
}

interface HistoryPosition {
  readonly at: number;
  readonly tie: string;
}

export type HistoryBoundary = HistoryPosition | "tail";

export function historyTie(entry: OrderedHistoryEntry): string {
  // An identity can contain a provider id or arbitrary tag. Keep the cursor bounded even then.
  entry.historyTie ??= createHash("sha256").update(entry.key).digest("base64url");
  return entry.historyTie;
}

function tieOf(position: OrderedHistoryEntry | HistoryPosition): string {
  return "key" in position ? historyTie(position) : position.tie;
}

/** The boundary order cannot depend on a live sequence number lost when the ring evicts. */
export function compareHistory(
  left: OrderedHistoryEntry,
  right: OrderedHistoryEntry | HistoryPosition
): number {
  return compareAgentStreamHistoryPosition(left, right, tieOf);
}

/**
 * What a record is to the conversation order (`ConversationOrder`): `user`, a user message or an
 * Envoy card, which the order can move and which counts as a turn; `turn`, an assistant message,
 * which counts as a turn and keeps its stamp; `none`, a tool result or a record the host never
 * writes, which keeps its stamp and does not count.
 */
export type OrderRole = "user" | "turn" | "none";

/**
 * The host's conversation order: one rule, read over records in the order the session wrote them,
 * which the live ring and every transcript read apply alike, so live frames, replays, pages and a
 * restore give one order.
 *
 * A position is (at, tie), as `compareHistory` compares them. The order keeps the newest position
 * of a turn it has counted. A user message whose own position sorts before it takes the position
 * just after it: that turn's `at` plus one millisecond, with the message's own tie. Oh My Pi stamps
 * a follow-up when it is queued and writes it only when the run would end, after turns stamped
 * later, and a reader that has already shown those turns side by side never looks between them.
 * One millisecond more than the newest turn's `at` sorts after that turn whatever the two ties are,
 * keeps the millisecond scale every other position has, and sorts before any turn stamped after
 * that millisecond. The tie is a digest of the message's key, and neither the key nor the frame's
 * id changes, so only the message's place does. A moved message counts as a turn, so two late
 * follow-ups keep the order the session wrote them in.
 *
 * An assistant message is never moved: the host hands it over when it starts and writes it when it
 * ends, and another record can be written between the two, so its place in the session's order is
 * not one place. A tool result neither moves nor counts, so a message steered in during a tool
 * batch, stamped after every turn already published and before some of the batch's results, keeps
 * its own stamp.
 *
 * `first` is the first turn the order counted. claude-envoy records live messages before its
 * restore has walked the transcript, so until then the live order rests on those messages alone,
 * and a page that reads the transcript starts its own order again at that turn (the publisher's
 * `restartAt`). Once a walk from the transcript's first message has been taken up (`adopt`),
 * `first` is the transcript's first turn, and starting again there changes nothing.
 */
export class ConversationOrder {
  #newest: OrderedHistoryEntry | undefined;
  #first: string | undefined;

  get first(): string | undefined {
    return this.#first;
  }

  /** Where a record no copy has placed yet stands, which it counts at. */
  place<T extends OrderedHistoryEntry>(entry: T, role: OrderRole): T {
    const newest = this.#newest;
    const placed =
      role === "user" && newest !== undefined && compareHistory(entry, newest) < 0
        ? { ...entry, at: newest.at + 1 }
        : entry;
    this.count(placed, role);
    return placed;
  }

  /** Count a record whose position a copy already holds, such as the ring's. */
  count(entry: OrderedHistoryEntry, role: OrderRole): void {
    if (role === "none") return;
    this.#first ??= entry.key;
    if (this.#newest === undefined || compareHistory(entry, this.#newest) > 0) this.#newest = entry;
  }

  /** Take up where a restore's walk of the transcript ended: its first turn, if it counted one,
   *  and its newest, if that is newer. */
  adopt(walk: ConversationOrder): void {
    if (walk.#first !== undefined) this.#first = walk.#first;
    if (walk.#newest !== undefined) this.count(walk.#newest, "turn");
  }

  /** Start again with nothing counted. */
  reset(): void {
    this.#newest = undefined;
    this.#first = undefined;
  }
}

/** The newest `historyMessages` of `entries` by position, oldest first, and whether any did not fit. */
export function selectRestoreTail<T extends OrderedHistoryEntry>(
  entries: Iterable<T>
): { evicted: boolean; latest: T[] } {
  const latest: T[] = [];
  let evicted = false;
  for (const entry of entries) {
    if (keepNewestHistoryEntry(latest, entry)) evicted = true;
  }
  return { evicted, latest: latest.reverse() };
}

/** Insert into the bounded newest-first selection. Return true if a distinct key did not fit. */
function keepNewestHistoryEntry<T extends OrderedHistoryEntry>(entries: T[], entry: T): boolean {
  const last = entries.at(-1);
  if (
    entries.length === AGENT_STREAM_LIMITS.historyMessages &&
    last !== undefined &&
    compareHistory(last, entry) > 0
  ) {
    return true;
  }
  const duplicate = entries.findIndex((candidate) => candidate.key === entry.key);
  if (duplicate !== -1) entries.splice(duplicate, 1);
  let low = 0;
  let high = entries.length;
  while (low < high) {
    const mid = (low + high) >>> 1;
    const candidate = entries[mid];
    if (candidate !== undefined && compareHistory(candidate, entry) > 0) low = mid + 1;
    else high = mid;
  }
  entries.splice(low, 0, entry);
  if (entries.length <= AGENT_STREAM_LIMITS.historyMessages) return false;
  entries.pop();
  return true;
}

function signHistory(secret: Uint8Array, body: string): string {
  return createHmac("sha256", secret).update(body).digest("base64url");
}

export function historyCursor(secret: Uint8Array, entry: OrderedHistoryEntry | undefined): string {
  const body = entry === undefined ? "tail" : `${entry.at}:${historyTie(entry)}`;
  return `${body}.${signHistory(secret, body)}`;
}

export function readHistoryCursor(secret: Uint8Array, before: string): HistoryBoundary | undefined {
  if (before.length > AGENT_STREAM_HISTORY_CURSOR_BYTES) return undefined;
  const end = before.lastIndexOf(".");
  if (end === -1) return undefined;
  const body = before.slice(0, end);
  // Compare the original spelling, not decoded base64url, which accepts noncanonical encodings.
  const expected = Buffer.from(signHistory(secret, body));
  const received = Buffer.from(before.slice(end + 1));
  if (expected.length !== received.length || !timingSafeEqual(expected, received)) return undefined;
  if (body === "tail") return body;
  const separator = body.indexOf(":");
  return { at: Number(body.slice(0, separator)), tie: body.slice(separator + 1) };
}

const encoder = new TextEncoder();
export const JSON_ARRAY_BYTES = 2;
const MAX_HISTORY_FRAME_BYTES = AGENT_STREAM_LIMITS.historyBytes - JSON_ARRAY_BYTES;

/** The UTF-8 bytes `value` serialises to, which is what NATS measures. */
export function jsonBytes(value: unknown): number {
  return encoder.encode(JSON.stringify(value)).length;
}

class JsonArrayBudget {
  readonly #limit: number;
  #bytes = JSON_ARRAY_BYTES;
  #separator = 0;

  constructor(limit: number) {
    this.#limit = limit;
  }

  get bytes(): number {
    return this.#bytes;
  }

  charge(bytes: number): void {
    this.#bytes += bytes + this.#separator;
    this.#separator = 1;
  }

  tryAdd(bytes: number): boolean {
    if (this.#bytes + this.#separator + bytes > this.#limit) return false;
    this.charge(bytes);
    return true;
  }
}

/** Frames enter newest first, with the fixed replay tail paid for before any message. */
export class HistoryFrames {
  readonly #budget = new JsonArrayBudget(AGENT_STREAM_LIMITS.historyBytes);
  readonly #frames: AgentStreamFrame[] = [];
  readonly #tail: readonly AgentStreamFrame[] | undefined;
  first: OrderedHistoryEntry | undefined;
  cut = false;

  constructor(tail?: readonly AgentStreamFrame[]) {
    this.#tail = tail;
    if (tail !== undefined) {
      for (const frame of tail) this.#budget.charge(jsonBytes(frame));
    }
  }

  tryAdd(entry: OrderedHistoryEntry, frame: AgentStreamFrame, bytes = jsonBytes(frame)): boolean {
    if (!this.#budget.tryAdd(bytes)) {
      this.cut = true;
      return false;
    }
    this.#frames.push(frame);
    this.first = entry;
    return true;
  }

  finish(): AgentStreamFrame[] {
    this.#frames.reverse();
    if (this.#tail !== undefined) this.#frames.push(...this.#tail);
    return this.#frames;
  }
}

/** Keep a single large message pageable even if its individually capped parts together exceed
 *  the array budget. Replay and live frames keep their existing behavior. */
function fitHistoryFrame(frame: AgentStreamFrame): { frame: AgentStreamFrame; bytes: number } {
  const bytes = jsonBytes(frame);
  if (bytes <= MAX_HISTORY_FRAME_BYTES || frame.kind !== "message") {
    return { frame, bytes };
  }
  const marker = { type: "text", text: AGENT_STREAM_TRUNCATION_SUFFIX } as const;
  const parts: AgentStreamPart[] = [];
  const clipped = { ...frame, message: { ...frame.message, parts } };
  const emptyBytes = jsonBytes(clipped);
  // `emptyBytes` already includes the part brackets; the budget's two brackets are for frames.
  const budget = new JsonArrayBudget(AGENT_STREAM_LIMITS.historyBytes - emptyBytes);
  budget.charge(jsonBytes(marker));
  for (const part of frame.message.parts) {
    if (!budget.tryAdd(jsonBytes(part))) break;
    parts.push(part);
  }
  parts.push(marker);
  return { frame: clipped, bytes: emptyBytes + budget.bytes - JSON_ARRAY_BYTES };
}

interface HistorySelection<T> {
  readonly candidates: readonly T[];
  readonly more: boolean;
}

export function selectHistoryPage<T extends OrderedHistoryEntry>(
  entries: Iterable<T>,
  boundary: HistoryBoundary
): HistorySelection<T> | undefined {
  const candidates: T[] = [];
  let more = false;
  let found = boundary === "tail";
  for (const entry of entries) {
    if (boundary !== "tail") {
      const order = compareHistory(entry, boundary);
      if (order === 0) found = true;
      if (order >= 0) continue;
    }
    if (keepNewestHistoryEntry(candidates, entry)) more = true;
  }
  return found ? { candidates, more } : undefined;
}

export async function buildHistoryPage<T extends OrderedHistoryEntry>(
  sessionID: string,
  secret: Uint8Array,
  selection: HistorySelection<T>,
  project: (entry: T) => AgentStreamFrame | Promise<AgentStreamFrame | undefined>
): Promise<AgentStreamHistoryPage | undefined> {
  const kept = new HistoryFrames();
  for (const entry of selection.candidates) {
    const projected = project(entry);
    const body = projected instanceof Promise ? await projected : projected;
    if (body === undefined) return undefined;
    const { frame, bytes } = fitHistoryFrame(body);
    // An unrepresentable identity cannot be shortened without changing the frame's key. Step
    // past it, so a page cut never returns the same cursor and attempts this row forever.
    if (bytes > MAX_HISTORY_FRAME_BYTES) {
      kept.first = entry;
      continue;
    }
    if (!kept.tryAdd(entry, frame, bytes)) break;
  }
  return {
    kind: "history",
    session_id: sessionID,
    v: AGENT_STREAM_PROTOCOL,
    frames: kept.finish(),
    ...((selection.more || kept.cut) && { earlier: historyCursor(secret, kept.first) }),
  };
}

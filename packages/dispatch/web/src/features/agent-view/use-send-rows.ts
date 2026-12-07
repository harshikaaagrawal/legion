import type { AgentConversationMessage, MessageWithTrees } from "@legion/contracts";
import { compareAgentStreamHistoryPosition } from "@legion/contracts/agent-stream";
import { type RefObject, useLayoutEffect, useMemo, useState, useSyncExternalStore } from "react";

import { compareTimestamps } from "../../lib/timestamps";
import { type HeldSend, stoppable, useSessionSendLandings } from "../conversation/held-sends";
import { isViewer } from "../refs/actor";
import { type DispatchTurn, matchTurnBody, type StreamPosition } from "./conversation";
import { type KeyedMessage, messageKey } from "./dispatch-marks";

// Match the recent root window in listAgentMessages. Unread conversations in the GET are
// independent of this cap on local acknowledgements.
const RECENT_SENDS = 50;

interface SendAttempt {
  readonly rowKey: string;
  readonly requestKey: string;
  readonly attemptId: number;
  readonly restored?: true;
}

type HeldSlot = SendAttempt & { readonly kind: "held"; readonly send: HeldSend };
type PostedSlot = SendAttempt & { readonly kind: "posted"; readonly message: MessageWithTrees };
type AcknowledgedSlot = SendAttempt & { readonly kind: "acknowledged"; readonly body: string };
type BoundSlot = SendAttempt & {
  readonly kind: "bound";
  readonly messageId: string;
  // GET can confirm the identity while the POST is still out and the reader still has controls.
  readonly held: boolean;
};

export type SendSlot = HeldSlot | PostedSlot | AcknowledgedSlot | BoundSlot;

interface Landing {
  readonly ordinal: number;
  readonly slot: PostedSlot | AcknowledgedSlot;
}

/** Both snapshots (held writes and local answers) update in the same write-store turn. Read them
 *  on the same React lane so removing the hold cannot briefly expose the deferred stream turn. */
function landingStore() {
  let count = 0;
  let recent: ReadonlyMap<string, Landing> = new Map();
  let notify: (() => void) | undefined;
  return {
    snapshot: () => recent,
    subscribe: (listener: () => void) => {
      notify = listener;
      return () => {
        notify = undefined;
      };
    },
    record(send: HeldSend, answer: MessageWithTrees | null) {
      const attempt = attemptOf(send);
      const slot: Landing["slot"] =
        answer === null
          ? { ...attempt, body: send.draft.draft.body, kind: "acknowledged" }
          : { ...attempt, kind: "posted", message: answer };
      const ordinal = ++count;
      const next = new Map(recent);
      for (const [key, landing] of next) {
        if (ordinal - landing.ordinal < RECENT_SENDS) break;
        next.delete(key);
      }
      next.delete(slot.rowKey);
      next.set(slot.rowKey, { ordinal, slot });
      recent = next;
      notify?.();
    },
    forget(read: ReadonlySet<string>, rendered: ReadonlyMap<string, Landing>) {
      let next: Map<string, Landing> | undefined;
      for (const key of read) {
        const landing = rendered.get(key);
        if (landing === undefined || recent.get(key) !== landing) continue;
        next ??= new Map(recent);
        next.delete(key);
      }
      if (next !== undefined) {
        recent = next;
        notify?.();
      }
    },
  };
}

interface StoredIndex {
  readonly byId: ReadonlyMap<string, AgentConversationMessage>;
  readonly byKey: ReadonlyMap<string, string | null>;
}

export interface ReconciledRows {
  readonly byMessage: ReadonlyMap<string, BoundSlot | PostedSlot>;
  readonly posted: readonly MessageWithTrees[];
  readonly readLandings: ReadonlySet<string>;
  readonly slots: ReadonlyMap<string, SendSlot>;
  readonly deferred: ReadonlyMap<string, DeferredTurn>;
  readonly seen: ReadonlySet<string>;
  readonly storedById: ReadonlyMap<string, AgentConversationMessage>;
}

export interface SendRowsCommit {
  readonly rows: ReconciledRows;
  readonly transcript: PlacedTranscript;
}

export function sendMessageId(slot: SendSlot): string | undefined {
  if (slot.kind === "bound") return slot.messageId;
  if (slot.kind === "posted") return slot.message.id;
  return undefined;
}

export function sendSlotBody(slot: HeldSlot | AcknowledgedSlot): string {
  return slot.kind === "held" ? slot.send.draft.draft.body : slot.body;
}

function attemptOf({ id, request, restored, rowKey }: HeldSend): SendAttempt {
  return { attemptId: id, requestKey: request.sendKey, restored, rowKey };
}

/** Local slots keep their first press's position and key even when Retry changes the HTTP
 * key. Only the current request can bind a slot to a stored message, never equal text. */
export function useSendRows(
  previous: RefObject<SendRowsCommit | null>,
  pending: readonly HeldSend[],
  stored: readonly AgentConversationMessage[],
  turns: ReadonlyMap<string, DispatchTurn>,
  sessionId: string,
  viewer: string | undefined
) {
  const [landings] = useState(landingStore);
  useSessionSendLandings(sessionId, landings.record);
  const recent = useSyncExternalStore(landings.subscribe, landings.snapshot);
  const index = useMemo((): StoredIndex => {
    const byId = new Map<string, AgentConversationMessage>();
    const byKey = new Map<string, string | null>();
    for (const message of stored) {
      byId.set(message.id, message);
      const key = message.send_request_key;
      if (key == null || !isViewer(message.author, viewer)) continue;
      // HTTP keys expire; even if a caller reused one, two stored messages are two rows.
      byKey.set(key, byKey.has(key) ? null : message.id);
    }
    return { byId, byKey };
  }, [stored, viewer]);
  const rows = useMemo(
    () => reconcile(previous.current?.rows ?? null, pending, recent, index, turns),
    [index, pending, previous, recent, turns]
  );
  useLayoutEffect(() => {
    landings.forget(rows.readLandings, recent);
  }, [landings, recent, rows]);
  return rows;
}

function reconcile(
  previous: ReconciledRows | null,
  pending: readonly HeldSend[],
  landings: ReadonlyMap<string, Landing>,
  stored: StoredIndex,
  turns: ReadonlyMap<string, DispatchTurn>
): ReconciledRows {
  const slots = new Map<string, SendSlot>();
  const byMessage = new Map<string, BoundSlot | PostedSlot>();
  const posted: MessageWithTrees[] = [];
  const readLandings = new Set<string>();
  let firstInFlight: InFlightSlot | undefined;
  const awaitingRead: AcknowledgedSlot[] = [];

  function occupy(slot: SendSlot): void {
    slots.set(slot.rowKey, slot);
    if (slot.kind === "bound") byMessage.set(slot.messageId, slot);
    if (slot.kind === "posted") {
      byMessage.set(slot.message.id, slot);
      posted.push(slot.message);
    }
    if (holdsStreamTurns(slot)) {
      if (slot.kind === "acknowledged") awaitingRead.push(slot);
      else firstInFlight ??= slot;
    }
  }

  function binding(slot: HeldSlot | PostedSlot | AcknowledgedSlot): BoundSlot | undefined {
    const { attemptId, requestKey, restored, rowKey } = slot;
    const before = previous?.slots.get(rowKey);
    const priorId = before?.requestKey === requestKey ? sendMessageId(before) : undefined;
    const messageId =
      slot.kind === "posted" ? slot.message.id : (priorId ?? stored.byKey.get(requestKey));
    if (messageId == null || byMessage.has(messageId) || !stored.byId.has(messageId)) {
      return undefined;
    }
    return {
      attemptId,
      held: slot.kind === "held",
      kind: "bound",
      messageId,
      requestKey,
      restored,
      rowKey,
    };
  }

  for (const slot of previous?.slots.values() ?? []) {
    // Once the read has taken over, keep that row's local key as long as it is in the transcript.
    if (
      slot.kind === "bound" &&
      !slot.held &&
      !landings.has(slot.rowKey) &&
      stored.byId.has(slot.messageId)
    ) {
      occupy(slot);
    }
  }
  for (const send of pending) {
    if (landings.has(send.rowKey)) continue;
    const held: HeldSlot = { ...attemptOf(send), kind: "held", send };
    occupy(send.status === "refused" ? held : (binding(held) ?? held));
  }
  for (const { slot } of landings.values()) {
    if (slot.kind === "posted" && byMessage.has(slot.message.id)) {
      readLandings.add(slot.rowKey);
      continue;
    }
    const bound = binding(slot);
    if (bound !== undefined) readLandings.add(slot.rowKey);
    occupy(bound ?? slot);
  }

  const deferred = new Map<string, DeferredTurn>();
  const seen = new Set<string>();

  // Keep the original holder first; only a new tag can go to the first in-flight Send.
  // If the holder cannot keep it, a body match can defer it for a Send awaiting its read.
  function deferTurn(streamedId: string, turn: DispatchTurn): DeferredTurn | undefined {
    const prior = previous?.deferred.get(streamedId)?.slot;
    if (prior === undefined && previous?.seen.has(streamedId)) return undefined;
    const holder = prior ?? firstInFlight;
    const slot = holder === undefined ? undefined : slots.get(holder.rowKey);
    const current = slot?.attemptId === holder?.attemptId ? slot : undefined;
    if (current !== undefined && holdsStreamTurns(current)) {
      const matchesBody = matchTurnBody(turn, sendSlotBody(current)) !== undefined;
      if (current.kind === "held" || matchesBody) return { matchesBody, slot: current };
    }
    const acknowledged = awaitingRead.find(
      (candidate) => matchTurnBody(turn, candidate.body) !== undefined
    );
    return acknowledged === undefined ? undefined : { matchesBody: true, slot: acknowledged };
  }

  for (const [streamedId, turn] of turns) {
    if (stored.byId.has(turn.dispatchMessageId) || byMessage.has(turn.dispatchMessageId)) {
      seen.add(streamedId);
      continue;
    }
    const waiting = deferTurn(streamedId, turn);
    if (waiting === undefined) seen.add(streamedId);
    else deferred.set(streamedId, waiting);
  }
  return { byMessage, deferred, posted, readLandings, seen, slots, storedById: stored.byId };
}

type InFlightSlot = HeldSlot & {
  readonly send:
    | { readonly status: "sending" }
    | { readonly status: "late"; readonly stopping: false };
};

interface DeferredTurn {
  readonly matchesBody: boolean;
  readonly slot: InFlightSlot | AcknowledgedSlot;
}

function holdsStreamTurns(slot: SendSlot): slot is InFlightSlot | AcknowledgedSlot {
  if (slot.kind === "acknowledged") return true;
  if (slot.kind !== "held") return false;
  const send = slot.send;
  return send.status === "sending" || stoppable(send);
}

interface TranscriptTail {
  readonly id: string;
  readonly at: number;
}

/** A stored row keeps the precision that its render time (a Date) cannot hold. */
export type TranscriptMessage = KeyedMessage & {
  readonly storedAt?: string;
  readonly stream?: StreamPosition;
};

export interface TranscriptSend {
  readonly message: TranscriptMessage;
  readonly restored?: true;
  readonly storedAt?: string;
  readonly stream?: StreamPosition;
}

// A null anchor marks a ready press with no visible transcript predecessor.
type SendPosition = TranscriptTail | null | { readonly seenStreamTail: StreamPosition | undefined };

interface PlacedTranscript {
  readonly messages: readonly TranscriptMessage[];
  readonly positions: ReadonlyMap<string, SendPosition>;
  readonly ready: boolean;
  readonly streamTail: StreamPosition | undefined;
  readonly tail: TranscriptTail | null;
}

const messageTime = (message: KeyedMessage): number => message.createdAt?.getTime() ?? 0;

/** Time, then the host's tie, then first sequence (`StreamPosition`): rows the host tied keep the
 *  order the conversation sorts them in (`compareMessages`), and a Send's echo takes its place. */
function compareStream(left: StreamPosition, right: StreamPosition): number {
  return compareAgentStreamHistoryPosition(left, right) || left.sequence - right.sequence;
}

function anchorOf(message: KeyedMessage | undefined): TranscriptTail | null {
  return message === undefined ? null : { at: messageTime(message), id: messageKey(message) };
}

function isAfterSend(
  row: TranscriptMessage,
  send: TranscriptSend,
  position: SendPosition,
  replayedIds: ReadonlySet<string>,
  missingAnchors: ReadonlySet<string>
): boolean {
  if (row.storedAt !== undefined) {
    return send.storedAt !== undefined && compareTimestamps(row.storedAt, send.storedAt) > 0;
  }
  const stream = row.stream;
  if (stream !== undefined && send.stream !== undefined) {
    return compareStream(stream, send.stream) > 0;
  }
  if (position === null) return true;
  if ("at" in position) {
    const at = messageTime(row);
    return at > position.at || (at === position.at && !missingAnchors.has(position.id));
  }
  if (stream === undefined) return false;
  const seen = position.seenStreamTail;
  return (
    !replayedIds.has(stream.id) &&
    (seen === undefined || (stream.id !== seen.id && compareStream(stream, seen) > 0))
  );
}

/** A surviving transcript row never changes sides of a surviving local Send. A press follows
 *  all history already drawn and precedes its own answer. For a newly drawn stored row, compare
 *  exact Dispatch times; a stored row goes above a Send with no stored time. For a streamed row,
 *  the echo's host position (`compareStream`) takes precedence over the press anchor. Without an
 *  echo, a ready press uses its visible anchor (or goes first if none); before readiness, replay
 *  and the stream position seen at the press distinguish history from new frames. */
export function placeSendRows(
  previous: PlacedTranscript | null,
  candidates: readonly TranscriptMessage[],
  local: ReadonlyMap<string, TranscriptSend>,
  replayedIds: ReadonlySet<string>,
  initialReady: boolean
): PlacedTranscript {
  const ready = initialReady || previous?.ready === true;
  const positions = new Map<string, SendPosition>();
  // Keep the first press order as the write store, POST and GET hand rows to one another.
  for (const [id, position] of previous?.positions ?? []) {
    if (local.has(id)) positions.set(id, position);
  }
  const survivingSends = positions.size;
  let firstNewPress = local.size;
  for (const [id, send] of local) {
    if (positions.has(id)) continue;
    if (!send.restored) firstNewPress = Math.min(firstNewPress, positions.size);
    positions.set(
      id,
      previous?.ready === true && !send.restored
        ? previous.tail
        : { seenStreamTail: send.restored ? undefined : previous?.streamTail }
    );
  }
  const anchorTimes = new Set<number>();
  const missingAnchors = new Set<string>();
  const sends = [];
  for (const [id, position] of positions) {
    const send = local.get(id);
    if (send === undefined) continue;
    sends.push({ position, send });
    if (position !== null && "at" in position) {
      anchorTimes.add(position.at);
      missingAnchors.add(position.id);
    }
  }

  // Count surviving Sends in the drawn order, not in the candidate timeline. A stored turn
  // and the stream frame that takes it over have the same canonical key.
  const drawn = new Map<string, { readonly group: number; readonly index: number }>();
  if (sends.length > 0 && previous !== null) {
    let group = 0;
    for (const [index, row] of previous.messages.entries()) {
      if (previous.positions.has(row.id)) {
        if (local.has(row.id)) group++;
      } else {
        const key = messageKey(row);
        const placement = { group, index };
        drawn.set(key, placement);
        if (key !== row.id) drawn.set(row.id, placement);
      }
    }
  }
  function priorOf(row: KeyedMessage) {
    const key = messageKey(row);
    return drawn.get(key) ?? (key === row.id ? undefined : drawn.get(row.id));
  }

  const timeline = [...candidates].sort((left, right) => {
    const at = messageTime(left);
    const byTime = at - messageTime(right);
    if (byTime !== 0) return byTime;
    if (anchorTimes.has(at)) {
      // New turns in an anchor's millisecond go after the turns that were already visible.
      const leftIndex = priorOf(left)?.index ?? Infinity;
      const rightIndex = priorOf(right)?.index ?? Infinity;
      if (leftIndex !== rightIndex) return leftIndex - rightIndex;
    }
    if (left.stream === undefined) return right.stream === undefined ? 0 : 1;
    return right.stream === undefined ? -1 : compareStream(left.stream, right.stream);
  });
  let streamTail: StreamPosition | undefined;
  for (const row of timeline) {
    if (missingAnchors.size > 0) missingAnchors.delete(messageKey(row));
    const stream = row.stream;
    if (
      stream !== undefined &&
      (streamTail === undefined || compareStream(stream, streamTail) > 0)
    ) {
      streamTail = stream;
    }
  }
  if (sends.length === 0) {
    return { messages: timeline, positions, ready, streamTail, tail: anchorOf(timeline.at(-1)) };
  }

  // Partition rows individually: a later stored reply must not pull its Send above an older
  // streamed row. For new rows, use the last Send they follow so Sends stay in press order.
  const groups: TranscriptMessage[][] = [];
  for (const row of timeline) {
    const prior = priorOf(row);
    let group = prior?.group ?? 0;
    // Already drawn rows cannot pass a surviving Send or one just pressed in this view.
    let last = sends.length;
    if (prior !== undefined) last = group < survivingSends ? group : firstNewPress;
    for (let i = last; i > group; i--) {
      const entry = sends[i - 1];
      if (
        entry !== undefined &&
        isAfterSend(row, entry.send, entry.position, replayedIds, missingAnchors)
      ) {
        group = i;
        break;
      }
    }
    const rows = groups[group];
    if (rows === undefined) groups[group] = [row];
    else rows.push(row);
  }

  const messages: TranscriptMessage[] = [];
  let lastRow: TranscriptMessage | undefined;
  for (let i = 0; i <= sends.length; i++) {
    const rows = groups[i];
    if (rows !== undefined) {
      for (const row of rows) messages.push(row);
      lastRow = rows.at(-1);
    }
    const entry = sends[i];
    if (entry !== undefined) messages.push(entry.send.message);
  }
  return { messages, positions, ready, streamTail, tail: anchorOf(lastRow) };
}

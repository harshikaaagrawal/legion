import type { AgentStreamMessage } from "@legion/contracts";

import {
  type AgentConversation,
  compareMessages,
  isRenderableFrame,
  mergeHistory,
  mergeReplay,
  resetStreamedTurns,
  transcriptKey,
} from "./conversation";

interface GapBounds {
  readonly older: AgentStreamMessage;
  readonly newer: AgentStreamMessage;
}

interface CursorTurn {
  /** The first turn after the cursor and any intervening tool results. */
  readonly beforeTurnId: string | undefined;
  /** The records-only replay that supplies this turn, even after a page advances the cursor. */
  readonly recordsBefore?: string | undefined;
}

interface HistoryCursor extends CursorTurn {
  readonly before: string;
}

export interface PageableGap extends GapBounds, HistoryCursor {
  readonly kind: "gap";
  readonly error: boolean;
  /** The replay that started this walk, distinct from the next page in it. */
  readonly replayBefore: string;
  /** The line's walk, its cursor and the stretch above it that only that connection's reads
   *  covered, was positioned by a connection that has ended: the next replay that carries a cursor
   *  restarts it there (`pauseHistory`, `gapAfterReplay`). A line a marked pending line becomes
   *  keeps the mark. */
  readonly walkedBeforeEnd?: true;
}

type HistoryGap =
  | PageableGap
  | (GapBounds & { readonly kind: "unavailable" })
  | (GapBounds & { readonly kind: "waiting" });

interface PendingGap extends CursorTurn {
  readonly older: AgentStreamMessage;
  readonly before: string | undefined;
  readonly error: boolean;
  /** An update of a retained turn is not the first turn after the gap. */
  readonly keptIds: ReadonlySet<string>;
  readonly replayBefore: string | undefined;
  /** Read before an end (`PageableGap.walkedBeforeEnd`): the next replay finds the hole after
   *  the retained turns again, and until then the line stands. */
  readonly walkedBeforeEnd?: true;
}

type PageablePendingGap = PendingGap & { readonly before: string };

type UnpagedTop = "unknown" | "unsupported";
type EarlierCursor = string | null | undefined;

interface TopCursor extends HistoryCursor {
  readonly replay: number;
}

type TopPage = TopCursor & { readonly kind: "page" };
type PageableTop =
  | TopPage
  | (TopCursor & { readonly kind: "error"; readonly awaitingReplay?: true });

type SettledTop =
  | { readonly kind: UnpagedTop | "start" }
  | { readonly kind: "probe"; readonly previous: UnpagedTop }
  | PageableTop;

type HistoryTop = SettledTop | { readonly kind: "loading"; readonly page: TopPage };

/** What started a read: a press of the top control, a press of a line's own control, or neither:
 *  the read the hook makes by itself, of a line or of the cursor a press reads on to. */
export type HistoryPress = "top" | "line";

/**
 * The reads of one press, or the automatic reads of one line: a run. A press starts a new run, and
 * so does an automatic read of a cursor other than the one the run's last page gave. A run of the
 * top control's press reads on by itself (`dueTopRead`) while each page the session answers gives
 * a cursor and adds no turn; a line's automatic reads go on while the line stays open without an
 * error. Every run stops at a failed read, at the session's first record, and at a page that gives
 * back a cursor the run has already read: that place shows its error, as it does for a cursor
 * given back unchanged, so a session whose cursors go round makes no more requests in that run.
 */
interface HistoryRun {
  /** Every cursor the run has read, the one in flight included. */
  readonly read: ReadonlySet<string>;
  /** The cursor the run's last page gave, which its next read continues from; undefined while a
   *  read of the run is in flight. */
  readonly next?: string;
  /** A press of the top control, which reads on until a page adds a turn. */
  readonly top: boolean;
  /** A press of a line that showed an error: a cursor the run has read, given back, asks for one
   *  fresh replay (`pageNeedsReplay`). */
  readonly retry: boolean;
}

export interface AgentHistory {
  /** The turns held when a replay was requested, or undefined when not waiting for one. */
  readonly beforeReplay: readonly AgentStreamMessage[] | undefined;
  readonly gaps: readonly HistoryGap[];
  readonly loadingGap: PageableGap | PageablePendingGap | undefined;
  readonly pages: number;
  /** An empty replay can leave a gap before the next new streamed or fetched turn. */
  readonly pendingGap: PendingGap | undefined;
  /**
   * Proven host order: the key of the record just before each record.
   *
   * The one rule every proof follows. The host puts a record into its ring only when it publishes
   * it, and sorts the ring by (at, tie) (`record` and `replay` in pi-shared's `agent-stream.ts`,
   * `compareHistory` in its `agent-stream-history.ts`), so a record published later can sort
   * between two records that an earlier reply showed side by side: Oh My Pi stamps a steered
   * message when it is queued and publishes it after the tool batch, among whose results it can
   * sort. While the view's relay subscription is live, every record the host publishes reaches the
   * view live, or the subscription ends (`ended`: the relay fell behind or dropped the view). So a
   * proof that two records are adjacent holds only within the connection in which one replay or
   * one page delivered them side by side: two records it gave next to each other, or a page's last
   * record and the record after the cursor it read (`recordAfterCursor`). Live arrival proves
   * nothing. Every end of the connection drops every proof (`pauseHistory`), a cursor's first turn
   * included, and only the replays and pages read after it prove again.
   *
   * One exception remains: a reconnect of Dispatch's own NATS connection does not end the view
   * yet, so a frame published during that reconnect can be lost with no end, and a proof made
   * before it is kept. LINUX-2834's pull request makes the relay end the view then.
   *
   * What each end does, by the same rule:
   * - `recordAfterCursor` is no proof, and stays. It names the record a cursor was issued before,
   *   and a pi-shared cursor is that record's own (at, tie) position, so a page read at it ends at
   *   the record just before that record in the ring as it stands at the read. The link from the
   *   page's last record to it is proved by that page's own read, in the connection it is read
   *   in, and nothing is carried over.
   * - A cursor's first turn (`beforeTurnId`) is dropped. A cursor that pages of records derived
   *   from a records-only replay's cursor (`recordsBefore`) is untied from it and stays positioned
   *   through records at its own place: those pages proved that no turn sorts between the two only
   *   in their own connection, and a steered message published later can sort there.
   * - A line's walk, its cursor and the stretch above it up to its newer turn that only the last
   *   connection's reads covered, is dropped: the line keeps its two turns and its cursor, marked
   *   `walkedBeforeEnd`, until the next replay that carries a cursor restarts its walk there. The
   *   pending line stands, marked the same, and the line a live turn makes of it keeps the mark,
   *   since no replay may follow; the next replay finds its hole after the retained turns again.
   * - The host's conversation order (`ConversationOrder` in pi-shared's
   *   `agent-stream-history.ts`) places a user message that the host publishes after turns that
   *   sort after its stamp just after the newest turn it has published, so a record published
   *   later sorts after every turn the host has already published, a steered message and a
   *   follow-up alike. So a line closed between two turns stays closed, and the session's first
   *   turn stays the first.
   * - The live turn that `replayEarlier.awaitingTurn` would take as a records-only replay's first
   *   turn rests on live arrival, so each end drops it.
   * - The run a read belongs to (`run`) ends: the end stops the read.
   */
  readonly predecessors?: Readonly<Record<string, string>>;
  /** The first record after each cursor a replay or page gave with its records. */
  readonly recordAfterCursor?: Readonly<Record<string, string>>;
  /**
   * A replay's replacement for an expired top cursor. A replay does not move a working top or a
   * line walked in this connection; a line walked before an end takes the next replay's cursor
   * (`gapAfterReplay`).
   */
  readonly replayEarlier:
    | {
        readonly cursor: HistoryCursor | null;
        readonly replay: number;
        readonly awaitingTurn?: { readonly after: number; readonly keptIds: ReadonlySet<string> };
      }
    | undefined;
  /** The run the last read began or continued; undefined once it has stopped. */
  readonly run?: HistoryRun;
  readonly top: HistoryTop;
}

interface HistoryTranscript {
  readonly conversation: AgentConversation;
  readonly history: AgentHistory;
}

export const EMPTY_HISTORY: AgentHistory = {
  beforeReplay: undefined,
  gaps: [],
  loadingGap: undefined,
  pages: 0,
  pendingGap: undefined,
  replayEarlier: undefined,
  top: { kind: "unknown" },
};

/**
 * The one transition every end of the view's connection to the session reaches: a socket that
 * reconnects, a relay `ended`, a replay-needed notice, a resubscribe the view starts, a fresh
 * recovery, and the responder frame each relay subscription starts with. It stops the read in
 * flight and drops every proof of host order (`AgentHistory.predecessors` says why), so no read
 * starts on a proof from before the new subscription. A replaced conversation starts again from
 * `EMPTY_HISTORY`, which holds no proof.
 */
export function pauseHistory(
  { conversation, history }: HistoryTranscript,
  newSubscription = false
): AgentHistory {
  // An empty replay proves no earlier turns only until a fresh subscription is needed.
  const held =
    newSubscription && conversation.messages.length === 0 && history.top.kind === "start"
      ? EMPTY_HISTORY.top
      : history.top;
  // The read in flight stops: a loading top shows its page again, and a probe what it replaced.
  const settled =
    held.kind === "loading" ? held.page : held.kind === "probe" ? { kind: held.previous } : held;
  const top = settled.kind === "page" || settled.kind === "error" ? unproved(settled) : settled;
  // A new connection has a new retained edge, even if the last connection never replayed.
  // Repeated responder events on one connection keep its edge unless it held nothing.
  const beforeReplay =
    newSubscription || history.beforeReplay === undefined || history.beforeReplay.length === 0
      ? conversation.messages
      : history.beforeReplay;
  // A line's walk is what the last connection's reads positioned: the first turn after its cursor,
  // and the stretch from its cursor up to its newer turn, which only those reads covered, so a
  // record published since can sit there unseen and no read below the cursor proves it. Each line
  // keeps its two turns and its cursor, marked as walked before the end, and the next replay that
  // carries a cursor restarts its walk there (`gapAfterReplay`). The pending line stands, marked
  // the same, since no replay may follow (a responder alone pauses too): a live turn turns it into
  // a marked line (`anchorPendingGap`), and the next replay finds its hole again.
  const marked = history.gaps.map((gap) => (gap.kind === "gap" ? walkedBefore(gap) : gap));
  const gaps = marked.every((gap, index) => gap === history.gaps[index]) ? history.gaps : marked;
  const pendingGap = history.pendingGap && walkedBefore(history.pendingGap);
  const replayEarlier = unprovedReplay(history.replayEarlier);
  const { predecessors: _proofs, run: _stopped, ...kept } = history;
  if (
    history.beforeReplay === beforeReplay &&
    top === history.top &&
    gaps === history.gaps &&
    pendingGap === history.pendingGap &&
    replayEarlier === history.replayEarlier &&
    history.loadingGap === undefined &&
    history.predecessors === undefined &&
    history.run === undefined
  ) {
    return history;
  }
  return { ...kept, beforeReplay, gaps, loadingGap: undefined, pendingGap, replayEarlier, top };
}

/** A line or a pending line as the next connection holds it: its cursor `unproved`, and its walk
 *  marked as one made before the end. */
function walkedBefore<T extends PageableGap | PendingGap>(line: T): T {
  const position = unproved(line);
  return position === line && line.walkedBeforeEnd
    ? line
    : { ...position, walkedBeforeEnd: true as const };
}

/**
 * A cursor's position as the next connection holds it (`AgentHistory.predecessors`): its first
 * turn is unknown until a replay or a page read in that connection proves it again. A cursor that
 * pages of records derived from a records-only replay's cursor is no longer tied to that cursor,
 * since those pages proved that no turn sorts between the two only in their own connection; it
 * stays positioned through records, at its own place.
 */
function unproved<T extends CursorTurn & { readonly before: string | undefined }>(position: T): T {
  const { before, beforeTurnId, recordsBefore } = position;
  const derived = recordsBefore !== undefined && recordsBefore !== before;
  if (beforeTurnId === undefined && !derived) return position;
  return { ...position, beforeTurnId: undefined, ...(derived && { recordsBefore: before }) };
}

/** A replay's replacement cursor as the next connection holds it (`unproved`), with no live turn
 *  awaited as its first turn: that rests on live arrival, which a later subscription may miss. */
function unprovedReplay(replay: AgentHistory["replayEarlier"]): AgentHistory["replayEarlier"] {
  if (replay === undefined) return replay;
  const cursor = replay.cursor === null ? null : unproved(replay.cursor);
  return cursor === replay.cursor && replay.awaitingTurn === undefined
    ? replay
    : { cursor, replay: replay.replay };
}

interface MessageCoverage {
  readonly first: AgentStreamMessage;
  readonly last: AgentStreamMessage;
  readonly ids: ReadonlySet<string>;
}

type RecordEdges = NonNullable<AgentHistory["predecessors"]>;

interface RecordCoverage {
  readonly messages: MessageCoverage | undefined;
  readonly lastResultAt: number | undefined;
  /** The run's first record, unless an unreadable record makes its position unknown. */
  readonly first: string | undefined;
  readonly links: RecordEdges | undefined;
}

/**
 * A replay or page is a run of journal records in host order: each record follows the one before
 * it, and a page's last record precedes the record after its cursor (`following`). State frames
 * hold no journal position.
 */
function recordCoverage(
  frames: readonly unknown[],
  held: RecordEdges | undefined,
  following?: string
): RecordCoverage {
  let first: string | undefined;
  let previous: string | undefined;
  let links: Record<string, string> | undefined;
  let complete = true;
  let oldest: AgentStreamMessage | undefined;
  let newest: AgentStreamMessage | undefined;
  let ids: Set<string> | undefined;
  let lastResultAt: number | undefined;
  for (const frame of frames) {
    if (!isRenderableFrame(frame)) {
      // Do not infer an edge across an unreadable record.
      complete = false;
      previous = undefined;
      continue;
    }
    if (frame.kind !== "message" && frame.kind !== "tool-result") continue;
    if (frame.seq <= 0) {
      complete = false;
      previous = undefined;
      continue;
    }
    const key = transcriptKey(frame);
    first ??= key;
    if (frame.kind === "message") {
      const { message } = frame;
      if (oldest === undefined || compareMessages(message, oldest) < 0) oldest = message;
      if (newest === undefined || compareMessages(message, newest) > 0) newest = message;
      ids ??= new Set();
      ids.add(message.id);
    } else {
      const { at } = frame.result;
      lastResultAt = lastResultAt === undefined ? at : Math.max(lastResultAt, at);
    }
    if (previous !== undefined && previous !== key && (links ?? held)?.[key] !== previous) {
      links ??= { ...held };
      links[key] = previous;
    }
    previous = key;
  }
  if (
    complete &&
    following !== undefined &&
    previous !== undefined &&
    following !== previous &&
    (links ?? held)?.[following] !== previous
  ) {
    links ??= { ...held };
    links[following] = previous;
  }
  return {
    first: complete ? first : undefined,
    lastResultAt,
    links: links ?? held,
    messages: oldest && newest && ids ? { first: oldest, ids, last: newest } : undefined,
  };
}

/** The ID of the turn before a record in proven host order, through any tool results between. */
function turnBefore(links: RecordEdges | undefined, key: string): string | undefined {
  let previous = links?.[key];
  let seen: Set<string> | undefined;
  while (previous?.startsWith("t:")) {
    seen ??= new Set();
    if (seen.has(previous)) return undefined;
    seen.add(previous);
    previous = links?.[previous];
  }
  return previous?.startsWith("m:") ? previous.slice(2) : undefined;
}

/** A line closes once proven host order joins its turns, whichever read proved the last edge. */
function withoutProvenGaps(
  gaps: readonly HistoryGap[],
  links: RecordEdges | undefined
): readonly HistoryGap[] {
  if (links === undefined) return gaps;
  const open = gaps.filter(({ older, newer }) => turnBefore(links, `m:${newer.id}`) !== older.id);
  return open.length === gaps.length ? gaps : open;
}

function withRecordAfter(
  known: AgentHistory["recordAfterCursor"],
  cursor: string | undefined,
  record: string | undefined
): AgentHistory["recordAfterCursor"] {
  if (cursor === undefined || record === undefined || known?.[cursor] === record) return known;
  return { ...known, [cursor]: record };
}

function pendingCursor(gap: PendingGap | undefined): gap is PageablePendingGap {
  return gap?.before !== undefined;
}

function cursorPosition({ before, beforeTurnId, recordsBefore }: HistoryCursor): HistoryCursor {
  return { before, beforeTurnId, ...(recordsBefore !== undefined && { recordsBefore }) };
}

function gapBetween(
  older: AgentStreamMessage,
  newer: AgentStreamMessage,
  cursor: HistoryCursor | undefined,
  replayBefore = cursor?.before,
  error = false
): HistoryGap {
  return cursor === undefined
    ? { kind: "unavailable", newer, older }
    : {
        ...cursorPosition(cursor),
        error,
        kind: "gap",
        newer,
        older,
        replayBefore: replayBefore ?? cursor.before,
      };
}

/** The replay can give a retained turn a different position. Its ID still proves overlap. */
function reachesOlder(coverage: MessageCoverage, older: AgentStreamMessage): boolean {
  return coverage.ids.has(older.id) || compareMessages(coverage.first, older) <= 0;
}

function reachesNewer(coverage: MessageCoverage, newer: AgentStreamMessage): boolean {
  return coverage.ids.has(newer.id) || compareMessages(coverage.last, newer) >= 0;
}

function anchorReplayCursor(history: AgentHistory, beforeTurnId: string): AgentHistory {
  const { replayEarlier, top } = history;
  const cursor = replayEarlier?.cursor;
  const origin = cursor?.recordsBefore;
  if (replayEarlier === undefined || cursor == null || origin === undefined) return history;

  const anchor = <T extends CursorTurn | undefined>(position: T): T =>
    position?.recordsBefore === origin ? { ...position, beforeTurnId } : position;
  return {
    ...history,
    gaps: history.gaps.some((gap) => gap.kind === "gap" && gap.recordsBefore === origin)
      ? history.gaps.map((gap) => (gap.kind === "gap" ? anchor(gap) : gap))
      : history.gaps,
    loadingGap: anchor(history.loadingGap),
    pendingGap: anchor(history.pendingGap),
    replayEarlier: { cursor: anchor(cursor), replay: replayEarlier.replay },
    top:
      top.kind === "loading" && top.page.recordsBefore === origin
        ? { ...top, page: anchor(top.page) }
        : top.kind === "page" || top.kind === "error"
          ? anchor(top)
          : top,
  };
}

/** Anchor on a streamed turn; a fetched page supplies its own coverage and cursor. */
export function anchorPendingGap(
  history: AgentHistory,
  conversation: AgentConversation
): AgentHistory {
  const awaiting = history.replayEarlier?.awaitingTurn;
  const { applied, messages } = conversation;
  if (awaiting !== undefined) {
    const newer = messages.find(
      (message) =>
        message.at >= awaiting.after &&
        !awaiting.keptIds.has(message.id) &&
        Object.hasOwn(applied, `m:${message.id}`)
    );
    if (newer !== undefined) history = anchorReplayCursor(history, newer.id);
  }
  const { beforeReplay, pendingGap } = history;
  if (pendingGap === undefined) {
    const older = beforeReplay?.at(-1);
    if (older === undefined || history.gaps.some((gap) => gap.older.id === older.id))
      return history;
    const newer = messages.find(
      (message) => compareMessages(message, older) > 0 && Object.hasOwn(applied, `m:${message.id}`)
    );
    if (newer === undefined) return history;
    // A live frame after a replay timeout does not prove continuity with the retained turns.
    return { ...history, gaps: [...history.gaps, { kind: "waiting", newer, older }] };
  }
  const { error, keptIds, older, replayBefore, walkedBeforeEnd } = pendingGap;
  const newer = messages.find(
    (message) =>
      !keptIds.has(message.id) &&
      compareMessages(message, older) > 0 &&
      Object.hasOwn(applied, `m:${message.id}`)
  );
  if (newer === undefined) return history;
  const line = gapBetween(
    older,
    newer,
    pendingCursor(pendingGap) ? pendingGap : undefined,
    replayBefore,
    error
  );
  return {
    ...history,
    // The line keeps the mark of a walk made before an end.
    gaps: [
      ...history.gaps,
      line.kind === "gap" && walkedBeforeEnd ? { ...line, walkedBeforeEnd } : line,
    ],
    pendingGap: undefined,
  };
}

function gapAfterReplay(
  gap: HistoryGap,
  coverage: MessageCoverage | undefined,
  cursor: HistoryCursor | undefined
): HistoryGap | undefined {
  const { older, newer } = gap;
  // A line walked before an end waits for a replay's cursor as a line with none does, and
  // restarts its walk there, even at a cursor equal to its own: that connection's reads no longer
  // count. A cursorless replay leaves it pageable.
  const restarts = gap.kind === "gap" && gap.walkedBeforeEnd === true && cursor !== undefined;
  if (
    coverage !== undefined &&
    !reachesNewer(coverage, newer) &&
    ((gap.kind !== "waiting" && !restarts) || compareMessages(coverage.last, older) <= 0)
  ) {
    return gap;
  }
  const first =
    coverage !== undefined &&
    (coverage.ids.has(newer.id) || compareMessages(coverage.first, newer) <= 0)
      ? coverage.first
      : undefined;
  if (first !== undefined && coverage !== undefined && reachesOlder(coverage, older)) {
    return undefined;
  }
  if (gap.kind === "waiting" || restarts) return gapBetween(older, first ?? newer, cursor);
  if (gap.kind === "unavailable") {
    return first === undefined ? gap : gapBetween(older, first, cursor);
  }
  // A fresh cursor can restart a failed walk even if the replay has no turns near the gap.
  if (
    cursor === undefined ||
    cursor.before === gap.replayBefore ||
    cursor.before === gap.before ||
    (first === undefined && !gap.error)
  ) {
    return gap;
  }
  return gapBetween(older, first ?? newer, cursor);
}

function topAt(
  kind: PageableTop["kind"],
  cursor: HistoryCursor | null,
  replay: number
): SettledTop {
  return cursor === null
    ? { kind: "start" }
    : {
        ...cursorPosition(cursor),
        kind,
        replay,
      };
}

function topAfterReplay(
  top: SettledTop,
  earlier: HistoryCursor | null | undefined,
  keptTurns: boolean,
  shouldProbe: boolean,
  replay: number
): SettledTop {
  if (top.kind === "page" || top.kind === "error") {
    if (keptTurns || earlier === undefined) return top;
  } else if (top.kind === "start" && keptTurns) {
    return top;
  }
  if (earlier !== undefined) return topAt("page", earlier, replay);
  const previous =
    top.kind === "probe" ? top.previous : top.kind === "unsupported" ? "unsupported" : "unknown";
  return shouldProbe ? { kind: "probe", previous } : { kind: previous };
}

export function acceptHistoryReplay(
  previous: HistoryTranscript,
  frames: readonly unknown[],
  earlier: EarlierCursor,
  replay: number,
  responding: boolean | undefined,
  boundary: number | undefined
): HistoryTranscript {
  let history =
    boundary === undefined
      ? anchorPendingGap(previous.history, previous.conversation)
      : EMPTY_HISTORY;
  // A pending line read before an end stands only until a replay, which finds its hole after the
  // retained turns again.
  if (history.pendingGap?.walkedBeforeEnd) history = { ...history, pendingGap: undefined };
  const records = recordCoverage(frames, history.predecessors);
  // The first request can time out before any turns arrived. A bounded retry must account
  // for turns the view received live in the meantime, even without a new responder event.
  const retained = history.beforeReplay;
  const kept =
    boundary !== undefined ? [] : retained?.length ? retained : previous.conversation.messages;
  let { gaps, pendingGap } = history;
  // A cursorless first subscription is not a rebuild. Explicit start is not a truncated tail.
  const rebuilt = history.beforeReplay !== undefined || replay > 1;
  const older =
    pendingGap?.older ?? (rebuilt || typeof earlier === "string" ? kept.at(-1) : undefined);
  const coverage =
    typeof earlier === "string" || older !== undefined || gaps.length > 0
      ? records.messages
      : undefined;
  const afterRecords =
    typeof earlier === "string" && coverage === undefined ? records.lastResultAt : undefined;
  const priorCursor = history.replayEarlier?.cursor;
  if (
    typeof earlier === "string" &&
    priorCursor?.recordsBefore === earlier &&
    coverage !== undefined
  ) {
    history = anchorReplayCursor(history, coverage.first.id);
    ({ gaps, pendingGap } = history);
  }
  const issued =
    typeof earlier === "string"
      ? {
          before: earlier,
          beforeTurnId:
            coverage?.first.id ??
            (afterRecords !== undefined && priorCursor?.before === earlier
              ? priorCursor.beforeTurnId
              : undefined),
          ...(afterRecords !== undefined && { recordsBefore: earlier }),
        }
      : earlier;
  const awaitingTurn =
    afterRecords !== undefined && issued?.beforeTurnId === undefined
      ? { after: afterRecords, keptIds: new Set(kept.map(({ id }) => id)) }
      : undefined;
  if (gaps.length > 0) {
    gaps = gaps.flatMap((gap) => gapAfterReplay(gap, coverage, issued ?? undefined) ?? []);
  }
  let inline = false;
  if (earlier === null) {
    pendingGap = undefined;
  } else if (older !== undefined) {
    // Overlap by position or ID joins the runs, and so does proven host order through records.
    const covered =
      coverage !== undefined &&
      (reachesOlder(coverage, older) ||
        kept.some(({ id }) => coverage.ids.has(id) && (pendingGap?.keptIds.has(id) ?? true)) ||
        turnBefore(records.links, `m:${coverage.first.id}`) === older.id);
    if (covered) {
      // A replay entirely before the retained turn cannot resolve an already pending gap.
      if (pendingGap !== undefined && reachesNewer(coverage, older)) pendingGap = undefined;
    } else {
      inline = true;
      if (gaps.at(-1)?.older.id === older.id) {
        pendingGap = undefined;
      } else if (coverage !== undefined) {
        gaps = [
          ...gaps,
          gapBetween(
            older,
            coverage.first,
            issued ?? (pendingCursor(pendingGap) ? pendingGap : undefined),
            earlier ?? pendingGap?.replayBefore,
            earlier === undefined && pendingGap?.error
          ),
        ];
        pendingGap = undefined;
      } else if (
        pendingGap === undefined &&
        // A repeat of the same tail without a new replay boundary does not start another
        // gap after turns we just fetched through that tail.
        (typeof earlier !== "string" ||
          history.beforeReplay !== undefined ||
          earlier !== history.replayEarlier?.cursor?.before)
      ) {
        pendingGap = {
          before: earlier,
          beforeTurnId: issued?.beforeTurnId,
          ...(issued?.recordsBefore !== undefined && { recordsBefore: issued.recordsBefore }),
          error: false,
          keptIds: awaitingTurn?.keptIds ?? new Set(kept.map(({ id }) => id)),
          older,
          replayBefore: earlier,
        };
      } else if (
        pendingGap !== undefined &&
        typeof earlier === "string" &&
        earlier !== pendingGap.before &&
        earlier !== pendingGap.replayBefore &&
        (pendingGap.error || pendingGap.before === pendingGap.replayBefore)
      ) {
        pendingGap = {
          ...pendingGap,
          before: earlier,
          beforeTurnId: issued?.beforeTurnId,
          recordsBefore: issued?.recordsBefore,
          error: false,
          replayBefore: earlier,
        };
      }
    }
  }
  const topEarlier =
    inline || gaps.some((gap) => gap.kind === "gap" && gap.replayBefore === earlier)
      ? undefined
      : issued;
  const firstHeld = kept[0];
  let top = history.top.kind === "loading" ? history.top.page : history.top;
  const awaitingTop = top.kind === "error" && top.awaitingReplay;
  const provesStart =
    earlier === null &&
    (firstHeld === undefined || (coverage !== undefined && reachesOlder(coverage, firstHeld)));
  // A fresh cursor can restart a dead top through a gap or from the tail. Neither cursor
  // replaces a working top just because a replay arrived.
  const replacement =
    issued && (coverage === undefined || awaitingTop)
      ? issued
      : topEarlier === null && !provesStart
        ? undefined
        : topEarlier;
  const priorReplay = history.replayEarlier;
  const replayEarlier =
    replacement !== undefined
      ? { cursor: replacement, replay, ...(awaitingTurn !== undefined && { awaitingTurn }) }
      : priorReplay?.awaitingTurn === undefined
        ? priorReplay
        : { cursor: priorReplay.cursor, replay: priorReplay.replay };
  if (firstHeld !== undefined && provesStart) {
    top = { kind: "start" };
  } else if (
    firstHeld !== undefined &&
    top.kind === "error" &&
    top.awaitingReplay &&
    replacement !== undefined &&
    replacement?.before !== top.before
  ) {
    top = topAt("error", replacement, replay);
  } else {
    top = topAfterReplay(
      top,
      topEarlier,
      firstHeld !== undefined,
      responding !== false && earlier === undefined,
      replay
    );
  }
  const conversation = mergeReplay(
    boundary === undefined
      ? previous.conversation
      : resetStreamedTurns(previous.conversation, boundary),
    frames
  );
  const anchored = anchorPendingGap(
    {
      ...history,
      beforeReplay: undefined,
      gaps,
      loadingGap: undefined,
      pendingGap,
      replayEarlier,
      // The replay stopped the read in flight, so its run is over.
      run: undefined,
      top,
      ...(records.links !== undefined && { predecessors: records.links }),
      recordAfterCursor: withRecordAfter(
        history.recordAfterCursor,
        typeof earlier === "string" ? earlier : undefined,
        records.first
      ),
    },
    boundary === undefined ? previous.conversation : conversation
  );
  const open = withoutProvenGaps(anchored.gaps, records.links);
  return { conversation, history: open === anchored.gaps ? anchored : { ...anchored, gaps: open } };
}

export function finishHistoryProbe(
  history: AgentHistory,
  supported: boolean | undefined
): AgentHistory {
  const { top } = history;
  if (top.kind !== "probe") return history;
  let kind = top.previous;
  if (supported === false) kind = "unsupported";
  if (supported === true && kind === "unsupported") kind = "unknown";
  return { ...history, top: { kind } };
}

export type HistoryPageRead =
  | { readonly kind: "top"; readonly cursor: PageableTop }
  | { readonly kind: "gap"; readonly cursor: PageableGap }
  | { readonly kind: "pending"; readonly cursor: PageablePendingGap };

type HistoryTopControl =
  | { kind: "page"; read: HistoryPageRead; error: boolean }
  | { kind: "unavailable" }
  | { kind: "waiting"; disabled: true }
  | undefined;

function directTop(top: HistoryTop): PageableTop | undefined {
  return top.kind === "loading"
    ? top.page
    : top.kind === "page" || top.kind === "error"
      ? top
      : undefined;
}

/** Until a page or replay reaches the oldest held turn, walk back from a known gap. */
export function historyTopControl(history: AgentHistory, hasTurns = false): HistoryTopControl {
  const { top, gaps, pendingGap } = history;
  if (top.kind === "start") return undefined;
  const direct = directTop(top);
  if (direct !== undefined) {
    return { error: direct.kind === "error", kind: "page", read: { cursor: direct, kind: "top" } };
  }
  const gap = gaps.find((candidate) => candidate.kind === "gap");
  if (gap?.kind === "gap") {
    return { error: gap.error, kind: "page", read: { cursor: gap, kind: "gap" } };
  }
  if (pendingCursor(pendingGap)) {
    return {
      error: pendingGap.error,
      kind: "page",
      read: { cursor: pendingGap, kind: "pending" },
    };
  }
  if (top.kind === "unsupported" || (top.kind === "probe" && top.previous === "unsupported")) {
    return { kind: "unavailable" };
  }
  return hasTurns ? { disabled: true, kind: "waiting" } : undefined;
}

/**
 * The read a press of the top control still owes: its last page gave a cursor and added no turn,
 * so the press reads that cursor next, wherever the top control now reads it (the top, a pending
 * line or a line). None once no place holds that cursor.
 */
export function dueTopRead(history: AgentHistory): HistoryPageRead | undefined {
  const { run } = history;
  if (run?.top !== true || run.next === undefined) return undefined;
  const control = historyTopControl(history);
  return control?.kind === "page" && control.read.cursor.before === run.next
    ? control.read
    : undefined;
}

/** The run `read` belongs to: a press starts one, and a read by itself goes on with the run whose
 *  last page gave its cursor. Only the top control reads the top or a pending line. */
function runOf(
  run: HistoryRun | undefined,
  read: HistoryPageRead,
  press: HistoryPress | undefined
): HistoryRun {
  const { before } = read.cursor;
  if (press === undefined && run?.next === before) {
    return { read: new Set(run.read).add(before), retry: run.retry, top: run.top };
  }
  return {
    read: new Set([before]),
    retry: press !== undefined && read.kind !== "top" && read.cursor.error,
    top: press === "top" || read.kind !== "gap",
  };
}

export function beginHistoryPage(
  history: AgentHistory,
  read: HistoryPageRead,
  press?: HistoryPress
): AgentHistory {
  const run = runOf(history.run, read, press);
  return read.kind === "top"
    ? {
        ...history,
        run,
        top: {
          kind: "loading",
          page:
            read.cursor.kind === "error"
              ? {
                  ...cursorPosition(read.cursor),
                  kind: "page",
                  replay: read.cursor.replay,
                }
              : read.cursor,
        },
      }
    : { ...history, loadingGap: read.cursor, run };
}

/**
 * A page answered with an older cursor is no failure: a gap that shares the read cursor and stays
 * open takes that cursor, even once the walk has passed its older turn. A gap shows an error only
 * after its own read got no older cursor; a top read leaves a shared gap to read the cursor itself.
 */
function fillGaps(
  gaps: readonly HistoryGap[],
  { before, beforeTurnId, recordsBefore }: HistoryCursor,
  coverage: MessageCoverage | undefined,
  next: HistoryCursor | undefined,
  olderThroughResults: string | undefined,
  ownRead: boolean
): readonly HistoryGap[] {
  const error = ownRead && next === undefined;
  return gaps.flatMap<HistoryGap>((gap) => {
    // The same cursor can serve several gaps, including one that anchored during this read.
    const requested = gap.kind === "gap" && gap.before === before;
    const { older, newer } = gap;
    const reachesLowerThroughResults = olderThroughResults === older.id;
    if (coverage === undefined) {
      if (reachesLowerThroughResults && beforeTurnId === newer.id) return [];
      return requested ? [{ ...gap, ...next, error }] : [gap];
    }
    const { first, last, ids } = coverage;
    const coveredUpper = reachesNewer(coverage, newer) || beforeTurnId === newer.id;
    const reachesLowerEdge =
      reachesOlder(coverage, older) || (coveredUpper && reachesLowerThroughResults);
    if (!reachesLowerEdge && !ids.has(newer.id) && compareMessages(first, newer) > 0) {
      // A restarted walk can return an entirely newer page. Advance toward this gap,
      // but do not move its mark or assume the next cursor is at its newer edge.
      return requested ? [{ ...gap, ...next, error }] : [gap];
    }

    const reachesUpperEdge =
      coveredUpper ||
      // An unpositioned tail can locate its gap only once the page enters the interval.
      (requested &&
        beforeTurnId === undefined &&
        recordsBefore === undefined &&
        compareMessages(last, older) > 0);
    if (reachesUpperEdge && reachesLowerEdge) return [];
    if (reachesUpperEdge) {
      const edge = first.id === newer.id ? newer : first;
      // Even a duplicate can locate a fresh continuation immediately before this edge.
      const sameUnrequestedEdge = !requested && edge === newer;
      if (sameUnrequestedEdge && next === undefined) return [gap];
      const cursor = next ?? (gap.kind === "gap" ? gap : undefined);
      const replayBefore = gap.kind === "gap" ? gap.replayBefore : next?.before;
      return [
        gapBetween(
          older,
          edge,
          cursor,
          replayBefore,
          requested
            ? error
            : next === undefined ||
                (sameUnrequestedEdge &&
                  gap.kind === "gap" &&
                  next.before === gap.before &&
                  gap.error)
        ),
      ];
    }
    if (compareMessages(last, older) <= 0) {
      return requested ? [{ ...gap, ...next, error }] : [gap];
    }

    // The page reached this interval from below, or covered a run strictly inside it. Keep a line
    // on the upper portion the page did not prove, as well as the page's continuation.
    const upper = requested ? { ...gap, ...next, error, older: last } : { ...gap, older: last };
    return reachesLowerEdge ? [upper] : [gapBetween(older, first, next), upper];
  });
}

export function acceptHistoryPage(
  { conversation, history }: HistoryTranscript,
  read: HistoryPageRead,
  frames: readonly unknown[],
  earlier: EarlierCursor,
  replay: number
): HistoryTranscript {
  const merged = mergeHistory(conversation, frames);
  const addedTurns = merged.messages !== conversation.messages;
  // A live turn can position this cursor after the read captured it, including a pending read
  // whose gap is now inline. The replay's cursor retains the position of all its aliases.
  const replayCursor = history.replayEarlier?.cursor;
  const cursor =
    read.cursor.beforeTurnId === undefined &&
    read.cursor.recordsBefore !== undefined &&
    replayCursor?.recordsBefore === read.cursor.recordsBefore &&
    replayCursor.beforeTurnId !== undefined
      ? { ...read.cursor, beforeTurnId: replayCursor.beforeTurnId }
      : read.cursor;
  const { before } = cursor;
  // The run `beginHistoryPage` began for this read, or the one it would have.
  const begun = history.run;
  const run =
    begun !== undefined && begun.next === undefined && begun.read.has(before)
      ? begun
      : runOf(begun, read, undefined);
  // A cursor this run has already read, the one just read among them, is a dead cursor: the place
  // shows its error and the run stops, so a session whose cursors go round is asked no more.
  const nextBefore = typeof earlier === "string" && !run.read.has(earlier) ? earlier : undefined;
  const exhausted = typeof earlier !== "string";
  const { gaps, pendingGap } = history;
  const records = recordCoverage(frames, history.predecessors, history.recordAfterCursor?.[before]);
  const { messages: coverage } = records;
  const olderThroughResults = records.first?.startsWith("t:")
    ? turnBefore(records.links, records.first)
    : undefined;
  const next =
    nextBefore === undefined
      ? undefined
      : {
          before: nextBefore,
          beforeTurnId: coverage?.first.id ?? cursor.beforeTurnId,
          // A page of records advances the wire cursor, not its first following turn.
          recordsBefore: coverage === undefined ? cursor.recordsBefore : undefined,
        };
  const firstHeld = conversation.messages[0];
  const reachesFirst =
    firstHeld !== undefined && coverage !== undefined && reachesOlder(coverage, firstHeld);
  const failed = next === undefined;
  let remaining = pendingGap;
  if (pendingGap?.before === before) {
    remaining =
      (coverage !== undefined && reachesOlder(coverage, pendingGap.older)) ||
      ((coverage !== undefined || cursor.recordsBefore !== undefined) &&
        olderThroughResults === pendingGap.older.id)
        ? undefined
        : { ...pendingGap, ...next, error: failed };
  }
  let filled =
    gaps.length === 0
      ? gaps
      : fillGaps(gaps, cursor, coverage, next, olderThroughResults, read.kind !== "top");
  const lastHeld = conversation.messages.at(-1);
  if (
    addedTurns &&
    coverage !== undefined &&
    lastHeld !== undefined &&
    !reachesOlder(coverage, lastHeld) &&
    olderThroughResults !== lastHeld.id
  ) {
    // A page can supply the first turn after the retained tail just as a stream frame can.
    // Keep its continuation regardless of which control started the read.
    filled = [...filled, gapBetween(lastHeld, coverage.first, next ?? cursor, before, failed)];
    if (remaining?.older.id === lastHeld.id) remaining = undefined;
  }
  filled = withoutProvenGaps(filled, records.links);
  let { top } = history;
  const direct = directTop(top);
  if (reachesFirst && exhausted) {
    top = { kind: "start" };
  } else if (read.kind === "top") {
    // A top read the session answered shows no error. Only a dead cursor does.
    top = exhausted
      ? { kind: "start" }
      : next === undefined
        ? topAt("error", cursor, replay)
        : topAt("page", next, replay);
  } else if (direct?.before === before) {
    top =
      next !== undefined || (addedTurns && exhausted && firstHeld === undefined)
        ? topAt("page", next ?? null, replay)
        : topAt("error", next ?? cursor, replay);
  } else if (next !== undefined && direct === undefined && top.kind !== "start") {
    const { older } = read.cursor;
    const joinsHeldRun =
      (coverage !== undefined && reachesOlder(coverage, older)) ||
      (olderThroughResults === older.id &&
        (read.kind === "gap"
          ? cursor.beforeTurnId === read.cursor.newer.id
          : remaining === undefined));
    if (
      reachesFirst ||
      (joinsHeldRun &&
        !filled.some((gap) => gap.kind === "gap" && compareMessages(gap.older, older) <= 0))
    ) {
      top = topAt("page", next, replay);
    }
  }
  return {
    conversation: merged,
    history: {
      ...history,
      gaps: filled,
      loadingGap: undefined,
      pages: history.pages + 1,
      pendingGap: remaining,
      // The host's cursors only move older, so a press of the top control reads on until a page
      // adds a turn, the host has nothing older, or a read fails (`dueTopRead`).
      run:
        nextBefore === undefined
          ? undefined
          : { ...run, next: nextBefore, top: run.top && !addedTurns },
      top,
      ...(records.links !== undefined && { predecessors: records.links }),
      recordAfterCursor: withRecordAfter(history.recordAfterCursor, nextBefore, records.first),
    },
  };
}

/**
 * A retry press of a line that already shows an error reads the same dead page again when the
 * session gives back a cursor the press has already read, the unchanged one among them, or when
 * its first read gets no older cursor: no page can prove more there, so the press asks for one
 * fresh replay. An automatic read never reads a line that shows an error, and the resubscribe ends
 * the run, so each press asks for at most one replay. `history` is the one the read began on
 * (`beginHistoryPage`).
 */
export function pageNeedsReplay(
  history: AgentHistory,
  read: HistoryPageRead,
  earlier: EarlierCursor
): boolean {
  const { run } = history;
  if (read.kind === "top" || run?.retry !== true) return false;
  return typeof earlier === "string" ? run.read.has(earlier) : read.cursor.error;
}

/** Failure uses the state at the start of the read, before the loading state. A failed read stops
 *  its run. */
export function rejectHistoryPage(
  history: AgentHistory,
  read: HistoryPageRead,
  noAnswer: boolean,
  replay: number
): { history: AgentHistory; resubscribe: boolean } {
  const { before } = read.cursor;
  const { run: _stopped, ...settled } = history;
  const { gaps, pendingGap } = settled;
  const sharedGap =
    read.kind !== "top"
      ? read.cursor
      : (gaps.find((gap): gap is PageableGap => gap.kind === "gap" && gap.before === before) ??
        (pendingGap?.before === before ? pendingGap : undefined));
  const failed =
    sharedGap === undefined
      ? settled
      : {
          ...settled,
          gaps: gaps.map((gap) =>
            gap.kind === "gap" && gap.before === before ? { ...gap, error: true } : gap
          ),
          pendingGap: pendingGap?.before === before ? { ...pendingGap, error: true } : pendingGap,
        };
  const retryGap = noAnswer && sharedGap?.error === true;
  const direct = read.kind === "top" ? read.cursor : directTop(history.top);
  if (direct === undefined || direct.before !== before) {
    return { history: failed, resubscribe: retryGap };
  }
  const replacement = history.replayEarlier;
  const fresh =
    noAnswer &&
    replacement !== undefined &&
    replacement.replay > direct.replay &&
    replacement.cursor?.before !== before
      ? replacement.cursor
      : undefined;
  const awaitingReplay = noAnswer && fresh === undefined;
  const resubscribe = retryGap || (awaitingReplay && read.kind === "top");
  // A replay can arrive before the viewer tries the alternate, which may be expired too.
  const retry = fresh === undefined ? direct : fresh;
  const top: HistoryTop =
    retry === null
      ? { kind: "start" }
      : {
          ...cursorPosition(retry),
          kind: "error",
          replay,
          ...(noAnswer && { awaitingReplay: true }),
        };
  return { history: { ...failed, top }, resubscribe };
}

import {
  AssistantRuntimeProvider,
  type ThreadMessageLike,
  useExternalStoreRuntime,
} from "@assistant-ui/react";
import type {
  AgentConversationMessage,
  AgentConversationRead,
  AgentStreamCommand,
  MessageDeliveryMode,
} from "@legion/contracts";
import {
  completedShellOutput,
  SHELL_COMMAND_REPORT_SEPARATOR,
  shellCommandFrom,
} from "@legion/contracts/agent-stream";
import { type ReactNode, useCallback, useLayoutEffect, useMemo, useRef } from "react";

import type { Message } from "../../api/types";
import {
  DISPATCH_TURN_PREFIX,
  dispatchId,
  rowKeyFromSendId,
  sendRowId,
  streamId,
} from "../../lib/dispatch-turn-id";
import { compareTimestamps } from "../../lib/timestamps";
import { withdrawnFromSession } from "../agents/attempts";
import type { SessionSends } from "../conversation/useSessionSends";
import { isViewer } from "../refs/actor";
import { postDeletion } from "../refs/post-marks";
import { AgentThread, type SendAgainControl, type StopPresentation } from "./AgentThread";
import {
  type AgentConversation,
  type DispatchTurn,
  dispatchTurns,
  matchTurnBody,
  type StreamMessage,
  type StreamPosition,
  toThreadMessages,
} from "./conversation";
import {
  type DispatchAuthor,
  type DispatchMarks,
  dispatchMetadata,
  type KeyedMessage,
  messageKey,
} from "./dispatch-marks";
import { type LivePlace, useLiveViews } from "./live-views";
import { storedMessages } from "./stored-messages";
import {
  placeSendRows,
  type ReconciledRows,
  type SendRowsCommit,
  type SendSlot,
  sendMessageId,
  sendSlotBody,
  type TranscriptMessage,
  type TranscriptSend,
  useSendRows,
} from "./use-send-rows";
import type { AgentHistoryView, AgentStreamStatus, GapControl } from "./useAgentStream";

/** Who wrote a stored message, when it was not the viewer: its author as Dispatch recorded it
 *  (a session's stamped title with it, for `AgentName` to name it by), and its issue if any. */
function otherAuthor(message: Message, viewer: string | undefined): DispatchAuthor | undefined {
  return isViewer(message.author, viewer)
    ? undefined
    : { actor: message.author, issue: message.issue_key ?? undefined };
}

/** An exact takeover uses the original Markdown part, with shell output in a separate part.
 *  When the stream represents part of the body differently (e.g. pictures as placeholders),
 *  leave that content as the stream supplied it. */
function localSendContent(
  content: KeyedMessage["content"],
  body: string,
  text: string,
  report: string | undefined
): KeyedMessage["content"] {
  if (report === undefined && text !== body) return content;
  const original = { text: body, type: "text" as const };
  return report === undefined ? [original] : [original, { text: report, type: "text" }];
}

function sendRow(
  slot: SendSlot,
  message: Omit<TranscriptMessage, "id">,
  marks: DispatchMarks,
  storedAt?: string,
  stream?: StreamPosition
): TranscriptSend {
  const held = slot.kind === "held" || (slot.kind === "bound" && slot.held);
  return {
    message: {
      ...message,
      id: sendRowId(slot.rowKey),
      metadata: dispatchMetadata({ ...marks, heldSendRowKey: held ? slot.rowKey : undefined }),
    },
    restored: slot.restored,
    storedAt,
    stream,
  };
}

interface StoredShellReport {
  firstAt: string;
  readonly outputs: Set<string>;
}

interface StoredShellReports {
  readonly byCommand: ReadonlyMap<string, StoredShellReport>;
  readonly replies: ReadonlySet<string>;
}

/** Reuse the parts that are already drawn, including a replay's single full report part. */
function shellContent(
  body: string,
  outputs: Iterable<string>,
  previous: KeyedMessage["content"] | undefined
): KeyedMessage["content"] {
  const content = [{ text: body, type: "text" as const }];
  for (const text of outputs) content.push({ text, type: "text" });
  if (previous === undefined || typeof previous === "string") return content;
  const priorReport = previous[0];
  const output = content.length === 2 ? content[1]?.text : undefined;
  if (previous.length === 1 && priorReport?.type === "text" && output !== undefined) {
    const outputAt = body.length + SHELL_COMMAND_REPORT_SEPARATOR.length;
    if (
      priorReport.text.length === outputAt + output.length &&
      priorReport.text.startsWith(body) &&
      priorReport.text.startsWith(SHELL_COMMAND_REPORT_SEPARATOR, body.length) &&
      priorReport.text.startsWith(output, outputAt)
    ) {
      return previous;
    }
  }
  let unchanged = previous.length === content.length;
  for (const [index, part] of content.entries()) {
    const before = previous[index];
    if (before?.type === "text" && before.text === part.text) content[index] = before;
    else unchanged = false;
  }
  return unchanged ? previous : content;
}

interface ShellEcho {
  readonly frame: StreamMessage;
  readonly drawn: TranscriptMessage | undefined;
  readonly output: string | undefined;
}

/** Only a reply from this session to the exact stored command can supply its output. A reply's
 *  parent is the Dispatch id it names, not necessarily the root read that contains it. */
function collectStoredShellReports(
  stored: readonly AgentConversationMessage[],
  storedById: ReconciledRows["storedById"],
  sessionId: string
): StoredShellReports {
  const byCommand = new Map<string, StoredShellReport>();
  const replies = new Set<string>();
  for (const reply of stored) {
    if (
      reply.author.kind !== "session" ||
      reply.author.id !== sessionId ||
      reply.in_reply_to === null
    ) {
      continue;
    }
    const command = storedById.get(reply.in_reply_to);
    if (command?.author.kind !== "user") continue;
    const output = completedShellOutput(reply.body, command.body);
    if (output === undefined) continue;
    const report = byCommand.get(command.id);
    if (report === undefined) {
      byCommand.set(command.id, { firstAt: reply.created_at, outputs: new Set([output]) });
    } else {
      if (compareTimestamps(reply.created_at, report.firstAt) < 0)
        report.firstAt = reply.created_at;
      report.outputs.add(output);
    }
    replies.add(reply.id);
  }
  return { byCommand, replies };
}

function indexDrawnRows(previous: readonly TranscriptMessage[] | undefined) {
  if (previous === undefined) return undefined;
  let drawn: Map<string, TranscriptMessage> | undefined;
  let borrowed: Map<string, string> | undefined;
  for (const row of previous) {
    if (row.role !== "user") continue;
    drawn ??= new Map();
    // The logical key can differ from a row's runtime ID. Prefer the logical match.
    const key = messageKey(row);
    drawn.set(key, row);
    if (key !== row.id && !drawn.has(row.id)) drawn.set(row.id, row);
    if (row.stream !== undefined && row.id.startsWith(DISPATCH_TURN_PREFIX)) {
      borrowed ??= new Map();
      borrowed.set(row.stream.id, row.id);
    }
  }
  return drawn === undefined ? undefined : { borrowed, drawn };
}

/** Only ordinary streamed rows can borrow a stored runtime ID. Keep it after attribution
 *  disappears unless a stored row needs it. A matching echo can also take over a stored user
 *  already on screen; its other echoes keep their own turn keys. */
function borrowStreamIds(
  timeline: TranscriptMessage[],
  streamedCount: number,
  drawn: ReadonlyMap<string, TranscriptMessage>,
  borrowed: ReadonlyMap<string, string> | undefined
): void {
  let neededStoredIds: Set<string> | undefined;
  for (let index = 0; index < streamedCount; index++) {
    const row = timeline[index];
    if (row?.role !== "user" || row.stream === undefined) continue;
    const key = messageKey(row);
    let id = borrowed?.get(row.stream.id);
    if (id !== undefined) {
      if (neededStoredIds === undefined) {
        neededStoredIds = new Set();
        for (let at = streamedCount; at < timeline.length; at++) {
          const storedRow = timeline[at];
          if (storedRow !== undefined) neededStoredIds.add(storedRow.id);
        }
      }
      if (neededStoredIds.has(id)) id = undefined;
    }
    if (id === undefined && key.startsWith(DISPATCH_TURN_PREFIX)) {
      const before = drawn.get(key);
      if (before?.id === key && before.stream === undefined) id = key;
    }
    if (id !== undefined) {
      timeline[index] = {
        ...row,
        id,
        metadata: dispatchMetadata({ ...row.metadata?.custom, turn: key === id ? undefined : key }),
      };
    }
  }
}

/** Match stored user messages with the streamed turns that reproduce their text or report
 *  their shell output. A tag alone is not enough: any bus client can publish one.
 *
 *  `holders` names the row each frame is drawn in, by the frame's raw id: the frame's own row,
 *  or the row that shows it in its stead - the Send row that holds it back or took its message,
 *  or the stored command whose report it repeats. History names turns by raw id, so a gap's line
 *  and a fetched turn's mark find their row here, whichever row that is (R1). */
function mergeTranscript(
  stream: readonly StreamMessage[],
  turns: ReadonlyMap<string, DispatchTurn>,
  stored: readonly AgentConversationMessage[],
  previous: readonly TranscriptMessage[] | undefined,
  shellReports: StoredShellReports,
  rows: ReconciledRows,
  sessionId: string,
  viewer: string | undefined
) {
  const { byMessage, deferred, posted, slots, storedById } = rows;
  const timeline: TranscriptMessage[] = [];
  const local = new Map<string, TranscriptSend>();
  const deferredPlaces = new Map<string, StreamPosition | null>();
  const shellEchoes = new Map<string, ShellEcho>();
  const priorRows = indexDrawnRows(previous);
  const holders = new Map<string, string>();

  let streamIds: Set<string> | undefined;
  function hasStreamRow(id: string): boolean {
    if (streamIds === undefined) {
      streamIds = new Set();
      for (const frame of stream) streamIds.add(frame.id);
    }
    return streamIds.has(id);
  }

  /** The key of the row a person's stored message is drawn in: its Send row, else its Dispatch
   *  key, which a streamed row that takes the message over keeps as its `turn` mark. */
  function storedRowKey(source: Message): string {
    const slot = byMessage.get(source.id);
    return slot === undefined ? dispatchId(source.id) : sendRowId(slot.rowKey);
  }

  function addUser(message: TranscriptMessage, marks: DispatchMarks, source: Message): void {
    const sourceMarks = withdrawnFromSession(source.deliveries, sessionId)
      ? { ...marks, withdrawnBody: source.body }
      : marks;
    const slot = byMessage.get(source.id);
    if (slot === undefined) {
      timeline.push({ ...message, metadata: dispatchMetadata(sourceMarks) });
      return;
    }
    local.set(
      slot.rowKey,
      sendRow(
        slot,
        message,
        { ...sourceMarks, dispatchTurn: dispatchId(source.id), turn: undefined },
        source.created_at,
        message.stream
      )
    );
  }

  /** Only a newly drawn, non-local folded command takes the stored report's position. */
  function storedTime(message: Message): string {
    const report = shellReports.byCommand.get(message.id);
    if (report === undefined || byMessage.has(message.id)) return message.created_at;
    return priorRows?.drawn.get(dispatchId(message.id))?.storedAt ?? report.firstAt;
  }

  function addStored(message: Message, stream?: StreamPosition): void {
    const storedAt = storedTime(message);
    const id = dispatchId(message.id);
    const corrected: DispatchMarks = {
      deleted: postDeletion(message) ?? undefined,
      edited: message.edited_at ?? undefined,
    };
    if (message.author.kind === "session" && message.author.id === sessionId) {
      timeline.push({
        content: [{ text: message.body, type: "text" }],
        createdAt: new Date(storedAt),
        id,
        metadata: dispatchMetadata({ ...corrected, dispatch: true }),
        role: "assistant",
        status: { reason: "stop", type: "complete" },
        storedAt,
      });
      return;
    }
    const outputs = shellReports.byCommand.get(message.id)?.outputs;
    const echo = shellEchoes.get(message.id);
    let first: TranscriptMessage | undefined;
    if (
      message.author.kind === "user" &&
      !byMessage.has(message.id) &&
      shellCommandFrom(message.body) !== undefined
    ) {
      // `turn` is written only after matching stored text. A raw frame counts as the first
      // row only if it passed the match in this merge. Do not reuse an id now drawn separately.
      const known = priorRows?.drawn.get(id);
      const keepsFrame =
        known?.stream !== undefined &&
        !known.id.startsWith(DISPATCH_TURN_PREFIX) &&
        (known.id === echo?.drawn?.id || !hasStreamRow(known.stream.id));
      first = known?.id === id || keepsFrame ? known : echo?.drawn;
      // With no earlier paint, stored reports take their reply time, even with replay present.
      if (outputs === undefined) first ??= echo?.frame;
    }
    const content =
      outputs === undefined && echo === undefined
        ? [{ text: message.body, type: "text" as const }]
        : shellContent(
            message.body,
            outputs ?? (echo?.output === undefined ? [] : [echo.output]),
            first?.content
          );
    addUser(
      {
        content,
        createdAt: first?.createdAt ?? new Date(storedAt),
        id: first?.id ?? id,
        role: "user",
        storedAt: first === undefined ? storedAt : first.storedAt,
        stream: first?.stream ?? stream,
      },
      {
        ...corrected,
        author: otherAuthor(message, viewer),
        turn: first === undefined || first.id === id ? undefined : id,
      },
      message
    );
  }

  const taken = new Set<string>();
  for (const frame of stream) {
    const waiting = deferred.get(frame.id);
    if (waiting !== undefined) {
      const { matchesBody, slot } = waiting;
      if (matchesBody) {
        // The current holder and a single matching tag can suggest a position, not an identity.
        deferredPlaces.set(slot.rowKey, deferredPlaces.has(slot.rowKey) ? null : frame.stream);
      }
      holders.set(frame.id, sendRowId(slot.rowKey));
      continue;
    }
    const turn = turns.get(frame.id);
    const id = streamId(frame.id);
    const message = id === frame.id ? frame : { ...frame, id };
    // Its own row, unless a branch below shows it in another.
    holders.set(frame.id, id);
    if (turn === undefined) {
      timeline.push(message);
      continue;
    }
    const slot = byMessage.get(turn.dispatchMessageId);
    const source =
      storedById.get(turn.dispatchMessageId) ??
      (slot?.kind === "posted" ? slot.message : undefined);
    if (source?.author.kind !== "user") {
      timeline.push(message);
      continue;
    }
    const match = matchTurnBody(turn, source.body);
    if (match === undefined) {
      timeline.push(message);
      continue;
    }
    const report = match === true ? undefined : match;
    const outputs = shellReports.byCommand.get(source.id)?.outputs;
    if (slot === undefined && shellCommandFrom(source.body) !== undefined) {
      const echo = shellEchoes.get(source.id);
      const differs =
        report !== undefined &&
        (outputs !== undefined
          ? !outputs.has(report)
          : echo?.output !== undefined && echo.output !== report);
      if (differs) {
        timeline.push(message);
        continue;
      }
      const prior = priorRows?.drawn.get(message.id);
      const before = prior?.id === message.id ? prior : undefined;
      const canonical = dispatchId(source.id);
      const key = before === undefined ? undefined : messageKey(before);
      // Prefer the canonical row if it already took over this command from a raw frame.
      const first =
        key === canonical ? before : (echo?.drawn ?? (key === message.id ? before : undefined));
      shellEchoes.set(source.id, {
        frame: echo?.frame ?? message,
        drawn: first,
        output: echo?.output ?? report,
      });
      holders.set(frame.id, storedRowKey(source));
      continue;
    }
    if (outputs !== undefined) {
      // A matching local echo is placement evidence; report text comes from the stored read.
      if (report !== undefined && !outputs.has(report)) {
        timeline.push(message);
      } else {
        holders.set(frame.id, storedRowKey(source));
        if (slot !== undefined && !taken.has(source.id)) {
          taken.add(source.id);
          addStored(source, message.stream);
        }
      }
      continue;
    }
    const first = !taken.has(source.id);
    // A Send's row shows every turn of its message; another message's row shows its first.
    if (first || slot !== undefined) holders.set(frame.id, storedRowKey(source));
    if (first) taken.add(source.id);
    else if (slot !== undefined) continue;
    const content =
      slot === undefined
        ? message.content
        : localSendContent(message.content, source.body, turn.text, report);
    addUser(
      { ...message, content },
      {
        author: otherAuthor(source, viewer),
        turn: first && slot === undefined ? dispatchId(source.id) : undefined,
      },
      source
    );
  }

  const messagesOfReads = posted.length === 0 ? stored : [...stored, ...posted];
  // Keep the stored order to the microsecond; placement interleaves that with whole-ms frames.
  const remaining = messagesOfReads
    .filter((message) => !taken.has(message.id) && !shellReports.replies.has(message.id))
    .sort((left, right) => compareTimestamps(storedTime(left), storedTime(right)));
  const streamedCount = timeline.length;
  for (const message of remaining) addStored(message);

  if (priorRows !== undefined) {
    borrowStreamIds(timeline, streamedCount, priorRows.drawn, priorRows.borrowed);
  }

  const sends = new Map<string, TranscriptSend>();
  for (const slot of slots.values()) {
    let row = local.get(slot.rowKey);
    if (row === undefined && (slot.kind === "held" || slot.kind === "acknowledged")) {
      row = sendRow(
        slot,
        { content: [{ text: sendSlotBody(slot), type: "text" }], role: "user" },
        {},
        undefined,
        deferredPlaces.get(slot.rowKey) ?? undefined
      );
    }
    if (row !== undefined) sends.set(row.message.id, row);
  }
  return { holders, sends, timeline };
}

/**
 * Everything that reads the conversation, in one component so a boundary can be put around it.
 *
 * assistant-ui converts every message while the runtime is built, so a message it refuses throws
 * from `useExternalStoreRuntime` — in the render of whichever component calls it. Called from the
 * page, it would throw where no boundary the page renders can catch it, and a bad frame would take
 * the header and the delivery controls with the thread. Here, a boundary the page puts around this
 * component does catch it, and the page's own render never touches a frame.
 */
export function AgentRuntimeThread({
  commands,
  conversation,
  empty,
  firstScreenReady,
  front,
  history,
  modes,
  notice,
  onPickMode,
  onSend,
  ownSendCount,
  sends,
  placeholder,
  replayCount,
  replayedIds,
  resetKey,
  sendAgain,
  sendDisabled,
  sessionId,
  stop,
  stored,
  storedPending,
  streamStatus,
  viewer,
}: {
  /** The slash commands the composer completes, or undefined to offer none. */
  commands: readonly AgentStreamCommand[] | undefined;
  conversation: AgentConversation;
  empty: string;
  firstScreenReady: boolean;
  /** Whether this is the view the person is looking at; the transcript's own scrolling reads
   *  it (`AgentThread`). */
  front: boolean;
  history: AgentHistoryView;
  /** The delivery modes this session takes, which the `/` list offers beside its commands. */
  modes: readonly MessageDeliveryMode[];
  /** The line above a transcript that holds turns while the session is silent, by the relay's
   *  word or the session list's, or undefined for none (`AgentThread`). */
  notice: string | undefined;
  /** Picks the mode the next message goes in, as the row under the message box does. */
  onPickMode: (mode: MessageDeliveryMode) => void;
  /** Hands `body` to the session as a write of its own, as the page's delivery mode stands. */
  onSend: (body: string, again?: string, press?: Event) => void;
  /** Bumped once per message this viewer sent that the session accepted, so their own send takes
   *  them back to the live end (`AgentThread`'s `useLiveFollow`). */
  ownSendCount: number;
  /** Every message to the session Dispatch has not yet made, each shown as its own turn, and what
   *  acts on them. */
  sends: SessionSends;
  placeholder: string;
  /** Bumped once per replay merged into the transcript (`useAgentStream`'s `replays`). */
  replayCount: number;
  replayedIds: ReadonlySet<string>;
  resetKey: string;
  sendAgain: SendAgainControl;
  /** Holds the composer's Send while a model or thinking switch awaits the session. */
  sendDisabled: boolean;
  sessionId: string;
  stop: StopPresentation;
  stored: readonly AgentConversationRead[] | undefined;
  /** Whether the first stored read is still out (not a refresh of an existing answer). */
  storedPending: boolean;
  streamStatus: AgentStreamStatus;
  /** The signed-in human's login: their own messages read as theirs, every other one names its
   *  author. */
  viewer: string | undefined;
}): ReactNode {
  const { messages: streamedMessages, results } = conversation;
  const storedRows = useMemo(() => (stored === undefined ? [] : storedMessages(stored)), [stored]);
  const stream = useMemo(
    () => toThreadMessages({ messages: streamedMessages, results }),
    [results, streamedMessages]
  );
  const turns = useMemo(() => dispatchTurns({ messages: streamedMessages }), [streamedMessages]);
  const previous = useRef<SendRowsCommit | null>(null);
  const rows = useSendRows(previous, sends.pending, storedRows, turns, sessionId, viewer);
  const shellReports = useMemo(
    () => collectStoredShellReports(storedRows, rows.storedById, sessionId),
    [rows.storedById, sessionId, storedRows]
  );
  const merged = useMemo(
    () =>
      mergeTranscript(
        stream,
        turns,
        storedRows,
        previous.current?.transcript.messages,
        shellReports,
        rows,
        sessionId,
        viewer
      ),
    [rows, sessionId, shellReports, storedRows, stream, turns, viewer]
  );
  const initialReady = stored !== undefined && (replayCount > 0 || streamStatus === "unavailable");
  const transcript = useMemo(
    () =>
      placeSendRows(
        previous.current?.transcript ?? null,
        merged.timeline,
        merged.sends,
        replayedIds,
        initialReady
      ),
    [initialReady, merged, replayedIds]
  );
  useLayoutEffect(() => {
    previous.current = { rows, transcript };
  }, [rows, transcript]);
  const { slots } = rows;
  const { messages } = transcript;

  // `MountedLiveViews` keys each view by its session, so this component never outlives a move to
  // another session - the shell mounts one of it per session - and a view that sleeps is
  // unmounted altogether (D6). So neither the box nor this component owns what the person has
  // written or where they were reading: the session's entry in the live-view store does.
  const views = useLiveViews();
  const submittedAt = useRef<Event | undefined>(undefined);

  const runtime = useExternalStoreRuntime({
    // The frames already arrive in assistant-ui's own message shape, so the store's converter
    // is the identity: `conversation.ts` is the one place the session's wire shape is read.
    convertMessage: (message: ThreadMessageLike) => message,
    // Never running, and said so: left out, assistant-ui reads a running trailing assistant
    // message as a running thread, and while a thread runs without the `queue` capability it
    // disables Send and swallows Enter. Dispatch's runtime starts no run - the session decides
    // what a message does mid-turn by its delivery mode - and each streamed message carries its
    // own running or complete status (`toThreadMessages`), which still renders. Claiming the
    // `queue` capability instead would show a queue of messages nothing holds. Not running also
    // keeps assistant-ui from planting an empty upcoming assistant turn after the viewer's
    // newest message.
    isRunning: false,
    // The composer cannot send while a model or thinking switch is pending on this session, and
    // the box still takes the next message. A message still out, late or refused holds nothing:
    // the next one goes out behind it (INFRA-442).
    isSendDisabled: sendDisabled,
    messages,
    // assistant-ui's composer has already emptied the box when this runs. The write store owns the
    // message from here, under its key, and keeps its draft for Retry after a refusal.
    onNew: async (message: { content: readonly { type: string; text?: string }[] }) => {
      const body = message.content
        .filter((part) => part.type === "text")
        .map((part) => part.text ?? "")
        .join("\n")
        .trim();
      const press = submittedAt.current;
      submittedAt.current = undefined;
      onSend(body, undefined, press);
    },
  });

  // Mount with the current draft before paint. Edits go to the store as they happen, and a file
  // that lands while this composer is mounted updates the box from the store. Cleanup only
  // detaches the two subscriptions. An old composer must never write during a login change.
  useLayoutEffect(() => {
    const composer = runtime.thread.composer;
    const take = () => {
      const text = views.draft(sessionId);
      if (text !== composer.getState().text) composer.setText(text);
    };
    take();
    const stopTaking = views.subscribe(take);
    const stopKeeping = composer.subscribe(() =>
      views.setDraft(sessionId, composer.getState().text)
    );
    return () => {
      stopKeeping();
      stopTaking();
    };
  }, [runtime, sessionId, views]);

  // Where this session's reader was, as the store holds it: read for the session being shown,
  // not watched, since the transcript below is what reports it and a render per scroll event
  // would buy nothing.
  const initialPlace = useMemo(() => views.place(sessionId), [sessionId, views]);
  const onPlace = useCallback(
    (place: LivePlace | null) => {
      const rowKey = rowKeyFromSendId(place?.id);
      const slot = rowKey === undefined ? undefined : slots.get(rowKey);
      // An unbound Retry clears the old fallback. With no local slot (as on wake), keep it.
      const messageId = slot === undefined ? undefined : sendMessageId(slot);
      const dispatchTurn = messageId === undefined ? undefined : dispatchId(messageId);
      views.setPlace(
        sessionId,
        place === null || slot === undefined || place.dispatchTurn === dispatchTurn
          ? place
          : { ...place, dispatchTurn }
      );
    },
    [sessionId, slots, views]
  );

  // The stored ID can arrive after this row became the reader's anchor (including while the
  // view lingers behind another). Save it without needing a scroll or changing the row's key.
  useLayoutEffect(() => {
    onPlace(views.place(sessionId));
  }, [onPlace, sessionId, views]);

  // What `useLiveFollow` reads the transcript from, in render order; `AgentThread` renders the
  // same key into each turn's `data-message-id`, so the hook can find the turn a reader was on.
  const contentIds = useMemo(() => messages.map(messageKey), [messages]);
  // History speaks in raw stream IDs; each frame shows in the row `mergeTranscript` names for it,
  // its own or one standing in for it, at that row's transcript key.
  const { holders } = merged;
  const historyMessages = conversation.historyMessages;
  const earlierIds = useMemo(() => {
    if (historyMessages === undefined || historyMessages.size === 0) return undefined;
    const ids = new Set<string>();
    for (const rawId of historyMessages) {
      const key = holders.get(rawId);
      if (key !== undefined) ids.add(key);
    }
    return ids;
  }, [historyMessages, holders]);
  const gapControls = useMemo(() => {
    if (history.gaps.length === 0) return undefined;
    const byTurn = new Map<string, GapControl>();
    for (const gap of history.gaps) {
      const key = holders.get(gap.beforeMessageId);
      if (key !== undefined) byTurn.set(key, gap);
    }
    return byTurn;
  }, [history.gaps, holders]);

  return (
    <AssistantRuntimeProvider runtime={runtime}>
      <AgentThread
        commands={commands}
        contentIds={contentIds}
        earlierIds={earlierIds}
        earlierTurns={history.control}
        empty={empty}
        firstScreenReady={firstScreenReady}
        front={front}
        gapControls={gapControls}
        held={sendDisabled}
        historyPages={history.pages}
        initialPlace={initialPlace}
        modes={modes}
        notice={notice}
        onPickMode={onPickMode}
        onPlace={onPlace}
        ownSendCount={ownSendCount}
        placeholder={placeholder}
        replayCount={replayCount}
        resetKey={resetKey}
        sendAgain={sendAgain}
        sends={sends}
        sessionId={sessionId}
        stop={stop}
        storedPending={storedPending}
        submittedAt={submittedAt}
      />
    </AssistantRuntimeProvider>
  );
}

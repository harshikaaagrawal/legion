import {
  AGENT_STREAM_HISTORY_PROBE,
  AGENT_STREAM_PROTOCOL,
  type AgentStreamConversationFrame,
  type AgentStreamReplayNeededFrame,
} from "@legion/contracts/agent-stream";
import { useQueryClient } from "@tanstack/react-query";
import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";

import { api, isAgentHistoryNoAnswer } from "../../api/client";
import { type LiveSocketConnection, liveSocketFor } from "../../api/live-socket";
import { trackLiveDisplay } from "../../lib/browser-timings";
import {
  type AgentHistory,
  acceptHistoryPage,
  acceptHistoryReplay,
  anchorPendingGap,
  beginHistoryPage,
  dueTopRead,
  EMPTY_HISTORY,
  finishHistoryProbe,
  type HistoryPageRead,
  type HistoryPress,
  historyTopControl,
  type PageableGap,
  pageNeedsReplay,
  pauseHistory,
  rejectHistoryPage,
} from "./agent-history";
import {
  type AgentConversation,
  applyRenderableFrame,
  EMPTY_CONVERSATION,
  isRenderableFrame,
  liveFrame,
  resetStreamedTurns,
} from "./conversation";

/** Where the view's connection to the session stands. `not-answering` is the relay saying nobody
 *  answers on the session's control subject (`responding === false`). */
export type AgentStreamStatus =
  | "connecting"
  | "live"
  | "not-answering"
  | "reconnecting"
  | "unavailable";

export type EarlierTurns =
  | { kind: "unavailable" }
  | { kind: "waiting"; disabled: true }
  | {
      kind: "page";
      disabled: boolean;
      error: boolean;
      load: (beforePrepend: () => void) => Promise<void>;
    };

export type GapControl =
  | { kind: "unavailable" | "waiting"; readonly beforeMessageId: string }
  | {
      kind: "gap";
      /** The stream ID of the first turn on the newer side of the gap. */
      readonly beforeMessageId: string;
      disabled: boolean;
      error: boolean;
      load: () => Promise<void>;
    };

export interface AgentHistoryView {
  readonly control: EarlierTurns | undefined;
  readonly gaps: readonly GapControl[];
  readonly pages: number;
}

export interface AgentStreamState {
  readonly conversation: AgentConversation;
  /** Message IDs supplied by the last replay, not incremental frames received with it, and the
   *  turns a history page has added (`AgentConversation.historyMessages`): each is older than the
   *  replay that started its walk, so `placeSendRows` keeps it on the replayed side of a Send. */
  readonly replayedIds: ReadonlySet<string>;
  readonly status: AgentStreamStatus;
  /** Counts each replay that reaches the transcript, so the scroll hook can keep the reader's place. */
  readonly replays: number;
  /** A valid replay or commands frame arrived, not just a responder signal. */
  readonly hasReplayOrCommands: boolean;
  /** Whether the session answers the relay on its control subject; `undefined` until it says.
   *  `false` is a session that is not answering the live view - an older plugin, one started
   *  without its plugin, or one no longer running - and reads as `not-answering` in `status`. A
   *  later answer of `true`, or any frame of the session's, turns it true again without this
   *  viewer reconnecting. */
  readonly responding: boolean | undefined;
  readonly history: AgentHistoryView;
}

/** What the view has heard on its subscription to one session. */
interface Heard {
  readonly conversation: AgentConversation;
  readonly replayedIds: ReadonlySet<string>;
  readonly replays: number;
  readonly responding: boolean | undefined;
  /** Whether any of the session's frames has arrived since the view subscribed. */
  readonly answered: boolean;
  /** Dispatch refused the subscription: a viewer who is not a person, a deployment with no relay,
   *  a session id that is not a UUID, a socket at its cap. Final for this session id: the socket
   *  never sends a refused view again. */
  readonly refused: boolean;
  readonly history: AgentHistory;
}

const NOTHING_HEARD: Heard = {
  answered: false,
  conversation: EMPTY_CONVERSATION,
  history: EMPTY_HISTORY,
  replayedIds: new Set<string>(),
  refused: false,
  replays: 0,
  responding: undefined,
};

/**
 * Where the view's connection to the session stands, from the socket's state and what the view
 * has heard. A refusal outranks the socket's state; a lost socket outranks what the view last
 * heard; and the relay's word that nobody answers outranks having heard from it at all, until a
 * frame or a later answer of `true` says the session speaks again.
 */
function streamStatus(heard: Heard, connection: LiveSocketConnection): AgentStreamStatus {
  if (heard.refused) return "unavailable";
  if (connection === "reconnecting") return "reconnecting";
  if (heard.responding === false) return "not-answering";
  if (heard.answered) return "live";
  return "connecting";
}

function readHistoryCursor(value: unknown): string | null | undefined {
  return value === null || (typeof value === "string" && value !== "") ? value : undefined;
}

function readConversation(value: unknown): AgentStreamConversationFrame | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  const frame = value as AgentStreamConversationFrame;
  return frame.v === AGENT_STREAM_PROTOCOL &&
    frame.kind === "conversation" &&
    typeof frame.id === "string" &&
    frame.id !== "" &&
    Number.isSafeInteger(frame.seq) &&
    (frame.changed === undefined || frame.changed === true)
    ? frame
    : undefined;
}

function isUnwatchedWatermark(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0;
}

function readReplayNotice(value: unknown): number | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  const frame = value as AgentStreamReplayNeededFrame;
  return frame.v === AGENT_STREAM_PROTOCOL &&
    frame.kind === "replay-needed" &&
    isUnwatchedWatermark(frame.seq)
    ? frame.seq
    : undefined;
}

/** The relay and query cache keep no transcript. This mount merges replays and pages for its
 * active chain, but leaves the abandoned turns behind when the session moves to another. */
export function useAgentStream(sessionID: string): AgentStreamState {
  const queryClient = useQueryClient();
  const live = liveSocketFor(queryClient);
  const scope = useMemo(() => ({ live, sessionID }), [live, sessionID]);
  // The connection alone: none of the delivery pages' live state belongs to this view.
  const connection = useSyncExternalStore(live.onState, () => live.state().state);
  const [snapshot, setSnapshot] = useState<{ scope: typeof scope; heard: Heard }>();
  const heard = snapshot?.scope === scope ? snapshot.heard : NOTHING_HEARD;
  const { history } = heard;
  const active = useRef<{
    scope: typeof scope;
    request: AbortController | undefined;
    revision: number;
    resubscribe: () => void;
    restart: () => void;
  }>(null);
  // The press that started the top's walk keeps the reader's place for each page it reads on.
  const pressPrepend = useRef<(() => void) | undefined>(undefined);
  const update = useCallback(
    (change: (previous: Heard) => Heard) =>
      setSnapshot((previous) => {
        const last = previous?.scope === scope ? previous.heard : NOTHING_HEARD;
        const heard = change(last);
        return heard === last ? previous : { scope, heard };
      }),
    [scope]
  );

  useLayoutEffect(() => {
    setSnapshot((previous) => (previous?.scope === scope ? previous : undefined));
    // One timing per view of a session: each replay keeps only the replies it still holds.
    const timing = trackLiveDisplay(scope.sessionID);
    const stopRead = () => {
      current.revision += 1;
      current.request?.abort();
      current.request = undefined;
    };
    let activeChain: AgentStreamConversationFrame | undefined;
    // One subscription can hear the same notice more than once, or its covering replay first.
    let handledUnwatchedThrough = 0;
    const observeConversation = (next: AgentStreamConversationFrame): boolean => {
      const replaced =
        activeChain === undefined ? next.changed === true : next.id !== activeChain.id;
      activeChain = next;
      // Frames queued from a replaced chain have lower sequence numbers.
      if (replaced) handledUnwatchedThrough = next.seq;
      return replaced;
    };
    const pauseForReplay = (responding: boolean, newSubscription = false) => {
      stopRead();
      update((previous) => {
        const history = pauseHistory(previous, newSubscription);
        if (
          previous.answered &&
          previous.responding === responding &&
          history === previous.history
        ) {
          return previous;
        }
        return { ...previous, answered: true, history, responding };
      });
    };
    // Every end of the connection pauses as a new subscription, so no read starts on a proof of
    // host order from before it (`pauseHistory`).
    const pauseAsNewSubscription = () => {
      stopRead();
      update((previous) => {
        const history = pauseHistory(previous, true);
        return history === previous.history ? previous : { ...previous, history };
      });
    };
    const subscribe = () =>
      scope.live.subscribeAgent(scope.sessionID, {
        // The relay can report a responder without a replay. Keep the retained edge until a
        // replay arrives, even as more live turns arrive.
        onResponder: ({ responding }) => pauseForReplay(responding),
        // The relay ended this subscription, and the socket sends it again at once.
        onEnded: pauseAsNewSubscription,
        onReplay: (replay) => {
          if (
            typeof replay !== "object" ||
            replay === null ||
            !("frames" in replay) ||
            !Array.isArray(replay.frames)
          ) {
            console.error("agent view: a replay with no list of frames", replay);
            update((previous) => (previous.answered ? previous : { ...previous, answered: true }));
            return;
          }
          const frames: readonly unknown[] = replay.frames;
          const next = "conversation" in replay ? readConversation(replay.conversation) : undefined;
          // The relay can forward frames queued during its replay request after the replay.
          // An older announcement or replay must not put a discarded chain back.
          if (next !== undefined && activeChain !== undefined && next.seq < activeChain.seq) {
            return;
          }
          const observeReplay = timing?.beginReplay();
          // The IDs this replay's own frames supply, not the frames that arrive with it.
          const replayedIds = new Set<string>();
          for (const frame of frames) {
            if (!isRenderableFrame(frame)) continue;
            // Timing sees every valid snapshot, even when the reducer keeps a different one.
            observeReplay?.(frame);
            if (frame.kind === "message") replayedIds.add(frame.message.id);
          }
          const boundary = next !== undefined && observeConversation(next) ? next.seq : undefined;
          let freshRecovery = false;
          if (
            "unwatchedThrough" in replay &&
            "v" in replay &&
            replay.v === AGENT_STREAM_PROTOCOL &&
            "session_id" in replay &&
            replay.session_id === scope.sessionID &&
            isUnwatchedWatermark(replay.unwatchedThrough)
          ) {
            freshRecovery = replay.unwatchedThrough > handledUnwatchedThrough;
            handledUnwatchedThrough = Math.max(handledUnwatchedThrough, replay.unwatchedThrough);
          }
          const earlier = readHistoryCursor("earlier" in replay ? replay.earlier : undefined);
          stopRead();
          update((previous) => {
            const replays = previous.replays + 1;
            // A retry can win the race with the notice from a newer publisher. Pause at
            // the turns held now, not at an older subscription's already-paused edge.
            const retained = freshRecovery
              ? { ...previous, history: pauseHistory(previous, true) }
              : previous;
            const rebuilt = acceptHistoryReplay(
              retained,
              frames,
              earlier,
              replays,
              previous.responding,
              boundary
            );
            return {
              ...previous,
              answered: true,
              ...rebuilt,
              replayedIds,
              replays,
            };
          });
        },
        onFrame: (frame, receivedAt, roundTrip) => {
          const through = readReplayNotice(frame);
          if (through !== undefined) {
            if (through <= handledUnwatchedThrough) return;
            handledUnwatchedThrough = through;
            pauseForReplay(true, true);
            current.resubscribe();
            return;
          }
          const next = readConversation(frame);
          const afterSeq = activeChain?.seq;
          if (next !== undefined) {
            if (afterSeq !== undefined && next.seq <= afterSeq) return;
            if (observeConversation(next)) {
              stopRead();
              update((previous) => ({
                ...previous,
                answered: true,
                conversation: resetStreamedTurns(previous.conversation, next.seq),
                history: { ...EMPTY_HISTORY, beforeReplay: EMPTY_CONVERSATION.messages },
                responding: true,
              }));
              // Replace just this subscription on the shared socket; its reply brings the
              // new chain's cursor and the turns already in its tail.
              current.resubscribe();
              return;
            }
          }
          const renderable = liveFrame(frame, afterSeq);
          if (renderable !== undefined) timing?.observe(renderable, receivedAt, roundTrip);
          update((previous) => {
            const conversation =
              renderable === undefined
                ? previous.conversation
                : applyRenderableFrame(previous.conversation, renderable);
            if (
              previous.answered &&
              previous.responding === true &&
              conversation === previous.conversation
            ) {
              return previous;
            }
            const history =
              conversation.messages === previous.conversation.messages
                ? previous.history
                : anchorPendingGap(previous.history, conversation);
            return { ...previous, answered: true, conversation, history, responding: true };
          });
        },
        onUnavailable: () => {
          timing?.cancelDraws();
          stopRead();
          update((previous) => (previous.refused ? previous : { ...previous, refused: true }));
        },
      });
    let unsubscribe: () => void;
    const current = {
      request: undefined as AbortController | undefined,
      resubscribe: () => {
        unsubscribe();
        unsubscribe = subscribe();
      },
      /** A resubscribe the view starts after a read: an end of the connection, as any other. */
      restart: () => {
        pauseAsNewSubscription();
        current.resubscribe();
      },
      revision: 0,
      scope,
    };
    active.current = current;
    unsubscribe = subscribe();
    const off = scope.live.onState(() => {
      if (scope.live.state().state !== "reconnecting") return;
      stopRead();
      update((previous) => {
        const history = pauseHistory(previous, true);
        if (previous.conversation.turn === undefined) {
          return history === previous.history ? previous : { ...previous, history };
        }
        // The next replay may report a restarted host even with a lower turn sequence.
        // Only the turn state starts over; the transcript still keeps its retained turns.
        const { turn: _oldTurn, ...conversation } = previous.conversation;
        return { ...previous, conversation, history };
      });
    });
    return () => {
      stopRead();
      active.current = null;
      off();
      unsubscribe();
      timing?.cancelDraws();
    };
  }, [scope, update]);

  const { replays } = heard;
  const probeReplay =
    connection === "open" && !heard.refused && history.top.kind === "probe" ? replays : null;
  useEffect(() => {
    const current = active.current;
    if (probeReplay === null || current?.scope !== scope || current.request !== undefined) return;
    const request = new AbortController();
    current.request = request;
    const reportSupport = (supported: boolean | undefined) => {
      if (current.request !== request) return;
      current.request = undefined;
      update((previous) => {
        const history = finishHistoryProbe(previous.history, supported);
        return history === previous.history ? previous : { ...previous, history };
      });
    };
    void api
      .getAgentStreamHistory(scope.sessionID, AGENT_STREAM_HISTORY_PROBE, request.signal)
      .then(
        () => reportSupport(true),
        (error: unknown) => reportSupport(isAgentHistoryNoAnswer(error) ? false : undefined)
      );
  }, [probeReplay, scope, update]);

  const status = streamStatus(heard, connection);
  const canLoad = connection === "open" && status === "live" && history.beforeReplay === undefined;
  const readPage = useCallback(
    async (read: HistoryPageRead, beforePrepend?: () => void, press?: HistoryPress) => {
      const current = active.current;
      if (!canLoad || current?.scope !== scope || current.request !== undefined) return;
      const request = new AbortController();
      current.request = request;
      current.revision += 1;
      // The state the read begins on, with its run, as failure uses the state at its start.
      const begun = beginHistoryPage(history, read, press);
      update((previous) => ({
        ...previous,
        history: beginHistoryPage(previous.history, read, press),
      }));
      try {
        const page = await api.getAgentStreamHistory(
          scope.sessionID,
          read.cursor.before,
          request.signal
        );
        if (current.request !== request) return;
        if (
          page?.v !== AGENT_STREAM_PROTOCOL ||
          page.kind !== "history" ||
          page.session_id !== scope.sessionID ||
          !Array.isArray(page.frames)
        ) {
          throw new Error("Invalid agent history page");
        }
        const earlier = readHistoryCursor(page.earlier);
        beforePrepend?.();
        update((previous) => ({
          ...previous,
          ...acceptHistoryPage(previous, read, page.frames, earlier, previous.replays),
        }));
        // A retry answered with a dead page cannot prove more; a fresh replay can.
        if (pageNeedsReplay(begun, read, earlier)) current.restart();
      } catch (error) {
        if (current.request !== request) return;
        const failure = rejectHistoryPage(history, read, isAgentHistoryNoAnswer(error), replays);
        update((previous) => ({
          ...previous,
          history: anchorPendingGap(failure.history, previous.conversation),
        }));
        if (failure.resubscribe) current.restart();
      } finally {
        if (current.request === request) current.request = undefined;
      }
    },
    [canLoad, history, replays, scope, update]
  );

  const loadGap = useCallback(
    (gap: PageableGap, press?: HistoryPress) =>
      readPage({ cursor: gap, kind: "gap" }, undefined, press),
    [readPage]
  );
  // A press reads on past a page that gave an older cursor and no turn.
  const due = useMemo(() => (canLoad ? dueTopRead(history) : undefined), [canLoad, history]);
  const { top } = history;
  // A press that still reads on holds every control, and the automatic read waits for it.
  const disabled =
    !canLoad ||
    top.kind === "probe" ||
    top.kind === "loading" ||
    history.loadingGap !== undefined ||
    due !== undefined;
  const automatic = disabled
    ? undefined
    : history.gaps.find((gap) => gap.kind === "gap" && !gap.error);
  useEffect(() => {
    const current = active.current;
    if (automatic?.kind !== "gap" || current?.scope !== scope || current.request !== undefined) {
      return;
    }
    const revision = current.revision;
    let cancelled = false;
    // Publish the control first. A press and this automatic read share one request slot.
    queueMicrotask(() => {
      if (!cancelled && current.revision === revision) void loadGap(automatic);
    });
    return () => {
      cancelled = true;
    };
  }, [automatic, loadGap, scope]);

  // The press issues the read it still owes by itself.
  useEffect(() => {
    const current = active.current;
    if (due === undefined || current?.scope !== scope || current.request !== undefined) return;
    const revision = current.revision;
    let cancelled = false;
    // Publish the loading top first, as the automatic gap read does: both use one request slot.
    queueMicrotask(() => {
      if (!cancelled && current.revision === revision) void readPage(due, pressPrepend.current);
    });
    return () => {
      cancelled = true;
    };
  }, [due, readPage, scope]);

  const gaps = useMemo<readonly GapControl[]>(() => {
    const controls: GapControl[] = [];
    for (const gap of history.gaps) {
      const beforeMessageId = gap.newer.id;
      controls.push(
        gap.kind !== "gap"
          ? { beforeMessageId, kind: gap.kind }
          : {
              beforeMessageId,
              disabled,
              error: gap.error,
              kind: "gap",
              load: () => loadGap(gap, "line"),
            }
      );
    }
    return controls;
  }, [disabled, history.gaps, loadGap]);
  const target = historyTopControl(history, heard.conversation.messages.length > 0);
  const control: AgentHistoryView["control"] =
    target?.kind === "page"
      ? {
          disabled,
          error: target.error,
          kind: "page",
          load: (beforePrepend) => {
            pressPrepend.current = beforePrepend;
            return readPage(target.read, beforePrepend, "top");
          },
        }
      : target;
  // A fetched turn is older than the replay that started its walk, so it counts as replayed.
  const { historyMessages } = heard.conversation;
  const { replayedIds: lastReplay } = heard;
  const replayedIds = useMemo(
    () =>
      historyMessages === undefined || historyMessages.size === 0
        ? lastReplay
        : new Set([...lastReplay, ...historyMessages]),
    [historyMessages, lastReplay]
  );
  return {
    conversation: heard.conversation,
    hasReplayOrCommands: replays > 0 || heard.conversation.commands !== undefined,
    history: {
      control,
      gaps,
      pages: history.pages,
    },
    replayedIds,
    replays,
    responding: heard.responding,
    status,
  };
}

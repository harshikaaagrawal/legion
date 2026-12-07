import type { AgentStreamFrame } from "@legion/contracts";

import type { BrowserDraws, Draw } from "./browser-timing-draws";
import { streamId } from "./dispatch-turn-id";
import { rumMark, rumTracking } from "./rum";
import {
  DISPLAY_MISSING_REASON,
  displayTiming,
  isSavedWriteId,
  type SocketRoundTrip,
  TIMING_MARK,
} from "./timing-contract";

export const LIVE_FRONT = "[data-front=true]";
export const LIVE_TURN_CONTENT = "[elementtiming=agent-live-content]";
const SEND_LIMIT = 128;
const LIVE_DRAW_LIMIT = 16;

export interface SendTiming {
  readonly key: string;
  readonly pressedAt: number;
  readonly view: string;
  attempts: number;
  durationMs?: number;
}

interface LiveDraw {
  readonly cancel: () => void;
  readonly owner: object;
}

function hasReplyOutput(frame: Extract<AgentStreamFrame, { kind: "message" }>): boolean {
  return (
    frame.message.role === "assistant" &&
    frame.message.parts.some(
      (part) => (part.type === "text" || part.type === "reasoning") && part.text.trim() !== ""
    )
  );
}

export function createLiveTimings(
  draws: BrowserDraws,
  currentLiveVisit: (sessionId: string) => { readonly pattern: string } | undefined
) {
  const sends = new Map<string, SendTiming>();
  const liveDraws = new Set<LiveDraw>();

  function recordSendPress(sessionId: string, key: string, pressedAt: number | undefined): void {
    if (pressedAt === undefined) return;
    const visit = currentLiveVisit(sessionId);
    if (visit === undefined) return;
    // The write store owns the request, including retries; this only holds timings in memory.
    if (sends.size === SEND_LIMIT) {
      const oldest = sends.keys().next().value;
      if (oldest !== undefined) sends.delete(oldest);
    }
    sends.set(key, { attempts: 0, key, pressedAt, view: visit.pattern });
  }

  function startSendAttempt(send: SendTiming): void {
    if (++send.attempts === 1) send.durationMs = performance.now() - send.pressedAt;
  }

  function recordSendAnswer(send: SendTiming, answer: unknown, replayed: boolean): void {
    if (sends.get(send.key) !== send || send.attempts === 0) return;
    if (typeof answer !== "object" || answer === null || !("id" in answer)) return;
    if (!isSavedWriteId(answer.id)) return;
    sends.delete(send.key);
    // Datadog's view is where the answer arrived. The delivery report uses the view at the press.
    // A replayed write answer does not tell us which HTTP attempt actually made the write.
    // A replay header also proves at least two attempts if this tab did not send the first.
    const attempts = replayed ? Math.max(2, send.attempts) : send.attempts;
    rumMark(TIMING_MARK.send, {
      message_id: answer.id,
      request_attempts: attempts,
      send_view: send.view,
      ...(attempts === 1 && send.durationMs !== undefined && send.durationMs > 0
        ? { duration_ms: send.durationMs }
        : {}),
    });
  }

  function cancelLiveDraws(owner?: object): void {
    for (const draw of liveDraws) {
      if (owner === undefined || draw.owner === owner) draw.cancel();
    }
  }

  /** Each subscription remembers which replies it already heard, even out of view or on replay. */
  function trackLiveDisplay(sessionId: string) {
    if (!rumTracking()) return;
    const owner = {};
    let seen: Set<string> | undefined;
    const cancelDraws = () => cancelLiveDraws(owner);
    return {
      cancelDraws,
      beginReplay() {
        cancelDraws();
        const previous = seen;
        seen = undefined;
        if (!rumTracking()) return;
        // Keep only replies still in the session's replay. A long-lived view does not retain old
        // message IDs through each socket rotation.
        return (frame: AgentStreamFrame) => {
          if (
            frame.kind === "message" &&
            (previous?.has(frame.message.id) || hasReplyOutput(frame))
          ) {
            seen ??= new Set<string>();
            seen.add(frame.message.id);
          }
        };
      },
      observe(frame: AgentStreamFrame, receivedAt: number, roundTrip: SocketRoundTrip) {
        if (frame.kind !== "message" || !rumTracking() || !hasReplyOutput(frame)) return;
        const { id } = frame.message;
        if (seen?.has(id)) return;
        seen ??= new Set<string>();
        seen.add(id);
        const visit = currentLiveVisit(sessionId);
        if (visit === undefined) return;
        const main = document.getElementById("main-content");
        if (main === null) return;
        // If someone is reading earlier turns, don't accumulate observers for unseen new output.
        if (liveDraws.size === LIVE_DRAW_LIMIT) liveDraws.values().next().value?.cancel();
        const selector = `${LIVE_FRONT}[data-session-id="${CSS.escape(sessionId)}"] [data-agent-turn=assistant][data-message-id="${CSS.escape(streamId(id))}"] ${LIVE_TURN_CONTENT}`;
        let roundTripMs = roundTrip.latest();
        let draw: Draw | undefined;
        let finished = false;
        let cancelRoundTrip: (() => void) | undefined;
        const release = () => {
          liveDraws.delete(watcher);
          cancelRoundTrip?.();
          cancelRoundTrip = undefined;
          document.removeEventListener("visibilitychange", onVisibility);
          window.removeEventListener("pagehide", cancel);
        };
        const finish = (missingRtt = false) => {
          if (finished) return;
          finished = true;
          release();
          cancelDraw();
          if (draw === undefined) return;
          const timing = missingRtt
            ? { reason: DISPLAY_MISSING_REASON.roundTrip }
            : displayTiming(
                {
                  publishedAt: frame.publishedAt,
                  receivedAt,
                  relayedAt: frame.relayedAt,
                  roundTripMs,
                },
                draw.at
              );
          if ("reason" in timing)
            rumMark(TIMING_MARK.displayMissing, { count: 1, reason: timing.reason });
          else rumMark(TIMING_MARK.display, { ...timing, ...draw.context });
        };
        const cancel = () => finish(true);
        const onVisibility = () => {
          if (document.hidden) cancel();
        };
        const waitForRoundTrip = () => {
          document.addEventListener("visibilitychange", onVisibility);
          window.addEventListener("pagehide", cancel);
          const stop = roundTrip.waitForFirst((measured) => {
            if (finished) return;
            if (measured === undefined || currentLiveVisit(sessionId) !== visit) {
              cancel();
              return;
            }
            roundTripMs = measured;
            if (draw !== undefined) finish();
          });
          // An already ended source can finish synchronously.
          if (finished) stop();
          else cancelRoundTrip = stop;
        };
        const cancelDraw = draws.waitForDraw(
          () => currentLiveVisit(sessionId) === visit,
          receivedAt,
          main,
          selector,
          (drawn) => {
            draw = drawn;
            // The draw watch releases before this callback. A held draw keeps its slot and owner
            // until its RTT arrives, so LIVE_DRAW_LIMIT also bounds the socket's pending waits.
            liveDraws.add(watcher);
            if (roundTripMs === undefined) waitForRoundTrip();
            else finish();
          },
          { stopped: release }
        );
        const watcher = { cancel, owner };
        liveDraws.add(watcher);
        if (roundTripMs === undefined) waitForRoundTrip();
      },
    };
  }

  return {
    cancelLiveDraws,
    clearSends: () => sends.clear(),
    recordSendAnswer,
    recordSendPress,
    sendTimingFor: (key: string) => sends.get(key),
    startSendAttempt,
    trackLiveDisplay,
  };
}

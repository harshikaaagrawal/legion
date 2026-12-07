/**
 * Scrolling for the agent live view's transcript (`features/agent-view/AgentThread.tsx`): whether
 * the viewport follows what the session is writing, how many turns have arrived since the reader
 * stopped following, and the jump back to the live end. The view owns this rather than leaving it
 * to assistant-ui's viewport, whose auto-scroll yanks the reader to the bottom every time the
 * session starts a turn, so reading back through history while the session works is impossible.
 *
 * The viewport disables browser anchoring and reserves its last verified scroll range while
 * following. A layout can then shrink and grow again without clamping the scroll position.
 *
 * Deliberately not `features/conversation/use-follow-latest.ts`, the issue page's hook: that one
 * scrolls the window with the newest turn pinned at the top under the composer, this one scrolls
 * an element with the newest turn at the bottom, and only the live view merges session replays
 * and transcript pages. One shared hook would be a flag per difference.
 *
 * The reader's place belongs to the view's entry in `live-views.ts`, not to this hook: a view
 * that sleeps is unmounted, so the hook takes the place it is given (`initialPlace`) and reports
 * every place it holds (`onPlace`), and coming back to a session puts the reader where they were
 * rather than at the live end.
 */
import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";

import { moveTheBox, putTheBoxAt, thePageLeftIt } from "../doc/readers-place";
import type { LivePlace } from "./live-views";

const END_TOLERANCE_PX = 1;
/** AgentThread's inert viewport pseudo-element adds this range without sizing the transcript. */
export const LIVE_SCROLL_FLOOR = "--live-scroll-floor";
const TURN_ID_ATTRIBUTE = "data-message-id";
const DISPATCH_TURN_ATTRIBUTE = "data-dispatch-turn";
const TURN_SELECTOR = `[${TURN_ID_ATTRIBUTE}]`;
/** How far below the viewport's top edge the probe below walks, and in what steps, while it
 *  lands on nothing a turn owns. */
const PROBE_INSET_PX = 1;
const PROBE_STEPS = 5;
const PROBE_STEP_PX = 8;

interface ScrollLanding {
  readonly kind: "settled" | "anchored" | "pending";
  readonly padded: HTMLElement | null;
}

const NO_LANDING: ScrollLanding = { kind: "settled", padded: null };

type Landing =
  | ScrollLanding
  | { readonly kind: "captured"; readonly place: LivePlace; readonly current: ScrollLanding };

/** Supply the scroll range a short transcript needs to keep its old turn at the same pixel. */
function padForLanding(
  element: HTMLElement,
  viewportTop: number,
  delta: number
): HTMLElement | null {
  const content = element.firstElementChild;
  if (!(content instanceof HTMLElement)) return null;
  const existing = Number.parseFloat(content.style.paddingBottom) || 0;
  const contentBottom = content.getBoundingClientRect().bottom - viewportTop;
  const needed = Math.ceil(Math.max(0, delta + element.clientHeight - contentBottom + existing));
  if (needed !== existing) content.style.paddingBottom = needed === 0 ? "" : `${needed}px`;
  return needed === 0 ? null : content;
}

function scrollLanding(landing: Landing): ScrollLanding {
  return landing.kind === "captured" ? landing.current : landing;
}

function replaceScrollLanding(landing: Landing, current: ScrollLanding): Landing {
  return landing.kind === "captured" ? { ...landing, current } : current;
}

/** What the view renders its own scrolling from. */
export interface LiveFollowControl {
  /** Whether the viewport is following the session's newest output. */
  atEnd: boolean;
  jumpToEnd: () => void;
  keepPlaceForPrepend: () => void;
  /** Turns that have arrived since the reader stopped following. */
  newCount: number;
}

/**
 * The live end is the first content child's bounding-box height minus the viewport's
 * bounding-box height. This preserves fractional pixels. For the difference to match the
 * transcript's `scrollTop` range, the viewport must have no vertical padding, border or
 * horizontal scrollbar.
 * Neither the viewport nor its ancestors may have a scale transform.
 * The reserve is outside the transcript, so the live end excludes it.
 *
 * Fitting content is at its live end. Otherwise, the reader is at the live end if they are
 * no more than one CSS pixel short of it.
 */
export function atLiveEnd(element: HTMLElement, top = element.scrollTop): boolean {
  const content = element.firstElementChild;
  if (content === null) return true;
  const end = content.getBoundingClientRect().height - element.getBoundingClientRect().height;
  return end <= 0 || end - top <= END_TOLERANCE_PX;
}

/** A keyboard placement is only evidence for the next observation, not a permanent exception
 *  for any scroll that later lands at the same offset. */
const pendingKeyboardEnds = new WeakMap<HTMLElement, number>();

/** Restore the end as the phone keyboard opens. The viewport may shrink again before the
 *  scroll or resize callback, so give the follower the actual offset this write reached. */
export function restoreKeyboardLiveEnd(element: HTMLElement): void {
  const height = element.scrollHeight;
  const before = element.scrollTop;
  putTheBoxAt(element, height);
  const top = element.scrollTop;
  if (top !== before) pendingKeyboardEnds.set(element, top);
}

/**
 * The topmost turn the viewport shows any part of, with its offset from the viewport's top edge.
 * A hit test just inside that edge rather than a `getBoundingClientRect` scan over every turn,
 * the choice `features/shell/ViewportAnchor.tsx`'s `rowAtCenter` documents for the issue list and
 * for the same reason: this runs on every scroll event a scrolled-back reader makes, and a scan
 * forces a layout read per turn above them. A point that lands between two turns walks downward
 * in small steps, so the answer there is the turn below - the one being read into.
 */
function rememberTurn(element: HTMLElement): LivePlace | null {
  const rect = element.getBoundingClientRect();
  const x = rect.left + rect.width / 2;
  const hit = (offset: number): HTMLElement | null => {
    const at = document.elementFromPoint(x, rect.top + offset);
    const turn = at?.closest<HTMLElement>(TURN_SELECTOR) ?? null;
    return turn !== null && element.contains(turn) ? turn : null;
  };
  let found = hit(PROBE_INSET_PX);
  for (let step = 1; found === null && step <= PROBE_STEPS; step += 1) {
    found = hit(PROBE_INSET_PX + step * PROBE_STEP_PX);
  }
  // Every probe missing is a viewport nothing can hit-test - one scrolled off the screen, or a
  // DOM with no layout at all - where the first turn is still a place to remember: losing the
  // place outright would send the reader to the live end at the next rebuild.
  const turn = found ?? element.querySelector<HTMLElement>(TURN_SELECTOR);
  const id = turn?.getAttribute(TURN_ID_ATTRIBUTE) ?? null;
  if (turn === null || id === null) return null;
  const top = turn.getBoundingClientRect().top - rect.top;
  const dispatchTurn = turn.getAttribute(DISPATCH_TURN_ATTRIBUTE);
  return dispatchTurn === null ? { id, top } : { dispatchTurn, id, top };
}

function renderedIds(element: HTMLElement): readonly string[] {
  return [...element.querySelectorAll<HTMLElement>(TURN_SELECTOR)].map(
    (turn) => turn.getAttribute(TURN_ID_ATTRIBUTE) ?? ""
  );
}

/** Whether the turns on screen are exactly these ids, in this order. */
function showsIds(element: HTMLElement, ids: readonly string[]): boolean {
  const shown = renderedIds(element);
  return shown.length === ids.length && shown.every((id, index) => id === ids[index]);
}

/** The turn that holds `place`: the turn of its id, or else the stored turn it was written as.
 *  Not a `[data-message-id="…"]` selector: the key is the session's to choose, and nothing
 *  promises it is a valid CSS string. */
function placedTurn(element: HTMLElement, place: LivePlace): HTMLElement | undefined {
  let fallback: HTMLElement | undefined;
  for (const candidate of element.querySelectorAll<HTMLElement>(TURN_SELECTOR)) {
    const id = candidate.getAttribute(TURN_ID_ATTRIBUTE);
    if (id === place.id) return candidate;
    if (id === place.dispatchTurn) fallback = candidate;
  }
  return fallback;
}

/**
 * Whether the view still waits for the transcript it is to put a reader back into: it holds a
 * place and draws no turn at all.
 *
 * The shell mounts a view that wakes before its session has answered its subscription, and a
 * rebuild reaches the DOM a commit after the ids that carried it, so an empty scroller is a
 * state every waking view passes through. It is trivially at its live end (`atLiveEnd`) and
 * holds no turn to measure, which makes it evidence neither that the reader is following nor
 * that the turn they were on is gone - and reading it as either forgets where they were, the
 * place R2 keeps across a sleep. So nothing is decided there: the commit that draws the turns
 * decides, with the turns in hand.
 */
function awaitingTurns(element: HTMLElement, place: LivePlace | null): boolean {
  return place !== null && element.querySelector(TURN_SELECTOR) === null;
}

export function useLiveFollow({
  contentIds,
  earlierIds,
  front,
  historyPages = 0,
  historyRows = "",
  initialPlace,
  onPlace,
  ownSendCount,
  replayCount,
  storedPending = false,
  viewport,
}: {
  /** Every turn in the transcript, in the order it is rendered, by the key the DOM carries in
   *  `data-message-id`. */
  contentIds: readonly string[];
  /** Ids first seen in fetched history, not new turns from the session. */
  earlierIds?: ReadonlySet<string> | undefined;
  /**
   * Whether this is the view the person is looking at.
   *
   * The shell keeps the view left last mounted for the watch window, laid out over the page
   * rather than in it (`MountedLiveViews`): its scroller is suddenly another size, which
   * reflows every turn and clamps a reader who had scrolled back. None of that is the reader,
   * who is looking at another page, so a view that is not in front answers to no geometry at
   * all - it neither follows nor forgets the place it holds - and the commit that brings it
   * back in front puts that place where the reader left it, in the box it has then.
   */
  front: boolean;
  historyPages?: number | undefined;
  /** What the rows the history draws among the turns show, as far as it sets their height
   *  (`historyRowsKey` in `AgentThread.tsx`). The browser's own scroll anchoring is off there,
   *  so a row above the reader's turn that grows or shrinks would carry the turn with it: on a
   *  change, the hook puts that turn back where the reader had it. */
  historyRows?: string | undefined;
  /** Where this session's reader was when the view last reported, from the view's entry in
   *  `live-views.ts`, or `null` for a reader who was following the live end. Read at the first
   *  render: the shell mounts one view per session (`MountedLiveViews` keys each by its
   *  session), so a hook never changes the session it follows. */
  initialPlace: LivePlace | null;
  /** The place the hook holds now, reported as it changes: the turn the reader is on, or `null`
   *  while they follow the live end. The store keeps it for the view's next waking. */
  onPlace: (place: LivePlace | null) => void;
  /** Bumped once per message this viewer sent that the session accepted. */
  ownSendCount: number;
  /** Bumped once per replay merged into the transcript. */
  replayCount: number;
  /** A waking Send may need the first Dispatch read even after the live replay has arrived. */
  storedPending?: boolean;
  /** The scroller itself, not a ref holding it: the view renders it inside an error boundary,
   *  which replaces the node when a reset clears the error it held, and every listener below
   *  binds to the node it is given rather than to the first one there was. */
  viewport: HTMLElement | null;
}): LiveFollowControl {
  // A fresh mount - an open, a reload - follows, unless the view wakes holding a place.
  const [atEnd, setAtEnd] = useState(initialPlace === null);
  const [newCount, setNewCount] = useState(0);
  const following = useRef(initialPlace === null);
  const lastScrollTop = useRef(0);
  const scrollFloor = useRef(0);
  const seen = useRef<ReadonlySet<string>>(new Set<string>());
  // The transcript `seen` was built from, so `follow()` rebuilds the set only when the transcript
  // itself is a new array: it is called from every scroll event at the live end and from the
  // resize observer as a turn streams, and copying the whole transcript into a new set several
  // times a frame buys nothing. `null` until the first build, which no transcript array equals.
  const seenIds = useRef<readonly string[] | null>(null);
  const remembered = useRef<LivePlace | null>(initialPlace);
  const restoringDispatch = useRef(initialPlace?.dispatchTurn !== undefined);
  const previousSends = useRef(ownSendCount);
  const previousReplays = useRef(replayCount);
  const previousPages = useRef(historyPages);
  const previousRows = useRef(historyRows);
  // The `scrollTop` at which the hook last read or put the reader's place. A box that moved
  // since then was moved by the reader, whose scroll event has yet to report the new place.
  const heldAt = useRef<number | null>(null);
  const landing = useRef<Landing>(NO_LANDING);
  // Where the box was when an anchored landing last read it, so a move of the reader's own
  // settles the landing.
  const landingTop = useRef(0);
  // Whether the view is in front, as the listeners below read it: they outlive the render they
  // were made in, as `ids` does. `wasFront` is what the effect below tells a view coming back
  // in front by.
  const inFront = useRef(front);
  const wasFront = useRef(front);
  // A rebuild waiting for its turns to reach the DOM, with the ids that were on screen when it
  // arrived: the watcher below settles it as soon as they differ.
  const pendingRebuild = useRef<"history" | "replay" | null>(null);
  const armedIds = useRef<readonly string[]>([]);
  const rebuildWatcher = useRef<MutationObserver | null>(null);
  const resizeWatcher = useRef<ResizeObserver | null>(null);
  // The scroll listener, the resize observer and the `jumpToEnd` the caller holds all outlive the
  // render that made them, and `contentIds` is a fresh array on every render: they read the
  // transcript through this ref instead of a closure, so none of them is torn down and rebuilt
  // several times a second while a turn streams. Declared first, so it is current by the time the
  // effects below read it in the same commit.
  const ids = useRef(contentIds);
  const olderIds = useRef(earlierIds);
  // Where to report the place held: read from the commit that is current, never from the render
  // a listener was made in.
  const report = useRef(onPlace);
  useLayoutEffect(() => {
    ids.current = contentIds;
    olderIds.current = earlierIds;
    inFront.current = front;
    report.current = onPlace;
  });

  const setScrollFloor = useCallback((element: HTMLElement, extent: number) => {
    if (scrollFloor.current === extent) return;
    scrollFloor.current = extent;
    if (extent === 0) {
      element.style.removeProperty(LIVE_SCROLL_FLOOR);
    } else {
      element.style.setProperty(LIVE_SCROLL_FLOOR, `${extent}px`);
    }
  }, []);

  /** The place the reader holds now, kept here and told to the store that holds it for this
   *  view's next waking: `null` whenever they are following the live end. */
  const remember = useCallback((place: LivePlace | null) => {
    remembered.current = place;
    report.current(place);
  }, []);

  /** Take the turns the transcript holds now as seen: everything in it is something the reader
   *  has been shown, so none of it is news. Rebuilt only when the transcript is a new array:
   *  this is called from every scroll event at the live end and from the resize observer as a
   *  turn streams. */
  const takeAsSeen = useCallback(() => {
    if (seenIds.current !== ids.current) {
      seen.current = new Set(ids.current);
      seenIds.current = ids.current;
    }
  }, []);

  /** Follow from here: every turn on screen is a turn the reader has seen. */
  const follow = useCallback(
    (element: HTMLElement, top: number, reconciled = false) => {
      restoringDispatch.current = false;
      following.current = true;
      lastScrollTop.current = top;
      const extent = inFront.current ? top : 0;
      const raised = extent > scrollFloor.current;
      setScrollFloor(element, extent);
      if (raised && !reconciled) {
        // A later commit can return to the last observed size before paint. Request a callback
        // even then, so a reservation raised between observations cannot leave a blank gap.
        const sizes = resizeWatcher.current;
        sizes?.unobserve(element);
        sizes?.observe(element);
      }
      remember(null);
      takeAsSeen();
      setAtEnd(true);
      setNewCount(0);
    },
    [remember, setScrollFloor, takeAsSeen]
  );

  /** Turns that have arrived since the reader stopped following: those the transcript holds and
   *  the reader has not seen. `ids.current` is this render's `contentIds` by the time either
   *  caller runs, because the layout effect that assigns it is declared first. */
  const countUnseen = useCallback(() => {
    setNewCount(
      ids.current.filter((id) => !seen.current.has(id) && !olderIds.current?.has(id)).length
    );
  }, []);

  const keepPlaceForPrepend = useCallback(() => {
    const place = viewport !== null && inFront.current ? rememberTurn(viewport) : null;
    const current = scrollLanding(landing.current);
    landing.current = place === null ? current : { current, kind: "captured", place };
  }, [viewport]);

  const moveToLiveEnd = useCallback(
    (element: HTMLElement, reconcileShrink = false) => {
      // The live end ends any landing, and the range its padding supplied.
      const { padded } = scrollLanding(landing.current);
      if (padded !== null) padded.style.paddingBottom = "";
      landing.current = NO_LANDING;
      // Our own placement supersedes an unobserved placement by the keyboard.
      pendingKeyboardEnds.delete(element);
      const floor = scrollFloor.current;
      let scrollHeight = element.scrollHeight;

      // Above the floor, scrollHeight already describes the real end. At the floor, a commit
      // can be one of several that shrink and grow the transcript before paint. Keep both the
      // reservation and the position until ResizeObserver has checked for a reader's scroll.
      if (floor > 0 && scrollHeight - element.clientHeight <= Math.ceil(floor)) {
        if (reconcileShrink) {
          setScrollFloor(element, 0);
          scrollHeight = element.scrollHeight;
        } else if (element.scrollTop === floor) {
          follow(element, floor);
          return;
        }
      }

      // The browser resolves the exact end (which can be fractional). Record this as the page's
      // own move even when removing the old floor has already clamped the position there.
      putTheBoxAt(element, scrollHeight);
      follow(element, element.scrollTop, reconcileShrink);
    },
    [follow, setScrollFloor]
  );

  const jumpToEnd = useCallback(() => {
    if (viewport !== null) moveToLiveEnd(viewport);
  }, [moveToLiveEnd, viewport]);

  /**
   * Read the position before changing it. A layout alone cannot move the viewport above the
   * last verified end while that range is reserved. Return true when the caller still needs
   * to advance a following view to the end; a view rejoining here is already at the end.
   */
  const observe = useCallback(
    (element: HTMLElement, source: "layout" | "resize" | "scroll" = "layout"): boolean => {
      const keyboardTop = pendingKeyboardEnds.get(element);
      if (keyboardTop !== undefined) pendingKeyboardEnds.delete(element);
      if (
        !inFront.current ||
        restoringDispatch.current ||
        awaitingTurns(element, remembered.current)
      ) {
        // Hidden views and waking views with a place to restore do not follow their geometry.
        return false;
      }
      // A landing that put the reader's turn back at the end holds it there until the box moves.
      let current = scrollLanding(landing.current);
      if (current.kind === "anchored") {
        if (Math.abs(element.scrollTop - landingTop.current) > END_TOLERANCE_PX) {
          current = { ...current, kind: "settled" };
          landing.current = replaceScrollLanding(landing.current, current);
        } else {
          landingTop.current = element.scrollTop;
        }
      }
      const wasFollowing = following.current;
      const observedTop = element.scrollTop;
      if (wasFollowing && observedTop === lastScrollTop.current) return true;
      if (wasFollowing && observedTop === keyboardTop) {
        // When scroll arrives first, reserve this position without jumping. ResizeObserver
        // still advances to the final end and releases any extra range before paint.
        if (source === "scroll") follow(element, observedTop);
        return true;
      }

      // Drop the reservation before reading where the browser clamps the position.
      if (wasFollowing) setScrollFloor(element, 0);
      const top = wasFollowing ? element.scrollTop : observedTop;
      if (current.kind !== "anchored" && atLiveEnd(element, top)) {
        if (top !== observedTop) thePageLeftIt(element);
        // The end a landing padded is not the transcript's own: take the reader to the real one.
        if (current.padded === null) follow(element, top, source === "resize");
        else moveToLiveEnd(element);
        return false;
      }
      if (wasFollowing) {
        following.current = false;
        setAtEnd(false);
      }
      if (wasFollowing || source === "scroll") {
        remember(rememberTurn(element));
        heldAt.current = element.scrollTop;
      }
      return false;
    },
    [follow, moveToLiveEnd, remember, setScrollFloor]
  );

  /**
   * Put the reader back after a rebuild: the turn they were reading where it was, or the live end
   * when it is gone (and the live end whatever the ids say while following, where there is no
   * remembered turn to hold). Runs in the commit the turns themselves changed in, which is not
   * always the one that carried the new ids.
   */
  const settleRebuild = useCallback(
    (element: HTMLElement) => {
      const place = remembered.current;
      if (!restoringDispatch.current && awaitingTurns(element, place)) {
        // The view is still waking: keep the place and settle it in the commit the turns are
        // drawn in, which is the one below.
        return;
      }
      restoringDispatch.current = false;
      if (place !== null && seenIds.current === null) {
        // The turns of a woken view, drawn after it mounted: what it woke to is what the reader
        // was left with rather than news, as `restorePlace` takes it when the turns are already
        // there when the hook mounts.
        following.current = false;
        takeAsSeen();
        setAtEnd(false);
      }
      const turn = place === null ? undefined : placedTurn(element, place);
      if (place === null || turn === undefined) {
        moveToLiveEnd(element);
        return;
      }
      // The turn survived: put it back where the reader had it, the compensation
      // `features/shell/ViewportAnchor.tsx` performs for the issue list.
      const viewportTop = element.getBoundingClientRect().top;
      const delta = turn.getBoundingClientRect().top - viewportTop - place.top;
      const current = scrollLanding(landing.current);
      if (current.kind === "pending" || current.kind === "anchored") {
        const target = element.scrollTop + delta;
        const padded = padForLanding(element, viewportTop, delta);
        putTheBoxAt(element, target);
        landingTop.current = element.scrollTop;
        heldAt.current = element.scrollTop;
        const kind = atLiveEnd(element) ? "anchored" : "settled";
        if (kind !== current.kind || padded !== current.padded) {
          landing.current = replaceScrollLanding(landing.current, { kind, padded });
        }
      } else {
        moveTheBox(element, delta);
        heldAt.current = element.scrollTop;
        observe(element);
      }
      if (!following.current) countUnseen();
    },
    [countUnseen, moveToLiveEnd, observe, takeAsSeen]
  );

  /**
   * Keep the reader's turn where it is across a change of the rows the history draws among the
   * turns (`historyRows`). A box that moved since the hook last read or put the place is left
   * alone: that move is the reader's, and its scroll event reports the place it leaves them at.
   */
  const holdPlace = useCallback((element: HTMLElement) => {
    const place = remembered.current;
    if (place === null || element.scrollTop !== heldAt.current) return;
    const turn = placedTurn(element, place);
    if (turn === undefined) return;
    const top = turn.getBoundingClientRect().top - element.getBoundingClientRect().top;
    moveTheBox(element, top - place.top);
    heldAt.current = element.scrollTop;
  }, []);

  /**
   * Start where this view was left: the reader comes back to the turn they were on, and the
   * turns already in the transcript are the ones they were left with rather than news, so
   * nothing is counted until the session writes more. A turn the session's replay dropped lands
   * at the live end, which is `settleRebuild`'s own answer to a place that is gone.
   */
  const restorePlace = useCallback(
    (element: HTMLElement, place: LivePlace) => {
      following.current = false;
      remember(place);
      takeAsSeen();
      setAtEnd(false);
      setNewCount(0);
      settleRebuild(element);
    },
    [remember, settleRebuild, takeAsSeen]
  );

  // The scroller is a node this hook can be handed more than once: the view renders it inside an
  // `ErrorBoundary`, whose reset replaces it with a fresh one, at `scrollTop` 0 and carrying none
  // of the old one's position. Re-baseline before the effect below reads that 0 as the reader
  // scrolling back: a viewport that was following takes the live end, and one the reader had
  // scrolled back in has their turn put back where they had it.
  useLayoutEffect(() => {
    const element = viewport;
    if (element === null || !inFront.current) {
      return;
    }
    lastScrollTop.current = element.scrollTop;
    const place = remembered.current;
    if (following.current) {
      moveToLiveEnd(element);
    } else if (!restoringDispatch.current) {
      // Otherwise the content effect below waits for the stored read before restoring.
      if (seenIds.current !== null || place === null) {
        settleRebuild(element);
      } else if (!awaitingTurns(element, place)) {
        // A waking view may draw no turns yet. Its replay restores the place once they arrive.
        restorePlace(element, place);
      }
    }
    return () => setScrollFloor(element, 0);
  }, [moveToLiveEnd, restorePlace, setScrollFloor, settleRebuild, viewport]);

  // The turns are not always this hook's to await: assistant-ui applies a rebuilt transcript in a
  // passive effect, one commit after the render that carried the new ids
  // (`useExternalStoreRuntime`), and that commit need not render this hook at all. A rebuild
  // whose turns have not landed yet waits here for them - measured in Chromium, compensating
  // against the DOM still on screen moves the reader by nothing and leaves their place to the
  // browser. The watcher runs only between a rebuild and its turns, never while one streams.
  // A page of history waits for the whole new list, which keeps the turns already on screen.
  useLayoutEffect(() => {
    const element = viewport;
    if (element === null) {
      return;
    }
    const watcher = new MutationObserver(() => {
      const pending = pendingRebuild.current;
      if (
        pending === null ||
        (pending === "history"
          ? !showsIds(element, ids.current)
          : showsIds(element, armedIds.current))
      ) {
        return;
      }
      if (restoringDispatch.current && !showsIds(element, ids.current)) return;
      pendingRebuild.current = null;
      watcher.disconnect();
      if (!inFront.current) return;
      if (following.current) observe(element);
      settleRebuild(element);
    });
    rebuildWatcher.current = watcher;
    return () => {
      watcher.disconnect();
      rebuildWatcher.current = null;
    };
  }, [observe, settleRebuild, viewport]);

  useEffect(() => {
    const element = viewport;
    if (element === null) return;
    const onScroll = () => {
      if (inFront.current) {
        const { kind } = scrollLanding(landing.current);
        if (kind === "pending") return;
        if (kind === "anchored") {
          const top = element.scrollTop;
          if (top === landingTop.current) return;
          // A resize can clamp the box before ResizeObserver runs. Unlike a reader scrolling
          // back, a clamp lowers scrollTop but still leaves the box at its limit.
          if (top < landingTop.current && atLiveEnd(element)) {
            if (pendingRebuild.current === null) settleRebuild(element);
            return;
          }
        }
      }
      observe(element, "scroll");
    };
    element.addEventListener("scroll", onScroll, { passive: true });
    return () => element.removeEventListener("scroll", onScroll);
  }, [observe, settleRebuild, viewport]);

  // Neither a turn's text growing as it streams nor the viewport's own height changing is a render
  // of this hook's: without the observer the newest line settles just below the fold and stays
  // there. The first element child is the content wrapper, whose height is the transcript's.
  // Install before paint so the first observed layout can release a reservation too.
  useLayoutEffect(() => {
    const element = viewport;
    if (element === null) {
      return;
    }
    const sizes = new ResizeObserver(() => {
      // A landing holds the reader's turn: a page whose turns have not landed yet waits for
      // them, and one anchored at the end puts the turn back in the box it has now.
      const { kind } = scrollLanding(landing.current);
      if (inFront.current && kind !== "settled") {
        if (kind === "anchored" && pendingRebuild.current === null) settleRebuild(element);
        return;
      }
      // The resize can arrive before a queued scroll. Read the position before writing it,
      // even when departed: the viewport alone can grow until the reader is at the end.
      if (observe(element, "resize")) {
        moveToLiveEnd(element, true);
      }
    });
    resizeWatcher.current = sizes;
    sizes.observe(element);
    const content = element.firstElementChild;
    if (content !== null) {
      sizes.observe(content);
    }
    return () => {
      sizes.disconnect();
      resizeWatcher.current = null;
    };
  }, [moveToLiveEnd, observe, settleRebuild, viewport]);

  // One effect for all four inputs, for the reason `use-follow-latest.ts:72-79` documents: a
  // send's own callback and the refreshed transcript land in either order across renders, so an
  // effect that reacted to one of them alone would miss the other's arrival. It measures the
  // viewport rather than trusting the last scroll event, because a server push can commit before
  // the browser has dispatched the reader's preceding scroll.
  useLayoutEffect(() => {
    const element = viewport;
    if (element === null) {
      return;
    }
    const ownSend = ownSendCount !== previousSends.current;
    previousSends.current = ownSendCount;
    const rebuilt = replayCount !== previousReplays.current;
    previousReplays.current = replayCount;
    const prepended = historyPages !== previousPages.current;
    previousPages.current = historyPages;
    const rowsChanged = historyRows !== previousRows.current;
    previousRows.current = historyRows;
    const captured = prepended && landing.current.kind === "captured" ? landing.current : null;
    if (captured !== null) landing.current = captured.current;
    const cameToFront = front && !wasFront.current;
    wasFront.current = front;
    if (!front) {
      const current = scrollLanding(landing.current);
      if (current.kind === "pending") {
        landing.current = replaceScrollLanding(landing.current, { ...current, kind: "settled" });
      }
      // A view the reader is not looking at: whatever arrives for it is counted, and nothing
      // of its geometry is read, because the shell is laying it out over the page rather than
      // in it. It keeps its place until the reader comes back to it.
      setScrollFloor(element, 0);
      countUnseen();
      return;
    }
    if (cameToFront && !restoringDispatch.current) {
      // Back in front, in the box it has now: the reader is put on the turn this view holds
      // for them, or at the live end if they were following it.
      const place = remembered.current;
      if (place === null) {
        moveToLiveEnd(element);
      } else {
        restorePlace(element, place);
      }
      return;
    }
    if (ownSend) {
      // A send of the viewer's own takes them back to the live end, wherever they were reading.
      moveToLiveEnd(element);
      return;
    }
    if (captured !== null) {
      // The page the reader asked for keeps the turn they were reading where it was. A view
      // that does not follow reserves no range.
      landing.current = { kind: "pending", padded: captured.current.padded };
      following.current = false;
      setScrollFloor(element, 0);
      remember(captured.place);
      setAtEnd(false);
    }
    const restoring = restoringDispatch.current;
    const place = remembered.current;
    if (
      restoring &&
      storedPending &&
      place?.dispatchTurn !== undefined &&
      !contentIds.includes(place.id) &&
      !contentIds.includes(place.dispatchTurn)
    ) {
      return;
    }
    const { kind: landingKind } = scrollLanding(landing.current);
    const waitingForHistory =
      prepended || landingKind === "pending" || pendingRebuild.current === "history";
    // On a rebuild, restore a departed reader's anchor before checking whether it lands at
    // the end. A following view still needs to detect a departure before making any move.
    // Gap pages have no top-prepend anchor: restore the remembered turn or the live end, and do
    // not mistake a clamp from removing the gap for the reader moving.
    const needsMove =
      !restoring && !waitingForHistory && (!rebuilt || following.current) && observe(element);
    if (restoring || rebuilt || waitingForHistory) {
      if (contentIds.length === 0) {
        // A rebuild carrying no turn at all: the transcript the reader's place was in is gone,
        // and no later commit will draw it, so the view follows the empty conversation rather
        // than waiting for turns that are not coming (`awaitingTurns`).
        moveToLiveEnd(element);
        return;
      }
      // assistant-ui can apply the new turn list after this commit.
      if (showsIds(element, contentIds)) {
        pendingRebuild.current = null;
        rebuildWatcher.current?.disconnect();
        settleRebuild(element);
        return;
      }
      pendingRebuild.current = waitingForHistory ? "history" : "replay";
      if (!waitingForHistory) armedIds.current = renderedIds(element);
      rebuildWatcher.current?.observe(element, { childList: true, subtree: true });
      if (waitingForHistory) return;
    }
    if (restoring) return;
    if (needsMove) {
      moveToLiveEnd(element);
      return;
    }
    if (!following.current) {
      // A row of the history that changed above the reader's turn would have carried it off. A
      // landing or a rebuild still to settle puts the turn back itself.
      if (rowsChanged && landingKind === "settled" && pendingRebuild.current === null) {
        holdPlace(element);
      }
      // Every change of the list, not only a change of its last id: a turn updated under one
      // id counts once, and an id that left the list is simply absent.
      countUnseen();
    }
  }, [
    contentIds,
    countUnseen,
    front,
    historyPages,
    historyRows,
    holdPlace,
    moveToLiveEnd,
    observe,
    ownSendCount,
    remember,
    replayCount,
    restorePlace,
    setScrollFloor,
    settleRebuild,
    storedPending,
    viewport,
  ]);

  return { atEnd, jumpToEnd, keepPlaceForPrepend, newCount };
}

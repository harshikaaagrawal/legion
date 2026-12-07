import { PRESS_LIMIT_MS, RENDER_SOURCE, type RenderTiming } from "./timing-contract";

export interface ElementPaint extends PerformanceEntry {
  readonly element: Element | null;
  readonly identifier: string;
  readonly renderTime: number;
}

export interface Draw {
  readonly at: number;
  readonly context: RenderTiming;
}

export type DrawVisibility = "visible" | "allow-hidden";

const FIRST_SCREEN_ELEMENT_WAIT_MS = 1_000;
export const DRAW_ATTRIBUTES = [
  "aria-hidden",
  "class",
  "data-markdown-pending",
  "elementtiming",
  "hidden",
];
// The live view's targets sit in its front view (`data-front`). No other screen's target reads it,
// so there a change of it only queues a sample like any other change of the page.
const FIRST_SCREEN_ATTRIBUTES = [...DRAW_ATTRIBUTES, "data-front"];

export function visible(element: Element, allowPendingMarkdown = false): boolean {
  const hidden = allowPendingMarkdown
    ? "[hidden], [aria-hidden=true]"
    : "[hidden], [aria-hidden=true], [data-markdown-pending]";
  if (element.closest(hidden) !== null) return false;
  if (element.checkVisibility?.({ opacityProperty: true, visibilityProperty: true }) === false) {
    return false;
  }
  const rect = element.getBoundingClientRect();
  if (
    rect.width <= 0 ||
    rect.height <= 0 ||
    rect.bottom <= 0 ||
    rect.right <= 0 ||
    rect.top >= window.innerHeight ||
    rect.left >= window.innerWidth
  ) {
    return false;
  }
  const scrollport = element.closest(
    "[data-live-thread], [data-inbox-pane-scroller], [data-margin-sheet]"
  );
  if (scrollport === null) return true;
  const clip = scrollport.getBoundingClientRect();
  return rect.bottom > clip.top && rect.top < clip.bottom;
}

export function elementDraw(entry: ElementPaint): Draw {
  return { at: entry.renderTime, context: { render_source: RENDER_SOURCE.element } };
}

// The second sample estimates when the draw appeared. The interval is not a paint bound.
export function boundedDraw(lower: number, at: number): Draw {
  return { at, context: { render_bound_ms: at - lower, render_source: RENDER_SOURCE.frameBound } };
}

function firstVisibleTarget(root: ParentNode, selector: string, allowPendingMarkdown = false) {
  for (const element of root.querySelectorAll(selector)) {
    if (visible(element, allowPendingMarkdown)) return element;
  }
}

function twoFrameBound(since: number) {
  let target: Element | undefined;
  let lower = 0;
  return (element: Element | undefined, at: number, queue: () => void): Draw | undefined => {
    if (element === undefined) {
      target = undefined;
      return;
    }
    if (at <= since) {
      queue();
      return;
    }
    if (element === target) return boundedDraw(lower, at);
    target = element;
    lower = at;
    queue();
  };
}

/** The time left, on the performance clock, until a step that started at `started` reaches
 *  `PRESS_LIMIT_MS`: none once it has. */
export function untilBound(started: number): number {
  return Math.max(0, started + PRESS_LIMIT_MS - performance.now());
}

export class BrowserDraws {
  #observer: PerformanceObserver | undefined;
  readonly #drawings = new Set<(entry: ElementPaint) => void>();

  observe(): void {
    this.#observer = new PerformanceObserver((list) => this.#accept(list.getEntries()));
    this.#observer.observe({ buffered: true, type: "element" });
  }

  #accept(entries: PerformanceEntry[]): void {
    for (const entry of entries as ElementPaint[]) {
      for (const draw of this.#drawings) draw(entry);
    }
  }

  flush(): void {
    if (this.#observer !== undefined) this.#accept(this.#observer.takeRecords());
  }

  isWatching(drawn: (entry: ElementPaint) => void): boolean {
    return this.#drawings.has(drawn);
  }

  /** A mutation or scroll queues a sample, not a timer that polls an unchanged page. */
  watchFrames(
    root: Node,
    drawn: (entry: ElementPaint) => void,
    sample: () => void,
    watchScroll: boolean,
    attributeFilter = DRAW_ATTRIBUTES,
    onMutation?: () => void
  ) {
    let frame = 0;
    let watching = true;
    const queue = () => {
      if (!watching || frame !== 0) return;
      frame = requestAnimationFrame(() => {
        frame = 0;
        this.flush();
        if (watching) sample();
      });
    };
    const observer = new MutationObserver(
      onMutation === undefined
        ? queue
        : () => {
            onMutation();
            queue();
          }
    );
    const pause = () => {
      if (!watching) return;
      watching = false;
      observer.disconnect();
      if (watchScroll) window.removeEventListener("scroll", queue, true);
      if (frame !== 0) cancelAnimationFrame(frame);
    };
    this.#drawings.add(drawn);
    observer.observe(root, {
      attributeFilter,
      attributes: true,
      characterData: true,
      childList: true,
      subtree: true,
    });
    if (watchScroll) window.addEventListener("scroll", queue, { capture: true, passive: true });
    queue();
    return {
      pause,
      queue,
      stop: () => {
        pause();
        return this.#drawings.delete(drawn);
      },
    };
  }

  /** The watch ends when the step that waits for the draw reaches `PRESS_LIMIT_MS` from its start,
   *  `started` (`since` unless given). */
  waitForDraw(
    isCurrent: () => boolean,
    since: number,
    root: ParentNode & Node,
    selector: string,
    done: (draw: Draw) => void,
    {
      started = since,
      stopped,
      watchScroll = false,
    }: { started?: number; stopped: () => void; watchScroll?: boolean }
  ): () => void {
    const finish = (): boolean => {
      if (!watch.stop()) return false;
      clearTimeout(timeout);
      stopped();
      return true;
    };
    const output = (draw: Draw) => {
      if (finish()) done(draw);
    };
    const drawn = (entry: ElementPaint) => {
      const { element, renderTime } = entry;
      if (
        isCurrent() &&
        Number.isFinite(renderTime) &&
        renderTime > since &&
        element?.isConnected &&
        root.contains(element) &&
        element.matches(selector) &&
        visible(element)
      ) {
        output(elementDraw(entry));
      }
    };
    const bound = twoFrameBound(since);
    const sample = () => {
      if (!isCurrent()) {
        finish();
        return;
      }
      const target = firstVisibleTarget(root, selector);
      const draw = bound(target, performance.now(), watch.queue);
      if (draw !== undefined) output(draw);
    };
    const watch = this.watchFrames(root, drawn, sample, watchScroll);
    const timeout = setTimeout(finish, untilBound(started));
    return finish;
  }

  /** A first-screen entry records a past paint, not what is visible at delivery. The mark keeps
   *  the paint of the visit's first eligible element, also when that element is removed and drawn
   *  again before Chromium reports it: a mark of the redraw would overstate the first screen.
   *  `allowPendingMarkdown` counts a Markdown body's raw text, shown while its formatting is owed,
   *  as drawn.
   *  The watch ends `PRESS_LIMIT_MS` after `since`. If no draw was sent by then and the visit is
   *  still current and shown, it gives `overBound`. A frame bound saved before then still waits
   *  for its element paint and is sent as the measured draw. */
  waitForFirstScreen(
    isCurrent: (visibility?: DrawVisibility) => boolean,
    since: number,
    root: ParentNode & Node,
    selector: string,
    done: (draw: Draw) => void,
    {
      allowPendingMarkdown,
      overBound,
      stopped,
    }: { allowPendingMarkdown: boolean; overBound: () => void; stopped: () => void }
  ): () => void {
    let first: { element: Element; identifier: string; eligibleAt: number } | undefined;
    let detachedBy: number | undefined;
    let frameBound: Draw | undefined;
    const finish = (): boolean => {
      if (!watch.stop()) return false;
      document.removeEventListener("visibilitychange", onVisibilityChange);
      clearTimeout(timeout);
      stopped();
      return true;
    };
    const output = (draw: Draw) => {
      if (finish()) done(draw);
    };
    const reportFrameBound = () => {
      if (frameBound !== undefined && isCurrent("allow-hidden")) output(frameBound);
      else finish();
    };
    const reachBound = () => {
      const shown = isCurrent();
      if (finish() && shown) overBound();
    };
    const onVisibilityChange = () => {
      if (document.hidden) reportFrameBound();
    };
    const drawn = (entry: ElementPaint) => {
      const { element, renderTime } = entry;
      const at = performance.now();
      if (!isCurrent() || !Number.isFinite(renderTime) || renderTime <= since || renderTime > at) {
        return;
      }
      if (frameBound !== undefined && at - frameBound.at >= FIRST_SCREEN_ELEMENT_WAIT_MS) {
        reportFrameBound();
        return;
      }
      // Chromium withholds detached nodes. Only the visit's first eligible match can stand in.
      if (element !== null) {
        if (!element.isConnected || !root.contains(element) || !element.matches(selector)) return;
      } else if (
        first === undefined ||
        first.element.isConnected ||
        entry.identifier !== first.identifier ||
        renderTime < first.eligibleAt ||
        (detachedBy !== undefined && renderTime > detachedBy)
      ) {
        return;
      }
      output(elementDraw(entry));
    };
    const rememberFirst = (element: Element | undefined, at: number) => {
      if (first !== undefined || element === undefined) return;
      const identifier = element.getAttribute("elementtiming");
      if (identifier) first = { element, eligibleAt: at, identifier };
    };
    const bound = twoFrameBound(since);
    const sample = () => {
      if (!isCurrent()) {
        finish();
        return;
      }
      const at = performance.now();
      const target = firstVisibleTarget(root, selector, allowPendingMarkdown);
      rememberFirst(target, at);
      if (first !== undefined && !first.element.isConnected) detachedBy ??= at;
      const draw = bound(target, at, watch.queue);
      if (draw === undefined) return;
      frameBound = draw;
      watch.pause();
      clearTimeout(timeout);
      timeout = setTimeout(reportFrameBound, FIRST_SCREEN_ELEMENT_WAIT_MS);
    };
    // A target added after our frame callback may paint before the next one.
    const onMutation = () => {
      if (first !== undefined || !isCurrent()) return;
      const at = performance.now();
      rememberFirst(firstVisibleTarget(root, selector, allowPendingMarkdown), at);
    };
    const watch = this.watchFrames(root, drawn, sample, false, FIRST_SCREEN_ATTRIBUTES, onMutation);
    let timeout = setTimeout(reachBound, untilBound(since));
    document.addEventListener("visibilitychange", onVisibilityChange);
    return finish;
  }
}

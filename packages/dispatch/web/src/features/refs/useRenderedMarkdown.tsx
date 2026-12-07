import type { DOMSerializer, ProseMirrorNode } from "@legion/proof-editor/display";
import {
  type ReactNode,
  type RefObject,
  useContext,
  useLayoutEffect,
  useRef,
  useState,
} from "react";
import { createPortal } from "react-dom";

import type { DisplayTree } from "../../api/types";
import { keepTheReadersPlace } from "../doc/readers-place";
import {
  type AskBlockHost,
  applyAskBlockShell,
  askShellSlots,
  TYPED_BLOCK_TYPE_ATTRIBUTE,
} from "../doc/typed-block-drawing";
import { drawCodeHighlights } from "./code-highlighting";
import { registerBodyReferences } from "./copy-references";
import { collectPictureAnchors, DispatchPicture, type PictureAnchor } from "./DispatchPicture";
import { TextAskCard } from "./markdown-cards";
import {
  type MarkdownEngine,
  type MarkdownRendering,
  type RawHtml,
  renderWithEngine,
  type SoftBreaks,
} from "./markdown-engine";
import {
  drawMermaidDiagrams,
  endsInOpenMermaidFence,
  lastMermaidCodeBlock,
} from "./mermaid-diagrams";
import {
  collectReferenceAnchors,
  linkifyDispatchRefs,
  type ReferenceAnchor,
  type ReferenceLinking,
  RefLink,
} from "./RefLink";
import {
  type PaintOutlet,
  type PaintOutlets,
  reconcileMarkdown,
  type SliceYield,
} from "./reconcile-markdown";
import { hostLinksReferences, type ReferenceHost, useReferenceHost } from "./reference-host";
import { buildDispatchReference } from "./routes";

/** The anchor list of a body with no references: one shared value, so re-rendering such a body
 *  leaves the state untouched instead of committing a fresh empty array each time. */
const NO_ANCHORS: readonly ReferenceAnchor[] = [];
/** The same, for a body with no Dispatch pictures. */
const NO_PICTURES: readonly PictureAnchor[] = [];
/** The same, for a body with no decision card to mount. */
const NO_ASK_HOSTS: readonly AskBlockHost[] = [];

/**
 * A host for each `ask` shell `paint` drew under `element` (`renderAskBlockShell`), paired in
 * document order with the parsed document's `ask` nodes. A surface that drew no shell for them
 * (`MarkdownPreview` paints one line of inline content) gets none: the shells must match the
 * nodes one for one, every one with its three slots (`askShellSlots`), or no card is mounted and
 * nothing is written. Once every shell has paired, it writes each through `applyAskBlockShell`,
 * and only there, because a card is mounted into it.
 */
function collectAskHosts(element: HTMLElement, parsed: ProseMirrorNode): readonly AskBlockHost[] {
  const shells = element.querySelectorAll<HTMLElement>(
    `section[${TYPED_BLOCK_TYPE_ATTRIBUTE}="ask"]`
  );
  if (shells.length === 0) {
    return NO_ASK_HOSTS;
  }
  const nodes: ProseMirrorNode[] = [];
  parsed.descendants((node) => {
    if (node.type.name === "ask") {
      nodes.push(node);
    }
    return !node.isTextblock;
  });
  if (nodes.length !== shells.length) {
    return NO_ASK_HOSTS;
  }
  const paired: {
    readonly content: HTMLElement;
    readonly host: AskBlockHost;
    readonly shell: HTMLElement;
  }[] = [];
  for (const [index, node] of nodes.entries()) {
    const slots = askShellSlots(shells[index]);
    if (slots === undefined) {
      return NO_ASK_HOSTS;
    }
    const { content, footer, header } = slots;
    paired.push({ content, host: { footer, header, key: index, node }, shell: shells[index] });
  }
  for (const { content, host, shell } of paired) {
    applyAskBlockShell(shell, content, host.node);
  }
  return paired.map(({ host }) => host);
}

/** How a surface fills its element from the parsed document: `MarkdownBody` serializes the whole
 *  tree, `MarkdownPreview` one line of inline content. The serializer is the engine's: the
 *  schema's own, except that it writes a Dispatch picture as the placeholder a `DispatchPicture`
 *  portals into (`markdown-engine.ts`). */
export type PaintMarkdown = (
  element: HTMLElement,
  parsed: ProseMirrorNode,
  serializer: DOMSerializer
) => void;

export interface RenderedMarkdown {
  /** The element holds literal source because the engine was unavailable, the engine refused
   *  the source, or the final retained paint failed during reconciliation. */
  isFallback: boolean;
  /** The parse worker still owes this body's formatting (`markdown-engine.ts`). The element
   *  holds the body's own text, or the paint it had before the source changed: readable and
   *  selectable, under nothing, either way. */
  isPending: boolean;
  /** A `RefLink` portal into every reference anchor of the element, a `DispatchPicture` portal
   *  into every Dispatch picture's placeholder, and the provided decision card (`TextAskCard`)
   *  for every `ask` shell, which portals into the shell's slots itself; rendered inside it. */
  portals: ReactNode;
}

/** A surface's last pass over its rendered element, after the link pass has found each
 *  reference anchor and readied it for its portal (`collectReferenceAnchors`): it may style the
 *  element or add to it, and it leaves every anchor where the link pass put it. */
export type DecorateMarkdown = (element: HTMLElement) => void;

/** Replaces a live body in slices, restoring the previous body if interrupted during attachment. */
export type PaintMarkdownInSlices = (
  element: HTMLElement,
  parsed: ProseMirrorNode,
  engine: MarkdownEngine
) => Generator<SliceYield>;

/** Builds a detached body in slices without touching the live element. */
type BuildMarkdownInSlices = (
  parsed: ProseMirrorNode,
  engine: MarkdownEngine
) => Generator<undefined, HTMLElement>;

/** How long one slice of off-page work may hold the page's thread before it hands it back. */
const SLICE_MS = 50;

/**
 * How many nodes of the built body one task puts into the page. What an engine spends on a batch
 * is the style and layout of what has just arrived, in the rendering update after that task, so
 * the batch is what one such pass costs. Measured on this pod against the dashboard's own
 * stylesheet, an 8,000-item list: put in with one `replaceChildren` the
 * thread runs no task for 918-971 ms in WebKit, 211 ms in Chromium and 173 ms in Firefox; put in
 * 500 nodes at a time, 72 ms, 124 ms and 39 ms, because each engine then lays out only the items
 * of the batch. WebKit is why the batch exists at all: it spends ~700 ms on a pass over 16,000
 * freshly attached nodes whether their boxes are laid out or skipped, so nothing but splitting
 * the attach brings it under the second a reader may wait.
 *
 * `replaceBlockInSlices` and the reconciler's `attach` use this threshold for new nodes.
 * The reconciler moves a kept subtree whole, even if it exceeds the threshold.
 * `paintsAcrossTasks` uses the same threshold to decide which bodies need slices.
 */
export const ATTACH_BATCH = 500;

/** How many nodes `node` holds, itself included, counted no further than `limit`: a document
 *  bigger than a batch answers `limit` or a little more. Like `nodeCount` in the reconciler, this
 *  stops as soon as it knows the tree needs more than one batch. */
function nodesInDocument(node: ProseMirrorNode, limit: number): number {
  let count = 1;
  for (let child = 0; child < node.childCount && count < limit; child += 1) {
    count += nodesInDocument(node.child(child), limit - count);
  }
  return count;
}

/**
 * Whether the paint of `parsed` is worth building and attaching across tasks rather than in one.
 *
 * This is not the parse worker's rule (`parsesInTheWorker` in `markdown-engine.ts`), and it is
 * read of the document rather than of the source for the reason that rule cannot answer it: a
 * stored text is drawn from the tree the server read it into and is parsed nowhere, in the
 * worker or on the page, whatever its length, so a body of 32,000 characters reaches this
 * callback with nothing having gone to the worker at all. Source length no longer tracks what a
 * paint weighs in either direction: 30,000 characters of one paragraph are two nodes in the
 * page, and 2,100 characters of a list are more than a thousand.
 *
 * What a paint costs is the nodes it attaches, and the style and layout the engine pays for them
 * afterwards, a batch at a time (`ATTACH_BATCH`). So the decision counts the document's own
 * nodes, which is the only measure of that this callback holds, and counts no further than one
 * batch: a document that fits in a batch reaches the page in a single task whether it is sliced
 * or not, and slicing it would only mark it pending and keep a reader's place across a paint
 * that never grows the page under them. Each node of the document draws at least one node in
 * the page, so the count is a floor under what the attach will put there.
 */
function paintsAcrossTasks(parsed: ProseMirrorNode): boolean {
  return nodesInDocument(parsed, ATTACH_BATCH + 1) > ATTACH_BATCH;
}

/** Spend one task's work budget, stopping sooner after a batch the browser must lay out. */
function paintSlice(
  slices: Generator<SliceYield>,
  afterPageBatch: () => void,
  cancelled?: () => boolean
): boolean {
  const until = performance.now() + SLICE_MS;
  do {
    const piece = slices.next();
    if (piece.done || cancelled?.()) return true;
    if (piece.value === "page") {
      afterPageBatch();
      break;
    }
  } while (performance.now() < until);
  return false;
}

/** Run a replacing paint, starting in this task. Call `onComplete` when the generator finishes.
 *  Cancellation drops the timer and closes the generator, which rolls back unfinished attachment. */
function paintAcrossTasks(
  slices: Generator<SliceYield>,
  afterPageBatch: () => void,
  onComplete: () => void
): () => void {
  let timer: number | undefined;
  const nextSlice = (): void => {
    if (paintSlice(slices, afterPageBatch)) {
      onComplete();
      return;
    }
    timer = window.setTimeout(nextSlice, 0);
  };
  nextSlice();
  return () => {
    window.clearTimeout(timer);
    slices.return(undefined);
  };
}

/** What a surface tells `useRenderedMarkdown` beyond its element, source and paint.
 *  A detached builder opts into preserving nodes. Without either callback, painting takes one task. */
export type RenderedMarkdownOptions = {
  /** The shape each Dispatch picture's `DispatchPicture` takes: `block` (the default) at the
   *  column's width, `inline` as a thumbnail beside its caption. */
  pictures?: "block" | "inline";
  /** The surface's last pass over its rendered element (`DecorateMarkdown`); none by default. */
  decorate?: DecorateMarkdown;
  /** Called after each render lands; none by default. */
  onRendered?: () => void;
  /** The soft-break parse policy (`SoftBreaks`): `space`, the default, or `line`. */
  softBreaks?: SoftBreaks;
  /** The raw-HTML parse policy (`RawHtml`): `refuse`, the default, which keeps an HTML comment
   *  as the characters its author wrote, or `text`, which every body renderer passes - an HTML
   *  comment draws as nothing. Any other raw HTML reads as its literal characters either way,
   *  and neither policy sends a body to the literal-text fallback. */
  rawHtml?: RawHtml;
  /** What the link pass may link in the painted text (`ReferenceLinking`): what the surface's
   *  own reading of its source cites and what is known about it (`useTextReferences`). */
  references: ReferenceLinking;
} & (
  | { readonly paintInSlices?: PaintMarkdownInSlices; readonly buildInSlices?: never }
  | { readonly paintInSlices?: never; readonly buildInSlices: BuildMarkdownInSlices }
);

/** Every anchor a paint leaves for a portal: the reference anchors the link pass found, and each
 *  Dispatch picture's placeholder after `decorate` has run. */
interface PortalAnchors {
  readonly pictures: readonly PictureAnchor[];
  readonly references: readonly ReferenceAnchor[];
}

/**
 * Every link of a painted body as inert, link-styled text, for a host that is already one
 * control - a link (a reply quote, an unfurl card, a hover card, a Broadcasts row), a search
 * option or a margin card's toggle. A link inside one is a link in a link: a click on it would
 * follow the inner link and the outer control at once, and it would be a second tab stop inside
 * a tooltip. The words, their formatting and a reference's `data-dispatch-ref` (its hover card)
 * stay; the host is the one thing a click or a key press follows. The anchors follow their words
 * into the spans that replaced them, so each reference's portal still mounts where its words are.
 * A person's reference is a span already (`collectReferenceAnchors`), no link to make inert.
 */
function inertLinks(
  root: HTMLElement,
  found: readonly ReferenceAnchor[]
): readonly ReferenceAnchor[] {
  const replaced = new Map<HTMLElement, HTMLElement>();
  for (const link of root.querySelectorAll("a")) {
    const span = document.createElement("span");
    for (const { name, value } of link.attributes) {
      if (name !== "href" && name !== "rel" && name !== "target") {
        span.setAttribute(name, value);
      }
    }
    span.setAttribute("data-markdown-link", "");
    span.append(...link.childNodes);
    link.replaceWith(span);
    replaced.set(link, span);
  }
  return found.map((reference) => {
    if (!(reference.anchor instanceof HTMLAnchorElement)) {
      return reference;
    }
    const span = replaced.get(reference.anchor);
    if (span === undefined) {
      throw new Error("A reference anchor is not a link of the body it was found in.");
    }
    return {
      ...reference,
      anchor: span,
      host: reference.host === reference.anchor ? span : reference.host,
    };
  });
}

/** Runs the link pass, the host's own pass over what it linked, `decorate` and the picture pass
 *  over a freshly painted element, in that order, and answers what the portals mount into. */
function portalAnchors(
  element: HTMLElement,
  decorate: DecorateMarkdown | undefined,
  references: ReferenceLinking,
  host: ReferenceHost
): PortalAnchors {
  linkifyDispatchRefs(element, references);
  const found = collectReferenceAnchors(element);
  const live = hostLinksReferences(host) ? found : inertLinks(element, found);
  decorate?.(element);
  const placeholders = collectPictureAnchors(element);
  return {
    pictures: placeholders.length === 0 ? NO_PICTURES : placeholders,
    references: live.length === 0 ? NO_ANCHORS : live,
  };
}

interface PreparedPaint extends PortalAnchors {
  readonly asks: readonly AskBlockHost[];
}

/** Describe the Markdown portal outlets, whose mounted children are not part of the paint. */
function paintOutlets({
  references,
  pictures,
  asks,
}: PreparedPaint): Map<HTMLElement, PaintOutlet> {
  const outlets = new Map<HTMLElement, PaintOutlet>();
  for (const { anchor, host, route, text, marked, reads, address } of references) {
    outlets.set(anchor, {
      opaque: anchor === host,
      reference: {
        address: buildDispatchReference(route),
        words: JSON.stringify([text, marked, reads, address]),
      },
    });
    if (anchor !== host) outlets.set(host, { opaque: true });
  }
  for (const { anchor } of pictures) outlets.set(anchor, { opaque: true });
  for (const { header, footer } of asks) {
    outlets.set(header, { opaque: true });
    outlets.set(footer, { opaque: true });
  }
  return outlets;
}

const portalKeys = new WeakMap<HTMLElement, number>();
let nextPortalKey = 0;

/** A retained outlet keeps its React component even if a new sibling changes its ordinal. */
function portalKey(element: HTMLElement): number {
  let key = portalKeys.get(element);
  if (key === undefined) {
    key = nextPortalKey++;
    portalKeys.set(element, key);
  }
  return key;
}

interface BoundPaint {
  readonly paint: PreparedPaint;
  readonly outlets: PaintOutlets;
}

function bindPaint(
  paint: PreparedPaint,
  outlets: Map<HTMLElement, PaintOutlet>,
  kept: ReadonlyMap<HTMLElement, HTMLElement>
): BoundPaint {
  if (kept.size === 0) return { paint, outlets };
  const bound = (built: HTMLElement): HTMLElement => kept.get(built) ?? built;
  const liveOutlets = new Map<HTMLElement, PaintOutlet>();
  for (const [built, outlet] of outlets) liveOutlets.set(bound(built), outlet);
  return {
    outlets: liveOutlets,
    paint: {
      references:
        paint.references.length === 0
          ? NO_ANCHORS
          : paint.references.map((entry) => ({
              ...entry,
              anchor: bound(entry.anchor),
              host: bound(entry.host),
            })),
      pictures:
        paint.pictures.length === 0
          ? NO_PICTURES
          : paint.pictures.map((entry) => ({ ...entry, anchor: bound(entry.anchor) })),
      asks:
        paint.asks.length === 0
          ? NO_ASK_HOSTS
          : paint.asks.map((entry) => ({
              ...entry,
              header: bound(entry.header),
              footer: bound(entry.footer),
            })),
    },
  };
}

/** Told of an element the parse worker has just formatted. */
type LatePaintListener = (element: HTMLElement) => void;

const latePaintListeners = new Set<LatePaintListener>();

/**
 * Calls `listener` with each element a body the reader was shown as pending has just been painted
 * formatted into, in the task that painted it, before the browser paints. `use-follow-latest.ts`
 * listens: the newest turn, formatting after Jump to latest placed the reader at it, is placed
 * again. Answers the unsubscribe.
 */
export function onMarkdownLatePaint(listener: LatePaintListener): () => void {
  latePaintListeners.add(listener);
  return () => {
    latePaintListeners.delete(listener);
  };
}

interface PreservingPaintJob {
  readonly slices: Generator<SliceYield>;
  readonly inSlices: boolean;
  readonly afterPageBatch: () => void;
  readonly abandon: (failed: boolean) => void;
}

/** One runner per retained element. The same timer slot advances a paint and hands off to the
 *  latest ready frame, which can still be superseded before that task starts. */
class PreservingPaintRunner {
  private job: PreservingPaintJob | undefined;
  private timer: number | undefined;
  private latest: (() => void) | undefined;
  private stepping = false;

  constructor(readonly element: HTMLElement) {}

  get busy(): boolean {
    return this.job !== undefined || this.latest !== undefined;
  }

  accept(ready: () => void): void {
    if (this.busy) this.latest = ready;
    else ready();
  }

  start(job: PreservingPaintJob): void {
    this.job = job;
    this.advance();
  }

  cancel(): void {
    window.clearTimeout(this.timer);
    this.timer = undefined;
    this.latest = undefined;
    const job = this.job;
    this.job = undefined;
    // A paint hook may synchronously unmount the body. Close the generator once next() returns.
    if (job !== undefined && !this.stepping) this.close(job, false);
  }

  private close(job: PreservingPaintJob, failed: boolean): void {
    try {
      job.slices.return(undefined);
    } finally {
      job.abandon(failed);
    }
  }

  private readonly cancelled = (): boolean => this.job === undefined;

  private readonly advance = (): void => {
    this.timer = undefined;
    const job = this.job;
    if (job === undefined) {
      const ready = this.latest;
      this.latest = undefined;
      ready?.();
      return;
    }

    let done: boolean;
    this.stepping = true;
    try {
      if (job.inSlices) {
        done = paintSlice(job.slices, job.afterPageBatch, this.cancelled);
      } else {
        while (!job.slices.next().done && !this.cancelled()) {
          // A same-source repaint or small document has no page batch limit.
        }
        done = true;
      }
    } catch (error) {
      this.job = undefined;
      try {
        this.close(job, true);
      } catch {
        // Cleanup must not replace the error that stopped the paint.
      }
      if (this.latest !== undefined) this.timer = window.setTimeout(this.advance, 0);
      throw error;
    } finally {
      this.stepping = false;
    }
    if (this.job === undefined) {
      this.close(job, false);
      return;
    }
    if (done) this.job = undefined;
    if (this.busy) this.timer = window.setTimeout(this.advance, 0);
  };
}

/**
 * What every Markdown-bearing element does once mounted, in the layout phase of the commit
 * (`renderWithEngine`, which says why that phase): `tree`, the reading Go made of a stored
 * text, is drawn and handed to `paint`; a text Dispatch does not store, which carries no tree,
 * has `markdown` parsed here instead and handed to `paint` the same way; and without an engine,
 * a tree the schema refuses or a parse the engine refuses, `markdown` is written into the
 * element as literal text with `isFallback` set. A dispatch:// reference stays literal text to
 * Markdown (it isn't a scheme GFM autolinks), so bare refs then get wrapped into real links; a
 * Dispatch dashboard URL, at any of its origins, is already a real link by then (GFM autolinked
 * it, or the author wrote it as Markdown link syntax). Either way, every reference anchor gets its
 * href rewritten to the SPA route and its text handed to a portal-mounted `RefLink` for the
 * resolved title.
 * `decorate` runs last, on the fallback text as on a painted element, so a plain lead it
 * prepends is never read as a reference; it leaves every anchor where the link pass put it. Each
 * Dispatch picture's placeholder is found after it, wherever the paint left one, and gets a
 * portal-mounted `DispatchPicture` in the shape `pictures` names. Where the app provides a
 * decision card (`TextAskCard`), each `ask` shell a parsed `paint` drew gets one, mounted in the
 * same commit (`collectAskHosts`); the card is a dependency, so a new provider value renders
 * again. On a painted body, each fenced `mermaid` block then draws as its diagram
 * (`drawMermaidDiagrams`, which draws a source it has not drawn before late, once its worker
 * answers; the paint that replaces it, and the unmount, cancel that). It runs after every other
 * pass, so a `dispatch://` in a diagram's label is never wrapped as a link or collected as a
 * reference.
 * `onRendered` fires after each render lands; the newest callback is the one called, and a new
 * callback alone re-renders nothing. `paint` and `decorate` are dependencies: a caller passes a
 * module-level function or memoises one on what it reads. The options object itself is not one,
 * so a caller builds it inline on every render.
 *
 * A body with no tree of its own and longer than `markdownWorkerThreshold` is parsed off the
 * page's own thread (`markdown-engine.ts`), so it lands a frame or more after the commit that
 * rendered it. A stored text does not wait for a parse: its tree is drawn in that commit or in
 * slices if it is large. Until a parse lands, `isPending` is set and the element holds the body's
 * own literal text - selectable, under nothing - unless it already holds a paint of an earlier
 * source, which it keeps instead, so a streaming turn never flips back to its source between
 * frames. Every paint, the pending one included, recomputes the ask hosts, the reference anchors
 * and the picture anchors in the same callback, so no portal is left pointing into a page that
 * has been replaced; a kept paint replaces nothing and keeps the portals it has. `onRendered`
 * fires on the paint that formats the body, never on the pending one.
 *
 * The wait for an answer belongs to this element, not to the render of one frame. A turn
 * streaming into the live view renders up to ten frames a second (`AgentThread.tsx`), and every
 * frame cancels the frame before it, so an element that took only the answer to the frame it is
 * on would be shown nothing at all for as long as the stream ran: each parse ends after the next
 * frame has replaced it. The frame the worker is holding is painted here when it lands instead
 * (`markdown-engine.ts`, `keepAPostedParse`), and the element is left marked pending, since the
 * newest frame is still owed. So a reader watches a long turn grow, one parse behind the stream.
 * Answers for a root that has gone are dropped, as are answers for frames older than the newest
 * accepted answer. An accepted answer can still be waiting for a preserving paint to finish.
 *
 * A body that formats after its commit must not move the reader, and nothing else measures a
 * second time: `ViewportAnchor` measures once per commit and `use-follow-latest.ts` places the
 * reader once. So the late paint keeps the reader's place itself, for as long as it is landing
 * - the page's own keeper and no copy of it (`features/doc/readers-place.ts`'s
 * `keepTheReadersPlace`), so a body formatting in the Inbox's reading column holds the reader
 * by scrolling that column rather than the page it does not move. It answers every batch where
 * the batch is seen and holds to wherever the reader has scrolled to meanwhile, and tells
 * `use-follow-latest.ts` about itself (`onMarkdownLatePaint`), which places the reader again
 * where Jump to latest had placed them at the turn that just formatted.
 *
 * A body of more nodes than one task puts into the page (`paintsAcrossTasks`) is sliced if the
 * surface gave a `paintInSlices` or `buildInSlices` callback. It is built a piece at a time and
 * put into the page a batch at a time. Each task does at most `SLICE_MS` of off-page work and
 * ends on a batch that reached the page (`SliceYield`). This splits both the work of building the
 * 16,000 elements of an 8,000-item list and the browser's layout work. The body fills over
 * those tasks, replacing the literal source after a worker parse or starting from nothing for
 * a stored body. It stays pending until the last piece, even for a stored body or a cached
 * parse on mount that did not wait for the worker. The new portals, diagrams and `onRendered`
 * wait for the complete paint. A newer ready answer cancels an unfinished replacement, restoring
 * the prior body before starting the next paint. A preserving paint keeps unchanged nodes and portal
 * children in place, and finishes before the newest ready answer is allowed to paint.
 * If reconciliation fails, the body shows the failed frame's source as text with its references
 * linked. It stays pending if a newer frame is owed; otherwise the source is the final fallback.
 * A frame whose answer is still owed leaves either paint running. Repainting the same source
 * normally takes one task, but still waits its turn if a preserving paint is running.
 */
export function useRenderedMarkdown(
  root: RefObject<HTMLElement | null>,
  markdown: string,
  tree: DisplayTree | undefined,
  paint: PaintMarkdown,
  {
    pictures = "block",
    decorate,
    onRendered,
    paintInSlices,
    buildInSlices,
    rawHtml = "refuse",
    references,
    softBreaks = "space",
  }: RenderedMarkdownOptions
): RenderedMarkdown {
  const preserving = buildInSlices !== undefined;
  const onRenderedRef = useRef(onRendered);
  onRenderedRef.current = onRendered;
  const Card = useContext(TextAskCard);
  const host = useReferenceHost();
  const [referenceAnchors, setReferenceAnchors] = useState<readonly ReferenceAnchor[]>(NO_ANCHORS);
  const [pictureAnchors, setPictureAnchors] = useState<readonly PictureAnchor[]>(NO_PICTURES);
  const [askHosts, setAskHosts] = useState<readonly AskBlockHost[]>(NO_ASK_HOSTS);
  const [isFallback, setIsFallback] = useState(false);
  const [isPending, setIsPending] = useState(false);
  /** The last complete formatted source in the element. */
  const painted = useRef<string | undefined>(undefined);
  const blockPaint = useRef<
    | {
        readonly element: HTMLElement;
        readonly fromMarkdown: boolean;
        readonly large: boolean;
        readonly outlets: PaintOutlets;
      }
    | undefined
  >(undefined);
  /** Whether the reader has been shown a pending element, so the paint that formats it replaces
   *  something they are already reading. */
  const wasPending = useRef(false);

  /** An older worker answer may reach the page while a newer one is owed, but never after an
   *  answer for a later render was accepted. */
  const renders = useRef(0);
  const readyRender = useRef(0);
  const replacingPaint = useRef<(() => void) | undefined>(undefined);
  /** A running preserving paint and the latest ready answer, if one arrived while it ran. */
  const preservingPaint = useRef<PreservingPaintRunner | undefined>(undefined);
  const drawing = useRef<(() => void) | undefined>(undefined);

  useLayoutEffect(
    () => () => {
      replacingPaint.current?.();
      const active = preservingPaint.current;
      preservingPaint.current = undefined;
      active?.cancel();
      drawing.current?.();
    },
    []
  );

  // A ref can point to a different element even when none of the paint dependencies changed.
  useLayoutEffect(() => {
    const runner = preservingPaint.current;
    if (runner !== undefined && (runner.element !== root.current || buildInSlices === undefined)) {
      preservingPaint.current = undefined;
      runner.cancel();
    }
  });

  useLayoutEffect(() => {
    const mounted = root.current;
    if (mounted === null) {
      throw new Error("The Markdown element is unavailable.");
    }
    const element = mounted;
    const retained =
      buildInSlices === undefined
        ? undefined
        : {
            build: buildInSlices,
            runner: preservingPaint.current ?? new PreservingPaintRunner(element),
          };
    const runner = retained?.runner;
    preservingPaint.current = runner;
    setIsFallback(false);
    renders.current += 1;
    const render = renders.current;
    /** Whether a frame newer than this render's source is still owed, which is what leaves the
     *  element marked pending through a paint of an older one. */
    const owed = (): boolean => render !== renders.current;

    function setAnchors(anchors: PortalAnchors): void {
      setReferenceAnchors(anchors.references);
      setPictureAnchors(anchors.pictures);
    }

    function showSource(): void {
      element.replaceChildren(document.createTextNode(markdown));
      setAskHosts(NO_ASK_HOSTS);
      setAnchors(portalAnchors(element, decorate, references, host));
    }

    function applyPaint({ engine, openMermaidFence, parsed }: MarkdownRendering): void {
      drawing.current?.();
      drawing.current = undefined;
      const replacesPending = wasPending.current;
      if (runner === undefined) wasPending.current = owed();
      const first = painted.current !== markdown;
      let releaseTheirPlace: (() => void) | undefined;
      const releasePlace = (): void => {
        const release = releaseTheirPlace;
        releaseTheirPlace = undefined;
        release?.();
      };
      const settlePending = (): boolean => {
        if (releaseTheirPlace !== undefined) {
          // The keeper's mutation callback must see the last batch before we disconnect it.
          queueMicrotask(releasePlace);
        }
        const pending = owed();
        if (runner !== undefined) wasPending.current = pending;
        setIsPending(pending);
        return pending;
      };
      const notifyRendered = (): void => {
        if (replacesPending) {
          for (const listener of [...latePaintListeners]) {
            if (runner !== undefined && preservingPaint.current !== runner) return;
            listener(element);
          }
        }
        if (runner === undefined || preservingPaint.current === runner) onRenderedRef.current?.();
      };
      if (engine === undefined || parsed === undefined) {
        painted.current = undefined;
        blockPaint.current = undefined;
        setIsFallback(true);
        settlePending();
        showSource();
        notifyRendered();
        return;
      }
      setIsFallback(false);
      const askDocument = Card === undefined ? undefined : parsed;
      const finish = (prepared?: PreparedPaint, openFence = openMermaidFence): void => {
        settlePending();
        setAskHosts(
          prepared?.asks ??
            (askDocument === undefined ? NO_ASK_HOSTS : collectAskHosts(element, askDocument))
        );
        setAnchors(prepared ?? portalAnchors(element, decorate, references, host));
        const stopHighlighting = drawCodeHighlights(element);
        const stopDiagrams = drawMermaidDiagrams(
          element,
          parsed,
          markdown,
          (source) => engine.parse(source, softBreaks, rawHtml),
          openFence
        );
        drawing.current = () => {
          stopHighlighting();
          stopDiagrams();
        };
        notifyRendered();
      };
      const layoutBatch = (): void => {
        // Pay layout for this batch, not for all batches on the next geometry read.
        element.getBoundingClientRect();
      };
      if (retained === undefined) {
        blockPaint.current = undefined;
        const replaceInSlices =
          first && paintInSlices !== undefined && paintsAcrossTasks(parsed)
            ? paintInSlices
            : undefined;
        if (replacesPending || replaceInSlices !== undefined) {
          releaseTheirPlace = keepTheReadersPlace(element);
        }
        if (replaceInSlices === undefined) {
          paint(element, parsed, engine.serializer);
          painted.current = markdown;
          finish();
          return;
        }
        setIsPending(true);
        let running = true;
        const stop = paintAcrossTasks(replaceInSlices(element, parsed, engine), layoutBatch, () => {
          running = false;
          replacingPaint.current = undefined;
          painted.current = markdown;
          finish();
        });
        // The first slice runs immediately and can be the last one.
        if (running) {
          replacingPaint.current = () => {
            stop();
            releasePlace();
          };
        }
        return;
      }

      const previous = blockPaint.current?.element === element ? blockPaint.current : undefined;
      const large = paintsAcrossTasks(parsed);
      const inSlices = (previous === undefined || first) && (large || previous?.large === true);
      let reconciling = false;
      const fromMarkdown = tree === undefined;
      const slices = (function* (): Generator<SliceYield> {
        // A sliced paint, including one from the parse cache, can land after its own commit.
        if (replacesPending || inSlices) {
          releaseTheirPlace = keepTheReadersPlace(element);
        }
        const openFence =
          openMermaidFence ??
          endsInOpenMermaidFence(parsed, markdown, (source) =>
            engine.parse(source, softBreaks, rawHtml)
          );
        const draft = inSlices
          ? yield* retained.build(parsed, engine)
          : document.createElement("div");
        if (!inSlices) paint(draft, parsed, engine.serializer);
        // Run the link pass on fresh nodes so it cannot empty a retained portal's host.
        const prepared = {
          asks: askDocument === undefined ? NO_ASK_HOSTS : collectAskHosts(draft, askDocument),
          ...portalAnchors(draft, decorate, references, host),
        };
        const outlets = paintOutlets(prepared);
        yield;
        reconciling = true;
        const kept = yield* reconcileMarkdown(
          element,
          draft,
          previous?.outlets,
          outlets,
          openFence ? lastMermaidCodeBlock(draft) : undefined,
          inSlices ? ATTACH_BATCH : Infinity,
          fromMarkdown && previous?.fromMarkdown === true
        );
        const { outlets: liveOutlets, paint: bound } = bindPaint(prepared, outlets, kept);
        blockPaint.current = { element, fromMarkdown, large, outlets: liveOutlets };
        painted.current = markdown;
        reconciling = false;
        finish(bound, openFence);
      })();
      const abandon = (failed: boolean): void => {
        try {
          releasePlace();
        } finally {
          if (failed && preservingPaint.current === runner) {
            const pending = settlePending();
            if (reconciling) {
              // There is no rollback for a preserving paint. Detach the partial body whole so
              // React can unmount its portals, and do not borrow it for the next reconciliation.
              blockPaint.current = undefined;
              painted.current = undefined;
              setIsFallback(!pending);
              showSource();
            }
          }
        }
      };
      if (inSlices) setIsPending(true);
      retained.runner.start({ slices, inSlices, afterPageBatch: layoutBatch, abandon });
    }

    const cancelRender = renderWithEngine(
      markdown,
      tree,
      softBreaks,
      rawHtml,
      (answer) => {
        if (
          root.current !== element ||
          (runner !== undefined && preservingPaint.current !== runner) ||
          render < readyRender.current
        ) {
          return;
        }
        if (answer.pending) {
          setIsPending(true);
          wasPending.current = true;
          const hasPaint =
            painted.current !== undefined &&
            (runner === undefined || blockPaint.current?.element === element);
          if (hasPaint || replacingPaint.current !== undefined || runner?.busy === true) {
            // Do not put literal text beside the formatted batches already reaching the page.
            return;
          }
          showSource();
          return;
        }
        readyRender.current = render;
        replacingPaint.current?.();
        replacingPaint.current = undefined;
        if (runner === undefined) applyPaint(answer);
        else runner.accept(() => applyPaint(answer));
      },
      // The frame the worker is holding is the newest parse a streaming turn can be shown
      // before it pauses, so this element is still given that answer after it has asked for a
      // newer frame (`markdown-engine.ts`).
      { keepAPostedParse: true }
    );
    return cancelRender;
  }, [
    Card,
    buildInSlices,
    decorate,
    host,
    markdown,
    paint,
    paintInSlices,
    rawHtml,
    references,
    root,
    softBreaks,
    tree,
  ]);

  // Every reference the element draws, each with the element that is it, goes to the page's one
  // copy handler while the element is on the page, which reads them with those of every other
  // element a selection crosses (`copy-references.ts`): so a copy keeps each reference's address
  // on every surface of the renderer, a body and a preview alike. An element that drew none has
  // nothing for a copy to write.
  useLayoutEffect(() => {
    const element = root.current;
    if (element === null || referenceAnchors.length === 0) {
      return;
    }
    return registerBodyReferences(element, referenceAnchors);
  }, [referenceAnchors, root]);

  return {
    isFallback,
    isPending,
    portals: [
      ...referenceAnchors.map(
        ({ address, anchor, host, key, marked, reads, route, text, wordsKept }) =>
          createPortal(
            <RefLink
              address={address}
              anchor={anchor}
              marked={marked}
              reads={reads}
              route={route}
              text={text}
              wordsKept={wordsKept}
            />,
            host,
            preserving ? `ref-${portalKey(host)}` : key
          )
      ),
      ...pictureAnchors.map(({ anchor, caption, key, route }) =>
        createPortal(
          <DispatchPicture caption={caption} route={route} variant={pictures} />,
          anchor,
          preserving ? `picture-${portalKey(anchor)}` : key
        )
      ),
      ...(Card === undefined
        ? []
        : askHosts.map((host) => (
            <Card host={host} key={`ask-${preserving ? portalKey(host.header) : host.key}`} />
          ))),
    ],
  };
}

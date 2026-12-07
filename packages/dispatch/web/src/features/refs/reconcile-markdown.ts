import { BLOCK_ID_ATTRIBUTE } from "../doc/block-id";
import { TYPED_BLOCK_TYPE_ATTRIBUTE } from "../doc/typed-block-drawing";
import { drawnSources } from "./drawn-sources";

/** `"page"` ends the task so the browser can lay out the batch just written. `undefined`
 *  lets the scheduler decide when to yield based on the time spent in the task. */
export type SliceYield = "page" | undefined;

/** The small part of a paint the DOM cannot describe after a portal takes over. */
export interface PaintOutlet {
  opaque?: boolean;
  reference?: { readonly address: string; readonly words: string };
}

export type PaintOutlets = ReadonlyMap<HTMLElement, PaintOutlet>;

// Element Timing instrumentation can mark a node after the Markdown paint.
const PAINT_TIMING = "elementtiming";

// Scoring every old shell that holds a common child against every new shell is quadratic.
// Search those index lists instead once the number of candidates exceeds this cap.
const MAX_SCORED_SHELLS = 8;

/** Keep only authored values, never live attribute edits by portals. */
const authoredAttributes = new WeakMap<Element, ReadonlyMap<string, string>>();

function rememberAttributes(node: Element): void {
  let attributes: Map<string, string> | undefined;
  for (const { name, value } of node.attributes) {
    if (name === PAINT_TIMING) continue;
    attributes ??= new Map();
    attributes.set(name, value);
  }
  if (attributes !== undefined) authoredAttributes.set(node, attributes);
}

function outletOf(node: Node, outlets: PaintOutlets | undefined): PaintOutlet | undefined {
  return node instanceof HTMLElement ? outlets?.get(node) : undefined;
}

/** Assigns equal detached and live subtrees the same ID, without reading HTML back from either.
 * A drawn diagram compares as its source; a portal compares without React's children. */
function* identify(
  node: Node,
  outlets: PaintOutlets,
  ids: Map<Node, number>,
  interned: Map<string, number>,
  ignoreGeneratedBlockIds: boolean,
  prepareElement?: (source: Element, node: Node) => void
): Generator<SliceYield, number> {
  const source = drawnSources.get(node) ?? node;
  const outlet = outletOf(source, outlets);
  let children: number[] | undefined;
  const ownsChildren = outlet?.opaque === true;
  if (!ownsChildren) {
    for (let child = source.firstChild; child !== null; child = child.nextSibling) {
      children ??= [];
      children.push(
        yield* identify(child, outlets, ids, interned, ignoreGeneratedBlockIds, prepareElement)
      );
    }
  }
  let attributes: [string, string][] | undefined;
  if (source instanceof Element) {
    prepareElement?.(source, node);
    const authored = authoredAttributes.get(source);
    if (authored !== undefined) {
      // Parsing plain Markdown mints fresh IDs. Stored and typed block IDs can be link targets.
      const ignoreId = ignoreGeneratedBlockIds && !authored.has(TYPED_BLOCK_TYPE_ATTRIBUTE);
      for (const attribute of authored) {
        if (ignoreId && attribute[0] === BLOCK_ID_ATTRIBUTE) continue;
        attributes ??= [];
        attributes.push(attribute);
      }
    }
  }
  const key = JSON.stringify([
    source.nodeType,
    source.nodeName,
    source.nodeValue,
    attributes?.sort(),
    outlet?.reference?.words,
    outlet?.reference?.address,
    ownsChildren,
    children,
  ]);
  let id = interned.get(key);
  if (id === undefined) {
    id = interned.size;
    interned.set(key, id);
  }
  ids.set(node, id);
  yield;
  return id;
}

/** Count just enough to decide whether a subtree can be attached as one piece. */
export function nodeCount(node: Node, limit: number): number {
  let count = 1;
  for (let child = node.firstChild; child !== null && count < limit; child = child.nextSibling) {
    count += nodeCount(child, limit - count);
  }
  return count;
}

function kind(node: Node, outlets: PaintOutlets | undefined): string {
  const source = drawnSources.get(node) ?? node;
  const outlet = outletOf(source, outlets);
  if (outlet?.opaque !== true && outlet?.reference === undefined) return source.nodeName;
  return `${source.nodeName}:${outlet.opaque === true}:${outlet.reference?.address ?? ""}`;
}

/** Claim exact matches first, then choose compatible shells by their authored descendants. */
function* pairSiblings(
  old: readonly ChildNode[],
  incoming: readonly ChildNode[],
  ids: ReadonlyMap<Node, number>,
  previous: PaintOutlets | undefined,
  next: PaintOutlets
): Generator<SliceYield, { pairs: Int32Array; used: Uint8Array }> {
  // Each new position points back to its old position, or -1 if it needs a new node.
  const pairs = new Int32Array(incoming.length).fill(-1);
  const used = new Uint8Array(old.length);
  let matched = 0;
  function claim(fresh: number, live: number): void {
    pairs[fresh] = live;
    used[live] = 1;
    matched += 1;
  }

  function* pairKeys<Key>(
    keyOf: (node: Node, paint: PaintOutlets | undefined) => Key
  ): Generator<SliceYield> {
    const available = new Map<Key, number[]>();
    // Index backwards so duplicate keys can be popped in their original order.
    for (let at = old.length - 1; at >= 0; at -= 1) {
      if (!used[at]) {
        const key = keyOf(old[at], previous);
        const matches = available.get(key);
        if (matches === undefined) available.set(key, [at]);
        else matches.push(at);
      }
      yield;
    }
    for (let at = 0; at < incoming.length; at += 1) {
      if (pairs[at] === -1) {
        const match = available.get(keyOf(incoming[at], next))?.pop();
        if (match !== undefined) claim(at, match);
      }
      yield;
    }
  }

  function* visitUnpaired(
    visit: (at: number, preceding: number, following: number) => Generator<SliceYield>
  ): Generator<SliceYield> {
    let preceding = -1;
    let following = 0;
    for (let at = 0; at < incoming.length; at += 1) {
      const live = pairs[at];
      if (live !== -1) {
        if (ids.get(incoming[at]) === ids.get(old[live])) preceding = live;
      } else {
        while (following < incoming.length) {
          const candidate = pairs[following];
          if (
            following > at &&
            candidate !== -1 &&
            ids.get(incoming[following]) === ids.get(old[candidate])
          ) {
            break;
          }
          following += 1;
          yield;
        }
        const after = following === incoming.length ? old.length : pairs[following];
        yield* visit(at, preceding, after);
      }
      yield;
    }
  }

  /** Find the first available index after a left anchor. Compress skips over claimed entries
   * so another shell querying the same range does not have to walk them again. */
  function* firstAvailable(
    matches: readonly number[],
    skip: Uint32Array,
    preceding: number
  ): Generator<SliceYield, number | undefined> {
    let at = 0;
    if (preceding !== -1) {
      let end = matches.length;
      while (at < end) {
        const mid = (at + end) >>> 1;
        if (matches[mid] <= preceding) at = mid + 1;
        else end = mid;
      }
    }
    while (at < matches.length && used[matches[at]]) {
      const successor = skip[at] || at + 1;
      skip[at] = skip[successor] || successor;
      at = skip[at];
      yield;
    }
    return matches[at];
  }

  function* pairByEvidence(): Generator<SliceYield> {
    type Evidence = number | string; // Direct child ID, or compatible path and descendant ID.
    type Candidate = {
      fresh: number;
      live: number;
      children: number;
      deeper: number;
      inGap: boolean;
    };
    const paths = new Map<string, number>();
    function* evidence(
      shell: Node,
      paint: PaintOutlets | undefined,
      path?: number
    ): Generator<Evidence | undefined> {
      for (let child = shell.firstChild; child !== null; child = child.nextSibling) {
        const outlet = outletOf(child, paint);
        const id = ids.get(child);
        // Empty header, footer and picture hosts all look alike. Reference outlets carry words
        // and an address in their identity, but no opaque outlet's live children are authored.
        if (id === undefined || (outlet?.opaque === true && outlet.reference === undefined)) {
          yield undefined;
          continue;
        }
        yield path === undefined ? id : `${path}:${id}`;
        if (outlet?.opaque === true || child.firstChild === null || !ids.has(child.firstChild)) {
          continue;
        }
        // Intern one step at a time so a path key stays small even in a deep tree.
        const key = `${path ?? ""}:${kind(child, paint)}`;
        let childPath = paths.get(key);
        if (childPath === undefined) {
          childPath = paths.size;
          paths.set(key, childPath);
        }
        yield* evidence(child, paint, childPath);
      }
    }

    const byKind = new Map<string, Map<Evidence, number[]>>();
    let hasCommonEvidence = false;
    for (let at = 0; at < old.length; at += 1) {
      if (used[at] || outletOf(old[at], previous)?.opaque === true) continue;
      const shell = kind(old[at], previous);
      let index = byKind.get(shell);
      for (const key of evidence(old[at], previous)) {
        if (key !== undefined) {
          if (index === undefined) {
            index = new Map();
            byKind.set(shell, index);
          }
          const matches = index.get(key);
          if (matches === undefined) index.set(key, [at]);
          else if (matches.at(-1) !== at) {
            matches.push(at);
            hasCommonEvidence ||= matches.length > MAX_SCORED_SHELLS;
          }
        }
        yield;
      }
      yield;
    }

    const candidates: Candidate[] = [];
    yield* visitUnpaired(function* (at, preceding, after) {
      const index = byKind.get(kind(incoming[at], next));
      if (index !== undefined) {
        let seen: Set<Evidence> | undefined;
        let scores: Map<number, Candidate> | undefined;
        for (const key of evidence(incoming[at], next)) {
          const matches = key === undefined ? undefined : index.get(key);
          if (
            key !== undefined &&
            matches !== undefined &&
            matches.length <= MAX_SCORED_SHELLS &&
            !seen?.has(key)
          ) {
            seen ??= new Set();
            seen.add(key);
            scores ??= new Map();
            for (const live of matches) {
              let score = scores.get(live);
              if (score === undefined) {
                // Exact siblings give a relative position, not a fence: an edited shell can
                // cross them. Crossing exact matches do not define a gap.
                score = {
                  fresh: at,
                  live,
                  children: 0,
                  deeper: 0,
                  inGap: preceding < live && live < after,
                };
                scores.set(live, score);
                candidates.push(score);
              }
              if (typeof key === "number") score.children += 1;
              else score.deeper += 1;
            }
          }
          yield;
        }
      }
    });
    candidates.sort(
      (a, b) =>
        b.children - a.children ||
        b.deeper - a.deeper ||
        Number(b.inGap) - Number(a.inGap) ||
        a.fresh - b.fresh ||
        a.live - b.live
    );
    for (const { fresh, live } of candidates) {
      if (pairs[fresh] === -1 && !used[live]) claim(fresh, live);
      yield;
    }

    if (!hasCommonEvidence) return;
    const skips = new Map<number[], Uint32Array>();
    yield* visitUnpaired(function* (at, preceding, after) {
      const index = byKind.get(kind(incoming[at], next));
      if (index === undefined) return;
      let fallback: number | undefined;
      for (const key of evidence(incoming[at], next)) {
        const matches = key === undefined ? undefined : index.get(key);
        if (matches !== undefined && matches.length > MAX_SCORED_SHELLS) {
          let skip = skips.get(matches);
          if (skip === undefined) {
            skip = new Uint32Array(matches.length + 1);
            skips.set(matches, skip);
          }
          if (preceding < after) {
            const inGap = yield* firstAvailable(matches, skip, preceding);
            if (inGap !== undefined && inGap < after) {
              claim(at, inGap);
              return;
            }
            // A gap with no left anchor already searched from the first old position.
            if (preceding === -1) fallback ??= inGap;
          }
          if (fallback === undefined && preceding !== -1) {
            fallback = yield* firstAvailable(matches, skip, -1);
          }
          if (fallback !== undefined && preceding >= after) break;
        }
        yield;
      }
      if (fallback !== undefined) claim(at, fallback);
    });
  }

  yield* pairKeys((node) => ids.get(node));
  const pairLimit = Math.min(old.length, incoming.length);
  // If only one shell remains on each side, compatibility decides.
  if (matched < pairLimit && (old.length - matched > 1 || incoming.length - matched > 1)) {
    yield* pairByEvidence();
  }
  if (matched < pairLimit) yield* pairKeys(kind);
  return { pairs, used };
}

/** Keep an increasing sequence of old positions with as many unchanged nodes as possible,
 * then as many nodes overall. Already ordered matches need no sequence index. */
function* stationarySiblings(
  pairs: Int32Array,
  old: readonly ChildNode[],
  incoming: readonly ChildNode[],
  ids: ReadonlyMap<Node, number>
): Generator<SliceYield, Set<number> | undefined> {
  let last = -1;
  let reordered = false;
  for (let at = 0; at < pairs.length; at += 1) {
    const live = pairs[at];
    if (live !== -1) {
      if (live < last) {
        reordered = true;
        break;
      }
      last = live;
    }
    yield;
  }
  if (!reordered) return undefined;

  // A one-based Fenwick tree finds the best sequence ending before a given old position.
  const prefixBest = new Int32Array(old.length + 1).fill(-1);
  const predecessor = new Int32Array(pairs.length);
  const lengths = new Uint32Array(pairs.length);
  const unchanged = new Uint32Array(pairs.length);
  function ranksAhead(candidate: number, current: number): boolean {
    if (candidate === -1) return false;
    if (current === -1) return true;
    return (
      (unchanged[candidate] - unchanged[current] ||
        lengths[candidate] - lengths[current] ||
        pairs[current] - pairs[candidate]) > 0
    );
  }

  let best = -1;
  for (let at = 0; at < pairs.length; at += 1) {
    const live = pairs[at];
    if (live !== -1) {
      let previous = -1;
      for (let index = live; index > 0; index -= index & -index) {
        const candidate = prefixBest[index];
        if (ranksAhead(candidate, previous)) previous = candidate;
      }
      predecessor[at] = previous;
      lengths[at] = 1 + (previous === -1 ? 0 : lengths[previous]);
      unchanged[at] =
        Number(ids.get(old[live]) === ids.get(incoming[at])) +
        (previous === -1 ? 0 : unchanged[previous]);
      for (let index = live + 1; index < prefixBest.length; index += index & -index) {
        if (ranksAhead(at, prefixBest[index])) prefixBest[index] = at;
      }
      if (ranksAhead(at, best)) best = at;
    }
    yield;
  }
  const keep = new Set<number>();
  for (let at = best; at !== -1; at = predecessor[at]) {
    keep.add(at);
    yield;
  }
  return keep;
}

function* siblingRange(
  start: ChildNode | null,
  end: ChildNode | null
): Generator<SliceYield, ChildNode[]> {
  const siblings: ChildNode[] = [];
  for (let node = start; node !== null && node !== end; node = node.nextSibling) {
    siblings.push(node);
    yield;
  }
  return siblings;
}

/** Put the detached paint into the page, reusing matching nodes. When siblings reorder, keep
 * an ordered sequence of already matched siblings in place. Prefer the sequence with the
 * most exact unchanged matches, then the longest among ties. */
export function* reconcileMarkdown(
  root: HTMLElement,
  draft: HTMLElement,
  previous: PaintOutlets | undefined,
  next: PaintOutlets,
  openMermaid: Node | undefined,
  batchLimit: number,
  ignoreGeneratedBlockIds: boolean
): Generator<SliceYield, ReadonlyMap<HTMLElement, HTMLElement>> {
  const outlets = new Map<HTMLElement, HTMLElement>();
  const ids = new Map<Node, number>();
  const timings = new Set<Node>();
  let left = batchLimit;

  function* spent(count: number): Generator<SliceYield> {
    left -= count;
    if (left <= 0) {
      left = batchLimit;
      yield "page";
    }
  }

  // A first paint needs no identity pass. Remember attributes only as nodes reach the page.
  function rememberSubtree(node: Node): void {
    if (node instanceof Element) rememberAttributes(node);
    for (let child = node.firstChild; child !== null; child = child.nextSibling) {
      rememberSubtree(child);
    }
  }

  function prepareDraftElement(source: Element, node: Node): void {
    rememberAttributes(source);
    if (!source.hasAttribute(PAINT_TIMING)) return;
    // Visit equal subtrees too when the new paint explicitly supplies a timing marker.
    for (let at: Node | null = node; at !== null && !timings.has(at); at = at.parentNode) {
      timings.add(at);
    }
  }

  function* attach(parent: Node, node: ChildNode, before: Node | null): Generator<SliceYield> {
    const size = batchLimit === Infinity ? 1 : nodeCount(node, batchLimit + 1);
    if (size <= batchLimit) {
      if (previous === undefined) rememberSubtree(node);
      parent.insertBefore(node, before);
      yield* spent(size);
      return;
    }
    // Attach only the shell; putting the whole subtree in at once defeats the layout batch.
    const waiting = document.createDocumentFragment();
    while (node.firstChild !== null) waiting.appendChild(node.firstChild);
    if (previous === undefined && node instanceof Element) rememberAttributes(node);
    parent.insertBefore(node, before);
    yield* spent(1);
    while (waiting.firstChild !== null) yield* attach(node, waiting.firstChild, null);
  }

  function* remove(node: ChildNode): Generator<SliceYield> {
    let size = batchLimit === Infinity ? 1 : nodeCount(node, batchLimit + 1);
    // Never take apart a portal or a generated drawing, even when removing the whole thing.
    if (size > batchLimit && outletOf(node, previous)?.opaque !== true && !drawnSources.has(node)) {
      while (node.firstChild !== null) yield* remove(node.firstChild);
      size = 1;
    }
    node.remove();
    yield* spent(size);
  }

  function* move(parent: Node, node: ChildNode, before: Node | null): Generator<SliceYield> {
    const size = batchLimit === Infinity ? 1 : nodeCount(node, batchLimit);
    // A live subtree moves intact, so give a large move its own layout batch.
    if (size > left) {
      left = batchLimit;
      yield "page";
    }
    parent.insertBefore(node, before);
    yield* spent(size);
  }

  function setAttribute(node: Element, name: string, value: string | null): number {
    if (node.getAttribute(name) === value) return 0;
    if (value === null) node.removeAttribute(name);
    else node.setAttribute(name, value);
    return 1;
  }

  function* patch(parent: Node, live: ChildNode, fresh: ChildNode): Generator<SliceYield> {
    const source = drawnSources.get(live);
    const equal = ids.get(live) === ids.get(fresh);
    // Mermaid replaces the whole shell. Coloured code keeps the source's element kind.
    const diagram = source !== undefined && source.nodeName !== live.nodeName;
    if (diagram && equal && fresh !== openMermaid) return;
    if (source !== undefined && (!equal || fresh === openMermaid)) {
      const following = live.nextSibling;
      yield* remove(live);
      yield* attach(parent, fresh, following);
      return;
    }
    const outlet = outletOf(fresh, next);
    if (outlet !== undefined) {
      if (!(fresh instanceof HTMLElement && live instanceof HTMLElement)) {
        throw new Error("A Markdown outlet matched a node that is not an HTML element.");
      }
      outlets.set(fresh, live);
    }
    if (live instanceof Element && fresh instanceof Element) {
      let writes = 0;
      const hasTiming = timings.has(fresh);
      if (hasTiming) {
        const value = fresh.getAttribute(PAINT_TIMING);
        if (value !== null) writes += setAttribute(live, PAINT_TIMING, value);
      }
      if (!equal) {
        const painted = authoredAttributes.get(live);
        const incoming = authoredAttributes.get(fresh);
        let changed = false;
        if (painted !== undefined) {
          for (const name of painted.keys()) {
            if (!incoming?.has(name)) {
              changed = true;
              writes += setAttribute(live, name, null);
            }
          }
        }
        if (incoming !== undefined) {
          for (const [name, value] of incoming) {
            if (painted?.get(name) !== value) {
              changed = true;
              writes += setAttribute(live, name, value);
            }
          }
        }
        if (changed) {
          if (incoming === undefined) authoredAttributes.delete(live);
          else authoredAttributes.set(live, incoming);
        }
      }
      if (writes > 0) yield* spent(writes);
      if (source !== undefined && equal) return;
      if (
        outlet?.opaque !== true &&
        (!equal || hasTiming || next.size > 0 || openMermaid !== undefined)
      ) {
        yield* patchChildren(live, fresh);
      }
    } else if (live.nodeValue !== fresh.nodeValue) {
      live.nodeValue = fresh.nodeValue;
      yield* spent(1);
    }
    yield;
  }

  function* patchChildren(parent: Node, fresh: Node): Generator<SliceYield> {
    let live = parent.firstChild;
    let incoming = fresh.firstChild;
    while (live !== null && incoming !== null && ids.get(live) === ids.get(incoming)) {
      const nextLive = live.nextSibling;
      const nextIncoming = incoming.nextSibling;
      yield* patch(parent, live, incoming);
      live = nextLive;
      incoming = nextIncoming;
    }

    let oldAfter: ChildNode | null = null;
    let newAfter: ChildNode | null = null;
    if (live !== null && incoming !== null) {
      let oldTail = parent.lastChild;
      let newTail = fresh.lastChild;
      while (oldTail !== null && newTail !== null && ids.get(oldTail) === ids.get(newTail)) {
        oldAfter = oldTail;
        newAfter = newTail;
        if (oldTail === live || newTail === incoming) break;
        oldTail = oldTail.previousSibling;
        newTail = newTail.previousSibling;
        yield;
      }
    }

    if (live === oldAfter) {
      // No change, or only insertions. Do not build a sibling index.
      while (incoming !== null && incoming !== newAfter) {
        const node = incoming;
        incoming = node.nextSibling;
        yield* attach(parent, node, oldAfter);
      }
    } else if (incoming === newAfter) {
      while (live !== null && live !== oldAfter) {
        const node = live;
        live = node.nextSibling;
        yield* remove(node);
      }
    } else {
      const old = yield* siblingRange(live, oldAfter);
      const nodes = yield* siblingRange(incoming, newAfter);
      const { pairs, used } = yield* pairSiblings(old, nodes, ids, previous, next);
      const stationary = yield* stationarySiblings(pairs, old, nodes, ids);
      for (let at = 0; at < old.length; at += 1) {
        if (!used[at]) yield* remove(old[at]);
        else yield;
      }

      // Work forward so new content appears in reading order, inserting before the next
      // stationary node. A kept node that is not stationary moves at most once.
      let anchor = 0;
      for (let at = 0; at < nodes.length; at += 1) {
        if (anchor < at) anchor = at;
        while (
          anchor < nodes.length &&
          (pairs[anchor] === -1 || (stationary !== undefined && !stationary.has(anchor)))
        ) {
          anchor += 1;
          yield;
        }
        const before = anchor < nodes.length ? old[pairs[anchor]] : oldAfter;
        const index = pairs[at];
        if (index === -1) yield* attach(parent, nodes[at], before);
        else {
          const node = old[index];
          if (at !== anchor && node.nextSibling !== before) yield* move(parent, node, before);
          yield* patch(parent, node, nodes[at]);
        }
      }
    }

    while (oldAfter !== null && newAfter !== null) {
      const nextLive = oldAfter.nextSibling;
      const nextIncoming = newAfter.nextSibling;
      yield* patch(parent, oldAfter, newAfter);
      oldAfter = nextLive;
      newAfter = nextIncoming;
    }
  }

  if (previous === undefined) {
    // Pending/fallback text must not stand beside the first formatted batch.
    while (root.firstChild !== null) yield* remove(root.firstChild);
    while (draft.firstChild !== null) yield* attach(root, draft.firstChild, null);
  } else {
    const interned = new Map<string, number>();
    for (let node = root.firstChild; node !== null; node = node.nextSibling) {
      yield* identify(node, previous, ids, interned, ignoreGeneratedBlockIds);
    }
    for (let node = draft.firstChild; node !== null; node = node.nextSibling) {
      yield* identify(node, next, ids, interned, ignoreGeneratedBlockIds, prepareDraftElement);
    }
    yield* patchChildren(root, draft);
  }
  return outlets;
}

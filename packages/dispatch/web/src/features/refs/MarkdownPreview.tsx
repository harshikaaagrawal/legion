import type { DispatchReadingSurface } from "@legion/contracts";
import { type ReactNode, useCallback, useRef } from "react";

import type { DisplayTree } from "../../api/types";
import { markdownClassName } from "./markdown-engine";
import { paintInlineMarkdown } from "./paint-inline-markdown";
import { usePlainHeadline } from "./plain-text";
import { RecordIssue } from "./role-holders";
import { SEARCH_HIGHLIGHT_SELECTOR, SearchHighlightClassName } from "./search-highlight";
import type { TextSource } from "./text-references";
import { type DecorateMarkdown, useRenderedMarkdown } from "./useRenderedMarkdown";
import { useTextReferences } from "./useTextReferences";

/** How many rendered lines a preview shows before the browser cuts it. Tailwind's `line-clamp-N`
 *  utilities are literal class names here so its scanner emits each rule. Each sets the
 *  `display` the clamp needs, so the root carries no `display` utility of its own: `.block` is
 *  emitted after them in the same layer and would win, and nothing would clamp. */
const CLAMP_CLASS: Record<1 | 2 | 3, string> = {
  1: "line-clamp-1",
  2: "line-clamp-2",
  3: "line-clamp-3",
};

/**
 * A line or two of Markdown someone wrote, formatted and then cut to fit: a search hit's
 * snippet, a hover card's body, a reply quote, a margin card's collapsed root. A stored text is
 * drawn from `tree`, the reading Go made of it, with the same engine and schema as
 * `MarkdownBody`, so bold, code, links and `dispatch://` references render as they do in the
 * full body, and block structure (a heading, a list, a second paragraph) collapses onto one run
 * of inline content as `MarkdownBody`'s `inline` variant does. The clamp is CSS on the rendered
 * element, after the drawing, so a cut never leaves half a mark: the reader sees `**held**` as
 * bold "held" cut by an ellipsis where it overflows, never a stray `**`. A caller that shows
 * only the start of a text cuts the tree, never the markdown (`tree-fragment.ts`), so no cut
 * can leave a dangling delimiter for anything to balance. A Dispatch picture shows as its
 * thumbnail beside its caption (`DispatchPicture`'s `inline`), as `MarkdownBody`'s `inline`
 * variant shows it.
 *
 * Whether a reference in it is a live link is its host's property, never a prop here: a preview
 * drawn inside a link or a button reads as links that are none (`useRenderedMarkdown`'s
 * `inertLinks`), since the host is the one thing a click follows, and a preview a reader reads
 * as a record keeps them real. A host says which it is once, for everything under it
 * (`ReferenceHostIs`).
 *
 * `lines` is the clamp (`1` is `truncate`-like but keeps the inline markup; `2` and `3` wrap
 * then clamp). `className` styles the element, whose `display` is the clamp's own, so a parent
 * that needs a flex item passes `min-w-0` there as it would for any block.
 * `highlightClassName` styles each run the server marked as matching a search, which rides in
 * the snippet's own tree (`SEARCH_HIGHLIGHT_SELECTOR`). Every mark stays on the words where the
 * server put it, wherever those words are drawn, a reference's included; only a title a
 * reference draws in place of words a mark fell in is marked, whole (`RefLink`), since no
 * character of it is one the server matched. Until the engine has answered (one
 * pre-paint commit once it is loaded on the page) the element is empty; a text with no tree
 * that is too long for the page's own thread holds its own source, clamped, marked
 * `data-markdown-pending`, until the parse worker answers (`markdown-engine.ts`); and when the
 * engine cannot load, or the tree does not fit its schema, the literal source renders as text
 * with `data-markdown-fallback`, as `MarkdownBody` does.
 *
 * A bare issue key, and a `#` and the id of a question block of `source`'s document, read as
 * references too, and link where they name something (`useTextReferences`), as in a full body.
 *
 * A copy of a selection that holds a reference the preview drew writes the reference's address,
 * as a copy of a full body does (`copy-references.ts`): the Conversation's collapsed card, which
 * is a turn's whole default view there, is such a preview.
 */
export function MarkdownPreview({
  className = "",
  fullTitle = false,
  highlightClassName = "",
  lead,
  lines,
  markdown,
  source,
  surface,
  tree,
}: {
  /** Styles the element: its place in a layout, a margin, a colour. Not its size: a `text-*` or
   *  `leading-*` utility here is overridden by `.dispatch-markdown`'s `font-size: inherit;
   *  line-height: inherit` (styles.css), a rule in no layer, so a caller that sizes the text
   *  sets the size on a wrapper around the preview. A host that cuts the line itself, as a
   *  `truncate` line does, passes `inline`: the preview is then the host's inline text and the
   *  host's ellipsis ends it, where under a `white-space: nowrap` host the clamp would have no
   *  second line to cut and would clip the words with no ellipsis. */
  className?: string;
  /** Whether a pointer reader sees the whole text on hover, for a surface whose text is long
   *  enough to be cut: its plain words, as `TruncatedText`'s `title` offers, never its source. */
  fullTitle?: boolean;
  highlightClassName?: string;
  /** The app's own words before the text, plain and never parsed: a reply quote's
   *  `Replying to Planner — `. Clamped with the text as one line. */
  lead?: string;
  lines: 1 | 2 | 3;
  markdown: string;
  /** The record this text is - the ask, comment, message or document version whose text it is
   *  (`TextSource`); none for text of no record, which links no `#id`. */
  source?: TextSource;
  /** The row of the reading list this preview is drawn on (`DISPATCH_READING_SURFACES`). The
   *  preview draws nothing from it: it names the surface a mount draws, which is how the list's
   *  unit test ties each mount to its row (`surface-lists.test.ts`), and the plain-text title
   *  is drawn on the same surface. */
  surface?: DispatchReadingSurface;
  /** The reading Go made of this stored text, which the preview draws; absent only for a text
   *  Dispatch does not store (`MarkdownBody`). */
  tree?: DisplayTree;
}): ReactNode {
  const root = useRef<HTMLSpanElement>(null);
  const decorate = useCallback<DecorateMarkdown>(
    (element) => {
      // The marks the paint drew; a mark a reference draws is React's, and it reads the class
      // from the context around the portals.
      if (highlightClassName !== "") {
        for (const mark of element.querySelectorAll<HTMLElement>(SEARCH_HIGHLIGHT_SELECTOR)) {
          mark.className = highlightClassName;
        }
      }
      if (lead !== undefined && lead !== "") {
        element.prepend(document.createTextNode(lead));
      }
    },
    [highlightClassName, lead]
  );
  const references = useTextReferences(markdown, source);
  const { isFallback, isPending, portals } = useRenderedMarkdown(
    root,
    markdown,
    tree,
    paintInlineMarkdown,
    {
      pictures: "inline",
      decorate,
      // A preview shows a body, so raw HTML in one reads as the text it shows: an HTML comment
      // draws as nothing and any other raw HTML as its own characters (`MarkdownBody`).
      rawHtml: "text",
      references,
    }
  );
  // The whole text for a pointer reader is the one plain-text projection, where a reference
  // reads as its target's own name rather than as its short form (`PlainText`), by the facts
  // the body beside it is drawn with: the record the text is (`source`), and what its markdown
  // cites. A text with no tree is one Dispatch does not store, and its own source is all that
  // projection can read (`useMarkdownHeadline`).
  const { reads, text: title } = usePlainHeadline(
    fullTitle ? tree : undefined,
    fullTitle ? markdown : undefined,
    { source, surface }
  );

  return (
    <span
      className={`${CLAMP_CLASS[lines]} ${markdownClassName} max-w-none ${className}`}
      data-markdown-fallback={isFallback || undefined}
      data-markdown-pending={isPending || undefined}
      data-markdown-preview=""
      ref={root}
      title={title?.text}
    >
      {reads}
      {/* Each reference drawn reads its role by the issue the record is on (`RecordIssue`). */}
      <SearchHighlightClassName.Provider value={highlightClassName}>
        <RecordIssue.Provider value={source?.issue}>{portals}</RecordIssue.Provider>
      </SearchHighlightClassName.Provider>
    </span>
  );
}

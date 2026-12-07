/**
 * How a test reads the list items CommonMark finds in Markdown, from the tree
 * `mdast-util-from-markdown` builds: `e2e/rich-list-tab.e2e.ts` reads a stored description with
 * it, `features/conversation/textarea-list-tab.test.ts` a writing box's text, and
 * `features/conversation/list-item-writers.test.ts` the textarea's text and the Markdown the Proof
 * engine writes, so each names an item by the same words.
 */

/** A node of the tree `fromMarkdown` builds, as far as a list reader looks into it. */
export interface MarkdownNode {
  readonly type: string;
  readonly value?: string;
  readonly children?: readonly MarkdownNode[];
}

/** A list item's own words: those of its first paragraph, or "" when it opens with none. */
export function itemWords(item: MarkdownNode): string {
  const first = item.children?.[0];
  if (first?.type !== "paragraph") return "";
  return (first.children ?? []).map((child) => child.value ?? "").join("");
}

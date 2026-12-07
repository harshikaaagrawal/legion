import { extendListItemSchemaForTask } from "@milkdown/preset-gfm";
import type { Node as ProseMirrorNode } from "@milkdown/prose/model";
import type { Options as RemarkStringifyOptions } from "remark-stringify";

import { withBlockIdSpec } from "./editor/schema/block-ids";

/** Whether `item` opens with a paragraph that holds nothing, which the preset's paragraph writer
 *  writes as nothing: the live editor leaves out the preset's preserved-line plugin
 *  (`PRESET_REMARK_PLUGINS` in ./lib.ts), and the headless engine registers none. */
function opensWithEmptyParagraph(item: ProseMirrorNode): boolean {
  const first = item.firstChild;
  return first?.type.name === "paragraph" && first.content.size === 0;
}

/** Whether `item` is a task whose first child is an empty paragraph and whose second child is a
 *  bullet list or an ordered list: the shape Tab makes when it moves an item into an emptied task. */
function isEmptiedTaskOverSublist(item: ProseMirrorNode): boolean {
  const second = item.maybeChild(1)?.type.name;
  return (
    item.attrs.checked != null &&
    opensWithEmptyParagraph(item) &&
    (second === "bullet_list" || second === "ordered_list")
  );
}

/**
 * Whether `item` writes its sublist on its marker's line, without its empty first paragraph.
 * Three things must hold.
 * Its first child is an empty paragraph.
 * Its second child is a bullet list, or an ordered list that starts at 1.
 * The first line of that list's first item holds more than list markers
 * (`firstLineHoldsMarkersAlone`).
 * A task is no exception.
 * `sublistOnMarkerLineSchema` writes a task whose first child is an empty paragraph and whose
 * second child is a bullet list or an ordered list as a plain item, so this rule takes it as any
 * other item, also as the first item of a sublist.
 * A task's box cannot stand before a line break: remark's task writer puts the box after the
 * marker, and with nothing after the marker the box lands at the start of the next line.
 * No Markdown reads an empty task back as a task.
 * The Go renderer writes an empty task as a plain empty item, and refuses an empty task that holds
 * more (render.go, `list`).
 * The last two conditions matter because CommonMark decides once per line whether the line
 * interrupts a paragraph.
 * So in `* P\n  * *`, the outer marker interrupts the paragraph `P`, but the inner marker has
 * nothing after it and cannot: the line reads back as an item that holds the text `*`.
 * An ordered list that starts at another number cannot either, so `* P\n  * 2. B` reads back as
 * an item that holds the text `2. B`.
 * The last condition also keeps this writer from writing `* * *`, which reads back as a rule.
 * It copies `list` in the Go renderer (packages/envoy/internal/dispatch/pmdoc/render.go), which
 * writes an empty first paragraph as nothing and the next block on the marker's line
 * (`opensWithUnwrittenParagraph`).
 * The Go renderer does that before any block.
 * This writer does it before such a sublist alone: an empty first paragraph before a code block
 * or a footnote definition keeps a bare marker line.
 */
function writesSublistOnMarkerLine(item: ProseMirrorNode): boolean {
  if (!opensWithEmptyParagraph(item)) return false;
  const sublist = item.maybeChild(1);
  const first =
    sublist?.type.name === "bullet_list" ||
    (sublist?.type.name === "ordered_list" && sublist.attrs.order === 1)
      ? sublist.firstChild
      : null;
  return first !== null && !firstLineHoldsMarkersAlone(first);
}

/**
 * Whether the first line `item` writes holds list markers alone: the item opens with an empty
 * paragraph and does not write its sublist on its marker's line (`writesSublistOnMarkerLine`), so
 * nothing follows its marker on that line.
 * The Go renderer has no such test: it writes the next block on the marker's line whatever that
 * block's first line holds.
 * The two functions call each other one list level deeper each time, so the document's depth
 * bounds them.
 */
function firstLineHoldsMarkersAlone(item: ProseMirrorNode): boolean {
  return opensWithEmptyParagraph(item) && !writesSublistOnMarkerLine(item);
}

/**
 * The task-aware list item, with two changes to how it is written.
 * A task whose first child is an empty paragraph and whose second child is a bullet list or an
 * ordered list is written as a plain item (`writesSublistOnMarkerLine` says why); every other task
 * is written as the preset writes it.
 * Where `writesSublistOnMarkerLine` holds, it hands remark the item without its empty first
 * paragraph, and remark writes the sublist's first line after the item's marker, as in
 * `* P\n  * * B`.
 * The browser and the Go reader both read an item that opens with a list as holding an empty
 * paragraph first, so the item reads back as it was.
 * It keeps block ids, as `blockIdSchemas` does for every other block.
 * `./lib` installs it right after the block-id plugins, and `./proof-schema`, which builds
 * `./lib-headless`'s schema, right after the block-id schemas.
 */
export const sublistOnMarkerLineSchema = extendListItemSchemaForTask.extendSchema(
  (previous) => (ctx) => {
    const spec = withBlockIdSpec(previous(ctx));
    return {
      ...spec,
      toMarkdown: {
        ...spec.toMarkdown,
        runner(state, node) {
          const item = isEmptiedTaskOverSublist(node)
            ? node.type.create({ ...node.attrs, checked: null }, node.content, node.marks)
            : node;
          const written = writesSublistOnMarkerLine(item)
            ? item.copy(item.content.cut(item.child(0).nodeSize))
            : item;
          spec.toMarkdown.runner(state, written);
        },
      },
    };
  }
);

/**
 * remark-stringify `join` rule: one blank line between a list item's paragraph that holds text and
 * the list right after it, when that list cannot interrupt a paragraph.
 * A tight item writes its blocks on consecutive lines.
 * A paragraph holding text takes the next line as more of its text, unless that line opens a
 * block that can interrupt a paragraph.
 * An empty paragraph takes no lazy line, so a list after it opens on the next line.
 * An empty item may begin with only one blank line, so a blank line after its empty paragraph
 * would end the item and move the list out of it.
 * The rule acts before two kinds of list alone, the two that cannot interrupt a paragraph.
 * One is an ordered list that starts at a number other than 1.
 * The other is a list whose first item still opens with an empty paragraph, followed by nothing
 * or by a list: that item's first line is a bare marker, and a bare marker interrupts no
 * paragraph. An item `sublistOnMarkerLineSchema` writes on its marker's line reaches remark
 * without its empty paragraph, so it opens with its list and is not of this kind.
 * On the line after the paragraph's text, such a list would read back as more of that text, or
 * with `-` as a setext underline that makes the paragraph a heading.
 * The blank line keeps the list a list, and the item then reads back spread.
 * It copies part of `itemBlocks` in the Go renderer
 * (packages/envoy/internal/dispatch/pmdoc/render.go), with `opensAfterParagraphAlone` from
 * render_list_spacing.go for its two lists. The block before the list must be the paragraph
 * itself: Go's `blockEndsInParagraph` also takes a list or a quote that ends in a paragraph, and
 * this rule does not.
 * `./lib` and `./lib-headless` install it.
 */
export const nonInterruptingSublistJoin: NonNullable<RemarkStringifyOptions["join"]>[number] = (
  left,
  right,
  parent
) => {
  if (parent.type !== "listItem" || left.type !== "paragraph" || right.type !== "list") return;
  // Milkdown's serializer leaves `children` off a paragraph it closed with nothing in it.
  if (!left.children?.length) return;
  if (right.ordered && (right.start ?? 1) !== 1) return 1;
  // The first item's first line is a bare marker when it still opens with an empty paragraph,
  // followed by nothing or by a list. Go's `holdsOnlyAnEmptyParagraph` tests the first case
  // alone, since the Go renderer writes every list after an empty paragraph on the marker's line.
  // `sublistOnMarkerLineSchema` hands remark such an item without its empty paragraph, so it
  // opens with its list here and takes no blank line. An item that still opens with an empty
  // paragraph before a list keeps a bare marker line. An empty first paragraph before a code block
  // or a footnote definition keeps a bare marker line too, and takes no blank line here. A task
  // item writes its box only before words, so an empty one is a bare marker too.
  const first = right.children.at(0);
  const opening = first?.children.at(0);
  const next = first?.children.at(1);
  if (opening?.type === "paragraph" && !opening.children?.length && (!next || next.type === "list"))
    return 1;
};

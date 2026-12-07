import { boundBlockNesting } from "@legion/proof-editor/block-nesting";
import { armListTabExit, armsListTabExit, isListTabExit } from "@legion/proof-editor/list-tab-exit";
import { fromMarkdown, type Transform } from "mdast-util-from-markdown";
import type { KeyboardEvent as ReactKeyboardEvent } from "react";

import { inputMethodKey } from "../../hooks/inputMethodKey";
import { moveTheBox } from "../doc/readers-place";

boundBlockNesting();

type Block = Parameters<Transform>[0]["children"][number];
type Item = Extract<Block, { type: "listItem" }>;

type List = Extract<Block, { type: "list" }>;

interface Located {
  readonly item: Item;
  readonly previous: Item | undefined;
  readonly parent: Item | undefined;
  readonly list: List;
  readonly quotes: number;
}

/** Uses CommonMark's containers, so code, thematic breaks and separate lists are not siblings. */
function locate(
  nodes: readonly Block[],
  line: number,
  parent?: Item,
  quotes = 0
): Located | undefined {
  for (const node of nodes) {
    if (node.type === "blockquote") {
      const nested = locate(node.children, line, undefined, quotes + 1);
      if (nested !== undefined) return nested;
    }
    if (node.type !== "list") continue;
    for (let index = 0; index < node.children.length; index++) {
      const item = node.children[index];
      if (item.position?.start.line === line) {
        return { item, list: node, parent, previous: node.children[index - 1], quotes };
      }
      const nested = locate(item.children, line, item, quotes);
      if (nested !== undefined) return nested;
    }
  }
  return undefined;
}

function columns(text: string, column = 0): number {
  for (const character of text) column += character === "\t" ? 4 - (column % 4) : 1;
  return column;
}

function quotePrefixLength(line: string, count: number): number {
  let end = 0;
  for (let quote = 0; quote < count; quote++) {
    let at = end;
    while (line[at] === " " || line[at] === "\t") at++;
    if (line[at] !== ">") break;
    at++;
    if (line[at] === " " || line[at] === "\t") at++;
    end = at;
  }
  return end;
}

function indentation(line: string, quotes: number) {
  const prefixEnd = quotePrefixLength(line, quotes);
  let indentEnd = prefixEnd;
  while (line[indentEnd] === " " || line[indentEnd] === "\t") indentEnd++;
  const baseColumn = columns(line.slice(0, prefixEnd));
  return {
    baseColumn,
    indent: columns(line.slice(prefixEnd, indentEnd), baseColumn) - baseColumn,
    indentEnd,
    needsQuoteSpace: prefixEnd > 0 && line[prefixEnd - 1] === ">",
    prefixEnd,
  };
}

function markerWidth(token: string, padding: string, column: number): number {
  const after = column + token.length;
  const width = columns(padding, after) - after;
  // CommonMark treats more than four padding columns as one, followed by code indentation.
  return token.length + (width >= 1 && width <= 4 ? width : 1);
}

interface ListMarker {
  readonly at: number;
  readonly baseColumn: number;
  readonly empty: boolean;
  readonly end: number;
  readonly indent: number;
  readonly indentEnd: number;
  readonly needsQuoteSpace: boolean;
  readonly padding: string;
  readonly prefixEnd: number;
  readonly token: string;
  readonly width: number;
}

function markerLine(
  text: string,
  start: number,
  quotes = Number.POSITIVE_INFINITY
): ListMarker | undefined {
  const newline = text.indexOf("\n", start);
  let end = newline === -1 ? text.length : newline;
  if (text[end - 1] === "\r") end--;
  const line = text.slice(start, end);
  const indent = indentation(line, quotes);
  const match = /^([-+*]|\d{1,9}[.)])([ \t]*)(.*)$/.exec(line.slice(indent.indentEnd));
  if (match === null || (match[2] === "" && match[3] !== "")) return undefined;
  return {
    ...indent,
    at: start + indent.indentEnd,
    empty: /^(?:\[[ xX]\][ \t]*)?$/.test(match[3]),
    end,
    padding: match[2],
    token: match[1],
    width: markerWidth(match[1], match[2], indent.baseColumn + indent.indent),
  };
}

/** Reads an offset of the source as the same offset of `text`, when the two are one string. */
const sameOffset = (offset: number) => offset;

/** `original` reads an offset of the source `locate` parsed as an offset of `text`. */
function marker(text: string, item: Item, quotes: number, original = sameOffset) {
  const point = item.position?.start;
  if (point?.offset === undefined) return undefined;
  const offset = original(point.offset);
  const start = text.lastIndexOf("\n", offset - 1) + 1;
  const result = markerLine(text, start, quotes);
  return result?.at === offset ? result : undefined;
}

interface SourceEdit {
  readonly start: number;
  readonly end: number;
  readonly text: string;
}

/** Moves the item's source subtree and, on lift, adopts its later siblings at their old depth. */
export function listTabEdit(text: string, caret: number, outdent: boolean) {
  const start = caret === 0 ? 0 : text.lastIndexOf("\n", caret - 1) + 1;
  const candidate = markerLine(text, start);
  if (candidate === undefined) return undefined;
  const line = text.slice(0, start).split("\n").length;
  let found = locate(fromMarkdown(text).children, line);
  let original = sameOffset;
  if (found === undefined && candidate.empty) {
    // A bare nested marker can be a lazy paragraph continuation, and one with no space after it
    // a setext underline. Probe its list context with content, but build the edit only from the
    // original, still-empty source.
    const probeAt = candidate.end;
    const probe = candidate.padding === "" ? " x" : "x";
    const probed = `${text.slice(0, probeAt)}${probe}${text.slice(probeAt)}`;
    found = locate(fromMarkdown(probed).children, line);
    if (found?.parent === undefined) return undefined;
    original = (offset) => (offset > probeAt ? offset - probe.length : offset);
  }
  if (found === undefined) return undefined;
  const quotes = found.quotes;
  const current = marker(text, found.item, quotes);
  if (current === undefined) return undefined;
  const unchanged = { end: start, map: (position: number) => position, replacement: "", start };
  const otherItem = outdent ? found.parent : found.previous;
  if (otherItem === undefined) return unchanged;
  const other = marker(text, otherItem, quotes);
  if (other === undefined) return unchanged;
  const by = outdent ? other.indent - current.indent : other.indent + other.width - current.indent;
  if (by === 0) return unchanged;

  let token = current.token;
  if (!outdent && found.list.ordered) {
    const nested = otherItem.children.at(-1);
    const first = nested?.type === "list" ? nested.children[0] : undefined;
    const compatible =
      nested?.type === "list" &&
      nested.ordered &&
      first !== undefined &&
      marker(text, first, quotes)?.token.at(-1) === token.at(-1);
    // A new ordered sublist can interrupt the parent's paragraph only when it starts at 1.
    if (!compatible) token = `1${token.at(-1)}`;
  }
  const edits: SourceEdit[] = [];
  let end = start;
  function moveItem(item: Item, head: ListMarker, by: number, token = head.token) {
    const itemEnd = item.position?.end.offset;
    if (itemEnd === undefined) return undefined;
    end = original(itemEnd);
    const itemStart = head.at - head.indentEnd;
    const nextIndent = head.indent + by;
    const nextBase = head.baseColumn + (head.needsQuoteSpace && nextIndent > 0 ? 1 : 0);
    const nextWidth = markerWidth(token, head.padding, nextBase + nextIndent);
    const continuationShift = nextIndent + nextWidth - head.indent - head.width;
    let lineStart = itemStart;
    for (const source of text.slice(itemStart, end).split("\n")) {
      const at = lineStart;
      lineStart += source.length + 1;
      if (source.trim() === "") continue;
      const indent = indentation(source, quotes);
      if (source.slice(indent.indentEnd).trim() === "") continue;
      const shift = at === itemStart ? by : continuationShift;
      if (shift !== 0) {
        const width = Math.max(0, indent.indent + shift);
        const extra = indent.needsQuoteSpace && width > 0 ? 1 : 0;
        const spaces = " ".repeat(width + extra);
        if (source.slice(indent.prefixEnd, indent.indentEnd) !== spaces) {
          edits.push({
            end: at + indent.indentEnd,
            start: at + indent.prefixEnd,
            text: spaces,
          });
        }
      }
      if (at === itemStart && token !== head.token) {
        edits.push({ end: head.at + head.token.length, start: head.at, text: token });
      }
    }
    return nextBase + nextIndent + nextWidth;
  }

  const childColumn = moveItem(found.item, current, by, token);
  if (childColumn === undefined) return undefined;
  if (outdent) {
    // Proof's lift wraps the remaining siblings in a new sublist under the lifted item.
    // Count that list from 1 so CommonMark does not read it as a lazy continuation.
    const first = found.list.children.indexOf(found.item) + 1;
    for (let index = first; index < found.list.children.length; index++) {
      const item = found.list.children[index];
      const head = marker(text, item, quotes, original);
      if (head === undefined) return undefined;
      const indent = childColumn - head.baseColumn - (head.needsQuoteSpace ? 1 : 0);
      const token = found.list.ordered ? `${index - first + 1}${head.token.at(-1)}` : head.token;
      if (moveItem(item, head, indent - head.indent, token) === undefined) return undefined;
    }
  }
  const pieces: string[] = [];
  let copied = start;
  for (const edit of edits) {
    pieces.push(text.slice(copied, edit.start), edit.text);
    copied = edit.end;
  }
  pieces.push(text.slice(copied, end));
  const replacement = pieces.join("");
  const map = (position: number) => {
    let shift = 0;
    for (const edit of edits) {
      if (position < edit.start) break;
      if (position <= edit.end) {
        const offset =
          position === edit.end
            ? edit.text.length
            : Math.min(position - edit.start, edit.text.length);
        return edit.start + shift + offset;
      }
      shift += edit.text.length - (edit.end - edit.start);
    }
    return position + shift;
  };
  return { end, map, replacement, start };
}

/** Runs after reference-picker keys. The browser owns both the edit and its undo history. */
export function textareaListKey(
  event: KeyboardEvent | ReactKeyboardEvent<HTMLTextAreaElement>,
  field: HTMLTextAreaElement
): boolean {
  const tab = event.key === "Tab" && !event.ctrlKey && !event.metaKey && !event.altKey;
  const exit = armsListTabExit(event);
  if (
    (!tab && !exit) ||
    event.defaultPrevented ||
    inputMethodKey(event) ||
    field.disabled ||
    field.readOnly ||
    field.closest('[aria-disabled="true"]') !== null
  )
    return false;
  if (exit) {
    armListTabExit(field);
    event.preventDefault();
    event.stopPropagation();
    return true;
  }
  if (isListTabExit("nativeEvent" in event ? event.nativeEvent : event)) return false;
  const edit = listTabEdit(field.value, field.selectionStart, event.shiftKey);
  if (edit === undefined) return false;
  const { selectionStart, selectionEnd, selectionDirection, scrollTop } = field;
  // Native insertText can truncate a replacement at maxLength, so refuse the whole edit.
  const maxLength = field.maxLength;
  if (
    (edit.start === edit.end && edit.replacement === "") ||
    (maxLength >= 0 &&
      field.value.length - (edit.end - edit.start) + edit.replacement.length > maxLength)
  ) {
    event.preventDefault();
    event.stopPropagation();
    return true;
  }
  // Selecting a range separates consecutive native commands into individual undo steps.
  field.setSelectionRange(edit.start, edit.end);
  const inserted = field.ownerDocument.execCommand("insertText", false, edit.replacement);
  if (inserted) {
    field.setSelectionRange(edit.map(selectionStart), edit.map(selectionEnd), selectionDirection);
    moveTheBox(field, scrollTop - field.scrollTop);
    event.preventDefault();
    event.stopPropagation();
  } else {
    field.setSelectionRange(selectionStart, selectionEnd, selectionDirection);
  }
  return inserted;
}

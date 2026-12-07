// compare-writers.ts - every pmdoc fixture written by each of this repository's Markdown writers
// at two checkouts, and each block whose writing changed between them, classified.
//
//   bun run gen/compare-writers.ts --base <checkout> --head <checkout> [--fixtures <file>]
//
// Run it from pmdoc. Each checkout is the root of a checkout of this repository with its
// dependencies installed (`bun install`); Go must be on PATH.
//
// What it compares. The fixtures are the head's testdata/fixtures.json, or the file --fixtures
// names, in the same shape (only each entry's name and pm_json are read). Each top-level block of
// each entry's pm_json is put in a document of its own, and each of those documents, and each
// entry's whole document, is written by three writers, once with the base checkout's code and once
// with the head's:
//   go        pmdoc.Render, through render_blocks_test.go's TestRenderBlocks, which runs with
//             `go test` in the checkout's pmdoc;
//   headless  the Proof editor's headless engine (createHeadlessProof, src/lib-headless.ts), which
//             gen.ts writes the fixtures' rendered_by_milkdown with;
//   live      the Proof editor's live editor (createProofEditor, src/lib.ts), whose getMarkdown is
//             what a person's browser stores.
// Each checkout's Proof editor is imported by absolute path, so it resolves its own dependencies.
//
// How it classifies. The head may change how one shape is written, and add a blank line before a
// sublist of two kinds, and make no other edit. The shape is a list item whose first child is an
// empty paragraph and whose second is a bullet or ordered list (the shape Tab makes when it moves
// an item into an empty sub-item). A block whose writing differs between base and head is, for
// each writer:
//   empty-paragraph-sublist  when the block holds that shape anywhere inside it and nothing else
//                            in it changed: a copy of the block with each such item's empty
//                            first paragraph given the word `neutral` (neutralized) is written
//                            alike at base and head, or but for the blank lines of the next two
//                            classes;
//   ordered-blank            when the head adds a blank line between an item's words and an
//                            ordered sublist that starts at a number other than 1, which
//                            interrupts no paragraph: the ordered branch of the join rule
//                            (`nonInterruptingSublistJoin`, src/empty-list-paragraph.ts);
//   empty-sub-item-blank     when the head adds a blank line between an item's words and a
//                            sub-item written as a bare marker that holds nothing else, which
//                            interrupts no paragraph either: the join rule's empty-sub-item
//                            branch;
//   other                    for anything else, which is what the comparison is there to catch.
// An added blank line counts only before a line deeper than the nearest list marker line above it,
// so a list merely made loose is other (addedBlankKind). A block with blank lines of both kinds
// counts under the first.
// A block written alone does not show a writer's choice that rests on the block before it (the
// marker of a list after a list, the lines between two blocks), so each entry's whole document is
// compared too, by the same rules, through a neutralized copy of the whole document when it holds
// the shape: a whole writing that fails them is listed as block "whole", class other.
//
// It prints one line per differing block, then a count per writer and class, and exits 1 when
// any block is other, naming each.
import {
  copyFileSync,
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import type * as Live from "@legion/proof-editor";
import type * as DocumentJSONModule from "@legion/proof-editor/document-json";
import type { DocumentJSON } from "@legion/proof-editor/document-json";
import type * as Headless from "@legion/proof-editor/headless";
import { Window } from "happy-dom";
import type * as YProsemirror from "y-prosemirror";
import type * as Yjs from "yjs";
import { parseScriptArgs } from "./args.ts";

const usage =
  "usage: bun run gen/compare-writers.ts --base <checkout> --head <checkout> [--fixtures <file>]";
const { values } = parseScriptArgs(usage, {
  options: { base: { type: "string" }, head: { type: "string" }, fixtures: { type: "string" } },
  allowPositionals: false,
});
if (values.base === undefined || values.head === undefined) {
  console.error(usage);
  process.exit(2);
}
const checkouts = { base: resolve(values.base), head: resolve(values.head) };

type Rendering = { markdown: string } | { error: string };
type Writer = "go" | "headless" | "live";
type BlankClass = "ordered-blank" | "empty-sub-item-blank";
type Class = "empty-paragraph-sublist" | BlankClass | "other";
const writers: Writer[] = ["go", "headless", "live"];
const classes: Class[] = [
  "empty-paragraph-sublist",
  "ordered-blank",
  "empty-sub-item-blank",
  "other",
];
/** The shape whose writing the head may change, and the blank lines it may add, as the run's
 *  closing lines name them. */
const shape =
  "an item whose first child is an empty paragraph and whose second is a bullet or ordered list";
const addedBlankLines =
  "a blank line between an item's words and an ordered sublist starting past 1, or a sub-item written as a bare marker that holds nothing else";

const pmdocPath = (checkout: string, ...path: string[]) =>
  join(checkout, "packages", "envoy", "internal", "dispatch", "pmdoc", ...path);

/** Writes each document in turn, a throw being that document's rendering. */
async function renderEach(
  documents: DocumentJSON[],
  write: (doc: DocumentJSON) => string | Promise<string>
): Promise<Rendering[]> {
  const renderings: Rendering[] = [];
  for (const doc of documents) {
    try {
      renderings.push({ markdown: await write(doc) });
    } catch (error) {
      renderings.push({ error: String(error) });
    }
  }
  return renderings;
}

// The Go writer: TestRenderBlocks in pmdoc's render_blocks_test.go, this script's companion, run
// the way differential.sh runs differential_test.go. A checkout older than the script does not
// have it: that checkout runs this script's copy, put in its pmdoc so that it compiles against
// that checkout's own pmdoc, and removed again however the run ends.
const renderTest = "render_blocks_test.go";
const ownRenderTest = join(import.meta.dir, "..", renderTest);

async function renderWithGo(checkout: string, documents: DocumentJSON[]): Promise<Rendering[]> {
  const pmdoc = pmdocPath(checkout);
  const test = join(pmdoc, renderTest);
  const scratch = mkdtempSync(join(tmpdir(), "compare-writers-"));
  let copied = false;
  const cleanUp = () => {
    if (copied) {
      copied = false;
      rmSync(test, { force: true });
      console.error(`removed ${test}`);
    }
    rmSync(scratch, { recursive: true, force: true });
  };
  // A signal ends the process without running `finally`, so an interrupted run cleans up here.
  const interrupted = () => {
    cleanUp();
    process.exit(130);
  };
  process.once("SIGINT", interrupted).once("SIGTERM", interrupted);
  try {
    if (!existsSync(test)) {
      copyFileSync(ownRenderTest, test);
      copied = true;
      console.error(`copied ${ownRenderTest} to ${test} for this run`);
    }
    const input = join(scratch, "documents.json");
    const output = join(scratch, "renderings.json");
    writeFileSync(input, JSON.stringify(documents));
    // -count=1: a cached pass would run no test and write no renderings.
    const run = Bun.spawn(["go", "test", "-count=1", "-run", "^TestRenderBlocks$", "."], {
      cwd: pmdoc,
      env: {
        ...process.env,
        GOFLAGS: "-p=2",
        GOMAXPROCS: "2",
        PMDOC_RENDER_BLOCKS_IN: input,
        PMDOC_RENDER_BLOCKS_OUT: output,
      },
      stdout: "pipe",
      stderr: "inherit",
    });
    const [log, status] = await Promise.all([new Response(run.stdout).text(), run.exited]);
    if (status !== 0)
      throw new Error(`go test -run '^TestRenderBlocks$' in ${pmdoc} exited ${status}:\n${log}`);
    const results: { markdown: string; error?: string }[] = JSON.parse(
      readFileSync(output, "utf8")
    );
    return results.map((result) =>
      result.error === undefined ? { markdown: result.markdown } : { error: result.error }
    );
  } finally {
    process.off("SIGINT", interrupted).off("SIGTERM", interrupted);
    cleanUp();
  }
}

/**
 * The two Proof editor writers of one checkout. Its modules are imported by a path known only at
 * run time, so the imports cannot be static; the types are the head's.
 *
 * Both take a fixture's JSON as the headless engine's parse built it, through `documentFromJSON`:
 * `Schema.nodeFromJSON` refuses an attribute that parse writes (an image's null title,
 * src/document-json.ts).
 */
async function proofWriters(checkout: string, window: Window) {
  const proofEditor = join(checkout, "packages", "proof-editor");
  const { createHeadlessProof }: typeof Headless = await import(
    join(proofEditor, "src", "lib-headless.ts")
  );
  const { documentFromJSON }: typeof DocumentJSONModule = await import(
    join(proofEditor, "src", "document-json.ts")
  );
  const { createProofEditor }: typeof Live = await import(join(proofEditor, "src", "lib.ts"));
  // The checkout's own Yjs and y-prosemirror, the ones its editor binds: a Y.Doc of another copy
  // fails Yjs's constructor checks. Two checkouts load two copies, so Yjs warns that it "was
  // already imported"; each editor only ever meets its own.
  const { Doc }: typeof Yjs = await import(Bun.resolveSync("yjs", proofEditor));
  const { prosemirrorToYXmlFragment }: typeof YProsemirror = await import(
    Bun.resolveSync("y-prosemirror", proofEditor)
  );
  const blockSchema = JSON.parse(
    readFileSync(pmdocPath(checkout, "schema", "blocks.json"), "utf8")
  );
  const engine = await createHeadlessProof({ blockSchema });
  return {
    headless: (documents: DocumentJSON[]) =>
      renderEach(documents, (doc) =>
        engine.serializeMarkdown(documentFromJSON(engine.schema, doc))
      ),
    // A fresh editor for each document, built as tests/marks-editor.ts builds one: Dispatch's
    // margin configuration, over a Y.Doc seeded with the document, as a browser's editor is seeded
    // from the stored one. Only the window is shared.
    live: (documents: DocumentJSON[]) =>
      renderEach(documents, async (doc) => {
        const ydoc = new Doc();
        prosemirrorToYXmlFragment(
          documentFromJSON(engine.schema, doc),
          ydoc.getXmlFragment("prosemirror")
        );
        const root = window.document.createElement("div");
        window.document.body.appendChild(root);
        try {
          const handle = await createProofEditor(root as unknown as HTMLElement, {
            heatMapMode: "hidden",
            onMarkClick: () => {},
            onMarkHover: () => {},
            user: { color: "#0369a1", name: "alice" },
            ydoc,
            blockSchema,
          });
          try {
            return handle.getMarkdown();
          } finally {
            await handle.destroy();
          }
        } finally {
          root.remove();
        }
      }),
  };
}

/** Whether `node` is an item of the shape: a list item whose first child is an empty paragraph and
 *  whose second is a bullet or ordered list. A task is one too: the head writes such a task as a
 *  plain item. */
function isEmptyParagraphSublistItem(node: DocumentJSON): boolean {
  const [first, second] = node.content ?? [];
  return (
    node.type === "list_item" &&
    first?.type === "paragraph" &&
    !first.content?.length &&
    (second?.type === "bullet_list" || second?.type === "ordered_list")
  );
}

function holdsEmptyParagraphSublist(node: DocumentJSON): boolean {
  return isEmptyParagraphSublistItem(node) || (node.content ?? []).some(holdsEmptyParagraphSublist);
}

/**
 * `node` with the shape taken out: each item of that shape has the word `neutral` in its first
 * paragraph. The head may change how those items are written and nothing else, so the rest of the
 * block, written in this copy, must not change: a block whose copy changes is other, though it
 * holds the shape. With words, such an item takes the blank line the join rule puts between words
 * and a sublist that interrupts no paragraph, which the classes of an added blank line allow.
 */
function neutralized(node: DocumentJSON): DocumentJSON {
  if (node.content === undefined) return node;
  const content = node.content.map(neutralized);
  if (isEmptyParagraphSublistItem(node))
    content[0] = { ...content[0], content: [{ type: "text", text: "neutral" }] };
  return { ...node, content };
}

// A line may open with the containers around a list: an indent, a blockquote's `>`, a footnote
// definition's label (`[^a]: * a`).
const containers = String.raw`(?:[>\s]|\[\^[^\]]+\]:)*`;
const marker = String.raw`(?:[*+-]|\d{1,9}[.)])`;
const bareMarkerLine = new RegExp(`^${containers}${marker}$`);
const listMarkerLine = new RegExp(`^${containers}${marker}(?: |$)`);
const orderedMarkerLine = new RegExp(String.raw`^${containers}(\d{1,9})[.)](?: |$)`);
const leadingContainers = new RegExp(`^${containers}`);
const blankLine = /^[>\s]*$/;

/** How far in a line's own content starts: the width of the containers and indent before it. */
const depth = (line: string) => leadingContainers.exec(line)?.[0].length ?? 0;

/**
 * Whether the bare-marker sub-item on `lines[at]` holds nothing after its empty paragraph: the
 * next line that is not blank stands no deeper than its marker, or there is none.
 */
function holdsNothingElse(lines: string[], at: number): boolean {
  const next = lines.slice(at + 1).find((line) => !blankLine.test(line));
  return next === undefined || depth(next) <= depth(lines[at]);
}

/**
 * The class of the blank line `lines[at]`, when the head's join rule adds it
 * (`nonInterruptingSublistJoin`, src/empty-list-paragraph.ts): it follows a line of an item's
 * words, and the line after it is deeper than the nearest list marker line above it, so it opens
 * that item's sublist. A sublist that interrupts no paragraph would read back as more of the
 * words without it: one that starts at a number other than 1 (ordered-blank), or one whose first
 * line is a bare marker that holds nothing else (empty-sub-item-blank). Undefined for any other
 * line.
 */
function addedBlankKind(lines: string[], at: number): BlankClass | undefined {
  const before = lines[at - 1];
  const after = lines[at + 1];
  if (
    !blankLine.test(lines[at]) ||
    before === undefined ||
    blankLine.test(before) ||
    bareMarkerLine.test(before) ||
    after === undefined
  )
    return undefined;
  let item = at - 1;
  while (item >= 0 && !listMarkerLine.test(lines[item])) item--;
  if (item < 0 || depth(after) <= depth(lines[item])) return undefined;
  const start = orderedMarkerLine.exec(after)?.[1];
  if (start !== undefined && Number(start) !== 1) return "ordered-blank";
  if (bareMarkerLine.test(after) && holdsNothingElse(lines, at + 1)) return "empty-sub-item-blank";
  return undefined;
}

/**
 * The class of the blank lines head's writing adds to base's - the class of the first, each of
 * them one that addedBlankKind allows - or undefined when it is not base's with such lines added.
 */
function addedBlanks(base: Rendering, head: Rendering): BlankClass | undefined {
  if (!("markdown" in base && "markdown" in head)) return undefined;
  const want = base.markdown.split("\n");
  const got = head.markdown.split("\n");
  let first: BlankClass | undefined;
  let next = 0;
  for (let index = 0; index < got.length; index++) {
    if (got[index] === want[next]) {
      next++;
      continue;
    }
    const kind = addedBlankKind(got, index);
    if (kind === undefined || got[index + 1] !== want[next]) return undefined;
    first ??= kind;
  }
  return next === want.length ? first : undefined;
}

const show = (rendering: Rendering) =>
  "error" in rendering
    ? `error ${JSON.stringify(rendering.error)}`
    : JSON.stringify(rendering.markdown);

/**
 * The class of a writing that differs between base and head, given the writings of its
 * neutralized copy where it holds the shape.
 */
function classify(
  base: Rendering,
  head: Rendering,
  neutral: { base: Rendering; head: Rendering } | undefined
): Class {
  if (neutral === undefined) return addedBlanks(base, head) ?? "other";
  const alike =
    show(neutral.base) === show(neutral.head) ||
    addedBlanks(neutral.base, neutral.head) !== undefined;
  return alike ? "empty-paragraph-sublist" : "other";
}

const fixturesPath = values.fixtures
  ? resolve(values.fixtures)
  : pmdocPath(checkouts.head, "testdata", "fixtures.json");
type Fixture = { name: string; pm_json: DocumentJSON };
const fixtures: Fixture[] = JSON.parse(readFileSync(fixturesPath, "utf8"));
// Every document written, in one list each writer takes whole: per entry its whole document, then
// each of its blocks alone, and after them all the neutralized copy of each whole document and
// each block holding the shape (`neutral`, its index in that list). Every block of every entry is
// written, not only the blocks of an entry whose whole writing differs: a run writes about 2,200
// documents per checkout in under a minute, most of it in the live editor (a fresh editor for
// each), and each checkout's `go test` takes 1.5 s with its build cached (9 s without).
type Unit = { entry: string; block: number | "whole"; doc: DocumentJSON; neutral?: number };
const units: Unit[] = fixtures.flatMap(({ name, pm_json }) => [
  { entry: name, block: "whole" as const, doc: pm_json },
  ...(pm_json.content ?? []).map((block, index) => ({
    entry: name,
    block: index,
    doc: { type: "doc", content: [block] },
  })),
]);
const documents = units.map((unit) => unit.doc);
for (const unit of units) {
  if (holdsEmptyParagraphSublist(unit.doc))
    unit.neutral = documents.push(neutralized(unit.doc)) - 1;
}

// One happy-dom window serves every editor of both checkouts; it is the global one, as
// tests/dom-window.ts installs it, because the editor draws from `globalThis.document`.
const window = new Window();
Object.assign(globalThis, { document: window.document, window });
const proof = {
  base: await proofWriters(checkouts.base, window),
  head: await proofWriters(checkouts.head, window),
};

const renderings = {} as Record<Writer, { base: Rendering[]; head: Rendering[] }>;
for (const writer of writers) {
  const sides = {} as { base: Rendering[]; head: Rendering[] };
  for (const side of ["base", "head"] as const) {
    const started = performance.now();
    sides[side] =
      writer === "go"
        ? await renderWithGo(checkouts[side], documents)
        : await proof[side][writer](documents);
    const seconds = ((performance.now() - started) / 1000).toFixed(1);
    console.error(`${writer} ${side}: ${documents.length} documents in ${seconds} s`);
  }
  renderings[writer] = sides;
}
await window.happyDOM.close();

const counts = Object.fromEntries(
  writers.map((writer) => [writer, Object.fromEntries(classes.map((name) => [name, 0]))])
) as Record<Writer, Record<Class, number>>;
// Blocks a writer refuses at both checkouts alike: no difference, but nothing compared either.
const refusedByBoth: Record<Writer, number> = { go: 0, headless: 0, live: 0 };
const failures: string[] = [];
// Each writer's blocks are listed first, then its whole documents, as their units stand in order.
const blocksFirst = [...units.entries()].sort(
  ([, left], [, right]) => Number(left.block === "whole") - Number(right.block === "whole")
);
for (const writer of writers) {
  const { base, head } = renderings[writer];
  for (const [index, unit] of blocksFirst) {
    if (show(base[index]) === show(head[index])) {
      if ("error" in base[index] && unit.block !== "whole") refusedByBoth[writer]++;
      continue;
    }
    const { neutral } = unit;
    const kind = classify(
      base[index],
      head[index],
      neutral === undefined ? undefined : { base: base[neutral], head: head[neutral] }
    );
    // A whole document is listed only when it fails: each of its blocks that changed is listed.
    if (unit.block === "whole" && kind !== "other") continue;
    counts[writer][kind]++;
    // A block holding the shape whose neutralized copy changed shows that copy's writing too.
    const neutralChange =
      neutral !== undefined && kind === "other"
        ? ` neutralized base ${show(base[neutral])} head ${show(head[neutral])}`
        : "";
    console.log(
      `${unit.entry} block ${unit.block} ${writer} ${kind} base ${show(base[index])} head ${show(head[index])}${neutralChange}`
    );
    if (kind === "other") failures.push(`${unit.entry} block ${unit.block} (${writer})`);
  }
}

const blocks = units.length - fixtures.length;
const shapeBlocks = units.filter((unit) => unit.block !== "whole" && unit.neutral !== undefined);
console.log(
  `\nsummary: ${blocks} blocks of ${fixtures.length} entries, ${shapeBlocks.length} of them holding ${shape}`
);
console.log(`  base ${checkouts.base}\n  head ${checkouts.head}`);
for (const writer of writers) {
  const line = classes.map((name) => `${name} ${counts[writer][name]}`).join(", ");
  console.log(`  ${writer}: ${line}; refused at both: ${refusedByBoth[writer]}`);
}
if (failures.length > 0) {
  console.log(
    `\nFAIL: ${failures.length} changed other than in a block holding ${shape} or by ${addedBlankLines}:`
  );
  for (const failure of failures) console.log(`  ${failure}`);
  process.exit(1);
}
console.log(`\nOK: every change is in a block holding ${shape} or is ${addedBlankLines}`);
process.exit(0);

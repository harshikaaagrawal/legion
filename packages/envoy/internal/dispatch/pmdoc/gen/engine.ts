import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { join } from "node:path";
import { type BlockIdGenerator, createHeadlessProof } from "@legion/proof-editor/headless";
import type { Schema } from "prosemirror-model";
import { Transform } from "prosemirror-transform";
import { initProseMirrorDoc, updateYFragment, yXmlFragmentToProsemirrorJSON } from "y-prosemirror";
import * as Y from "yjs";

/** The block schema the document service embeds and serves (pmdoc's schema/blocks.json), which a
 *  browser's editor is built with. */
export function readBlockSchema() {
  return JSON.parse(readFileSync(join(import.meta.dir, "..", "schema", "blocks.json"), "utf8"));
}

export function createEngine(readOnly: boolean, blockId: BlockIdGenerator) {
  return createHeadlessProof({ blockSchema: readBlockSchema(), readOnly, blockId });
}

export async function createMarkdownReader(readOnly = false) {
  let blockNumber = 0;
  const engine = await createEngine(readOnly, () => `b-${String(++blockNumber).padStart(6, "0")}`);
  return {
    schema: engine.schema,
    readMarkdown(markdown: string) {
      blockNumber = 0;
      try {
        return { pm: engine.parseMarkdown(markdown).toJSON() };
      } catch (error) {
        return { err: String(error) };
      }
    },
  };
}

export function decodeUpdate(schema: Schema, update: string) {
  const ydoc = new Y.Doc();
  Y.applyUpdate(ydoc, Buffer.from(update, "base64"));
  // y-prosemirror builds each node with the schema, so an attribute the live document lacks
  // takes the schema's default.
  const root = yXmlFragmentToProsemirrorJSON(ydoc.getXmlFragment("prosemirror"));
  return schema.nodeFromJSON(root).toJSON();
}

export function editUpdate(schema: Schema, update: string): Uint8Array {
  const ydoc = new Y.Doc();
  Y.applyUpdate(ydoc, Buffer.from(update, "base64"));
  // The fixture's writer uses client 1. Use a fixed second client so the edited update's bytes
  // are repeatable. A manually supplied update can already contain client 2.
  ydoc.clientID = 2;
  while (ydoc.store.clients.has(ydoc.clientID)) ydoc.clientID++;
  const fragment = ydoc.getXmlFragment("prosemirror");
  const { doc, meta } = initProseMirrorDoc(fragment, schema);
  const tr = new Transform(doc);

  // The end of the text of the first node of type: a textblock's last position, or a cell's
  // paragraph's.
  const textEnd = (type: string) => {
    let end = -1;
    tr.doc.descendants((child, position) => {
      if (end < 0 && child.type.name === type) {
        end = position + child.nodeSize - (child.isTextblock ? 1 : 2);
      }
      return end < 0;
    });
    if (end < 0) {
      throw new Error(`no ${type} in the document`);
    }
    return end;
  };
  tr.insert(textEnd("table_header"), schema.text("x"));
  tr.insert(textEnd("table_cell"), schema.text("y"));
  tr.insert(textEnd("code_block"), schema.text("z"));
  let image = -1;
  tr.doc.descendants((child, position) => {
    if (image < 0 && child.type.name === "image") {
      image = position;
    }
    return image < 0;
  });
  if (image < 0) {
    throw new Error("no image in the document");
  }
  tr.setNodeMarkup(image, undefined, { ...tr.doc.nodeAt(image)?.attrs, alt: "alt2" });
  ydoc.transact(() => updateYFragment(ydoc, fragment, tr.doc, meta));
  return Y.encodeStateAsUpdate(ydoc);
}

export async function entityNames(): Promise<string[]> {
  // Follow the engine's own dependencies, not the copy this directory would resolve.
  let from = createRequire(import.meta.path).resolve("@legion/proof-editor");
  for (const name of [
    "remark-parse",
    "mdast-util-from-markdown",
    "micromark",
    "decode-named-character-reference",
    "character-entities",
  ]) {
    from = createRequire(from).resolve(name);
  }
  // Resolution above picks the module at runtime, so a static import cannot name it.
  const { characterEntities } = (await import(from)) as {
    characterEntities: Record<string, string>;
  };
  return Object.keys(characterEntities);
}

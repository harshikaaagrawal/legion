/**
 * Editor-free builder for the Proof ProseMirror schema: builds no `Editor` and no `EditorView`.
 * Both `@legion/proof-editor/display` (`createDisplaySchema`) and `@legion/proof-editor/headless`
 * (`createHeadlessProof`) build their schema here, so the rank order has one source.
 */

import { editorViewCtx, marksCtx, nodesCtx, remarkStringifyOptionsCtx } from "@milkdown/core";
import { Clock, Container, Ctx } from "@milkdown/ctx";
import { schema as commonmarkSchema, linkSchema } from "@milkdown/preset-commonmark";
import { schema as gfmSchema } from "@milkdown/preset-gfm";
import {
  type DOMOutputSpec,
  type Mark,
  type Node as ProseMirrorNode,
  Schema,
} from "@milkdown/prose/model";
import { codeBlockExtPlugins } from "proof-sdk-upstream/src/editor/schema/code-block-ext";
import { frontmatterSchema } from "proof-sdk-upstream/src/editor/schema/frontmatter";
import { proofMarkPlugins } from "proof-sdk-upstream/src/editor/schema/proof-marks";
import type { Options as RemarkStringifyOptions } from "remark-stringify";
import { relaxAskContentCheck } from "./ask-content";
import { type BlockSchema, blockSchemaPlugins, type HostBlockRenderer } from "./block-schema";
import { configureDispatchLinks } from "./dispatch-links";
import { dispatchMarkPlugins } from "./dispatch-marks";
import { blockIdSchemas } from "./editor/schema/block-ids";
import { sublistOnMarkerLineSchema } from "./empty-list-paragraph";

/** The mark Go puts over the words a search matched in a snippet's tree
 *  (`pmdoc.DisplayHighlightMark`). It is a mark of the display tree alone: no document stores
 *  it, no write accepts it, and Proof's editing schema therefore has no mark for it. */
export const DISPLAY_HIGHLIGHT_MARK = "searchHighlight";

export interface DisplaySchemaOptions {
  /** Typed block schema fetched from the document service before construction. */
  blockSchema?: BlockSchema;
  /** Renders a host-owned typed block node when the schema declares `render: "host"`. */
  renderBlock?: HostBlockRenderer;
  /** When supplied, appends `DISPLAY_HIGHLIGHT_MARK` (`"searchHighlight"`) to the schema's marks
   *  with this `toDOM` renderer so display trees carrying server search highlights decode and
   *  serialize through the same schema. */
  searchHighlightToDOM?: (mark: Mark, inline: boolean) => DOMOutputSpec;
}

export type MarkdownParsedSpec = {
  readonly parseMarkdown?: { readonly runner: (...args: never[]) => void };
};

export interface ProofSchemaOptions extends DisplaySchemaOptions {
  /** Optional wrapper applied to each materialized node and mark spec before building `Schema`
   *  (used by `./lib-headless.ts` to count `openMark` calls without patching Milkdown). */
  wrapSpec?: <Spec extends MarkdownParsedSpec>(spec: Spec) => Spec;
  /** Supplies the `doc` read off the minimal `editorViewCtx` stub (used by `./lib-headless.ts`
   *  during markdown serialization, where some schema serializers inspect the last block). */
  viewDoc?: () => ProseMirrorNode | null;
}

/** Builds the Proof ProseMirror schema with no Milkdown `Editor` and no `EditorView`. */
export async function createProofSchema(options: ProofSchemaOptions = {}): Promise<Schema> {
  const ctx = new Ctx(new Container(), new Clock());

  // These slices are normally injected by Milkdown's init plugin. We only need enough
  // context for schema plugins to materialize their node/mark specs.
  ctx.inject(nodesCtx, []);
  ctx.inject(marksCtx, []);
  ctx.inject(remarkStringifyOptionsCtx, { handlers: {}, encode: [] } as RemarkStringifyOptions);

  // Some schema serializers reference the editor view (e.g. paragraph serialization
  // checks if the node is the last block). Provide a minimal stub updated per
  // serialization run to avoid ctx lookup errors when no view exists.
  const viewDoc = options.viewDoc ?? (() => null);
  ctx.inject(editorViewCtx, {
    state: {
      get doc() {
        return viewDoc();
      },
    },
  } as never);

  const plugins = [
    // First, as the live editor uses it (./lib.ts), so `link` is the first mark the schema ranks.
    // ProseMirror nests a text's marks in the order the schema ranks them, so with `link` first a
    // link whose words hold emphasis, strong, code or strikethrough is one link mark around them,
    // drawn as one anchor, rather than an anchor for each run. Go's markdown writer ranks `link` 0
    // too (`renderMarkRank` in packages/envoy/internal/dispatch/pmdoc/marks.go).
    ...linkSchema,
    ...commonmarkSchema,
    ...gfmSchema,
    // Frontmatter must be registered after commonmark so `---` parses as YAML.
    ...frontmatterSchema,
    ...codeBlockExtPlugins,
    ...(options.blockSchema ? blockSchemaPlugins(options.blockSchema, options.renderBlock) : []),
    ...blockIdSchemas,
    // After the block-id schemas, as the live editor installs it (./lib.ts): a list item that
    // opens with an empty paragraph is written as ./empty-list-paragraph.ts says.
    ...sublistOnMarkerLineSchema,
    // Some schema nodes reference proof marks (e.g. code_block allows them).
    ...proofMarkPlugins,
    ...dispatchMarkPlugins,
  ].flat();

  // Each plugin runs once, at its first place, as the live editor's `use` keeps a plugin used
  // twice: the preset's own `linkSchema` in `commonmarkSchema` registers nothing new, and `link`
  // keeps rank 0.
  for (const plugin of new Set(plugins)) {
    const runner = plugin(ctx);
    if (typeof runner === "function") {
      await runner();
    }
  }

  configureDispatchLinks(ctx);
  const wrap = options.wrapSpec;
  const nodes = Object.fromEntries(
    (ctx.get(nodesCtx) as [string, MarkdownParsedSpec][]).map(([name, spec]) => [
      name,
      wrap ? wrap(spec) : spec,
    ])
  );
  const marks: Record<string, unknown> = Object.fromEntries(
    (ctx.get(marksCtx) as [string, MarkdownParsedSpec][]).map(([name, spec]) => [
      name,
      wrap ? wrap(spec) : spec,
    ])
  );
  if (options.searchHighlightToDOM !== undefined) {
    marks[DISPLAY_HIGHLIGHT_MARK] = { toDOM: options.searchHighlightToDOM };
  }
  const schema = new Schema({ nodes: nodes as never, marks: marks as never });
  // An ask or a decision a live document holds off its content rule is built, not refused
  // (./ask-content.ts).
  relaxAskContentCheck(schema);
  return schema;
}

/** Builds the Proof schema for display rendering with no editor and no collaboration modules. */
export async function createDisplaySchema(options: DisplaySchemaOptions = {}): Promise<Schema> {
  return createProofSchema(options);
}

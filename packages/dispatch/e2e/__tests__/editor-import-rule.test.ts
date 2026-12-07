import { expect, test } from "bun:test";
import { copyFileSync, mkdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories";
import * as ts from "typescript";
import { rowLimit, runBounded } from "./bounded-subprocess";

// The web app reaches the editor stack - ProseMirror, Yjs, y-prosemirror, y-protocols, Milkdown,
// Hocuspocus - only through `@legion/proof-editor`, and `bun run lint` in packages/dispatch holds
// it to that: Biome's `noRestrictedImports` (the root `biome.json`) in every override under
// web/src, which features/doc/editor.ts, the editor widget module, alone is allowed past, and
// `web/scripts/check-editor-imports.ts` for the forms Biome does not read. Each row plants files
// in a tree of its own that holds what the lint reads - the root's biome.json, this package's
// package.json and the check, and its node_modules - and runs the lint's own commands there.

const dispatch = fileURLToPath(new URL("../../", import.meta.url));
/** The configuration the package's Biome reads: the repository root's. */
const BIOME_CONFIG = fileURLToPath(new URL("../../../../biome.json", import.meta.url));
const CHECK = "web/scripts/check-editor-imports.ts";
const scratch = temporaryDirectories("editor-import-rule");

/** One module of each banned family, a subpath of one among them. */
const FAMILIES = [
  "prosemirror-state",
  "prosemirror-model",
  "yjs",
  "y-prosemirror",
  "y-protocols/awareness",
  "@milkdown/core",
  "@milkdown/kit/prose/model",
  "@hocuspocus/provider",
];

/** Each form of import Biome's rule reads, as one line naming `specifier`. */
const FORMS = [
  (specifier: string, index: number) => `import { value${index} } from "${specifier}";`,
  (specifier: string, index: number) => `import type { Type${index} } from "${specifier}";`,
  (specifier: string, index: number) => `export { reexport${index} } from "${specifier}";`,
  (specifier: string, index: number) => `export const lazy${index} = () => import("${specifier}");`,
];

/** Every family in every form, one import a line: line `n` is `lines[n - 1]`. */
const EDITOR_IMPORTS = FAMILIES.flatMap((specifier, family) =>
  FORMS.map((form, kind) => form(specifier, family * FORMS.length + kind))
);

/** A file under web/src in each distinct override region of biome.json, and a test file. */
const REGIONS = [
  "features/doc/x.ts",
  "features/refs/x.ts",
  "features/doc/logic/x.ts",
  "features/doc/ui/x.tsx",
  "features/refs/AgentName.tsx",
  "features/refs/SessionName.tsx",
  "features/refs/routes.ts",
  "features/doc/x.test.ts",
];

/** A tree the lint runs in, with `files` planted under web/src; answers its packages/dispatch. */
function lintTree(files: Record<string, string>): string {
  const root = scratch();
  copyFileSync(BIOME_CONFIG, join(root, "biome.json"));
  // Biome's VCS settings read the root's ignore file; a tree without one stops the run.
  writeFileSync(join(root, ".gitignore"), "node_modules\n");
  const tree = join(root, "packages/dispatch");
  mkdirSync(join(tree, "e2e"), { recursive: true });
  mkdirSync(join(tree, dirname(CHECK)), { recursive: true });
  copyFileSync(join(dispatch, "package.json"), join(tree, "package.json"));
  copyFileSync(join(dispatch, CHECK), join(tree, CHECK));
  symlinkSync(join(dispatch, "node_modules"), join(tree, "node_modules"));
  for (const [path, text] of Object.entries(files)) {
    const file = join(tree, "web/src", path);
    mkdirSync(dirname(file), { recursive: true });
    writeFileSync(file, text);
  }
  return tree;
}

async function run(tree: string, argv: string[]): Promise<{ status: number; output: string }> {
  const { code, stderr, stdout } = await runBounded({
    argv,
    bound: "short",
    cwd: tree,
    from: import.meta.url,
  });
  return {
    output: `${stdout}${stderr}`,
    status: code,
  };
}

/** The lines of the `noRestrictedImports` diagnostics Biome reports, in order, by the file under
 *  web/src. Biome reports a file's diagnostics in no fixed order. */
async function restrictedLines(tree: string): Promise<Map<string, number[]>> {
  const { output } = await run(tree, [
    join(tree, "node_modules/.bin/biome"),
    "check",
    "--reporter=github",
    "--max-diagnostics=none",
    "web/src",
    "e2e",
  ]);
  const found = new Map<string, number[]>();
  const prefix = `${join(tree, "web/src")}/`;
  for (const match of output.matchAll(
    /^::error title=lint\/style\/noRestrictedImports,file=([^,]+),line=(\d+)/gm
  )) {
    const path = (match[1] ?? "").replace(prefix, "");
    found.set(path, [...(found.get(path) ?? []), Number(match[2])]);
  }
  for (const lines of found.values()) lines.sort((left, right) => left - right);
  return found;
}

/** The lines `1..count`. */
function linesThrough(count: number): number[] {
  return Array.from({ length: count }, (_, index) => index + 1);
}

test(
  "Biome refuses each editor library, in every import form, in each override region under web/src",
  async () => {
    const text = `${EDITOR_IMPORTS.join("\n")}\n`;
    const tree = lintTree(Object.fromEntries(REGIONS.map((path) => [path, text])));
    const found = await restrictedLines(tree);
    for (const path of REGIONS) {
      expect({ path, lines: found.get(path) }).toEqual({
        path,
        lines: linesThrough(EDITOR_IMPORTS.length),
      });
    }
  },
  rowLimit("short")
);

test(
  "the widget module imports the editor stack while every other restriction still holds there, and the agent-name modules keep their exemptions",
  async () => {
    const otherRestrictions = [
      'import { fireEvent } from "@testing-library/react";',
      'import { actorLabel } from "@legion/contracts";',
      'import { AGENT_LIVE_PATH } from "../../app-route-paths";',
    ];
    const agentImports = [
      'import { fireEvent } from "@testing-library/react";',
      'import { actorLabel } from "@legion/contracts";',
      'import { AGENT_LIVE_PATH } from "../../app-route-paths";',
    ];
    const widget = [...EDITOR_IMPORTS, ...otherRestrictions];
    const exempt = ["features/refs/AgentName.tsx", "features/refs/SessionName.tsx"];
    const tree = lintTree({
      "features/doc/editor.ts": `${widget.join("\n")}\n`,
      ...Object.fromEntries(exempt.map((path) => [path, `${agentImports.join("\n")}\n`])),
      "features/refs/routes.ts": `${agentImports.join("\n")}\n`,
      // The same imports where no exemption applies: each is refused.
      "features/refs/y.ts": `${agentImports.join("\n")}\n`,
    });
    const found = await restrictedLines(tree);
    const first = EDITOR_IMPORTS.length + 1;
    expect(found.get("features/doc/editor.ts")).toEqual([first, first + 1, first + 2]);
    for (const path of [...exempt, "features/refs/routes.ts"]) {
      expect({ path, lines: found.get(path) }).toEqual({ path, lines: [1] });
    }
    expect(found.get("features/refs/y.ts")).toEqual([1, 2, 3]);
  },
  rowLimit("short")
);

test(
  "bun run lint passes a tree whose one editor import is the widget module's",
  async () => {
    const tree = lintTree({
      "features/doc/editor.ts": 'export type { Doc } from "yjs";\n',
      "features/refs/x.ts": 'export type { YDoc } from "@legion/proof-editor";\n',
    });
    const { output, status } = await run(tree, [process.execPath, "run", "lint"]);
    expect({ output, status }).toMatchObject({ status: 0 });
    expect(output).toContain("editor-import-rule: read 1 files under web/src, 0 forbidden imports");
  },
  rowLimit("short")
);

// Biome 2.5.15's rule reads no import type node and passes a CommonJS `require`, so these forms
// are the check's alone: each planted by itself, Biome passes it and the check fails the lint.
for (const [path, text] of [
  ["features/refs/_probe_type.ts", 'export type Bad = import("yjs").Doc;\n'],
  ["features/refs/_probe_type.cts", 'export type Bad = import("yjs").Doc;\n'],
  ["features/refs/_probe_cjs.cjs", 'module.exports = require("yjs");\n'],
] as const) {
  test(
    `bun run lint refuses ${path}'s ${text.trim()}`,
    async () => {
      const tree = lintTree({ [path]: text });
      const { output, status } = await run(tree, [process.execPath, "run", "lint"]);
      expect(status).not.toBe(0);
      expect(output).toContain(`web/src/${path}:1:`);
      expect(output).toContain('editor-import-rule: forbidden import "yjs"');
    },
    rowLimit("short")
  );
}

// `bun run lint` names each file it refuses. Biome prints 20 diagnostics unless it is told
// otherwise, and in the real tree its warnings fill that budget before an error is printed: the
// run counts the error ("Found 3 errors") and names no file for it. One forbidden import in each
// of more files than that budget stands for any tree whose warnings fill it.
test(
  "bun run lint names every file that holds a forbidden import, past Biome's default diagnostic limit",
  async () => {
    const planted = Array.from({ length: 21 }, (_, index) => `features/refs/_probe_${index}.ts`);
    const tree = lintTree(Object.fromEntries(planted.map((path) => [path, 'import "yjs";\n'])));
    const { output, status } = await run(tree, [process.execPath, "run", "lint"]);
    expect(status).not.toBe(0);
    expect(planted.filter((path) => !output.includes(`web/src/${path}:1:`))).toEqual([]);
  },
  rowLimit("short")
);

/** Whether `name` is one of the editor stack's packages. */
function isEditorLibrary(name: string): boolean {
  return /^(?:prosemirror-|yjs$|y-prosemirror$|y-protocols$|@milkdown\/|@hocuspocus\/)/.test(name);
}

test("packages/dispatch/package.json declares no banned editor library", () => {
  const manifest = JSON.parse(readFileSync(join(dispatch, "package.json"), "utf8")) as Record<
    string,
    Record<string, string> | undefined
  >;
  const declared = ["dependencies", "devDependencies", "peerDependencies", "optionalDependencies"]
    .flatMap((field) => Object.keys(manifest[field] ?? {}))
    .sort();
  // The manifest's declarations were read: a manifest that declares nothing proves nothing.
  expect(declared).toContain("@legion/proof-editor");
  expect(declared.filter(isEditorLibrary)).toEqual([]);
});

test("no file under packages/dispatch/web declares DocumentJSON and its consumers import @legion/proof-editor/document-json", () => {
  const web = join(dispatch, "web");
  const declarations: string[] = [];
  const importers = new Set<string>();
  let read = 0;
  for (const path of new Bun.Glob("**/*.{ts,tsx,mts,cts}").scanSync({ cwd: web })) {
    if (path.split("/").some((part) => part === "node_modules" || part.startsWith("dist"))) {
      continue;
    }
    const source = ts.createSourceFile(
      path,
      readFileSync(join(web, path), "utf8"),
      ts.ScriptTarget.Latest
    );
    read += 1;
    for (const statement of source.statements) {
      if (
        (ts.isInterfaceDeclaration(statement) || ts.isTypeAliasDeclaration(statement)) &&
        statement.name.text === "DocumentJSON"
      ) {
        declarations.push(path);
      }
      if (
        ts.isImportDeclaration(statement) &&
        ts.isStringLiteral(statement.moduleSpecifier) &&
        statement.moduleSpecifier.text === "@legion/proof-editor/document-json" &&
        statement.importClause?.namedBindings !== undefined &&
        ts.isNamedImports(statement.importClause.namedBindings) &&
        statement.importClause.namedBindings.elements.some(
          (element) => element.name.text === "DocumentJSON"
        )
      ) {
        importers.add(path);
      }
    }
  }
  expect(read).toBeGreaterThan(0);
  expect(declarations).toEqual([]);
  for (const consumer of [
    "src/features/refs/markdown-parse.worker.ts",
    "src/__tests__/pmdoc-fixtures.ts",
    "src/features/refs/markdown-serializer.ts",
    "src/features/refs/parse-worker-fixture.ts",
  ]) {
    expect({ consumer, imports: importers.has(consumer) }).toEqual({ consumer, imports: true });
  }
});

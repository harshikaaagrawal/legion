/**
 * c-chunk of dispatch://INFRA-5702 (R14 and R22, amending dispatch://INFRA-3946 R12): which
 * chunks today's pages fetch, which chunks Dashboard fetches, and which of the new page's modules
 * each holds. It also says which chunks hold ECharts, and which chunk holds each route's page.
 *
 * `bun web/scripts/today-chunks.ts <outDir>` reads a build made with `--manifest`, its `<outDir>`
 * read as Vite reads `--outDir`: a relative path is below `web/`, Vite's root. It reads
 * `<outDir>/.vite/manifest.json` for each chunk's static and dynamic imports, and each chunk's
 * source map (`<outDir>/source-maps/<chunk>.js.map`, which every build writes) for the modules the
 * chunk holds. It reads the maps, not strings in the chunks, because a minified chunk keeps no
 * module's name, while its map's `sources` list every module whose code the chunk holds (a module
 * tree-shaken away is left out). It finds the chunks by the manifest's `src` keys and
 * `isEntry`/`isDynamicEntry`, never by a hashed file name.
 *
 * It prints two sets, each chunk with its size in bytes, the ECharts chunks of rule (4) in the
 * same form, and a line for each route of rule (5):
 *
 * (1) Today's pages: every chunk the entry chunk reaches through its static and its dynamic
 *     imports, transitively, following no import into the new page's chunk (`IssueOutlinePage`)
 *     or the Dashboard chunk (`DashboardTab`). No chunk of this set holds the new page's word list
 *     (`page-words.ts` and its `page-words-*.ts` part files), `page-structure.ts`, `RowText.tsx`,
 *     the new page's own rules (`waiting.ts`, `decision-review.ts`, which the Dashboard chunk
 *     reads, and `verification-filter/statement-state.ts`) or the model (`tree-drafts.ts`,
 *     `issue-tree.ts`, `useIssueTree.ts`). The rules Dashboard shares with today's pages live in
 *     `statement-rules.ts`, `first-line.ts` and `target-naming.ts`, which import no model module,
 *     so this set may hold them.
 * (2) The Dashboard chunk: `DashboardTab` with every chunk it imports statically, transitively.
 *     This set holds `page-words.ts` and `RowText.tsx`, and holds no `issue-tree.ts`,
 *     `useIssueTree.ts` or `tree-drafts.ts`.
 *
 * (3) Neither set holds a module under `features/issue-page/threads/`, Threads' own folder
 *     (dispatch://INFRA-5704/spec#b-r-today-unchanged). This rule holds in every run.
 *
 * (4) The ECharts chunks: each `.js` chunk of the manifest whose source map lists a module below
 *     `/node_modules/echarts/` or `/node_modules/zrender/`, matched anywhere in the module's path,
 *     since Bun installs a package at
 *     `node_modules/.bun/<package>@<version>/node_modules/<package>/`. None of them is in the set
 *     of chunks the entry chunks reach through their static and dynamic imports, transitively,
 *     without entering the Delivery page's chunk (`DeliveryPage`): only that chunk and the chunks
 *     reached only through it may hold ECharts. Their raw bytes sum to at most 600,000. At least
 *     one chunk holds ECharts, since the Delivery page draws its timeline with it, so a build in
 *     which none does means the rule read nothing. This rule holds in every run.
 *
 * (5) Every route of `ROUTES` (`web/src/route-data.ts`) loads as its entry says, judged from the
 *     HTML entry chunk (`index.html`'s), the one the first load runs: an entry chunk the build
 *     emits for a module the app loads later, such as the RUM SDK's (`vite.config.ts`), is no part
 *     of the first load. A `lazy` route's `src/<module>` is in the source map of a chunk that the
 *     HTML entry chunk reaches only through a dynamic import, and in no chunk it imports
 *     statically, transitively, itself included (the first load does not download its page), and
 *     an `eager` route's `src/<module>` is no dynamic entry and is in the source map of a chunk the
 *     HTML entry chunk imports statically, transitively, itself included (its page is there at the
 *     first load). It prints one line for each route, with the chunk that holds its page, and a
 *     run that reads no route, or a manifest with no HTML entry chunk, breaks. This rule holds in
 *     every run.
 *
 * `bun web/scripts/today-chunks.ts --modules <outDir>` (c-today-files of dispatch://INFRA-5704)
 * prints the same sets, and under each chunk every module its source map lists, by its path below
 * the repository's root where it is under that root, as `git diff --numstat` names a file. A run
 * with no option prints the sets alone.
 *
 * It exits 1 naming the module and the chunk where a rule breaks, for rule (4) the chunk and its
 * bytes, and for rule (5) the route.
 */
import { readFileSync, statSync } from "node:fs";
import { basename, join, resolve } from "node:path";
import { ROUTES, type RouteEntry } from "../src/route-data";

/** Vite's root, which a relative `--outDir` is below. */
const WEB_DIR = resolve(import.meta.dir, "..");

/** Vite's root is `web/`, so a manifest's `src` is a path below `web/`. */
const NEW_PAGE_SRC = "src/features/issue-page/IssueOutlinePage.tsx";
const DASHBOARD_SRC = "src/features/dashboard/DashboardTab.tsx";
const DELIVERY_SRC = "src/features/delivery/DeliveryPage.tsx";

/** Where a module of the new page sits in a source path a map resolves to. */
const ISSUE_PAGE_DIR = "/web/src/features/issue-page/";

/** Rule (1): the modules of `features/issue-page/` that no chunk of today's pages holds. */
const NOT_ON_TODAY: readonly string[] = [
  "page-words.ts",
  "page-structure.ts",
  "RowText.tsx",
  "waiting.ts",
  "decision-review.ts",
  "tree-drafts.ts",
  "issue-tree.ts",
  "useIssueTree.ts",
  "verification-filter/statement-state.ts",
];
/** Rule (1): a part file of the new page's word list. */
const PAGE_WORDS_PART = /^page-words-[^/]+\.ts$/;

/** Rule (2): the modules of `features/issue-page/` the Dashboard chunk's set holds, and never. */
const ON_DASHBOARD: readonly string[] = ["page-words.ts", "RowText.tsx"];
const NOT_ON_DASHBOARD: readonly string[] = ["issue-tree.ts", "useIssueTree.ts", "tree-drafts.ts"];

/** Rule (3): the folder of Threads' own modules, below `features/issue-page/`, which no chunk of
 *  either set holds. */
const THREADS_DIR = "threads/";

/** Rule (4): where a module of ECharts, or of zrender, the renderer ECharts draws with, sits in a
 *  source path a map resolves to. Bun installs each package below
 *  `node_modules/.bun/<package>@<version>/`, so the part is matched anywhere in the path. */
const ECHARTS_DIRS: readonly string[] = ["/node_modules/echarts/", "/node_modules/zrender/"];
/** Rule (4): the most raw bytes the ECharts chunks hold together. */
const ECHARTS_MAX_BYTES = 600_000;

/** Rule (5): `web/src/` below the repository's root, as `repoPath` prints a source, since a
 *  route's `module` is a path below `web/src/`. */
const ROUTE_MODULE_DIR = "packages/dispatch/web/src/";

/** The option, before the out dir, that prints under each chunk every module its map lists. */
const MODULES_OPTION = "--modules";

/** Whether this run prints each chunk's modules: the script run with `MODULES_OPTION` first. */
const LISTS_MODULES = import.meta.main && process.argv[2] === MODULES_OPTION;

/** The repository's root, which a module is printed below: `web/` is `packages/dispatch/web/`. */
const REPO_DIR = resolve(WEB_DIR, "..", "..", "..");

/** The fields of a manifest chunk this script reads. */
export interface ManifestChunk {
  file: string;
  src: string | null;
  isEntry: boolean;
  isDynamicEntry: boolean;
  imports: string[];
  dynamicImports: string[];
}

interface Chunk {
  /** The manifest's key. */
  key: string;
  file: string;
  src: string | null;
  bytes: number;
  /** Each module of `features/issue-page/` the chunk holds, as its path below that directory. */
  issuePageModules: string[];
  /** Each module the chunk's source map lists, in its order, as `repoPath` prints it. */
  modules: string[];
  /** Whether the chunk's source map lists a module of ECharts or zrender (`ECHARTS_DIRS`). */
  holdsECharts: boolean;
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((item) => typeof item === "string");
}

function readJson(path: string): unknown {
  let text: string;
  try {
    text = readFileSync(path, "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      throw new Error(`${path} does not exist: build with --manifest into this out dir`);
    }
    throw error;
  }
  return JSON.parse(text);
}

function readManifest(outDir: string): Map<string, ManifestChunk> {
  const path = join(outDir, ".vite", "manifest.json");
  const manifest = readJson(path);
  if (typeof manifest !== "object" || manifest === null) {
    throw new Error(`${path} is not a manifest of chunks`);
  }
  const chunks = new Map<string, ManifestChunk>();
  for (const [key, entry] of Object.entries(manifest)) {
    if (typeof entry !== "object" || entry === null || !("file" in entry)) {
      throw new Error(`${path}: ${key} names no file`);
    }
    const { file } = entry;
    if (typeof file !== "string") throw new Error(`${path}: ${key} names no file`);
    const imports = "imports" in entry ? entry.imports : [];
    const dynamicImports = "dynamicImports" in entry ? entry.dynamicImports : [];
    if (!isStringArray(imports) || !isStringArray(dynamicImports)) {
      throw new Error(`${path}: the imports of ${key} are not a list of chunks`);
    }
    chunks.set(key, {
      file,
      src: "src" in entry && typeof entry.src === "string" ? entry.src : null,
      isEntry: "isEntry" in entry && entry.isEntry === true,
      isDynamicEntry: "isDynamicEntry" in entry && entry.isDynamicEntry === true,
      imports,
      dynamicImports,
    });
  }
  return chunks;
}

/**
 * Each source of the map of `file`, a chunk below `assets/`, resolved to an absolute path: the
 * build moves each map to `source-maps/` and names its sources below the repository's root
 * (`sourceMapOutput` in `web/vite.config.ts`).
 */
function mapSources(outDir: string, file: string): string[] {
  const path = join(outDir, "source-maps", `${basename(file)}.map`);
  const map = readJson(path);
  if (typeof map !== "object" || map === null || !("sources" in map)) {
    throw new Error(`${path} lists no sources`);
  }
  const { sources } = map;
  if (!isStringArray(sources)) throw new Error(`${path} lists no sources`);
  const sourceRoot =
    "sourceRoot" in map && typeof map.sourceRoot === "string" ? map.sourceRoot : "";
  return sources.map((source) => resolve(REPO_DIR, sourceRoot, source));
}

/** The key of the dynamic entry whose `src` is `src`, or null where the build has none. */
function dynamicEntryKey(manifest: ReadonlyMap<string, ManifestChunk>, src: string): string | null {
  for (const [key, entry] of manifest) {
    if (entry.src === src && entry.isDynamicEntry) return key;
  }
  return null;
}

/** Every chunk `entry` imports: its static imports, then its dynamic ones. */
function allImports(entry: ManifestChunk): string[] {
  return [...entry.imports, ...entry.dynamicImports];
}

/** `roots` and every chunk they reach through `follow`, never entering a key of `stopAt`. */
function closure(
  manifest: ReadonlyMap<string, ManifestChunk>,
  roots: string[],
  follow: (entry: ManifestChunk) => string[],
  stopAt: ReadonlySet<string>
): string[] {
  const reached = new Set<string>();
  const queue = [...roots];
  for (let key = queue.pop(); key !== undefined; key = queue.pop()) {
    if (reached.has(key) || stopAt.has(key)) continue;
    const entry = manifest.get(key);
    if (entry === undefined) throw new Error(`the manifest imports ${key}, which it does not hold`);
    reached.add(key);
    queue.push(...follow(entry));
  }
  return [...reached].sort();
}

function readChunk(outDir: string, manifest: Map<string, ManifestChunk>, key: string): Chunk {
  const entry = manifest.get(key);
  if (entry === undefined) throw new Error(`the manifest holds no ${key}`);
  const issuePageModules: string[] = [];
  const modules: string[] = [];
  let holdsECharts = false;
  for (const source of mapSources(outDir, entry.file)) {
    modules.push(repoPath(source));
    const at = source.lastIndexOf(ISSUE_PAGE_DIR);
    if (at !== -1) issuePageModules.push(source.slice(at + ISSUE_PAGE_DIR.length));
    if (ECHARTS_DIRS.some((dir) => source.includes(dir))) holdsECharts = true;
  }
  return {
    key,
    file: entry.file,
    src: entry.src,
    bytes: statSync(join(outDir, entry.file)).size,
    issuePageModules,
    modules,
    holdsECharts,
  };
}

function chunkName(chunk: Chunk): string {
  return chunk.src === null ? chunk.file : `${chunk.file} (${chunk.src})`;
}

/** `source` below the repository's root where it is under that root, and as the map resolves it
 *  otherwise. */
function repoPath(source: string): string {
  return source.startsWith(`${REPO_DIR}/`) ? source.slice(REPO_DIR.length + 1) : source;
}

/** The raw bytes `chunks` hold together. */
function totalBytes(chunks: Chunk[]): number {
  return chunks.reduce((sum, chunk) => sum + chunk.bytes, 0);
}

function printSet(title: string, chunks: Chunk[]): void {
  console.log(`${title}: ${chunks.length} chunks, ${totalBytes(chunks)} bytes`);
  const width = String(Math.max(0, ...chunks.map((chunk) => chunk.bytes))).length;
  for (const chunk of chunks) {
    console.log(`  ${String(chunk.bytes).padStart(width)}  ${chunkName(chunk)}`);
    if (LISTS_MODULES) {
      for (const module of chunk.modules) console.log(`  ${" ".repeat(width)}    ${module}`);
    }
  }
}

/**
 * Rule (5): whether each route of `routes` loads as its entry says in `manifest`, the parsed
 * manifest, where `modulesOf(key)` gives each module that the source map of the chunk at `key`, a
 * key of `manifest`, lists, by its path below the repository's root where it is under that root,
 * as `readChunk` lists a chunk's `modules`. It judges from the HTML entry chunk, whose `src` is an
 * `.html` page, the one the first load runs: another entry chunk, which the build emits for a
 * module the app loads later, is no part of the first load. A `lazy` route's module is in the
 * modules of a chunk that the HTML entry chunk reaches only through a dynamic import, and of no
 * chunk of its static closure, itself included, so the first load does not download its page; an
 * `eager` route's `src/<module>` is no dynamic entry, and its module is in the modules of a chunk
 * of the static closure of the HTML entry chunk, itself included. It gives a line for each route
 * that loads so, with the file of the chunk that holds its page, and a break naming each route
 * that does not. A list of no route breaks, and so does a manifest with no HTML entry chunk: the
 * rule then reads nothing.
 */
export function routeChunkRule(
  manifest: ReadonlyMap<string, ManifestChunk>,
  routes: readonly RouteEntry[],
  modulesOf: (key: string) => readonly string[]
): { breaks: string[]; lines: string[] } {
  const breaks: string[] = [];
  const lines: string[] = [];
  if (routes.length === 0) {
    breaks.push("rule (5): the route list holds no route, so the rule reads nothing");
  }

  // Each module of the chunks the HTML entry chunk reaches through its static and dynamic
  // imports, and each module of those it imports statically, never following a dynamic import,
  // with the file of the first chunk, in its closure's order, whose modules hold it. The static
  // closure is part of the whole one, so each chunk's modules are read once.
  const entries = [...manifest]
    .filter(([, entry]) => entry.isEntry && entry.src?.endsWith(".html") === true)
    .map(([key]) => key);
  if (entries.length === 0) {
    breaks.push("rule (5): the manifest names no HTML entry chunk, so the rule reads no route");
  }
  const staticKeys = new Set(closure(manifest, entries, (entry) => entry.imports, new Set()));
  const reachedFiles = new Map<string, string>();
  const staticFiles = new Map<string, string>();
  for (const key of closure(manifest, entries, allImports, new Set())) {
    // closure refuses a key the manifest does not hold, so each key it gives has an entry.
    const { file } = manifest.get(key) as ManifestChunk;
    const isStatic = staticKeys.has(key);
    for (const path of modulesOf(key)) {
      if (!reachedFiles.has(path)) reachedFiles.set(path, file);
      if (isStatic && !staticFiles.has(path)) staticFiles.set(path, file);
    }
  }

  for (const { id, load, module } of routes) {
    const broke = breaks.length;
    const src = `src/${module}`;
    const modulePath = `${ROUTE_MODULE_DIR}${module}`;
    const staticFile = staticFiles.get(modulePath);
    let file: string | undefined;
    if (load === "lazy") {
      file = reachedFiles.get(modulePath);
      if (staticFile !== undefined) {
        breaks.push(
          `rule (5): route ${id} is lazy, but ${src} is in ${staticFile}, which the HTML entry chunk imports statically, so the first load downloads its page`
        );
      } else if (file === undefined) {
        breaks.push(
          `rule (5): route ${id} is lazy, but ${src} is in the source map of no chunk the HTML entry chunk reaches`
        );
      }
    } else {
      if (dynamicEntryKey(manifest, src) !== null) {
        breaks.push(
          `rule (5): route ${id} is eager, but ${src} is a dynamic entry of the manifest, so its page is a chunk of its own`
        );
      }
      file = staticFile;
      if (file === undefined) {
        breaks.push(
          `rule (5): route ${id} is eager, but ${src} is in the source map of no chunk the HTML entry chunk imports statically, itself included`
        );
      }
    }
    if (file !== undefined && breaks.length === broke) {
      lines.push(`rule (5): route ${id} ${load} ${src} in ${file}`);
    }
  }
  return { breaks, lines };
}

function main(outDir: string): number {
  const manifest = readManifest(outDir);
  const breaks: string[] = [];

  const entries = [...manifest].filter(([, entry]) => entry.isEntry).map(([key]) => key);
  if (entries.length === 0) breaks.push("the manifest names no entry chunk");
  const newPage = dynamicEntryKey(manifest, NEW_PAGE_SRC);
  if (newPage === null) breaks.push(`no dynamic entry chunk has the src ${NEW_PAGE_SRC}`);
  const dashboard = dynamicEntryKey(manifest, DASHBOARD_SRC);
  if (dashboard === null) breaks.push(`no dynamic entry chunk has the src ${DASHBOARD_SRC}`);
  const delivery = dynamicEntryKey(manifest, DELIVERY_SRC);
  if (delivery === null) {
    breaks.push(`rule (4): no dynamic entry chunk has the src ${DELIVERY_SRC}`);
  }

  const lazyPages = new Set([newPage, dashboard].filter((key) => key !== null));
  // A chunk more than one set reaches is read once.
  const read = new Map<string, Chunk>();
  const chunkOf = (key: string): Chunk => {
    const known = read.get(key);
    if (known !== undefined) return known;
    const chunk = readChunk(outDir, manifest, key);
    read.set(key, chunk);
    return chunk;
  };
  const today = closure(manifest, entries, allImports, lazyPages).map(chunkOf);
  const dashboardSet = (
    dashboard === null ? [] : closure(manifest, [dashboard], (entry) => entry.imports, new Set())
  ).map(chunkOf);

  printSet("(1) Today's pages", today);
  printSet("(2) The Dashboard chunk", dashboardSet);

  for (const chunk of today) {
    for (const module of chunk.issuePageModules) {
      if (NOT_ON_TODAY.includes(module) || PAGE_WORDS_PART.test(module)) {
        breaks.push(
          `features/issue-page/${module} is in ${chunkName(chunk)}, a chunk of today's pages (1)`
        );
      }
    }
  }
  if (dashboard !== null) {
    for (const chunk of dashboardSet) {
      for (const module of chunk.issuePageModules) {
        if (NOT_ON_DASHBOARD.includes(module)) {
          breaks.push(
            `features/issue-page/${module} is in ${chunkName(chunk)}, a chunk of the Dashboard chunk's set (2)`
          );
        }
      }
    }
    const held = new Set(dashboardSet.flatMap((chunk) => chunk.issuePageModules));
    const dashboardChunk = dashboardSet.find((chunk) => chunk.key === dashboard);
    for (const module of ON_DASHBOARD.filter((name) => !held.has(name))) {
      breaks.push(
        `features/issue-page/${module} is in no chunk of the Dashboard chunk's set (2), which starts at ${
          dashboardChunk === undefined ? dashboard : chunkName(dashboardChunk)
        }`
      );
    }
  }

  // Rule (3): no chunk of either set holds a module of Threads' own folder.
  for (const [set, chunks] of [
    ["a chunk of today's pages (1)", today],
    ["a chunk of the Dashboard chunk's set (2)", dashboardSet],
  ] as const) {
    for (const chunk of chunks) {
      for (const module of chunk.issuePageModules) {
        if (module.startsWith(THREADS_DIR)) {
          breaks.push(`features/issue-page/${module} is in ${chunkName(chunk)}, ${set}`);
        }
      }
    }
  }

  // Rule (4): every chunk that holds ECharts is the Delivery page's chunk or one reached only
  // through it, and together they hold at most ECHARTS_MAX_BYTES.
  const echartsChunks = [...manifest]
    .filter(([, entry]) => entry.file.endsWith(".js"))
    .map(([key]) => key)
    .sort()
    .map(chunkOf)
    .filter((chunk) => chunk.holdsECharts);
  printSet("(4) The ECharts chunks", echartsChunks);
  if (echartsChunks.length === 0) {
    breaks.push(
      `rule (4): no chunk's source map lists a module below ${ECHARTS_DIRS.join(" or ")}, though the Delivery page draws its timeline with ECharts`
    );
  }
  if (delivery !== null) {
    const deliveryName = chunkName(chunkOf(delivery));
    const outside = closure(manifest, entries, allImports, new Set([delivery]));
    for (const chunk of echartsChunks.filter(({ key }) => outside.includes(key))) {
      const importers = outside
        .filter((key) => {
          const entry = manifest.get(key);
          return entry !== undefined && allImports(entry).includes(chunk.key);
        })
        .map((key) => chunkName(chunkOf(key)));
      // Every chunk of `outside` but an entry chunk was reached through a chunk of `outside`
      // that imports it, so a chunk no chunk of `outside` imports is an entry chunk.
      breaks.push(
        `rule (4): ${chunkName(chunk)}, ${chunk.bytes} bytes, holds ECharts and ${
          importers.length === 0
            ? "is an entry chunk"
            : `is imported by ${importers.join(", ")}, which the entry chunks reach without entering the Delivery page's chunk, ${deliveryName}`
        }`
      );
    }
  }
  const echartsBytes = totalBytes(echartsChunks);
  if (echartsBytes > ECHARTS_MAX_BYTES) {
    breaks.push(
      `rule (4): the ECharts chunks hold ${echartsBytes} bytes, more than ${ECHARTS_MAX_BYTES}: ${echartsChunks
        .map((chunk) => `${chunkName(chunk)}, ${chunk.bytes} bytes`)
        .join("; ")}`
    );
  }

  // Rule (5): every route of ROUTES loads as its entry says. Each chunk the rule reads is one
  // rule (4) has read already, so its modules come from that read.
  const routeRule = routeChunkRule(manifest, ROUTES, (key) => chunkOf(key).modules);
  for (const line of routeRule.lines) console.log(line);
  breaks.push(...routeRule.breaks);

  for (const line of breaks) console.error(`today-chunks: ${line}`);
  return breaks.length === 0 ? 0 : 1;
}

if (import.meta.main) {
  // The option goes before the out dir, so it is taken off the arguments here and the out dir is
  // read as a run with no option reads it.
  if (LISTS_MODULES) process.argv.splice(2, 1);
  const outDir = process.argv[2];
  if (outDir === undefined) {
    console.error(
      "usage: bun web/scripts/today-chunks.ts <outDir of a --manifest build>\n" +
        "  a relative outDir is below web/, as Vite reads --outDir"
    );
    process.exit(2);
  }
  process.exit(main(resolve(WEB_DIR, outDir)));
}

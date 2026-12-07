import { mkdir, readdir, rename } from "node:fs/promises";
import { createRequire } from "node:module";
import { basename, dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig, type Plugin, type Rollup } from "vite";
import {
  type GeneratedCode,
  packageRoot,
  thirdPartyNotices,
  viteBundleInputs,
  viteRuntimeGeneratedCode,
} from "../../../scripts/third-party-notices";
import { precompressAssets } from "./src/precompressed-assets";

/**
 * `decode-named-character-reference`'s DOM-free implementation, which micromark decodes every
 * named character reference through in every bundle this config builds. The package's `browser`
 * export condition is a module whose body is `document.createElement('i')`, and Vite resolves a
 * Web Worker's bundle with the client's conditions, so the parse worker
 * (features/refs/markdown-parse.worker.ts) would throw before its first message. Its default
 * condition answers from the `character-entities` table instead - the table Bun, Node, the unit
 * suites and the pmdoc fixture generator already run - so a body reads the same above and below
 * the parse worker's threshold, and the same as the generator that pins Go's fixtures
 * (sjawhar/legion#2519), for 11.6 KB gzipped on the page's bundle.
 *
 * The package publishes no `./index.js` subpath, so the file is resolved rather than named: from
 * the editor's headless entry, found through the editor package's own `exports` as every import
 * of it is, since `micromark-core-commonmark` is a dependency of the editor, and from that
 * package, which decodes references with it. `require`'s own conditions hold no `browser`, so this
 * is `index.js`.
 */
const proofEditor = createRequire(
  createRequire(import.meta.url).resolve("@legion/proof-editor/headless")
);
const characterReferenceDecoder = createRequire(
  proofEditor.resolve("micromark-core-commonmark")
).resolve("decode-named-character-reference");
const vite = packageRoot("vite", fileURLToPath(new URL(".", import.meta.url)));
/**
 * The code the build emits from no source file it records: Vite's own helpers (module preload,
 * and the CommonJS interop of the @rollup/plugin-commonjs build Vite 5 carries inside it), the
 * wrappers that interop puts around a CommonJS module, whose own file the build records, and the
 * source map the build writes of each chunk (`build.sourcemap`), of modules the chunk holds,
 * which `hiddenSourceMaps` then moves to dist/source-maps.
 */
const GENERATED_CODE: GeneratedCode[] = [
  viteRuntimeGeneratedCode(vite),
  { id: /^\0(commonjsHelpers\.js|commonjs-dynamic-modules)$/, packages: [vite] },
  { id: /^\0\/.*\?commonjs-(module|exports)$/, packages: [] },
  { id: /\.js\.map$/, packages: [] },
];

/**
 * Writes dist/THIRD_PARTY_NOTICES.txt, which Dispatch serves at /THIRD_PARTY_NOTICES.txt as text:
 * the license of every third-party package the build copies into dist.
 *
 * A Web Worker (`new Worker(new URL(…), …)`) is a bundle of its own, built while the page's build
 * transforms the module that creates it, so before the page's bundle is generated; the page's
 * build then copies the worker's files in as assets that name no source. So `worker`, the plugin
 * of each worker bundle, records that bundle's files and inputs, and `page` leaves those files
 * out of the page's bundle and adds those inputs to its own.
 */
function thirdPartyNoticesFile(): { page: Plugin; worker: () => Plugin } {
  let root = "";
  const workerFiles = new Set<string>();
  const workerInputs = new Set<string>();
  return {
    page: {
      name: "third-party-notices",
      apply: "build",
      configResolved(config) {
        root = config.root;
      },
      async generateBundle(_options, bundle) {
        const pageBundle = Object.fromEntries(
          Object.entries(bundle).filter(([fileName]) => !workerFiles.has(fileName))
        );
        const inputs = await viteBundleInputs(this, pageBundle, root, GENERATED_CODE);
        for (const input of workerInputs) inputs.add(input);
        this.emitFile({
          type: "asset",
          fileName: "THIRD_PARTY_NOTICES.txt",
          source: await thirdPartyNotices(inputs, root),
        });
      },
    },
    worker: () => ({
      name: "third-party-notices-worker",
      apply: "build",
      async generateBundle(_options, bundle) {
        for (const fileName of Object.keys(bundle)) workerFiles.add(fileName);
        for (const input of await viteBundleInputs(this, bundle, root, GENERATED_CODE)) {
          workerInputs.add(input);
        }
      },
    }),
  };
}

const notices = thirdPartyNoticesFile();

/**
 * The repository's root, below which each source map names its sources: this file is
 * `packages/dispatch/web/vite.config.ts`.
 */
const repoRoot = fileURLToPath(new URL("../../..", import.meta.url));

/**
 * The source map options of the page's bundle and of each worker's (`build.sourcemap` is
 * "hidden"). A map holds no source text, and names each source by its path from the repository's
 * root, such as `packages/dispatch/web/src/main.tsx`, so it names no directory of the machine
 * that built it. Rollup hands the transform each source as a path relative to the map's directory,
 * and the map's own path: the page's maps are below the out dir's `assets/`, and a worker's below
 * `assets/` of the working directory, since Vite generates a worker's bundle in memory with no out
 * dir and writes its files into the page's `assets/` later. So the source resolves against the
 * map's directory to its file either way. Rollup writes the answer with forward slashes.
 */
const sourceMapOutput: Rollup.OutputOptions = {
  sourcemapExcludeSources: true,
  sourcemapPathTransform: (source, sourcemapPath) =>
    relative(repoRoot, resolve(dirname(sourcemapPath), source)),
};

/**
 * Puts each source map of the build in dist/source-maps, outside dist/assets, the files the
 * server publishes, and keeps every map free of source text.
 *
 * Vite writes the map again for each chunk whose preload calls it rewrites
 * (`vite:build-import-analysis`), after Rollup has written it, and that map holds a
 * `sourcesContent` of nulls; `generateBundle`, ordered after every plugin's own, takes the key out.
 *
 * `writeBundle` moves each map below dist/assets to dist/source-maps, under its own file name.
 * The plugin is in the page's plugin list alone, as `precompressedAssets` is and for the same
 * reason: the page's build writes each worker bundle and its map into the same assets directory
 * as files of its own bundle, so one pass once it has written them reaches every map. Of two maps
 * of one name, the move would keep only the second, so the build refuses two.
 *
 * Rollup runs the `writeBundle` hooks of different plugins at once unless a hook is `sequential`.
 * This one is: it starts once the hooks of the plugins before it have finished, and the hooks of
 * the plugins after it, `precompressedAssets` among them, start once it has finished. So
 * `precompressAssets` never lists dist/assets while a map is moved out of it.
 */
const hiddenSourceMaps: Plugin = {
  name: "hidden-source-maps",
  apply: "build",
  generateBundle: {
    order: "post",
    handler(_options, bundle) {
      for (const file of Object.values(bundle)) {
        if (file.type !== "asset" || !file.fileName.endsWith(".map")) continue;
        const text =
          typeof file.source === "string" ? file.source : Buffer.from(file.source).toString();
        if (!text.includes('"sourcesContent"')) continue;
        const { sourcesContent: _, ...map } = JSON.parse(text);
        file.source = JSON.stringify(map);
      }
    },
  },
  writeBundle: {
    sequential: true,
    async handler(options) {
      if (options.dir === undefined) {
        throw new Error("hidden-source-maps: the build names no output directory");
      }
      const assets = join(options.dir, "assets");
      const sourceMaps = join(options.dir, "source-maps");
      const maps = (await readdir(assets, { recursive: true, encoding: "utf8" })).filter((name) =>
        name.endsWith(".map")
      );
      const names = new Set<string>();
      for (const map of maps) {
        const name = basename(map);
        if (names.has(name)) {
          throw new Error(`hidden-source-maps: two source maps are named ${name}`);
        }
        names.add(name);
      }
      await mkdir(sourceMaps, { recursive: true });
      await Promise.all(
        maps.map((map) => rename(join(assets, map), join(sourceMaps, basename(map))))
      );
    },
  },
};

/**
 * Writes a brotli and a gzip copy beside each JavaScript, CSS and SVG file of the build worth
 * compressing (src/precompressed-assets.ts), which Dispatch sends to a browser that takes that
 * encoding. It is in the page's plugin list alone: the page's build writes each worker bundle into
 * the same assets directory as files of its own bundle, so one pass once it has written them
 * covers every file.
 */
const precompressedAssets: Plugin = {
  name: "precompressed-assets",
  apply: "build",
  async writeBundle(options) {
    if (options.dir === undefined) {
      throw new Error("precompressed-assets: the build names no output directory");
    }
    await precompressAssets(join(options.dir, "assets"));
  },
};

// Use a native import for the optional SDK. Vite's required-chunk wrapper would ask the
// dashboard to reload if this import failed. Bun follows the source loader's literal import
// instead, so the image input check still reads the SDK entry and its dependencies.
const rumSDKLoader = fileURLToPath(new URL("./src/lib/rum-sdk-loader.ts", import.meta.url));
const rumSDK: Plugin = {
  name: "dispatch-rum-sdk-loader",
  apply: "build",
  enforce: "pre",
  transform(_source, id) {
    if (id !== rumSDKLoader) return;
    const entry = this.emitFile({
      type: "chunk",
      id: fileURLToPath(new URL("./src/lib/dispatch-rum-sdk.ts", import.meta.url)),
      name: "dispatch-rum-sdk",
      preserveSignature: "strict",
    });
    // The replacement maps to no line of the loader's source, which the build's source maps
    // (`sourcemap: "hidden"`) then say rather than warn about a missing map.
    return {
      code: `const url = import.meta.ROLLUP_FILE_URL_${entry};
export const importRumSDK = () => import(/* @vite-ignore */ url);`,
      map: { mappings: "" },
    };
  },
};

export default defineConfig({
  root: "web",
  plugins: [react(), tailwindcss(), notices.page, hiddenSourceMaps, precompressedAssets, rumSDK],
  // The Mermaid worker (features/refs/mermaid-render.worker.ts) is created with
  // `{ type: "module" }`, so it is bundled as an ES module.
  worker: {
    format: "es",
    plugins: () => [notices.worker()],
    rollupOptions: { output: sourceMapOutput },
  },
  define: {
    // Keep the entry chunk distinct across deployments, including no-source-change image rebuilds.
    // DISPATCH_BUILD, where a caller sets it, wins over GITHUB_SHA, which is the run's commit and
    // not always the one built, and over the clock, which differs per build. Its one caller,
    // packages/envoy/scripts/build-dispatch-build.sh, sets it to the commit it builds, so one
    // commit builds the same bytes in every run. No script in packages/dispatch sets it: the
    // two-process rows take a B of their own from a release's web dist, not from this commit.
    __DISPATCH_BUILD__: JSON.stringify(
      process.env.DISPATCH_BUILD ?? process.env.GITHUB_SHA ?? Date.now().toString()
    ),
  },
  resolve: {
    // The source-only editor and Dispatch both reach this constructor. Historical-version
    // rendering passes a Proof document to Dispatch's DOMSerializer, so Vite must emit one
    // module identity rather than one per workspace import path.
    dedupe: ["prosemirror-model"],
    // The workspace packages this build reads, `@legion/contracts` and `@legion/proof-editor`,
    // and the editor fork that `@legion/proof-editor` imports, resolve through the `exports` of
    // their own `package.json`, as Bun and tsc resolve them: each subpath names its own module,
    // so an import of one never reaches a package's barrel. `@legion/contracts` answers Vite's
    // `browser` condition with its sources, so the build needs no `dist/` of it.
    alias: {
      "decode-named-character-reference": characterReferenceDecoder,
    },
  },
  build: {
    outDir: "dist",
    // Each chunk's source map, which `hiddenSourceMaps` moves to dist/source-maps; "hidden"
    // adds no `sourceMappingURL` comment to the chunk, so a browser never fetches a map.
    sourcemap: "hidden",
    rollupOptions: { output: sourceMapOutput },
    // The largest chunk is the entry (`index-*.js`, 1,425,376 bytes raw where `__DISPATCH_BUILD__`
    // is a 13-digit time, as in the image's build), past Vite's 500 kB default and past this
    // limit, so every build warns about it. ECharts is in `echarts-parts-*.js` (541,778 bytes),
    // the chunk of features/delivery/echarts-parts.ts, which registers only the parts the Delivery
    // timeline draws and which only the Delivery page loads. `web/scripts/today-chunks.ts`
    // (rule 4) holds the ECharts chunks to 600,000 bytes, and this limit matches it (Vite counts
    // it in thousands of characters of a chunk's code), so the build also warns about any other
    // chunk that grows past it.
    // beautiful-mermaid and ELK live only in the Mermaid worker's bundle
    // (features/refs/mermaid-render.worker.ts, 1,565,608 bytes), fetched once a body or a
    // document holds a mermaid block; Vite emits it as an asset and holds it to no chunk limit.
    // The editor's lazy chunk (`lib-*.js`, 401,425 bytes) carries none of the renderer.
    chunkSizeWarningLimit: 600,
    emptyOutDir: true,
  },
  server: {
    proxy: {
      "/api": "http://localhost:8766",
      "/auth": "http://localhost:8766",
      "/ws": {
        target: "ws://localhost:8766",
        ws: true,
      },
    },
  },
});

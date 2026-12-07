/** What `two-builds.multiprocess.e2e.ts` walks: every page route of the router, from `ROUTES` in
 *  `web/src/route-data.ts`, which `web/src/app.tsx` maps over, each with the page component it
 *  renders, and the lazily loaded pieces that are no route of their own. A page whose chunk no
 *  walked route loads is a chunk the walk never asks the other build's process for, so the walk
 *  holds one row for each path of each page entry, and `e2e/__tests__/two-builds-routes.test.ts`
 *  holds `walkRoutes` to `ROUTES`.
 *
 *  This module imports only `web/src/route-data.ts`, which imports nothing, so the bun tests and
 *  the visual review import it without Playwright or the app. */
import { ROUTES } from "../web/src/route-data";

/** One page route of the router: its `path` as `ROUTES` writes it, and the component it renders. */
export interface WalkRoute {
  readonly path: string;
  readonly page: string;
}

/** One row for each path of each entry of `ROUTES` but the redirect, which renders no page of its
 *  own. The live route renders nothing of its own either: the walk still loads the live view's
 *  chunk, which `MountedLiveViews` imports as the address brings that view up. */
export const walkRoutes = ROUTES.flatMap((route) =>
  "redirectTo" in route ? [] : route.paths.map((path) => ({ page: route.component, path }))
) satisfies readonly WalkRoute[];

/** Every path of the router, the redirect's included, as a union of its literal paths. */
export type WalkRoutePath = (typeof ROUTES)[number]["paths"][number];

/** The chunks a page loads only once it needs them, each named by what shows it has run. */
export const lazyPieces = {
  "code-highlighting":
    "the syntax highlighter's Web Worker (features/refs/code-highlighting.worker.ts), with its " +
    "engine, its two themes and the grammar of each language it is asked for, which a body " +
    "holding a fenced block of a known language starts (features/refs/code-highlighting.ts)",
  dashboard:
    "today's Dashboard tab, visible inside #issue-dashboard-panel (features/issue/IssuePage.tsx)",
  echarts: "the delivery timeline's chart, echarts (features/delivery/Timeline.tsx)",
  editor:
    "the document editor, @legion/proof-editor and its stylesheet (features/doc/editor.ts), " +
    "and the document's transport, @legion/proof-editor/transport: yjs, @hocuspocus/provider " +
    "and the pending-edit store (features/doc/connection.ts)",
  "headless-markdown":
    "the headless Markdown renderer, @legion/proof-editor/headless, which every page warms at " +
    "boot (features/refs/markdown-engine.ts)",
  "markdown-worker":
    "the Markdown parse worker (features/refs/markdown-parse.worker.ts), which a body longer " +
    "than markdownWorkerThreshold is parsed in rather than on the page's own thread " +
    "(features/refs/markdown-engine.ts)",
  mermaid:
    "the Mermaid renderer's Web Worker (features/refs/mermaid-render.worker.ts), which a body " +
    "holding a fenced `mermaid` block starts (features/refs/mermaid-diagrams.ts)",
} as const;

export type LazyPiece = keyof typeof lazyPieces;

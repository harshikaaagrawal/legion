import { expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { act, render } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import {
  MemoryRouter,
  type NavigateFunction,
  Route,
  Routes,
  useLocation,
  useNavigate,
  useNavigationType,
} from "react-router-dom";

import {
  AGENT_ARTIFACT_PATH,
  // biome-ignore lint/style/noRestrictedImports: the route table's test holds the router's literal path to this constant
  AGENT_LIVE_PATH,
  AGENT_WORKSPACE_PATH,
  ANSWERS_PATH,
  CREDENTIALS_PATH,
  INBOX_PATH,
  ISSUE_PATH,
  MACHINE_LOGIN_PATH,
  PERSON_PATH,
} from "./app-route-paths";
import { buildInboxPath } from "./features/inbox/inbox-route";
import { ROUTES, type RouteEntry, type RouteId } from "./route-data";
import { RouteRedirect } from "./route-redirect";
import { ROUTE_COMPONENTS, ROUTE_LOADERS } from "./route-table";

// The route table of the web app as data (route-data.ts) and the component the router draws for
// each of its entries (route-table.tsx). A program that reads the routes imports ROUTES rather
// than parsing app.tsx, so these rows hold every entry to what the router really draws: one id
// and one path each, a component for every id, the module and export each component loads, its
// form (lazy or eager), the literal paths against the constants app.tsx named for them, and the
// redirects. They read no source file: each binding is checked by loading the module the entry
// names. Each failing row names the entry.

/** Every entry of ROUTES read through the shape each satisfies, so fields such as
 *  `redirectTo` read as optional and the count is a number rather than the tuple's length. */
const entries: readonly (RouteEntry & { readonly id: RouteId })[] = ROUTES;

/** `$$typeof`, the tag React gives a component object (lazy, memo, forwardRef), and undefined
 *  for anything else, a function component included. */
function reactTag(value: unknown): unknown {
  return typeof value === "object" && value !== null && "$$typeof" in value
    ? value.$$typeof
    : undefined;
}

const LAZY_TAG = Symbol.for("react.lazy");

/** The exports of the module `entry` names, loaded by its absolute path below web/src. The path
 *  is the entry's own data, so the import is computed: a static import would hold nothing about
 *  what the entry says. */
async function exportsOf(entry: RouteEntry): Promise<Record<string, unknown>> {
  try {
    return await import(join(import.meta.dir, entry.module));
  } catch (error) {
    throw new Error(`${entry.id}: ${entry.module} does not load: ${String(error)}`);
  }
}

test("T1: ROUTES holds entries, and the file prints how many entries, paths and lazy entries", () => {
  const paths = entries.reduce((sum, entry) => sum + entry.paths.length, 0);
  const lazy = entries.filter((entry) => entry.load === "lazy").length;
  console.log(
    entries.length === 0
      ? "route-table: UNKNOWN, ROUTES holds 0 entries"
      : `route-table: ${entries.length} entries, ${paths} paths, ${lazy} lazy`
  );
  expect(entries.length, "UNKNOWN: ROUTES holds no entry, so no row reads a route").toBeGreaterThan(
    0
  );
});

test("T2: no two entries share an id", () => {
  const ids = entries.map((entry) => entry.id);
  expect(ids.filter((id, index) => ids.indexOf(id) !== index)).toEqual([]);
});

test("T3: no two entries share a path", () => {
  const routes = entries.flatMap((entry) => entry.paths.map((path) => ({ id: entry.id, path })));
  const paths = routes.map((route) => route.path);
  expect(
    routes
      .filter((route, index) => paths.indexOf(route.path) !== index)
      .map((route) => `${route.id} ${route.path}`)
  ).toEqual([]);
});

test("T4: ROUTE_COMPONENTS holds exactly the ids of ROUTES, and ROUTE_LOADERS exactly the lazy ones", () => {
  const ids = new Set<string>(entries.map((entry) => entry.id));
  const lazyIds = new Set<string>(
    entries.filter((entry) => entry.load === "lazy").map((entry) => entry.id)
  );
  const drawn = new Set(Object.keys(ROUTE_COMPONENTS));
  const loaded = new Set(Object.keys(ROUTE_LOADERS));
  expect(
    [...ids].filter((id) => !drawn.has(id)),
    "the ids of ROUTES that ROUTE_COMPONENTS draws nothing for"
  ).toEqual([]);
  expect(
    [...drawn].filter((id) => !ids.has(id)),
    "the keys of ROUTE_COMPONENTS that are no id of ROUTES"
  ).toEqual([]);
  expect(
    [...lazyIds].filter((id) => !loaded.has(id)),
    "the lazy ids of ROUTES that ROUTE_LOADERS has no loader for"
  ).toEqual([]);
  expect(
    [...loaded].filter((id) => !lazyIds.has(id)),
    "the keys of ROUTE_LOADERS that are no lazy id of ROUTES"
  ).toEqual([]);
});

test("T5: a lazy entry's component is a React lazy component, and an eager entry's is not", () => {
  expect(
    entries
      .filter(
        (entry) => (reactTag(ROUTE_COMPONENTS[entry.id]) === LAZY_TAG) !== (entry.load === "lazy")
      )
      .map((entry) => `${entry.id} (${entry.load})`)
  ).toEqual([]);
});

test("T6: a lazy entry's loader resolves to the very export `component` of its `module`", async () => {
  const loaders = new Map<string, () => Promise<unknown>>(Object.entries(ROUTE_LOADERS));
  const bindings = await Promise.all(
    entries
      .filter((entry) => entry.load === "lazy")
      .map(async (entry) => {
        const exported = (await exportsOf(entry))[entry.component];
        const loader = loaders.get(entry.id);
        return { entry, exported, loaded: loader === undefined ? undefined : await loader() };
      })
  );
  expect(
    bindings.length,
    "UNKNOWN: ROUTES holds no lazy entry, so no loader is read"
  ).toBeGreaterThan(0);
  const misbound = bindings
    .filter(({ exported, loaded }) => loaded !== exported)
    .map(({ entry }) => entry.id);
  for (const { entry, exported, loaded } of bindings) {
    expect(exported, `${entry.id}: ${entry.module} has no export ${entry.component}`).toBeDefined();
    expect(
      loaded,
      `${entry.id}: ROUTE_LOADERS["${entry.id}"] resolves to something other than the export ${entry.component} of ${entry.module} (every lazy entry so bound: ${misbound.join(", ")})`
    ).toBe(exported);
  }
});

test("T7: the module of each entry exports its `component`, and an eager entry draws that very export", async () => {
  const bindings = await Promise.all(
    entries.map(async (entry) => ({ entry, exported: (await exportsOf(entry))[entry.component] }))
  );
  expect(
    bindings
      .filter(({ exported }) => typeof exported !== "function" && reactTag(exported) === undefined)
      .map(({ entry }) => `${entry.id}: ${entry.module} exports no component ${entry.component}`)
  ).toEqual([]);
  for (const { entry, exported } of bindings.filter(({ entry }) => entry.load === "eager")) {
    expect<unknown>(
      ROUTE_COMPONENTS[entry.id],
      `${entry.id}: ROUTE_COMPONENTS draws something other than the export ${entry.component} of ${entry.module}`
    ).toBe(exported);
  }
});

test("T8: no two page entries share a module and a component: one entry for each page", () => {
  const pages = entries.filter((entry) => entry.redirectTo === undefined);
  const components = pages.map((entry) => `${entry.module} ${entry.component}`);
  expect(
    pages
      .filter((_, index) => components.indexOf(components[index]) !== index)
      .map((entry) => `${entry.id}: ${entry.module} ${entry.component}`)
  ).toEqual([]);
});

test("T9: the literal paths equal the constants of app-route-paths.ts that app.tsx named", () => {
  const pathsOf = (id: RouteId) => entries.find((entry) => entry.id === id)?.paths;
  expect({
    "agent-artifact": pathsOf("agent-artifact"),
    "agent-live": pathsOf("agent-live"),
    answers: pathsOf("answers"),
    inbox: pathsOf("inbox"),
    issue: pathsOf("issue"),
    "machine-login": pathsOf("machine-login"),
    person: pathsOf("person"),
  }).toEqual({
    "agent-artifact": [AGENT_ARTIFACT_PATH],
    "agent-live": [AGENT_LIVE_PATH, AGENT_WORKSPACE_PATH],
    answers: [ANSWERS_PATH],
    inbox: [INBOX_PATH, CREDENTIALS_PATH],
    issue: [ISSUE_PATH],
    "machine-login": [MACHINE_LOGIN_PATH],
    person: [PERSON_PATH],
  });
});

const redirects = entries.filter((entry) => entry.redirectTo !== undefined);
const redirectFixture = [
  {
    id: "fixture-replies",
    paths: ["/fixture/replies"],
    module: "route-redirect.tsx",
    component: "RouteRedirect",
    load: "eager",
    redirectTo: buildInboxPath({ filters: { type: ["reply"] } }),
  },
  {
    id: "fixture-dismissed",
    paths: ["/fixture/dismissed"],
    module: "route-redirect.tsx",
    component: "RouteRedirect",
    load: "eager",
    redirectTo: buildInboxPath({ show: "dismissed" }),
  },
] as const satisfies readonly RouteEntry[];

const expectedRedirectTargets: Readonly<Partial<Record<string, string>>> = {
  replies: buildInboxPath({ filters: { type: ["reply"] } }),
  "fixture-replies": buildInboxPath({ filters: { type: ["reply"] } }),
  "fixture-dismissed": buildInboxPath({ show: "dismissed" }),
};

const redirectGroups = [
  {
    name: "declared",
    routes: redirects.map((entry) => ({ entry, Page: ROUTE_COMPONENTS[entry.id] })),
  },
  {
    name: "two-redirect fixture",
    routes: redirectFixture.map((entry) => ({ entry, Page: RouteRedirect })),
  },
];

test("T10: ROUTES declares redirects to check against their base targets", () => {
  expect(
    entries
      .filter(
        (entry) =>
          (entry.module === "route-redirect.tsx" || entry.component === "RouteRedirect") &&
          entry.redirectTo === undefined
      )
      .map((entry) => `${entry.id}: the shared redirect requires redirectTo`)
  ).toEqual([]);
  expect(redirects.length, "UNKNOWN: ROUTES declares no redirect").toBeGreaterThan(0);
});

for (const entry of redirects) {
  test(`T10: declared ${entry.id} names the shared redirect and its expected target`, () => {
    expect(entry.module).toBe("route-redirect.tsx");
    expect(entry.component).toBe("RouteRedirect");
    expect<unknown>(ROUTE_COMPONENTS[entry.id]).toBe(RouteRedirect);
    const expectedTarget = expectedRedirectTargets[entry.id];
    expect(expectedTarget, `${entry.id}: no expected base target is declared`).toBeDefined();
    expect(entry.redirectTo).toBe(expectedTarget);
  });
}

/** Where the router stands and how it came there, drawn for the row to read, with the router's
 *  `navigate` held so the row goes Back as the browser does, with no control of the page. */
function Address({ steering }: { steering: { navigate?: NavigateFunction } }): ReactNode {
  const location = useLocation();
  const navigationType = useNavigationType();
  steering.navigate = useNavigate();
  return [
    createElement("output", { "data-testid": "pathname", key: "pathname" }, location.pathname),
    createElement("output", { "data-testid": "search", key: "search" }, location.search),
    createElement("output", { "data-testid": "navigation-type", key: "type" }, navigationType),
  ];
}

for (const group of redirectGroups) {
  for (const { entry } of group.routes) {
    for (const path of entry.paths) {
      test(`T11: ${group.name} ${entry.id} at ${path} replaces with its own target, and Back returns to /elsewhere`, () => {
        const expectedTarget = expectedRedirectTargets[entry.id];
        if (expectedTarget === undefined) {
          throw new Error(`${entry.id}: no expected base target is declared`);
        }
        const steering: { navigate?: NavigateFunction } = {};
        const view = render(
          createElement(
            MemoryRouter,
            { initialEntries: ["/elsewhere", path], initialIndex: 1 },
            createElement(
              Routes,
              null,
              group.routes.flatMap(({ entry: drawnEntry, Page }) =>
                drawnEntry.paths.map((drawnPath) =>
                  createElement(Route, {
                    element: createElement(Page, { route: drawnEntry }),
                    key: drawnPath,
                    path: drawnPath,
                  })
                )
              ),
              createElement(Route, { element: createElement(Address, { steering }), path: "*" })
            )
          )
        );
        try {
          const address = () => [
            `${view.getByTestId("pathname").textContent}${view.getByTestId("search").textContent}`,
            view.getByTestId("navigation-type").textContent,
          ];
          expect(address()).toEqual([expectedTarget, "REPLACE"]);
          act(() => {
            steering.navigate?.(-1);
          });
          expect(address()).toEqual(["/elsewhere", "POP"]);
        } finally {
          act(() => view.unmount());
        }
      });
    }
  }
}

test("T12: every entry's module is a path below web/src with its extension, and the file exists", () => {
  const belowWebSrc = /^(?:[\w-]+\/)*[\w.-]+\.tsx?$/;
  expect(
    entries
      .filter(
        (entry) =>
          !belowWebSrc.test(entry.module) || !existsSync(join(import.meta.dir, entry.module))
      )
      .map((entry) => `${entry.id}: ${entry.module}`)
  ).toEqual([]);
});

// T13: tsc refuses this entry if a field added to RouteEntry is required.
void ({
  id: "x",
  paths: ["/x"],
  module: "x.tsx",
  component: "X",
  load: "lazy",
} satisfies RouteEntry);

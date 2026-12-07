/**
 * The component the router draws for each RouteId of route-data.ts (`ROUTE_COMPONENTS`): an eager
 * entry's page is a static import, and a lazy entry's is a `lazy` component over its loader in
 * `ROUTE_LOADERS`, the one dynamic import of that page. Vite splits a chunk at a dynamic import
 * whose specifier is a string literal, so each loader writes its module's path out: an import
 * built from the entry's `module` would make Vite glob the directory and change the chunks. One
 * map over `ROUTE_LOADERS` makes every lazy component, so two lazy routes can be swapped only in
 * `ROUTE_LOADERS`, where row T6 of route-table.test.ts catches it.
 */
import { type ComponentType, type FunctionComponent, lazy } from "react";

import { LiveViewRoute } from "./features/agent-view/MountedLiveViews";
import { MachineLoginRoute } from "./features/credentials/MachineLoginRoute";
import { NotFoundPage } from "./features/shell/NotFoundPage";
import { InboxPage } from "./inbox-page";
import type { ROUTES, RouteEntry, RouteId } from "./route-data";
import { RouteRedirect } from "./route-redirect";

type LazyRouteId = Extract<(typeof ROUTES)[number], { readonly load: "lazy" }>["id"];

/**
 * A route's component; the router passes each its own entry as `route`. A page that reads the
 * entry takes `{ route }`, as RouteRedirect does. Any other page is a function component that
 * requires no prop and ignores it: tsc refuses `{ route }` to one whose props are all optional
 * and none of them `route`, as NotFoundPage's are (TS2559), so the second member holds it.
 */
type RouteComponent = ComponentType<{ route: RouteEntry }> | FunctionComponent;

/**
 * Each lazy entry's loader: the dynamic import of its `module`, resolving to its export
 * `component`, so Rollup still tree-shakes the module's other exports. tsc refuses a lazy id with
 * no loader and a loader for any other key.
 */
export const ROUTE_LOADERS = {
  answers: () => import("./features/answers/AnswersPage").then((module) => module.AnswersPage),
  agents: () => import("./features/agents/AgentsPage").then((module) => module.AgentsPage),
  broadcasts: () =>
    import("./features/agents/BroadcastsPage").then((module) => module.BroadcastsPage),
  broadcast: () => import("./features/agents/BroadcastPage").then((module) => module.BroadcastPage),
  "agent-artifact": () =>
    import("./features/artifacts/AgentArtifactPage").then((module) => module.AgentArtifactPage),
  machines: () => import("./features/machines/MachinesPage").then((module) => module.MachinesPage),
  machine: () => import("./features/machines/MachinePage").then((module) => module.MachinePage),
  issue: () => import("./features/issue-page/IssuePage").then((module) => module.IssuePage),
  priorities: () =>
    import("./features/priorities/PrioritiesPage").then((module) => module.PrioritiesPage),
  priority: () =>
    import("./features/priorities/PriorityPage").then((module) => module.PriorityPage),
  project: () => import("./features/project/ProjectPage").then((module) => module.ProjectPage),
  "project-document": () =>
    import("./features/document/DocumentPage").then((module) => module.DocumentPage),
  settings: () => import("./features/settings/SettingsPage").then((module) => module.SettingsPage),
  delivery: () => import("./features/delivery/DeliveryPage").then((module) => module.DeliveryPage),
  pipeline: () => import("./features/delivery/PipelinePage").then((module) => module.PipelinePage),
  person: () => import("./features/people/PersonPage").then((module) => module.PersonPage),
} satisfies Record<LazyRouteId, () => Promise<RouteComponent>>;

const LAZY_ROUTE_COMPONENTS = Object.fromEntries(
  (Object.keys(ROUTE_LOADERS) as LazyRouteId[]).map((id): [LazyRouteId, RouteComponent] => [
    id,
    lazy(() => ROUTE_LOADERS[id]().then((component) => ({ default: component }))),
  ])
) as { [K in LazyRouteId]: RouteComponent };

/**
 * The component the router draws for each entry of ROUTES; tsc refuses an id with no component.
 * Each path of one entry draws this one component, so a change between two of its paths keeps
 * the page mounted.
 */
export const ROUTE_COMPONENTS: Record<RouteId, RouteComponent> = {
  inbox: InboxPage,
  replies: RouteRedirect,
  "agent-live": LiveViewRoute,
  "machine-login": MachineLoginRoute,
  "not-found": NotFoundPage,
  ...LAZY_ROUTE_COMPONENTS,
};

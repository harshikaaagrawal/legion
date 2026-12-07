/**
 * The router's route table as data: one entry for each page that app.tsx draws, with every path
 * that draws it, and one entry for each redirect. app.tsx maps over `ROUTES` to draw its
 * routes, and route-table.tsx holds the component the router draws for each entry. Scripts, e2e
 * modules and the build's checks read the routes here without loading React, React Router or a
 * page, so this module imports nothing and each path is a literal. Nine of the paths are also
 * constants of app-route-paths.ts, which the app's other modules import; route-table.test.ts holds
 * each of those literals to its constant.
 *
 * The entries are in the order of each one's first path. React Router 6 ranks sibling routes by
 * the score of their segments and breaks a tie by their order, so two tied paths that can match
 * one address keep their order here: `/agents/broadcasts/:id` stays before
 * `/agents/:sessionId/live`, and `/agents/broadcasts/live` draws BroadcastPage. `/credentials/*`
 * joins the Inbox's entry, the first, and ties with no route: `/credentials/machine` scores
 * higher, and no other path starts with `/credentials`.
 */

/** One route of the router: a page, or a redirect. A field a later change adds is optional. */
export interface RouteEntry {
  /** The route's name, which the component record and the readers of the routes key by. */
  readonly id: string;
  /** Path patterns in React Router's syntax, written as literals. */
  readonly paths: readonly string[];
  /** The page module's path from web/src. */
  readonly module: string;
  /** The module's export that the route draws. */
  readonly component: string;
  /** `lazy` for a page outside the entry chunk's static closure (the chunks it imports
   *  statically, transitively, and itself), so the first load does not download it, `eager` for
   *  one inside that closure. */
  readonly load: "lazy" | "eager";
  /** The path a redirect replaces its own with; only redirects have it. */
  readonly redirectTo?: string;
  /** The screen the expert-path timing times a visit of the route as (`BrowserScreen` of
   *  lib/browser-timings.ts, which app.tsx holds this value to); a route with none is not timed
   *  as a screen. */
  readonly screen?: string;
}

export const ROUTES = [
  {
    id: "inbox",
    paths: ["/", "/credentials/*"],
    module: "inbox-page.tsx",
    component: "InboxPage",
    load: "eager",
    screen: "inbox",
  },
  {
    id: "answers",
    paths: ["/answers"],
    module: "features/answers/AnswersPage.tsx",
    component: "AnswersPage",
    load: "lazy",
  },
  {
    id: "replies",
    paths: ["/replies"],
    module: "route-redirect.tsx",
    component: "RouteRedirect",
    load: "eager",
    redirectTo: "/?type=reply",
    // The Replies page is the Inbox's Reply rows now, and an old link lands on them. Its screen
    // is the Inbox's, so its visit keeps the start the Inbox is timed from (`visitStart`).
    screen: "inbox",
  },
  {
    id: "agents",
    paths: ["/agents"],
    module: "features/agents/AgentsPage.tsx",
    component: "AgentsPage",
    load: "lazy",
  },
  {
    id: "broadcasts",
    paths: ["/agents/broadcasts"],
    module: "features/agents/BroadcastsPage.tsx",
    component: "BroadcastsPage",
    load: "lazy",
  },
  {
    id: "broadcast",
    paths: ["/agents/broadcasts/:id"],
    module: "features/agents/BroadcastPage.tsx",
    component: "BroadcastPage",
    load: "lazy",
  },
  {
    id: "agent-live",
    paths: ["/agents/:sessionId/live", "/agents/workspace"],
    module: "features/agent-view/MountedLiveViews.tsx",
    component: "LiveViewRoute",
    load: "eager",
    screen: "live",
  },
  {
    id: "agent-artifact",
    paths: ["/agents/:sessionId/artifacts/:slug"],
    module: "features/artifacts/AgentArtifactPage.tsx",
    component: "AgentArtifactPage",
    load: "lazy",
  },
  {
    id: "machines",
    paths: ["/machines"],
    module: "features/machines/MachinesPage.tsx",
    component: "MachinesPage",
    load: "lazy",
  },
  {
    id: "machine",
    paths: ["/machines/:machine"],
    module: "features/machines/MachinePage.tsx",
    component: "MachinePage",
    load: "lazy",
  },
  {
    id: "issue",
    paths: ["/issues/:key/*"],
    module: "features/issue-page/IssuePage.tsx",
    component: "IssuePage",
    load: "lazy",
    screen: "issue",
  },
  {
    id: "priorities",
    paths: ["/priorities"],
    module: "features/priorities/PrioritiesPage.tsx",
    component: "PrioritiesPage",
    load: "lazy",
  },
  {
    id: "priority",
    paths: ["/priorities/:id"],
    module: "features/priorities/PriorityPage.tsx",
    component: "PriorityPage",
    load: "lazy",
  },
  {
    id: "project",
    paths: [
      "/projects/:key",
      "/projects/:key/architecture",
      "/projects/:key/issues",
      "/projects/:key/documents",
    ],
    module: "features/project/ProjectPage.tsx",
    component: "ProjectPage",
    load: "lazy",
  },
  {
    id: "project-document",
    paths: ["/projects/:key/documents/:slug"],
    module: "features/document/DocumentPage.tsx",
    component: "DocumentPage",
    load: "lazy",
  },
  {
    id: "machine-login",
    paths: ["/credentials/machine"],
    module: "features/credentials/MachineLoginRoute.tsx",
    component: "MachineLoginRoute",
    load: "eager",
  },
  {
    id: "settings",
    paths: ["/settings"],
    module: "features/settings/SettingsPage.tsx",
    component: "SettingsPage",
    load: "lazy",
  },
  {
    id: "delivery",
    paths: ["/delivery"],
    module: "features/delivery/DeliveryPage.tsx",
    component: "DeliveryPage",
    load: "lazy",
  },
  {
    id: "pipeline",
    paths: ["/pipeline"],
    module: "features/delivery/PipelinePage.tsx",
    component: "PipelinePage",
    load: "lazy",
  },
  {
    id: "person",
    paths: ["/people/:login"],
    module: "features/people/PersonPage.tsx",
    component: "PersonPage",
    load: "lazy",
  },
  {
    id: "not-found",
    paths: ["*"],
    module: "features/shell/NotFoundPage.tsx",
    component: "NotFoundPage",
    load: "eager",
  },
] as const satisfies readonly RouteEntry[];

export type RouteId = (typeof ROUTES)[number]["id"];

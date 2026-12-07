/** The pages the layout layer reads against the layout rule: every reviewed page of
 *  `e2e/review-routes.ts`, the pages that list excludes only because a pixel comparison or a scan
 *  would not read them the same twice, two pages a reader's choice in this browser draws another
 *  way - the new issue page and the project's board - and the project page and its Architecture
 *  tab, which draw from the architecture source the stress layer syncs on the server. A route may
 *  also carry states - what the page draws once the reader has acted on it - each read at every
 *  width after the plain load.
 *
 *  `e2e/layout-rule.stub.e2e.ts` reads them all, against a recording of their HTTP answers and of
 *  the document and live sockets they draw from (`e2e/layout-sockets.ts`), on every pull request.
 *
 *  Data and locators only, as `e2e/review-routes.ts` is, so `e2e/__tests__/layout-routes.test.ts`
 *  reads it without a browser or a harness: it imports Playwright, a key builder of the app's
 *  own, and modules of data, locators and the waits built from them, none of which starts a
 *  server or reaches `./psql`. */
import type { BrowserContext, Locator, Page } from "@playwright/test";

import { userPreferenceStorageKey } from "../web/src/features/shell/userPreference";
import { openIssueDetails } from "./issue-details";
import { withIssuePage } from "./issue-page-option";
import { hasReadingPane } from "./reading-pane";
import {
  inboxApprovalDrawn,
  type ReviewedRoute,
  type ReviewSeed,
  reviewRoutes,
} from "./review-routes";
import type { WalkRoutePath } from "./two-builds-routes";

/** The ids the stress layer (`e2e/layout-seed.ts`) adds to the review corpus's. */
export interface LayoutSeed extends ReviewSeed {
  /** The live session `/agents/:sessionId/live` and `/agents/:sessionId/artifacts/:slug` open. */
  readonly agentSession: string;
  /** The picture uploaded to that session's conversation. */
  readonly agentArtifactSlug: string;
  /** The open approval request over a spec and its Verification document that the Inbox's
   *  `approval-opened` state opens: its ask, which is its Inbox row's id. */
  readonly inboxApproval: string;
  /** When the stress layer finished writing, ISO 8601. The rows pin their page clock a minute
   *  after it, so every relative time a page draws ("2 minutes ago") reads the same gap on every
   *  run, and a replay of an old recording does not widen it to "3 weeks ago". */
  readonly seededAt: string;
}

/** The name of that picture, which its page draws as its heading. */
export const AGENT_PICTURE = "layout-stress-screenshot-of-the-issue-header-at-1280.png";
/** The first words of the live session's reply, which its live view draws once the replay lands. */
export const AGENT_REPLY_OPENING = "The audit is read.";
/** The repository CORE's architecture source is read from. */
export const ARCHITECTURE_REPO = "acme/layout-architecture";
/** The stress issue's title and labels, as `e2e/layout-seed.ts` writes them (its `prose(…, 170)`
 *  title, and these labels): the new issue page's ready locators name them, so a page that drew
 *  another issue, or this one without its stress data, never settles. */
export const STRESS_TITLE =
  "Local testing workflow for Dispatch, with every header property production holds - measured on production at every width from 360 to 1920 pixels, where a row of elements";
export const STRESS_LABELS = [
  "dispatch",
  "layout",
  "issue-header",
  "inbox",
  "accessibility",
  "regression",
  "phone-width",
  "needs-design-review",
  "customer-visible",
  "performance-budget",
  "browser-test",
  "priority-escalation",
  // A label of 40 wide characters with no break, the most the server takes (`maxIssueLabel16`).
  "mw".repeat(20),
];

/** Opens every closed `CappedGroup` in `scope`, one "+N" press at a time, until none is closed,
 *  and answers how many presses that took. It reads the component's own contract: a closed group
 *  is `[data-layout-group]` with no `data-layout-open`, and its "+N" control is the button marked
 *  `data-layout-more` (or the one inside the `li` so marked, for a named list), which reads
 *  `aria-expanded="false"` while the group is closed and names the group in `aria-controls`.
 *  Each press waits for its own group to open before the next is read, and a press may draw
 *  groups that were folded inside the one it opened, which the next round finds. `group` keeps
 *  it to the groups of that name. Fewer presses than `atLeast` throws: a state that opened
 *  nothing would read the folded page again. Past `maxPresses` presses it throws, since a group
 *  that never stays open would otherwise be pressed for ever. */
export async function openCappedGroups(
  scope: Page | Locator,
  {
    atLeast,
    group,
    maxPresses = 50,
  }: { readonly atLeast: number; readonly group?: string; readonly maxPresses?: number }
): Promise<number> {
  const groups =
    group === undefined
      ? "[data-layout-group]:not([data-layout-open])"
      : `[data-layout-group=${JSON.stringify(group)}]:not([data-layout-open])`;
  const closed = scope
    .locator(
      `${groups} :is(button[data-layout-more], [data-layout-more] > button)[aria-expanded="false"]`
    )
    .filter({ visible: true });
  for (let presses = 0; ; presses += 1) {
    // The caller settled the page, and each press below waits for its own group to open.
    const left = await closed.count();
    if (left === 0) {
      if (presses < atLeast) {
        throw new Error(
          `openCappedGroups: ${presses} "+N" press(es) of ${group ?? "any"} group, fewer than ${atLeast}; the page drew no group past its cap to open`
        );
      }
      return presses;
    }
    if (presses >= maxPresses) {
      throw new Error(
        `openCappedGroups: ${left} group(s) still closed after ${maxPresses} presses of "+N"`
      );
    }
    const control = closed.first();
    // The control's own attribute, read once to find the group this one press opens.
    const opened = await control.getAttribute("aria-controls");
    await control.click();
    await scope
      .locator(`[id=${JSON.stringify(opened ?? "")}][data-layout-open]`)
      .waitFor({ state: "attached" });
  }
}

/** What the page draws once the reader has acted on it: a drawer open, rows selected, a group
 *  expanded. `act` runs on the settled page, with the seed the row read it from, and returns once
 *  what it opened is drawn. */
export interface LayoutState {
  /** The state's own name, which a failing reading names it by. */
  readonly name: string;
  readonly act: (page: Page, seed: LayoutSeed) => Promise<void>;
  /** The `data-layout-group` names the page must mark in this state beyond its route's own: a
   *  state draws on the page its route loads, so a state reading requires the route's groups
   *  (`LayoutRoute.requiredGroups`) and these (`requiredGroupsOf` in `e2e/layout-check.ts`). */
  readonly requiredGroups?: readonly string[];
}

export interface LayoutRoute {
  /** The route's own name, which a row's title and a failing reading name it by. */
  readonly name: string;
  readonly pattern: WalkRoutePath;
  readonly path: (seed: LayoutSeed) => string;
  /** What has to be on the screen before the page has settled (`waitForRouteSettled`, which waits
   *  for no paint on a layout row's page, answered from routes): content alone, never a state that
   *  is paint alone, which moves no box a reading measures. */
  readonly ready: (page: Page) => readonly Locator[];
  /** A choice the reader made in this browser that the page reads, set on the row's context
   *  before its first load. */
  readonly prepare?: (context: BrowserContext) => Promise<void>;
  /** The states read after the plain load, at every width. */
  readonly states?: readonly LayoutState[];
  /** The `data-layout-group` names the page must mark as it loads with the stress layer, so a
   *  growing group nobody marked fails rather than passing unmeasured. */
  readonly requiredGroups?: readonly string[];
  /** The fewest elements the page's own region (`[data-testid="main-content"]`) holds once drawn,
   *  where it is fewer than `MIN_ELEMENTS` (`e2e/layout-check.ts`), with why. The route's ready
   *  locators still have to be on the screen first, so a sign-in page or a skeleton still fails. */
  readonly minElements?: { readonly count: number; readonly reason: string };
}

/** The Peek drawer, the Inbox over the page it is opened from: the compact header's Peek below
 *  the wide layout, the sidebar's from it up (`app.tsx`, `Sidebar.tsx`). */
const peekDrawer: LayoutState = {
  act: async (page) => {
    await page
      .getByRole("button", { name: "Peek at the inbox without leaving this page" })
      .filter({ visible: true })
      .first()
      .click();
    const drawer = page.getByTestId("inbox-drawer");
    await drawer.getByRole("checkbox").first().waitFor();
  },
  name: "peek-drawer",
};

/** Two rows of the issues table selected, which draws the selection toolbar over the page. */
const twoRowsSelected: LayoutState = {
  act: async (page) => {
    const rows = page.locator("#project-issues-panel tr[data-issue-row]");
    for (const index of [0, 1]) {
      await rows.nth(index).getByRole("checkbox").check();
    }
    await page.getByRole("toolbar").filter({ hasText: "2 selected" }).waitFor();
  },
  name: "two-rows-selected",
};

/** The issues table searched for the stress issue by its title, which draws that issue's row and
 *  its Labels cell, the stress issue's 13 labels, a list of R3. The table draws only the rows in
 *  its window, and the plain load's window does not reach that row, so the plain load cannot be
 *  held to the group. */
const stressRowSearched: LayoutState = {
  act: async (page) => {
    const words = STRESS_TITLE.slice(0, 40);
    await page.getByRole("searchbox", { name: "Search issues" }).fill(words);
    await page
      .locator("#project-issues-panel tr[data-issue-row]")
      .filter({ hasText: words })
      .first()
      .waitFor();
  },
  name: "stress-row-searched",
  requiredGroups: ["labels"],
};

/** The board with every card's labels opened by its "+N": the stress issue's card holds 13
 *  labels, past the cap, so they wrap inside the card. */
const boardLabelsOpened: LayoutState = {
  act: async (page) => {
    await openCappedGroups(page, { atLeast: 1, group: "labels" });
  },
  name: "labels-opened",
  requiredGroups: ["labels"],
};

/** A priority's issues table with its Labels column ticked under Columns: the table opens with
 *  Labels hidden (`priorities/PriorityPage.tsx`), and the stress issue's row then draws its 13
 *  labels, a list of R3. */
const priorityLabelsShown: LayoutState = {
  act: async (page) => {
    const work = page.getByRole("region", { name: "Priority issues" });
    await work.getByRole("button", { exact: true, name: "Columns" }).click();
    await page
      .getByRole("dialog", { name: "Columns" })
      .getByRole("checkbox", { exact: true, name: "Labels" })
      .check();
    await page.keyboard.press("Escape");
    await work.locator('[data-layout-group="labels"]').first().waitFor();
  },
  name: "labels-shown",
  requiredGroups: ["labels"],
};

/** The Delivery page's session-groups editor, which "Edit groups" opens from the foot of the
 *  page's filter panel (the row's one filter trigger, `data-control="panel-trigger"`): each group
 *  lists its sessions as chips, a list of R3, and the stress layer's group holds eleven, past the
 *  cap. */
const sessionGroupsEdited: LayoutState = {
  act: async (page) => {
    await page.locator('[data-control="control-row"] [data-control="panel-trigger"]').click();
    await page.getByRole("button", { exact: true, name: "Edit groups" }).click();
    await page
      .getByRole("dialog", { name: "Session groups" })
      .locator('[data-layout-group="group-sessions"]')
      .first()
      .waitFor();
  },
  name: "session-groups",
  requiredGroups: ["group-sessions"],
};

/** That editor with every group's sessions opened by its "+N". */
const sessionGroupsOpened: LayoutState = {
  act: async (page, seed) => {
    await sessionGroupsEdited.act(page, seed);
    await openCappedGroups(page.getByRole("dialog", { name: "Session groups" }), {
      atLeast: 1,
      group: "group-sessions",
    });
  },
  name: "session-groups-opened",
  requiredGroups: ["group-sessions"],
};

/** Every capped group of the Agents page opened by its "+N": the roles of each drawn row (the
 *  stress layer's first session holds fourteen), then every agent selected and the composer's
 *  chosen agents. The rows are opened before the selection, so the composer that sticks to the
 *  bottom of a narrow screen covers none of their controls. */
const groupsExpanded: LayoutState = {
  act: async (page) => {
    await openCappedGroups(page, { atLeast: 1, group: "roles" });
    await page.getByRole("checkbox", { name: "Select all matching agents" }).check();
    await page.getByRole("region", { exact: true, name: "Broadcast" }).waitFor();
    await openCappedGroups(page, { atLeast: 1, group: "chosen-agents" });
  },
  name: "groups-expanded",
  requiredGroups: ["roles", "chosen-agents"],
};

/** Every agent selected for a broadcast, which draws the composer and its list of chosen agents
 *  (`AgentsPage.tsx`'s "Selected agents"): the stress layer's 18 sessions are past its cap. */
const allAgentsSelected: LayoutState = {
  act: async (page) => {
    await page.getByRole("checkbox", { name: "Select all matching agents" }).check();
    await page.getByRole("region", { exact: true, name: "Broadcast" }).waitFor();
  },
  name: "all-agents-selected",
  requiredGroups: ["chosen-agents"],
};

/** The Inbox row `id` opened, the way the pointer opens it: below the wide layout its reading
 *  view stands in place of the list, from it up the reading column shows it beside the list. */
async function openInboxRow(page: Page, id: string): Promise<void> {
  await page.locator(`[data-inbox-row="${id}"]`).first().locator("time").first().click();
  await (hasReadingPane(page)
    ? page.locator(`[data-inbox-row="${id}"][data-inbox-selected="true"]`)
    : page.locator(`[data-inbox-reading-row="${id}"]`)
  ).waitFor();
}

/** The first row of the Inbox opened. */
const inboxItemOpened: LayoutState = {
  act: async (page) => {
    // The list has settled before a state acts, and a row carries its id from its first frame.
    const id = await page.locator("[data-inbox-row]").first().getAttribute("data-inbox-row");
    if (id === null) throw new Error("the Inbox's first row carries no data-inbox-row id");
    await openInboxRow(page, id);
  },
  name: "item-opened",
};

/** The stress layer's open approval over a spec and its Verification document opened by its own
 *  row, which the fresh seed lists under No priority, a band that opens unfolded, so the reading
 *  does not depend on what the Inbox lists first. The page is read once the approval is drawn
 *  (`inboxApprovalDrawn`): until its document's read lands, the item holds no line of the
 *  request's state to measure. */
const inboxApprovalOpened: LayoutState = {
  act: async (page, seed) => {
    await openInboxRow(page, seed.inboxApproval);
    await inboxApprovalDrawn(page).first().waitFor();
  },
  name: "approval-opened",
};

/** That row opened and left again by the reading view's own Inbox control, which brings the
 *  list back at the row: below the wide layout alone, where the list gave way to the view; from
 *  it up the list never left, so this reads the opened row beside it. */
const inboxBackToList: LayoutState = {
  act: async (page, seed) => {
    await inboxItemOpened.act(page, seed);
    if (hasReadingPane(page)) return;
    await page
      .getByTestId("inbox-reading-view")
      .getByRole("button", { exact: true, name: "Back to the Inbox list" })
      .click();
    await page.getByTestId("inbox-reading-view").waitFor({ state: "detached" });
    await page.getByTestId("inbox-list").waitFor();
  },
  name: "back-to-list",
};

/** The lists of chips today's issue page draws from the stress issue's data: its 13 labels, its
 *  13 components, its 15 pull requests, and its links that are no pull request. Each is a list of
 *  R3, which `components/CappedGroup.tsx` marks with these names. The header draws the labels as
 *  the page loads; the components, the pull requests and the links are rows of its Details, which
 *  the reader opens (`issueDetailsOpen`). */
const ISSUE_HEADER_GROUPS = ["labels"];
const ISSUE_DETAILS_GROUPS = [...ISSUE_HEADER_GROUPS, "components", "pull-requests", "links"];

/** Opens today's issue header's Details as a reader does. Whether it is open is the reader's
 *  choice, kept in this browser (`issue.details`), so once Details is drawn the choice is
 *  forgotten again: the row's next fresh load reads the page as it loads for a reader who never
 *  opened it. */
async function openIssueHeaderDetails(page: Page): Promise<void> {
  await openIssueDetails(page);
  // Every login's choice: the key is the preference's and then the login
  // (`userPreferenceStorageKey`).
  const prefix = userPreferenceStorageKey("", "issue.details");
  await page.evaluate((keyPrefix) => {
    for (const key of Object.keys(window.localStorage)) {
      if (key.startsWith(keyPrefix)) window.localStorage.removeItem(key);
    }
  }, prefix);
}

/** Today's issue header with its Details open. */
const issueDetailsOpen: LayoutState = {
  act: openIssueHeaderDetails,
  name: "details-open",
  requiredGroups: ISSUE_DETAILS_GROUPS,
};

/** Details open, and every capped group on the page opened by its "+N", each then showing every
 *  entry by the reader's own choice (`data-layout-open`). */
const issueGroupsExpanded: LayoutState = {
  act: async (page) => {
    await openIssueHeaderDetails(page);
    await openCappedGroups(page, { atLeast: 1 });
  },
  name: "groups-expanded",
  requiredGroups: ISSUE_DETAILS_GROUPS,
};

/** The states every route of today's issue page is read in, after its plain load. */
const ISSUE_STATES = [issueDetailsOpen, issueGroupsExpanded];

/** The names of Dashboard's four Progress tiles, in their order (`DASHBOARD_WORDS.tiles`,
 *  `web/src/features/issue-page/page-words-dashboard.ts`): each tile is a button its name opens,
 *  and the list it opens is named the same. */
const DASHBOARD_TILES = [
  "Statements met",
  "Checks passed",
  "Children done",
  "Questions waiting on others",
];

/** Every tile of Dashboard's Progress part opened, as a reader presses each: a tile draws the
 *  list of what its number counts only once it is pressed (`dashboard/ProgressTiles.tsx`), and
 *  that list names each statement, check, child or question by its whole name, which on the
 *  stress issue is a sentence. A tile that counts nothing opens an empty list. The state waits
 *  for one entry of them all, so a state that drew no entry fails rather than read the closed
 *  tiles again, and then for every entry's own name: an entry stands in the page's word for its
 *  kind ("check"), marked as the page's own words, until Dashboard's batched read of names
 *  answers, and a reading of that short word would miss a name too long for its tile. */
const dashboardTilesOpen: LayoutState = {
  act: async (page) => {
    const progress = page
      .locator("#issue-dashboard-panel")
      .getByRole("region", { exact: true, name: "Progress" });
    for (const name of DASHBOARD_TILES) {
      await progress.getByRole("button", { name: new RegExp(`^${name}`) }).click();
      await progress.getByRole("list", { exact: true, name }).waitFor({ state: "attached" });
    }
    await progress.getByRole("listitem").first().waitFor();
    await progress.locator("li[data-page-chrome]").first().waitFor({ state: "detached" });
  },
  name: "tiles-open",
};

/** A short page's floor: four fifths of what its own region drew at its narrowest width on the
 *  stress seed, so a page that drew a heading and nothing else still fails. */
function shortPage(measured: number): NonNullable<LayoutRoute["minElements"]> {
  return {
    count: Math.max(3, Math.floor(measured * 0.8)),
    reason: `a short page: ${measured} elements in its own region at its narrowest, on the stress seed`,
  };
}

/** What a reviewed route adds here: its states, the groups it must mark and its floor. */
const additions: Readonly<
  Record<string, Pick<LayoutRoute, "minElements" | "requiredGroups" | "states">>
> = {
  "agent-workspace": { minElements: shortPage(7) },
  agents: {
    requiredGroups: ["roles"],
    states: [peekDrawer, allAgentsSelected, groupsExpanded],
  },
  answers: { minElements: shortPage(32) },
  broadcast: { minElements: shortPage(48) },
  broadcasts: { minElements: shortPage(14) },
  "credentials-machine": { minElements: shortPage(24) },
  // The editor that holds the session-group chips draws only once "Edit groups" opens it, so
  // the group is required of those states and not of the plain page.
  delivery: { states: [sessionGroupsEdited, sessionGroupsOpened] },
  // Each child's links are a capped group of their own, in every state: a state's groups replace
  // the route's.
  "issue-children": {
    requiredGroups: [...ISSUE_HEADER_GROUPS, "child-links"],
    states: ISSUE_STATES.map((state) => ({
      ...state,
      requiredGroups: [...(state.requiredGroups ?? []), "child-links"],
    })),
  },
  // Dashboard's tiles draw their lists only once pressed, beside the states of every issue tab.
  "issue-dashboard": { states: [...ISSUE_STATES, dashboardTilesOpen] },
  inbox: { states: [inboxItemOpened, inboxBackToList, inboxApprovalOpened] },
  machine: { minElements: shortPage(46) },
  machines: { minElements: shortPage(15) },
  "not-found": { minElements: shortPage(4) },
  person: { minElements: shortPage(27) },
  // The priority page's issues table opens with Labels hidden, so the page as it loads draws no
  // labels list; the reader who ticks Labels under Columns gets one.
  priority: { states: [priorityLabelsShown] },
  "project-document": { minElements: shortPage(49) },
  "project-documents": { minElements: shortPage(40) },
  // The Labels cell of the stress issue's row, which the searched table draws.
  "project-issues": { states: [twoRowsSelected, stressRowSearched] },
};

const reviewed: readonly LayoutRoute[] = reviewRoutes
  .filter((route): route is ReviewedRoute => route.kind === "reviewed")
  .map(({ name, path, pattern, ready }) => ({
    name,
    path,
    pattern,
    ready,
    // Today's issue page, whichever tab: the header draws the labels as it loads, and its Details
    // the components and the pull requests.
    ...(name.startsWith("issue-")
      ? { requiredGroups: ISSUE_HEADER_GROUPS, states: ISSUE_STATES }
      : {}),
    ...additions[name],
  }));

/** The routes the review table excludes that this layer does not read either, each with why.
 *  Every other excluded route is read below; `e2e/__tests__/layout-routes.test.ts` holds the two
 *  lists to the table. */
export const layoutUnread: Readonly<Record<string, string>> = {
  credentials:
    "It draws InboxPage, the same component as / (the inbox entry of ROUTES, web/src/route-data.ts), which the inbox route reads.",
};

export const layoutRoutes: readonly LayoutRoute[] = [
  ...reviewed,
  {
    name: "issue-spec-outline",
    // The new issue page: today's page unless the reader chose it, in this browser.
    path: (seed) => `/issues/${seed.issue}/spec`,
    pattern: "/issues/:key/*",
    prepare: (context) => withIssuePage(context, "alice"),
    // The page's root draws in its first frame, saying "Loading issue…"; the column and the
    // title are drawn once its read of the issue answered (`e2e/issue-page.ts`'s `gotoIssue`).
    ready: (page) => [
      page.getByTestId("issue-column"),
      // The stress issue's whole title, and its labels: one of them drawn, or - where the page
      // folds every one of them by width under INFRA-1196's R13, as at 360 px - its count of all
      // thirteen.
      page
        .locator("[data-issue-page]")
        .getByRole("heading", { exact: true, level: 1, name: STRESS_TITLE }),
      page
        .locator("[data-issue-page]")
        .getByText(new RegExp(`^(${STRESS_LABELS.join("|")})$`))
        .filter({ visible: true })
        .or(
          page
            .locator("[data-issue-page]")
            .getByRole("button", { exact: true, name: `+${STRESS_LABELS.length} labels` })
        )
        .first(),
    ],
  },
  {
    name: "project-board",
    // The project's board: its list unless the reader chose the board, in this browser.
    path: (seed) => `/projects/${seed.project}/issues`,
    pattern: "/projects/:key/issues",
    prepare: async (context) => {
      await context.addInitScript(() => {
        try {
          window.localStorage.setItem("dispatch.project.issue-view:alice", "board");
        } catch {
          // This frame has no storage of its own, and the page reads none from it.
        }
      });
    },
    ready: (page) => [page.locator("[data-board-card]").first()],
    // The stress issue's card draws its 13 labels, a list of R3.
    requiredGroups: ["labels"],
    states: [boardLabelsOpened],
  },
  {
    name: "project",
    // Excluded from the review table because it redirects with no architecture source; the
    // stress layer gives CORE one, so it opens on its Architecture tab.
    path: (seed) => `/projects/${seed.project}`,
    pattern: "/projects/:key",
    ready: (page) => [
      page.getByRole("heading", { exact: true, level: 1, name: "Core" }),
      page.getByRole("tab", { name: "Architecture", selected: true }),
    ],
  },
  {
    name: "project-architecture",
    // Excluded from the review table for want of a synced architecture source, which the
    // stress layer syncs.
    path: (seed) => `/projects/${seed.project}/architecture`,
    pattern: "/projects/:key/architecture",
    ready: (page) => [
      page.getByTestId("architecture-source").filter({ hasText: `${ARCHITECTURE_REPO}/main` }),
    ],
  },
  {
    minElements: shortPage(45),
    name: "agent-live",
    // Excluded from the review table because its frames land over a live socket and the view
    // scrolls as they do, so no two shots match; a layout reading taken once the replayed turns
    // are drawn reads the same boxes every time.
    path: (seed) => `/agents/${seed.agentSession}/live`,
    pattern: "/agents/:sessionId/live",
    ready: (page) => [
      page.getByTestId("agent-message-assistant").filter({ hasText: AGENT_REPLY_OPENING }),
    ],
  },
  {
    minElements: shortPage(41),
    name: "agent-artifact",
    // Excluded from the review table because its chrome is the issue-artifact page's; the
    // layout rule reads that chrome around a picture, which no other route draws.
    path: (seed) => `/agents/${seed.agentSession}/artifacts/${seed.agentArtifactSlug}`,
    pattern: "/agents/:sessionId/artifacts/:slug",
    ready: (page) => [
      page.getByRole("heading", { name: AGENT_PICTURE }),
      page.getByRole("img", { name: `${AGENT_PICTURE} version 1` }),
    ],
  },
];

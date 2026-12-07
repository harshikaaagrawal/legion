/** The pages the review layers open, one row per page: the router path it stands for, the URL to
 *  open against `e2e/review-seed.ts`'s corpus, and the locator that says the page is drawn. Two
 *  layers read it - an accessibility pass and a containerised visual review - so the count of
 *  pages each covers is a program's answer rather than a sentence in a plan, and
 *  `e2e/__tests__/review-routes.test.ts` holds every row to the router's route list, `ROUTES` in
 *  `web/src/route-data.ts`, through `e2e/two-builds-routes.ts`: a page the router adds is reviewed
 *  or excluded with a reason, never silently unreviewed.
 *
 *  This module holds data, locators, the one wait built from them, and the two sources that wait
 *  reads requests in flight from, each saying what answers its page: `listedRequests`, Playwright's
 *  own list, for a real server, and `trackDocumentRequests`, which opens a CDP session on the
 *  test's own page, for routes. The visual review runs in a container that carries no `psql`
 *  binary, so nothing here may reach `./psql`, `./seed` or `./delivery-seed`: its only imports are
 *  `@playwright/test` - its types and `expect`, which `waitForRouteSettled` asserts with - and
 *  `./two-builds-routes`'s route paths, a type, from a module whose one import,
 *  `web/src/route-data.ts`, imports nothing. */
import { expect, type Locator, type Page, type Request } from "@playwright/test";

import type { WalkRoutePath } from "./two-builds-routes";

/** The ids the review layers' seed makes, which a route's path is built from. */
export interface ReviewSeed {
  readonly issue: string;
  readonly project: string;
  /** A machine of the seeded registry, which `/machines/:machine` is opened on. */
  readonly machine: string;
  /** The login whose `/people/:login` page is opened: the person every human write of the
   *  corpus is made as, so their page lists what they wrote rather than its empty state. */
  readonly person: string;
  readonly broadcast: string;
  readonly projectDocumentSlug: string;
  readonly issueArtifactSlug: string;
  /** The priority `/priorities/:id` is opened on: the first of the thirteen `e2e/review-seed.ts`
   *  writes, which carries work in flight under it and work in backlog under it, so both pages
   *  draw rows rather than the sentence a deployment that has written no priority draws. */
  readonly priority: string;
  /** The `from=…&to=…` query string, without the leading "?". */
  readonly deliveryQuery: string;
  /** The `?at=` value the Pipeline page pins its seven days to. */
  readonly pipelineAt: string;
  /** The read marks the seed wrote before any row (`markWhatTheShotPagesRead`), which the visual
   *  rows' guard lets a page write again only exactly as they stand (`e2e/visual-guard.ts`). */
  readonly readMarks: SeededReadMarks;
}

/** The read marks a seed wrote: each session's replies marked read, by session id, and each
 *  document's read version, by document id. A page's write of a mark is a repeat that moves
 *  nothing only when it names replies the seed marked and the version the seed wrote. */
export interface SeededReadMarks {
  readonly agents: Readonly<Record<string, readonly string[]>>;
  readonly documents: Readonly<Record<string, number>>;
}

/** The seed the containerised visual review reads, which is `e2e/visual-seed.ts`'s output. A
 *  type of its own because a shot row that silently skipped its clock pin would bring back the
 *  minute-boundary drift the pin exists to remove, and that shows up only as baselines
 *  differing late in a run. */
export interface VisualSeed extends ReviewSeed {
  /** When `e2e/visual-seed.ts` finished writing this corpus, ISO 8601. The visual rows pin
   *  their page clock a little after it, so every relative label the pages draw reads the same
   *  on every run. */
  readonly seededAt: string;
}

/** Which layer reads an entry: the accessibility scan, the desktop shot, and the phone shot -
 *  the same page again in the `visual-phone` project, for the pages a phone width rearranges
 *  (`phoneShotRoutes` below). */
export type ReviewLayer = "scan" | "shoot" | "shoot-phone";

export type ReviewRoute =
  | {
      readonly kind: "reviewed";
      /** The entry's own name, which a row's title and a snapshot's file name are built from. */
      readonly name: string;
      /** The router path this entry stands for, exactly as `ROUTES` (`web/src/route-data.ts`)
       *  writes it: typed as that list's own paths (`WalkRoutePath`), so a pattern no router
       *  route has is a compile error and `e2e/__tests__/review-routes.test.ts` is left the
       *  direction no type can express - that every router route is covered. */
      readonly pattern: WalkRoutePath;
      readonly path: (seed: ReviewSeed) => string;
      /** Everything whose content has to be on the screen before this page has settled, one
       *  locator per fact: a page draws in parts, and the part that arrives last is not always the
       *  part a heading proves. Each row's comment says what each of its locators proves, and
       *  `waitForRouteSettled` is what every layer waits on, never one of these alone. */
      readonly ready: (page: Page) => readonly Locator[];
      readonly layers: readonly ReviewLayer[];
    }
  | {
      readonly kind: "excluded";
      readonly name: string;
      readonly pattern: WalkRoutePath;
      readonly reason: string;
    };

/** The scan and the desktop shot, which is every reviewed page unless its row says otherwise.
 *  A row that is shot on a phone too spreads this and adds `"shoot-phone"`. */
const bothLayers: readonly ReviewLayer[] = ["scan", "shoot"];

/** The width from which the shell draws its wide layout - the Inbox's reading pane beside the
 *  list, the document margin as a column rather than a bottom sheet. Two rows below branch on
 *  it, so the number lives here and a change to the breakpoint is one edit. */
const WIDE_LAYOUT_MIN_PX = 1280;

/** Whether `page`'s viewport is wide enough for that layout, which decides what a row has to
 *  wait for: the phone projects draw neither of the two elements above. */
function wideLayout(page: Page): boolean {
  return (page.viewportSize()?.width ?? 0) >= WIDE_LAYOUT_MIN_PX;
}

/** An opened approval request drawn in the Inbox: its document's text under the request's
 *  question (`ApprovalBody`, `web/src/features/inbox/ReadingPane.tsx`). The document's read
 *  brings the request's state with it, in the column's head from 768 px and in the item below
 *  it, and the text is drawn after both. */
export function inboxApprovalDrawn(page: Page): Locator {
  return page
    .getByTestId("inbox-pane")
    .filter({ has: page.getByTestId("pane-approval-question") })
    .getByRole("article", { exact: true, name: "Document" })
    .filter({ hasText: /\S/ });
}

/** A document drawn: its connection dot once its socket is up, and its editor. The dot's
 *  accessible name is its `title` (`web/src/features/doc/ConnectionDot.tsx`), which reads
 *  "connected" only in that state, so it matches nothing while the page still draws "Connecting
 *  to the document…"; it is drawn in the document's header, so it proves the header is on the
 *  screen as well as connected. The editor has its role and name from
 *  `web/src/features/doc/editor.ts` only once it is built and bound, after the dot reads
 *  "connected", so it proves the document body is drawn. Both are spelled here rather than
 *  imported from `./editor`, which locates the same two: `./editor` reaches no `./psql`, so the
 *  container rule would allow it, but it pulls `@hocuspocus/provider`, `lib0` and
 *  `web/src/api/live-socket` - and so React and @tanstack/react-query - into a module of data and
 *  locators that a bun unit test imports. */
function documentDrawn(page: Page): readonly Locator[] {
  return [
    page.getByRole("status", { name: "connected" }),
    page.getByRole("textbox", { name: "Document editor" }),
  ];
}

export const reviewRoutes: readonly ReviewRoute[] = [
  {
    kind: "reviewed",
    layers: [...bothLayers, "shoot-phone"],
    name: "inbox",
    path: () => "/",
    pattern: "/",
    // The page's own heading, and - where the reader's column is drawn at all - the control
    // the column's head offers only once its document is drawn and placed at the block the row
    // is about ("Skip to the answer", `web/src/features/inbox/PaneDocument.tsx`). The column
    // waits `DOCUMENT_SETTLE_MS` before it reads its document, so a page read on the heading
    // alone caught the head without that control in one run of the drift probe and with it in
    // the next. The column shows from the wide layout's width and nowhere narrower
    // (`READING_PANE_QUERY`, `web/src/features/shell/useDialog.ts`): below it the Inbox lists
    // short rows and opens none by itself, so the phone row has nothing there to wait for. A
    // phone's heading is its one bar's name, with the Inbox count after it, and a phone draws no
    // heading over a row the reader opened, where the view's Back stands. An approval request the
    // reader opens in the column offers no Skip to the answer; it has settled once it is drawn
    // (`inboxApprovalDrawn`).
    ready: (page) => {
      const heading = page.getByRole("heading", { level: 1, name: /^Inbox( \d+)?$/ });
      const wideEnoughForPane = wideLayout(page);
      return wideEnoughForPane
        ? [
            heading,
            page.getByRole("button", { name: "Skip to the answer" }).or(inboxApprovalDrawn(page)),
          ]
        : [
            heading
              .or(page.getByRole("button", { exact: true, name: "Back to the Inbox list" }))
              .first(),
          ];
    },
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "answers",
    path: () => "/answers",
    pattern: "/answers",
    ready: (page) => [page.getByRole("heading", { name: "Answered by you" })],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "agents",
    path: () => "/agents",
    pattern: "/agents",
    // Exact: the page draws `<section aria-label="Agents empty state">` inside the region when
    // the registry holds nobody, and a substring match would then find two.
    ready: (page) => [page.getByRole("region", { exact: true, name: "Agents" })],
  },
  {
    kind: "reviewed",
    // The scan covers the standalone empty state. Browser workspace checks drive the shared
    // layout with live conversations in both panes and at the phone width.
    layers: ["scan"],
    name: "agent-workspace",
    path: () => "/agents/workspace",
    pattern: "/agents/workspace",
    ready: (page) => [page.getByText("Open an agent from Agents or the sidebar.")],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "broadcasts",
    path: () => "/agents/broadcasts",
    pattern: "/agents/broadcasts",
    ready: (page) => [page.getByRole("region", { name: "Broadcasts" })],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "broadcast",
    path: (seed) => `/agents/broadcasts/${seed.broadcast}`,
    pattern: "/agents/broadcasts/:id",
    ready: (page) => [page.getByRole("region", { name: "Broadcast" })],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "issue-dashboard",
    path: (seed) => `/issues/${seed.issue}/dashboard`,
    pattern: "/issues/:key/*",
    // Inside the tab's panel, which the page draws only once a reader opens the tab
    // (`web/src/features/issue/IssuePage.tsx`): the count of what waits, drawn once the reads its
    // items come from have answered; the tiles, drawn once the issue's read has
    // (`web/src/features/dashboard/DashboardTab.tsx`); and the Checks passed tile's whole, which
    // is 0 until the check results answer and then the seed's checks, which neither of the other
    // two waits for. The tiles' own lists are named by a later read still, and are shut here.
    ready: (page) => {
      const panel = page.locator("#issue-dashboard-panel");
      return [
        panel.getByTestId("dashboard-waiting-count"),
        panel.getByRole("region", { exact: true, name: "Progress" }),
        panel.locator('[role="meter"][aria-label="Checks passed"]:not([aria-valuemax="0"])'),
      ];
    },
  },
  {
    kind: "reviewed",
    layers: [...bothLayers, "shoot-phone"],
    name: "issue-spec",
    path: (seed) => `/issues/${seed.issue}/spec`,
    pattern: "/issues/:key/*",
    // Two facts, each of which one run of the drift probe caught this page without.
    //
    // The document, drawn (`documentDrawn`): its header here is the spec's own toolbar
    // (`SpecToolbar.tsx`), which is drawn with the document.
    //
    // And the margin's decision card with the block its decision shaped named by that block's
    // own words. The card arrives with the decisions view, after the document; its preview
    // then holds the reference as the reader wrote it (`dispatch://CORE-1/spec#b-<uuid>`)
    // until the reference graph answers, and the words replace it
    // (`web/src/features/refs/MarkdownPreview.tsx`). Both states were shot. The words are the
    // spec block `e2e/review-seed.ts` points the decision at.
    //
    // The margin is a column beside the document at the wide layout's width and a bottom sheet
    // below it, shut until a button opens it (`web/src/features/margin/MarginSheet.tsx`), so the
    // card is on the screen at a desktop width and nowhere narrower. The phone row of this page
    // waits on the document alone, as the Inbox row waits on its heading alone.
    ready: (page) => {
      const wideEnoughForMargin = wideLayout(page);
      return wideEnoughForMargin
        ? [
            ...documentDrawn(page),
            page
              .locator("[data-margin-item] [data-decision-statements]")
              .getByText("One command, a seeded corpus, a signed-in browser."),
          ]
        : documentDrawn(page);
    },
  },
  {
    kind: "reviewed",
    // Not shot: what this page draws last is a turn that reaches it over the live socket
    // rather than with the first read, so the page is sometimes 1280x905 where the baseline
    // is 1280x925, carrying the `Jump to latest` pill a settled view does not - measured in
    // one container run of five of one tree (42479821620), and a size mismatch is a
    // difference no pixel bound can absorb. It is the same race the phone copy of this page
    // was taken out of the shot set for. The binding the shots of it carried - the docked
    // composer's `SURFACE`, in both schemes - is read off the live element by the kept row of
    // `e2e/theme.e2e.ts` instead, which is a stronger claim than a snapshot made. A scan
    // reads the DOM and does not care which turns have landed, so this page keeps that layer.
    layers: ["scan"],
    name: "issue-conversation",
    path: (seed) => `/issues/${seed.issue}/conversation`,
    pattern: "/issues/:key/*",
    ready: (page) => [page.getByRole("list", { name: "Conversation turns" })],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "issue-children",
    path: (seed) => `/issues/${seed.issue}/children`,
    pattern: "/issues/:key/*",
    // The child's own row, not the panel: the panel is in the DOM while another tab is open.
    ready: (page) => [page.locator("#issue-children-panel").getByRole("listitem").first()],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "issue-artifacts",
    path: (seed) => `/issues/${seed.issue}/artifacts`,
    pattern: "/issues/:key/*",
    // The primary document's row. An issue's spec is `spec.md` under the slug `spec`
    // (`issue_create.go`), so the row's test id is `artifact-spec`.
    ready: (page) => [page.getByTestId("artifact-spec")],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "issue-activity",
    path: (seed) => `/issues/${seed.issue}/activity`,
    pattern: "/issues/:key/*",
    ready: (page) => [page.getByRole("list", { name: "Issue activity" })],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "issue-plan",
    path: (seed) => `/issues/${seed.issue}/plan`,
    pattern: "/issues/:key/*",
    // The Needs pointer of the second task, drawn as the block's own words once the reference
    // graph answers them and as the reference's short form ("CORE-1 plan-md block") until then
    // (`web/src/features/plan/PlanTab.tsx`'s `BlockLink`, `refs/routes.ts`'s `shortForm`). The
    // tab's own test id is drawn before that answer, which is why the probe read the chip in
    // one run and the title in the other. The words are the plan task `e2e/review-seed.ts`
    // writes, so a change to that corpus fails this row rather than a baseline. And the status
    // mark the editor draws before the bare issue key the plan's first line writes ("How CORE-1
    // is built."), as the issue-verification row reads it.
    ready: (page) => [
      page.getByTestId("plan-task-needs").getByRole("link", { name: "Write the route table." }),
      page.getByTestId("plan-tab").locator("a.dispatch-reference svg[data-status-glyph]"),
    ],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "issue-verification",
    path: (seed) => `/issues/${seed.issue}/verification`,
    pattern: "/issues/:key/*",
    // The status mark the editor draws, with the key, over the bare issue key its document's
    // first line writes ("How CORE-1 is proved."): the key's own characters are hidden and the
    // mark and the key are drawn in their place once `issueSummaryQuery` answers with the issue's
    // status (`proof-editor`'s `reference-decorations.ts`,
    // `web/src/features/doc/document-references.tsx`). The tab's own test id is drawn with the
    // empty document, so a page read on it alone is shot with the bare key or with the mark; this
    // waits for the document and that answer together.
    ready: (page) => [
      page.getByTestId("verification-tab").locator("a.dispatch-reference svg[data-status-glyph]"),
    ],
  },
  {
    kind: "reviewed",
    // Not shot: under "Shaped:" the panel intentionally draws each shaped block link as
    // `Block <id>` (`DecisionsPanel.tsx`, #3125), never by the block's words. That id is a
    // minted UUID fresh in every seeded corpus; a mask does not hold it either, since a uuid is
    // a fixed count of characters and not a fixed width, so the painted rectangle moves with the
    // glyphs. Three container runs measured it at 153, 781 and 794 pixels. A scan reads the DOM
    // and does not care, so this page is reviewed by that layer alone.
    layers: ["scan"],
    name: "issue-decisions",
    path: (seed) => `/issues/${seed.issue}/decisions`,
    pattern: "/issues/:key/*",
    // The panel's region, and the link to the spec block the decision shaped once the
    // reference graph has answered. Until it does, the shared decision card draws the statement
    // by its fallback word, and waiting for the spec block's words settles the card with no
    // mask, because the words are the spec block `e2e/review-seed.ts` names.
    ready: (page) => [
      page.getByRole("region", { name: "Waiting for your review" }),
      page
        .locator("[data-decision-statements]")
        .getByRole("link", { name: "One command, a seeded corpus, a signed-in browser." }),
    ],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "issue-artifact",
    path: (seed) => `/issues/${seed.issue}/artifacts/${seed.issueArtifactSlug}`,
    pattern: "/issues/:key/*",
    // The document, drawn (`documentDrawn`): `artifact-header` is drawn while the editor still
    // says "Connecting to the document…", and `ArtifactHeader.tsx` draws the dot inside that
    // header.
    ready: documentDrawn,
  },
  // `/priorities` draws one table at a time, on one of three tabs the address names (`?tab=`,
  // `web/src/features/priorities/PrioritiesPage.tsx`), so each tab is an entry of its own. The
  // page's own heading is on the screen while the priorities read is still out, over `Loading
  // priorities`, and a fault's tab stands over its table while that fault list's own issue
  // listing is still out, so each entry waits for a row the seed wrote: the first priority of
  // the order, the issue active under no priority, and the issue in backlog that advances one.
  // Each fault list is the Issues table, named by the label the page passes it with " table"
  // after it (`features/project/IssuesTable.tsx`). The rows are `e2e/review-seed.ts`'s, so a
  // change to that corpus fails these entries rather than a baseline.
  {
    kind: "reviewed",
    layers: [...bothLayers, "shoot-phone"],
    name: "priorities",
    path: () => "/priorities",
    pattern: "/priorities",
    ready: (page) => [
      page.getByRole("table", { name: "Priorities table" }).getByRole("row", { name: /^#1 / }),
    ],
  },
  {
    kind: "reviewed",
    layers: [...bothLayers, "shoot-phone"],
    name: "priorities-in-flight",
    path: () => "/priorities?tab=none",
    pattern: "/priorities",
    ready: (page) => [
      page
        .getByRole("table", { exact: true, name: "Active under no priority table" })
        .getByRole("row", { name: /Broadcast recipients keep their send order/ }),
    ],
  },
  {
    kind: "reviewed",
    layers: [...bothLayers, "shoot-phone"],
    name: "priorities-backlog",
    path: () => "/priorities?tab=backlog",
    pattern: "/priorities",
    ready: (page) => [
      page
        .getByRole("table", { exact: true, name: "Priority work in backlog or icebox table" })
        .getByRole("row", { name: /Agents page freshness folds/ }),
    ],
  },
  {
    kind: "reviewed",
    layers: [...bothLayers, "shoot-phone"],
    name: "priority",
    path: (seed) => `/priorities/${seed.priority}`,
    pattern: "/priorities/:id",
    // The title's heading in the page's header, which is drawn with the priority itself and not
    // with the skeleton; the margin's first act, which arrives with the history read beside it
    // rather than with the page; and the work table's row for the in-flight issue the seed places
    // under this priority, which is a second read again (`advancesIssuesQuery`). A page read on
    // the title alone would be a page whose margin and whose work are both still empty boxes.
    ready: (page) => [
      page.getByTestId("priority-header").getByRole("heading", { level: 1 }),
      page.getByRole("complementary", { name: "Margin" }).getByRole("listitem").first(),
      page
        .getByRole("table", { name: "Priority issues table" })
        .getByRole("row", { name: /Local testing workflow for Dispatch/ }),
    ],
  },
  {
    kind: "reviewed",
    // Not shot: each row carries an unread dot when the issue's `last_seq` is above the
    // reader's own `last_read_seq` (`UnreadDot.tsx`), and opening an issue's pages marks them
    // read - which the rows before this one do, to the very issue this list names. Whether
    // that write has landed by the time this page's read-state query answers is a race, and
    // the dot is 36 counted pixels: present in three container runs of one tree (42476315586,
    // 42476318547, 42478599706) and absent in two more of the same tree (42478603064,
    // 42478605733), in both schemes, against the same baseline. It is the third page of this
    // set whose difference is a per-reader marker racing the capture, and like the other two
    // it keeps its scan, which reads the DOM and does not care.
    layers: ["scan"],
    name: "project-issues",
    path: (seed) => `/projects/${seed.project}/issues`,
    pattern: "/projects/:key/issues",
    ready: (page) => [page.locator("#project-issues-panel tr[data-issue-row]").first()],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "project-documents",
    path: (seed) => `/projects/${seed.project}/documents`,
    pattern: "/projects/:key/documents",
    ready: (page) => [page.locator("#project-documents-panel").getByRole("listitem").first()],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "project-document",
    path: (seed) => `/projects/${seed.project}/documents/${seed.projectDocumentSlug}`,
    pattern: "/projects/:key/documents/:slug",
    // The document, drawn (`documentDrawn`): this page draws the issue-artifact row's
    // `ArtifactHeader` over the same editor. It did not drift in the probe's two runs, which says
    // its socket was up both times, not that it must be - the race is the one the other two rows
    // lost, so the row is held to the same proof rather than to its luck.
    ready: documentDrawn,
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "settings",
    path: () => "/settings",
    pattern: "/settings",
    // The mint form's Set P0 box, which Settings draws only once `GET /api/v1/whoami` has
    // answered that the person holds `p0` (`web/src/features/settings/AgentTokensSection.tsx`).
    // The page's heading is drawn while that read is still out, so without this a run can shoot
    // the page before the box and another after it, against the same baseline.
    ready: (page) => [
      page.getByRole("heading", { level: 1, name: "Settings" }),
      page.getByRole("checkbox", { name: "Set P0 (new token)" }),
    ],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "delivery",
    path: (seed) => `/delivery?${seed.deliveryQuery}`,
    pattern: "/delivery",
    // The chart's own canvas, which ECharts creates only once the timeline query has answered
    // (`web/src/features/delivery/Timeline.tsx:550`, as `e2e/two-builds.multiprocess.e2e.ts`
    // locates it). The page's heading is drawn while that query is still pending, under
    // "Loading delivery timeline…" (`DeliveryPage.tsx:446`), and that is the whole page the
    // probe found missing in one run: the measure cards, the facets and the chart all wait on
    // the same answer.
    ready: (page) => [page.getByTestId("delivery-chart").locator("canvas").first()],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "pipeline",
    path: (seed) => `/pipeline?at=${seed.pipelineAt}`,
    pattern: "/pipeline",
    ready: (page) => [page.getByRole("heading", { level: 1, name: "Pipeline" })],
  },
  {
    kind: "reviewed",
    // Shot in light and dark as well as scanned, which is what `c-person-page` requires of the
    // page this child adds: a scan reads the DOM, so a page drawn wrongly passes it. The two
    // baselines under `e2e/__screenshots__/visual/` were written by the `visual` job's own
    // container, the only renderer whose pixels this comparison is ever against.
    layers: bothLayers,
    name: "person",
    path: (seed) => `/people/${encodeURIComponent(seed.person)}`,
    pattern: "/people/:login",
    // The page's own region, exact because the empty state draws
    // `<section aria-label="Person empty state">` inside it and a substring match would then
    // find two (the agents row reads its region for the same reason). And one row's own words,
    // which is what says the store answered: until it does, `PersonPage.tsx` draws a loading
    // skeleton, and an answer holding nothing draws that empty state - both of which a page
    // read on the region alone would accept. The words are the comment `e2e/workspace.ts`
    // writes as this person, so a change to that corpus fails this row rather than a scan.
    ready: (page) => [
      page.getByRole("region", { exact: true, name: "Person" }),
      page
        .getByRole("list", { name: "Person nodes" })
        .getByText("Thanks - the order the sender ticked is the whole point."),
    ],
  },
  {
    kind: "reviewed",
    layers: bothLayers,
    name: "not-found",
    path: () => "/no-such-page",
    pattern: "*",
    ready: (page) => [page.getByRole("heading", { name: "Page not found" })],
  },
  {
    kind: "excluded",
    name: "project",
    pattern: "/projects/:key",
    reason:
      "With no architecture source it redirects to /projects/:key/issues, which the " +
      "project-issues entry already reviews (e2e/architecture.e2e.ts).",
  },
  {
    kind: "excluded",
    name: "project-architecture",
    pattern: "/projects/:key/architecture",
    reason:
      "It needs a fake-GitHub repository and a synced architecture source, and without one the " +
      "tab does not render at all (e2e/architecture.e2e.ts).",
  },
  {
    kind: "excluded",
    name: "agent-live",
    pattern: "/agents/:sessionId/live",
    reason:
      "Its content arrives over a live socket as stream frames and the view auto-scrolls as " +
      "they land, so neither a scan nor a shot would read the same page twice " +
      "(e2e/agent-view.e2e.ts).",
  },
  {
    kind: "excluded",
    name: "agent-artifact",
    pattern: "/agents/:sessionId/artifacts/:slug",
    reason:
      "It draws the same ArtifactHeader chrome the issue-artifact and project-document entries " +
      "already review, over an uploaded picture.",
  },
  // The three pages below are scanned and not shot. Each was excluded whole until the first run
  // of the two layers, and each of its reasons argues only against the shot: a scan reads the
  // DOM, which none of registry freshness, a tmux layout or a blinking probe changes. So they
  // carry `layers: ["scan"]`, which is what that field is for, and the reason each is not shot
  // stays beside it.
  {
    kind: "reviewed",
    // Not shot: its rows are built from the live registry's freshness, which moves between runs
    // (e2e/workspace.ts's note on which sessions age).
    layers: ["scan"],
    name: "machines",
    path: () => "/machines",
    pattern: "/machines",
    ready: (page) => [page.getByTestId("machines-page")],
  },
  {
    kind: "reviewed",
    // Not shot: the page draws a pixel layout computed from a tmux layout string, and the seed
    // carries none, so what it draws is the line that says so (e2e/machines.e2e.ts).
    layers: ["scan"],
    name: "machine",
    path: (seed) => `/machines/${encodeURIComponent(seed.machine)}`,
    pattern: "/machines/:machine",
    ready: (page) => [page.getByRole("heading", { level: 1 })],
  },
  {
    kind: "excluded",
    name: "credentials",
    pattern: "/credentials/*",
    reason:
      "It draws InboxPage, the same component as / (the inbox entry of ROUTES, web/src/route-data.ts).",
  },
  {
    kind: "reviewed",
    // Not shot: its one non-trivial state is a capability probe that is briefly out, which is
    // what a comparison would flake on (e2e/machine-login.e2e.ts).
    layers: ["scan"],
    name: "credentials-machine",
    path: () => "/credentials/machine",
    pattern: "/credentials/machine",
    ready: (page) => [page.getByLabel("Code shown on the machine")],
  },
];

/** A row of `reviewRoutes` that is reviewed rather than excluded, which is what every list
 *  below holds and what the two layers' rows are built from. */
export type ReviewedRoute = Extract<ReviewRoute, { kind: "reviewed" }>;

const reviewed: readonly ReviewedRoute[] = reviewRoutes.filter(
  (route): route is ReviewedRoute => route.kind === "reviewed"
);

export const scannedRoutes: readonly ReviewedRoute[] = reviewed.filter((route) =>
  route.layers.includes("scan")
);

export const shotRoutes: readonly ReviewedRoute[] = reviewed.filter((route) =>
  route.layers.includes("shoot")
);

/** The routes a phone viewport draws differently, the rows `e2e/visual.e2e.ts` tags `@phone`
 *  and the `visual-phone` project runs. Derived from the layer each entry carries, as
 *  `shotRoutes` is, so a page joins this set by saying so in its own row.
 *
 *  A phone width is one under 768 px (`packages/dispatch/e2e/README.md`, "Projects"), where
 *  the shell hides the sidebar behind the navigation drawer and shows the compact top bar. That
 *  alone changes every page, so the entries that carry `shoot-phone` are those whose own content
 *  the width rearranges rather than only its frame: the Inbox becomes the compact row list with
 *  no reading pane beside it, the Spec's margin becomes a bottom sheet rather than a column
 *  beside the document, and every page of the priorities draws its table for a phone. The
 *  Priorities tab's toolbar stacks its search box over its controls, each at the 44 px a phone's
 *  target takes, and its table draws each priority as its place beside one cell, which names
 *  the owner, the three counts and the newest event under the title; each fault tab's table
 *  keeps the key and the title pinned, the title's filter under its words and the title whole,
 *  and scrolls its other columns sideways under them; and a priority's own page stands its work
 *  table, drawn the same way, under its description, with the margin's entries below it.
 *
 *  An issue's Conversation belongs in that company and is deliberately absent. At a phone width
 *  it draws a floating "Jump to latest" pill counting what has arrived since the reader last
 *  looked, and whether the seeded reply has arrived by the moment of capture is a race with the
 *  live socket: one container run shot "Jump to latest" and the next "Jump to latest - 1 new",
 *  which moved the card above it and differed by 15,776 pixels. Waiting for the pill would be
 *  waiting for that race to go one way. The desktop row of the same page is not shot either: a
 *  turn arriving over the live socket changes its height there (its entry above says so). */
export const phoneShotRoutes: readonly ReviewedRoute[] = reviewed.filter((route) =>
  route.layers.includes("shoot-phone")
);

/** Waits until `route`'s page has settled, which is more than drawn.
 *
 *  A page that drew is a page whose first frame reached the screen. A page that settled is one
 *  that has stopped changing on its own. Between the two, a document's socket is still
 *  connecting, a query is still pending behind a heading that is already up, a reference chip
 *  still reads as the short form of what it points at, and a Markdown body still holds its own
 *  source while the parse worker formats it - and every one of those redraws the page with no
 *  reader touching it. Three pages were read in that gap by two runs of the same corpus
 *  ninety seconds apart, and the two runs disagreed about all of their text; each row above now
 *  names everything its page draws only once its data is in, which is the half of this wait
 *  that is a route's own.
 *
 *  The other half is page-wide and belongs to no row. No element may be left carrying
 *  `data-markdown-pending`, the mark a body wears while the parse worker owes its formatting
 *  (`web/src/features/refs/MarkdownBody.tsx`, `MarkdownPreview.tsx`). A body that long holds its
 *  own literal text until the answer lands, so a page read in between is a page of unformatted
 *  source, and it is cheap to rule out for every row at once rather than to argue per row about
 *  which bodies cross the threshold. And the shell's one Inbox number must be final, which every
 *  page draws and no row names; what tells a final number depends on what answers the page
 *  (below).
 *
 *  Both layers wait on this, and for the same reason. The visual one would otherwise commit a
 *  baseline of a state that lasted a few hundred milliseconds and compare every later run
 *  against it. The accessibility one would otherwise scan that same state: a scan of a
 *  half-resolved page reports findings about a page no reader sees - the contrast of a
 *  skeleton, the name of a chip that is about to be replaced - and misses the findings of the
 *  page a reader does read.
 *
 *  `requests` is where the page's requests in flight are read from, and its type says what
 *  answers the page, which chooses the rest of the wait. A page a real server answers
 *  (`listedRequests`: the shots, the scan and the foot sweep) waits for the ring an artifact
 *  header draws for 2 s after a link lands on its artifact (`ArtifactHeader.tsx`'s
 *  `highlighted`) to go: a shot inside those 2 s draws it and one after does not. The ring is
 *  counted page-wide, as the pending mark is, because most pages draw no artifact header, and an
 *  assertion on the header itself would wait for one to exist. And it waits for the Inbox number
 *  to hold one value for `INBOX_COUNT_QUIET_MS`, with nothing that moves it in flight
 *  (`waitForInboxCountQuiet`): there a write moves the number through a socket event, after a
 *  gap that no request and no mark shows. A page answered from routes (`trackDocumentRequests`:
 *  the layout rows, which measure geometry, and the settle row of
 *  `e2e/layout-measure.stub.e2e.ts`, which times this wait) waits for neither: not for the ring,
 *  a shadow that moves no box, and not for a window, but until no element carries the mark the
 *  app puts on the number while a read of it is out, with nothing that moves the number in
 *  flight (`waitForInboxCountUnmarked`). */
export async function waitForRouteSettled(
  page: Page,
  route: Pick<ReviewedRoute, "ready">,
  requests: PageRequests
): Promise<void> {
  for (const locator of route.ready(page)) {
    await expect(locator).toBeVisible();
  }
  await expect(page.locator("[data-markdown-pending]")).toHaveCount(0);
  switch (requests.answers) {
    case "routes":
      await waitForInboxCountUnmarked(page, requests.inFlight);
      return;
    case "server":
      await expect(page.locator('[data-testid="artifact-header"].ring-2')).toHaveCount(0);
      await waitForInboxCountQuiet(page, requests.inFlight);
      return;
    default:
      throw new Error(
        `no Inbox wait for the requests of ${JSON.stringify(requests satisfies never)}`
      );
  }
}

/** How long the Inbox number of a page a real server answers has to hold one value, with nothing
 *  it is read from in flight, before the page counts as settled. There the write that moves it
 *  reaches the rail as a refetch the live socket's event starts (`user_agent_state.updated`,
 *  `web/src/api/event-refresh.ts`), so there is a gap after the write has answered and before the
 *  next read is sent, in which no request is out and the number is not marked; this window has
 *  to be longer than that gap, which is tens of milliseconds over a local socket. */
const INBOX_COUNT_QUIET_MS = 500;

/** The mark the app puts on every element that draws the shell's Inbox number while a read the
 *  number adds up is being fetched (`useDrawnInboxCount`,
 *  `web/src/features/inbox/useInboxCount.ts`), as `data-markdown-pending` marks a body whose
 *  formatting is owed. */
const INBOX_COUNT_PENDING = "[data-inbox-count-pending]";

/** Whether a request to `url` feeds the shell's one Inbox number
 *  (`web/src/features/inbox/useInboxCount.ts`) or moves it. The reads are the asks
 *  (`GET /api/v1/inbox`) counted for the viewer `/auth/whoami` names, the pending credential
 *  requests, and the unread total of `GET /api/v1/me/replies`. The writes are the viewer's own read
 *  state under `/api/v1/me/`: the broadcast page's read mark (`PUT /api/v1/me/agents/{session}/state`,
 *  `useMarkShownRepliesRead` in `web/src/features/agents/unread.ts`) is one, and the reads under
 *  that prefix answer the number too. */
function feedsInboxCount(url: string): boolean {
  const { pathname } = new URL(url);
  return (
    pathname === "/api/v1/inbox" ||
    pathname === "/api/v1/credential-requests" ||
    pathname === "/auth/whoami" ||
    pathname.startsWith("/api/v1/me/")
  );
}

/** The URLs of the requests a page has in flight that feed the Inbox number. A source may leave
 *  out a request `feedsInboxCount` rejects, since the wait reads no other. */
type InFlightRequests = () => Promise<readonly string[]>;

/** The requests of a page a real server answers (`listedRequests`), whose Inbox number is waited
 *  for by its quiet window (`waitForInboxCountQuiet`). */
interface ServerAnsweredRequests {
  readonly answers: "server";
  readonly inFlight: InFlightRequests;
}

/** The requests of a page answered from routes (`trackDocumentRequests`), whose Inbox number is
 *  waited for by its mark (`waitForInboxCountUnmarked`). */
export interface RouteAnsweredRequests {
  readonly answers: "routes";
  readonly inFlight: InFlightRequests;
}

/** A page's requests in flight, and what answers them: `waitForRouteSettled` chooses the Inbox
 *  wait by `answers`, so a source that does not say what answers its page is refused by the
 *  compiler rather than handed one of the two waits. */
type PageRequests = RouteAnsweredRequests | ServerAnsweredRequests;

/** The requests of `page.requests()` - the page's latest hundred, which holds every request
 *  recent enough to still be waiting - that can still answer: the ones the page's current
 *  document sent (`requestsOfThisDocument`), each until Playwright has heard that it ended
 *  (`stillAnswering`). The source of a page a real server answers.
 *
 *  `stillAnswering` asks Playwright's server about a request it has not heard the end of, so only
 *  the requests the wait reads are asked: a page draws a hundred of them and reads the Inbox
 *  number through four. */
export function listedRequests(page: Page): ServerAnsweredRequests {
  return {
    answers: "server",
    inFlight: async () => {
      const waiting: string[] = [];
      // Every request is asked, not only those up to the first still in flight, so the next poll
      // has heard of each one that has already ended.
      for (const request of await requestsOfThisDocument(page)) {
        if (feedsInboxCount(request.url()) && stillAnswering(request)) waiting.push(request.url());
      }
      return waiting;
    },
  };
}

/** Starts reading `page`'s requests by the document that sent them, for a page whose answers come
 *  from routes, and answers the requests in flight that the document the page shows now sent.
 *  Call it before the page's first load: a request sent before it is not seen. Chromium only: it
 *  opens a CDP session on the page.
 *
 *  A page whose answers come from routes needs it (the layout rows, `e2e/layout-check.ts`, and
 *  `e2e/layout-measure.stub.e2e.ts`). Such a page can replace its document on its own after the
 *  load - the app reloads when a lazy chunk fails to download
 *  (`features/shell/DeploymentResilience.tsx`), which a network change on a busy host provokes -
 *  and a request a route held when its document went stays in `page.requests()` for ever, with
 *  neither an answer nor a failure, so a wait that read `listedRequests` would never settle. The
 *  document that sent a request (its `loaderId`) is what tells them apart, and only Chromium's
 *  own events carry it. */
export async function trackDocumentRequests(page: Page): Promise<RouteAnsweredRequests> {
  const cdp = await page.context().newCDPSession(page);
  const inFlight = new Map<string, { readonly document: string; readonly url: string }>();
  let shown = "";
  cdp.on("Network.requestWillBeSent", (event) => {
    inFlight.set(event.requestId, { document: event.loaderId, url: event.request.url });
  });
  cdp.on("Network.loadingFinished", (event) => inFlight.delete(event.requestId));
  cdp.on("Network.loadingFailed", (event) => inFlight.delete(event.requestId));
  cdp.on("Page.frameNavigated", (event) => {
    if (event.frame.parentId === undefined) shown = event.frame.loaderId;
  });
  await cdp.send("Network.enable");
  await cdp.send("Page.enable");
  shown = (await cdp.send("Page.getFrameTree")).frameTree.frame.loaderId;
  return {
    answers: "routes",
    inFlight: async () =>
      [...inFlight.values()].filter((sent) => sent.document === shown).map((sent) => sent.url),
  };
}

/** The rail's Inbox entry, the link whose text carries the shell's one Inbox number from the wide
 *  layout up (`Sidebar.tsx`). Below that width the rail is not drawn and this matches nothing.
 *  The quiet wait below reads the number through it, and the visual review masks it
 *  (e2e/visual.e2e.ts says why). */
export function railInboxLink(page: Page): Locator {
  return page.getByRole("navigation", { name: "Navigation" }).getByRole("link", { name: /^Inbox/ });
}

/** The compact top bar's Inbox badge, which carries the shell's one Inbox number below the wide
 *  layout (`web/src/app.tsx`), where the rail is not drawn. From the wide layout up the top bar is
 *  not drawn and this matches nothing. The quiet wait below reads the number through it, and the
 *  visual review masks it as it masks the rail's entry (e2e/visual.e2e.ts says why). */
export function topBarInboxBadge(page: Page): Locator {
  return page
    .locator("header")
    .first()
    .getByText(/^Inbox( \d+)?$/);
}

/** Waits until the Inbox number of a page a real server answers has settled: none of the requests
 *  that feed it or move it is still waiting for its answer, and the number has then held one
 *  value for `INBOX_COUNT_QUIET_MS`. The number is read where this width draws it, through the
 *  rail's entry from the wide layout up and the first header's below (`railInboxLink`,
 *  `topBarInboxBadge`). It is the sum of reads that answer on their own time, so a page whose own
 *  content has settled can still draw a count that is about to change.
 *
 *  A stable value alone is not enough, because a value can hold for any window while the read
 *  that will change it is in flight; an idle network alone is not enough either, because the
 *  refetch a write causes is sent only once the socket's event arrives, and nothing marks the
 *  number before that refetch starts. So both are asked for, and the window restarts whenever
 *  either fails. The requests in flight come from `inFlight`. */
async function waitForInboxCountQuiet(page: Page, inFlight: InFlightRequests): Promise<void> {
  const count = wideLayout(page) ? railInboxLink(page) : topBarInboxBadge(page);
  let held: string | undefined;
  let heldSince = Date.now();
  await expect
    .poll(
      async () => {
        const waiting = (await inFlight()).some(feedsInboxCount);
        const reading = (await count.allTextContents()).join(" | ");
        if (waiting || reading !== held) {
          held = reading;
          heldSince = Date.now();
        }
        return Date.now() - heldSince;
      },
      {
        intervals: [100],
        message: `the Inbox number did not hold one value for ${INBOX_COUNT_QUIET_MS}ms with none of its requests in flight`,
      }
    )
    .toBeGreaterThanOrEqual(INBOX_COUNT_QUIET_MS);
}

/** Waits until the Inbox number of a page answered from routes is final: no element carries the
 *  pending mark (`INBOX_COUNT_PENDING`) and none of the requests that feed the number or move it
 *  is in flight, both read in each of two polls in a row, with no window.
 *
 *  The app marks every element that draws the number from TanStack Query's own fetch state
 *  (`useDrawnInboxCount`): from the render that starts a read's fetch, or, for a refetch started
 *  outside a render, from the render a scheduler tick after it starts; and it takes the mark away
 *  in the commit that draws the number those reads answered. The marked elements are the rail's
 *  Inbox link (`Sidebar.tsx`, whose placeholder is marked too while the rail is still to draw the
 *  link), the compact top bar's badge (`web/src/app.tsx`) and the Inbox's own bar on a phone
 *  (`PhoneInboxBar.tsx`), so the mark is read wherever a width draws the number. The new issue
 *  page's icon rail (`IconRail.tsx`) holds the number only in its Inbox link's accessible name,
 *  which draws nothing and moves no layout, so it carries no mark and this wait does not read it.
 *
 *  Such a page needs no window. The quiet window stands for the gap between a write's answer and
 *  the refetch its socket event starts, and on a replay no such event follows a write: the frames
 *  of the page's sockets are a recording's, sent as the page connects and subscribes and in
 *  answer to its own frames (`e2e/layout-sockets.ts`). So the number changes only through a
 *  read: a first read, a refetch or the credential list's poll. A recording run reaches the
 *  harness itself, and is the one run of these rows in which a write's event can come after this
 *  wait.
 *
 *  The requests in flight are still read, because a write under `/api/v1/me/` that moves the
 *  number is no read and marks nothing while it is out. They are read before the mark: a read
 *  whose end the tracker has heard of keeps its mark until the app has drawn the number it
 *  answered, so the mark, read last, holds the wait through that render. The requests in flight
 *  come from `inFlight`.
 *
 *  One final reading is not enough. A refetch started outside a render sends its request in the
 *  tick before its mark is drawn, and the tracker may not have heard of that request yet, so a
 *  poll inside that tick reads nothing in flight and nothing marked. The next poll comes at least
 *  one interval later (20 ms or more), longer than that tick and than the tracker's latency, so
 *  it reads the request or the mark; the wait answers only on two final readings in a row. */
async function waitForInboxCountUnmarked(page: Page, inFlight: InFlightRequests): Promise<void> {
  const marked = page.locator(INBOX_COUNT_PENDING);
  let finalBefore = false;
  await expect
    .poll(
      async () => {
        const waiting = (await inFlight()).filter(feedsInboxCount);
        if (waiting.length > 0) {
          finalBefore = false;
          return `in flight: ${waiting.join(", ")}`;
        }
        const count = await marked.count();
        if (count > 0) {
          finalBefore = false;
          return `${count} element(s) marked ${INBOX_COUNT_PENDING}`;
        }
        if (!finalBefore) {
          finalBefore = true;
          return "final once";
        }
        return "final";
      },
      {
        // Short at first, so a number that is final early is read early, then every 100 ms.
        intervals: [20, 50, 100],
        message: `the Inbox number stayed marked ${INBOX_COUNT_PENDING}, or a request that feeds it stayed in flight`,
      }
    )
    .toBe("final");
}

/** The requests of `page.requests()`'s list, in the order they were sent, that the document
 *  `page` shows now sent: those after the last navigation request of its main frame. A request
 *  sent before that belongs to a document that is gone, so it can no longer answer, and nothing
 *  may say so: Chromium can cancel a request of a document being replaced with neither
 *  `requestfinished` nor `requestfailed` (e2e/two-builds.multiprocess.e2e.ts met it), and a
 *  request no one reports ended would hold `stillAnswering`, and this wait, for ever. The app's
 *  own history navigations send no navigation request and keep their document, so the requests
 *  sent around them stay this document's. */
async function requestsOfThisDocument(page: Page): Promise<readonly Request[]> {
  const requests = await page.requests();
  const mainFrame = page.mainFrame();
  let first = 0;
  for (const [index, request] of requests.entries()) {
    if (request.isNavigationRequest() && request.frame() === mainFrame) first = index + 1;
  }
  return requests.slice(first);
}

/** Each request `stillAnswering` has asked Playwright's server about: false until the server
 *  has reported its end, and true after. */
const endedOnServer = new WeakMap<Request, boolean>();

/** Whether `request` can still answer: neither its response nor its failure has come.
 *
 *  Its own `existingResponse()` and `failure()` do not say so on their own. Measured in
 *  Playwright 1.64.1, a `Request` records its failure only if the test already held that object,
 *  or something listened for `requestfailed`, when it failed: Playwright's server sends the
 *  failure of no other request, and `page.requests()` hands a request over with the response it
 *  has but never with its failure. So a read the page aborted before this wait first listed it
 *  read as neither answered nor failed for as long as it stayed among the page's latest hundred,
 *  and the wait never saw its quiet window: 20 of 20 aborted `/api/v1/inbox` reads read back with
 *  neither, and on `/answers` one read aborted in the page failed this wait after 15,131 ms where
 *  a `requestfailed` listener let it settle in 935 ms. (A read cut off by a navigation away, which
 *  `openWithFloats` (e2e/foot-floats.ts) makes two of per route, belongs to a document that is
 *  gone: `requestsOfThisDocument` leaves it out, and it never reaches this function.) The server
 *  does hold the end: `request.response()` answers at once with the response of an answered
 *  request and with null for a failed one. So each request that shows neither is asked once, and
 *  it counts as in flight until that answer comes. The wait asks every such request of a poll in
 *  that poll, so however many of them have already ended, they cost it one poll. Asking needs no
 *  listener installed before the page opens, so every layer that waits here is covered as it
 *  stands. */
function stillAnswering(request: Request): boolean {
  if (request.existingResponse() !== null || request.failure() !== null) return false;
  const ended = endedOnServer.get(request);
  if (ended === true) return false;
  if (ended === undefined) {
    endedOnServer.set(request, false);
    const end = () => {
      endedOnServer.set(request, true);
    };
    // Rejected only once the page has closed, which ends the request too.
    void request.response().then(end, end);
  }
  return true;
}

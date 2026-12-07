/** @stack real two Dispatch processes serve two builds of the web app behind the round-robin proxy,
 *  and every route's page is opened from one process with its assets fetched from the other */
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import type { DatadogRum } from "@datadog/browser-rum-slim";

import { markdownWorkerThreshold } from "../web/src/features/refs/markdown-worker-threshold";
import { type FakeSession, setLiveSessions } from "./agents";
import {
  baseUrl,
  createBroadcast,
  createComment,
  createIssue,
  createIssueArtifact,
  createMessage,
  createPriority,
  createProject,
  createProjectDocument,
  dashboardOrigin,
  patchIssue,
  publishAgentStreamFrame,
  putArchitectureSource,
  syncArchitectureSource,
  uploadAgentPicture,
} from "./api";
import { codeSamples } from "./code-samples";
import { seedDeliveryFixture } from "./delivery-seed";
import { connectedDot, documentEditor } from "./editor";
import { seedFakeGithub } from "./fake-github-helpers";
import {
  binaryB,
  type DispatchProcess,
  dispatchProcesses,
  pinnedTo,
  processPinCookie,
  processPinHeader,
  webDistOf,
} from "./harness-processes";
import { withIssuePage } from "./issue-page-option";
import { restoreProcesses, startProcess, stopProcess } from "./process-control";
import { sql } from "./psql";
import type { ProxiedRequest } from "./round-robin-proxy";
import { liveWindowSeconds } from "./seed";
import { navigateInApp } from "./sends";
import { type Browser, expect, type Locator, type Page, type Request, test } from "./test";
import {
  type Dist,
  distCommit,
  lazyFiles,
  type PairVerdict,
  pairVerdict,
  readDist,
} from "./two-builds-pair";
import { type LazyPiece, lazyPieces, type WalkRoutePath, walkRoutes } from "./two-builds-routes";
import { signIn } from "./users";

/**
 * A rolling release of Dispatch runs two builds at once behind one load balancer: a page one
 * build's process served names chunks only that build emitted, and the other process may be the
 * one asked for them. Here Dispatch A serves this tree's `web/dist`, and Dispatch B serves the web
 * dist of a release: CI's previous release, or the deployed release a tester names, as
 * packages/envoy/scripts/build-dispatch-build.sh builds either (`DISPATCH_E2E_WEB_DIST_B`, or the
 * `web/` beside `DISPATCH_E2E_BINARY_B`). B is never a second build of this tree. Before any row
 * the pair is read file by file (e2e/two-builds-pair.ts) and said: one build, where B's dist
 * equals A's, or two builds, with the lazily loaded files only the outgoing build of a roll holds
 * in each direction (its witnesses). The file runs only in a run that names that B
 * (`twoBuildsSpecs`, e2e/playwright.config.ts): without one, B serves A's dist and there is no
 * pair to read.
 *
 * The walk rows open every route of the app with its page from one process and every `/assets/`
 * request pinned to the other. Each must render, ask for no asset that fails, and between the
 * routes ask for every script and stylesheet its build emitted. Where the run serves browser RUM
 * (`startsRum`), the Inbox also checks that Dispatch forwards the real SDK's view to the loopback
 * intake. The focus rows read the new-version notice while both builds are live and once only
 * A's is. The roll rows open a tab of one build, stop every process of that build
 * (e2e/process-control.ts), and have that tab fetch each of its lazy files from the process left
 * and walk every route in the same document. Where the pair lacks a witness in either direction,
 * the retention rows run the roll again with B serving the newest earlier release that holds
 * witnesses both ways (e2e/tools/retention-pair.ts). A missing asset answers 404 with a JSON body
 * from each process.
 */

/** Each process's web dist, as e2e/run-server.sh serves it: from e2e/harness-processes.ts, so this
 *  spec and e2e/cross-build.multiprocess.e2e.ts read one answer rather than two. */
const webDists: Record<DispatchProcess, string> = { a: webDistOf("a"), b: webDistOf("b") };

/** The pair this run was given, as the `beforeAll` below read it. */
interface GivenPair {
  readonly dists: Record<DispatchProcess, Dist>;
  readonly verdict: PairVerdict;
  /** The verdict in one line, which the run's log and every row's annotation carry and the
   *  retention rows skip with. */
  readonly line: string;
}

let given: GivenPair;

/** A direction's witnesses as a verdict line counts them: how many, and the first. */
function witnessCount(direction: string, witnesses: readonly string[]): string {
  return `${direction} witnesses ${witnesses.length} (${witnesses[0] ?? "none"})`;
}

/** Scripts and stylesheets of a build that no route can load, each with the reason and the
 *  source that makes it so. None today: every chunk either build emits is loaded by a route or
 *  a lazy piece the walk opens. */
const unreachable: readonly { readonly file: RegExp; readonly reason: string }[] = [];

// The pair decides what the rows below can show, so it is read once, before any row, and said in
// the log and in an annotation every row carries. Equal dists fail nothing here: the walk and the
// focus rows run them as one build, and the retention rows below show what one build cannot.
test.beforeAll(() => {
  const dists: Record<DispatchProcess, Dist> = {
    a: readDist(webDists.a),
    b: readDist(webDists.b),
  };
  const verdict = pairVerdict(dists.a, dists.b);
  const line =
    verdict.verdict === "one build"
      ? "one build: B's web dist equals A's"
      : `two builds: A ${dists.a.entry} (this tree), B ${dists.b.entry} ` +
        `(${distCommit(webDists.b) ?? "provenance unknown"}); ` +
        `${witnessCount("A→B", verdict.aToB)}, ${witnessCount("B→A", verdict.bToA)}`;
  given = { dists, line, verdict };
  test.info().annotations.push({ description: line, type: "the given pair" });
  console.log(line);
});

// The database reset is the `test` this file imports (e2e/test.ts); the round-robin proxy's log
// is not in the database, so it is cleared here for the rows that read which process answered.
test.beforeEach(async () => {
  expect((await fetch(new URL("/_proxy/reset", baseUrl), { method: "POST" })).status).toBe(204);
});

/** The machine the seeded session reports. It reports it as `machine_id` and no `host`, which
 *  the fake Envoy answers as the session's host (e2e/fake-envoy.ts), so this is the machine
 *  `/machines` lists and `/machines/:machine` draws. */
const machine = "two-builds-host";

/** The window `/machines/:machine` draws: a three-pane window as tmux 3.5a writes it, `%0` over
 *  `%1` beside `%2`. The seeded session sits in `%0`, so the page draws a real window rather
 *  than saying it has none, and the drawing runs the layout parser. Its narrowest pane is 39 of
 *  80 columns and 11 of 24 rows, which the walk's window is wide enough to draw rather than list
 *  (a pane under 96 px wide or 42 px tall makes the window a list, WindowDrawing.tsx): panes of
 *  this window hold those at any drawing wider than 192 px. */
const windowLayout = "b05b,80x24,0,0[80x12,0,0,0,80x11,0,13{40x11,0,13,1,39x11,41,13,2}]";

const session: FakeSession = {
  capabilities: ["aside", "btw", "steer"],
  dir: "/workspaces/two-builds",
  machine_id: machine,
  roles: ["planner"],
  // The live view's stream hook takes a session uuid only, as a real session id is.
  session_id: "019a2b3c-0559-7000-8000-000000000559",
  title: "Two builds planner",
  tmux_place: {
    layout: windowLayout,
    pane_id: "%0",
    pane_index: 0,
    server_pid: "4242",
    session_name: "main",
    socket: "/tmp/tmux-1000/default",
    window_id: "@1",
    window_index: 1,
    window_name: "agents",
    zoomed: false,
  },
};

/** The text each seeded thing shows, which its route's landmark finds. */
const shown = {
  agentReply: "The release notes are read.",
  child: "Split the rollout",
  comment: "The rollout waits on the canary.",
  document: "The handbook explains the rollout.",
  issue: "Roll out two builds",
  issueArtifact: "These notes track the rollout.",
  spec: "Both builds serve every page.",
};

/** The list the issue message carries under its diagram and its code, drawn from the tree the
 *  server read the message into: a stored text is parsed nowhere, however long it is
 *  (features/refs/markdown-engine.ts), and the walk's point here is that the whole of it is drawn
 *  from a build's own chunks. It rides the message rather than the comment because the
 *  Conversation draws a message's body whole, where a comment card shows a preview until its
 *  thread is opened. */
const longListItems = 300;
const longList = "- a rollout step\n".repeat(longListItems);

/** The notes the agent's turn carries under its first line, long enough that the page parses the
 *  turn in the Markdown parse worker rather than on its own thread (`markdownWorkerThreshold`,
 *  features/refs/markdown-worker-threshold.ts). They ride the live agent turn because it is one
 *  of the three texts Dispatch does not store, and so one of the three the worker still parses:
 *  every stored text arrives with the tree the server read it into. The walk asks for every chunk
 *  a build emits, the parse worker's among them, and a reader on a rolling deploy meets exactly
 *  this: a turn whose formatting arrives from a worker whose code one build served and whose page
 *  another did. Derived from the threshold with a margin, so the turn stays the worker's wherever
 *  that value is set. */
const agentReplyNote = "- a release note\n";
const agentReplyNotes = Math.ceil(markdownWorkerThreshold / agentReplyNote.length) + 50;
const agentReply = `${shown.agentReply}\n\n${agentReplyNote.repeat(agentReplyNotes)}`;

/** The issue message's flowchart, from one node to the other, which draws only once the Mermaid
 *  renderer's worker has run. */
const diagram = { from: "Canary", to: "Rollout" };

/** Who posts the issue message: an agent, as messages are. */
const messageAuthor = {
  actor: { id: "e2e-two-builds-agent", kind: "session" as const },
  as: "agent" as const,
};

interface Seeded {
  readonly agentArtifact: string;
  readonly broadcast: string;
  readonly document: string;
  readonly issue: string;
  readonly issueArtifact: string;
  readonly priority: string;
}

/** What every route needs to show its own content rather than an empty or missing state: a
 *  project with an architecture source, an issue with a spec, a child, a comment, a message
 *  holding a Mermaid diagram and a block of code in each language Dispatch highlights, a document
 *  artifact, a project document, a live session with a broadcast, a replayed conversation and a
 *  picture, a priority with a description and an issue in flight that advances it, and the
 *  delivery timeline's runs. */
async function seedEveryRoute(): Promise<Seeded> {
  await setLiveSessions([session]);
  await createProject({ key: "CORE", name: "Core" });
  await seedFakeGithub({
    "acme/architecture": {
      contents: "read",
      files: { "web.md": "---\ntitle: Web\n---\nThe dashboard.\n" },
      installation_id: 559,
    },
  });
  await putArchitectureSource("CORE", { branch: "main", repo: "acme/architecture" });
  expect((await syncArchitectureSource("CORE", "acme/architecture")).last_error).toBeNull();
  const issue = await createIssue({
    project: "CORE",
    spec: `# Rollout\n\n${shown.spec}`,
    title: shown.issue,
  });
  await createIssue({ parent: issue.key, project: "CORE", title: shown.child });
  await createComment(issue.key, { body: shown.comment });
  await createMessage(
    issue.key,
    {
      body: [
        `\`\`\`mermaid\ngraph TD\n  ${diagram.from} --> ${diagram.to}\n\`\`\``,
        ...codeSamples.map(([language, text]) => `\`\`\`${language}\n${text}\n\`\`\``),
        longList,
      ].join("\n\n"),
    },
    messageAuthor
  );
  const issueArtifact = await createIssueArtifact(issue.key, {
    content: `# Rollout notes\n\n${shown.issueArtifact}\n`,
    name: "rollout-notes.md",
  });
  const document = await createProjectDocument("CORE", {
    content: `# Handbook\n\n${shown.document}\n`,
    name: "handbook.md",
  });
  // The priorities page draws its table only where a priority is written, and a priority's own
  // page draws the work advancing it, so one priority is written with an issue in flight under
  // it; the page's tabs for its two fault lists are drawn whatever those hold.
  const priority = await createPriority({
    description: "Every page is served from either build while a release overlaps the two.",
    owner: "alice",
    title: "Serve every page from both builds",
  });
  const advancing = await createIssue({ project: "CORE", title: "Pin assets to one process" });
  await patchIssue(advancing.key, { advances: [priority.id], status: "in_progress" });
  const broadcast = await createBroadcast({
    body: "Report **status**.",
    delivery: "steer",
    session_ids: [session.session_id],
  });
  await publishAgentStreamFrame(
    session.session_id,
    {
      frames: [
        {
          kind: "message",
          message: {
            at: 1_000,
            id: "u1000",
            parts: [{ text: "Read the release notes", type: "text" }],
            role: "user",
            streaming: false,
          },
          seq: 1,
          v: 1,
        },
        {
          kind: "message",
          message: {
            at: 2_000,
            id: "a2000",
            parts: [{ text: agentReply, type: "text" }],
            role: "assistant",
            streaming: false,
          },
          seq: 2,
          v: 1,
        },
      ],
      session_id: session.session_id,
      v: 1,
    },
    "replay"
  );
  const agentArtifact = await uploadAgentPicture(session.session_id, "shot.png");
  await seedDeliveryFixture();
  return {
    agentArtifact,
    broadcast: broadcast.id,
    document: document.artifact.slug,
    issue: issue.key,
    issueArtifact: issueArtifact.artifact.slug,
    priority: priority.id,
  };
}

/** One page load of the walk: the route of `walkRoutes` it opens, the address, what on the page
 *  shows the route rendered its own content, and the lazy pieces that content needed. */
interface Visit {
  readonly route: WalkRoutePath;
  readonly url: string;
  readonly shows: (page: Page) => readonly Locator[];
  readonly loads?: readonly LazyPiece[];
  /** Opens with the new issue page turned on for alice, which stays on for every visit after it:
   *  so it is the walk's last visit (`walkOf`). */
  readonly outline?: true;
}

function heading(page: Page, name: string): Locator {
  return page.getByRole("heading", { exact: true, level: 1, name });
}

/** An issue's own title. The title is not the only `h1` an issue page can hold: the shell shows a
 *  loading skeleton `h1` before the issue arrives, and a document whose text opens on a top-level
 *  heading - as this fixture's spec does - puts that heading on the page too. The header holds the
 *  one heading the issue is identified by. */
function issueHeading(page: Page, name: string): Locator {
  return page.getByTestId("issue-header").getByRole("heading", { exact: true, level: 1, name });
}

/** A document open in the editor and connected: the editor chunk ran and the Yjs stack synced. */
function openDocument(page: Page, text: string): readonly Locator[] {
  return [documentEditor(page).filter({ hasText: text }), connectedDot(page)];
}

/** The timeline fixture's day (`seedDeliveryFixture`). */
const deliveryWindow = "from=2024-06-01T00%3A00%3A00Z&to=2024-06-02T00%3A00%3A00Z";

/** The highlighter's Web Worker, as a build's dist names it. */
const highlighterWorker = /^\/assets\/code-highlighting\.worker-[A-Za-z0-9_-]+\.js$/;

/** Whether a page of `dist` colours a fenced block of a known language: whether that build holds
 *  the highlighter's worker. A build without the highlighter draws every block plain, and the
 *  walk opens pages of both builds: `walk` those of the process it pins pages to, B in one
 *  direction, which in CI is the previous release, and `roll` a tab of the outgoing build, which
 *  can be B or the retention build R. So what shows a block drawn is chosen by the build that
 *  served the page. */
function highlightsCode(dist: Dist): boolean {
  return [...dist.files.keys()].some((file) => highlighterWorker.test(file));
}

function visits(seed: Seeded, dist: Dist): readonly Visit[] {
  const issue = `/issues/${seed.issue}`;
  const agent = `/agents/${session.session_id}`;
  const highlights = highlightsCode(dist);
  return [
    { route: "/", shows: (page) => [heading(page, "Inbox")], url: "/" },
    {
      route: "/answers",
      shows: (page) => [
        heading(page, "Answered by you"),
        page.getByRole("region", { name: "Answers empty state" }),
      ],
      url: "/answers",
    },
    { route: "/agents", shows: (page) => [heading(page, "Agents")], url: "/agents" },
    {
      route: "/agents/workspace",
      shows: (page) => [page.getByText("Open an agent from Agents or the sidebar.")],
      url: "/agents/workspace",
    },
    {
      // The preview is the headless renderer's: without it the bold is literal asterisks.
      loads: ["headless-markdown"],
      route: "/agents/broadcasts",
      shows: (page) => [
        heading(page, "Broadcasts"),
        page
          .getByRole("region", { exact: true, name: "Broadcasts" })
          .locator("[data-markdown-preview] strong", { hasText: "status" }),
      ],
      url: "/agents/broadcasts",
    },
    {
      route: "/agents/broadcasts/:id",
      shows: (page) => [
        page.getByRole("region", { exact: true, name: "Broadcast" }),
        heading(page, "Broadcast to 1 agent"),
      ],
      url: `/agents/broadcasts/${seed.broadcast}`,
    },
    {
      // The turn's notes are the parse worker's: the turn is longer than the worker's threshold
      // and, as a live agent turn, one of the texts Dispatch does not store, so the page parses
      // it rather than drawing a tree the server read it into (`agentReply`). The card holds the
      // turn's own text at once and the notes as a list once the worker answers, which is why the
      // landmark waits for the last of them: that worker's code comes from the build that did not
      // serve this page, which is the walk's whole point.
      loads: ["markdown-worker"],
      route: "/agents/:sessionId/live",
      shows: (page) => [
        page.getByTestId("agent-message-assistant").filter({ hasText: shown.agentReply }),
        page
          .getByTestId("agent-message-assistant")
          .locator("li")
          .nth(agentReplyNotes - 1),
      ],
      url: `${agent}/live`,
    },
    {
      route: "/agents/:sessionId/artifacts/:slug",
      shows: (page) => [
        page.getByRole("heading", { name: "shot.png" }),
        page.getByRole("img", { name: "shot.png version 1" }),
      ],
      url: `${agent}/artifacts/${seed.agentArtifact}`,
    },
    {
      route: "/machines",
      shows: (page) => [
        heading(page, "Machines"),
        page.locator(`[data-testid="machine-row"][data-machine="${machine}"]`),
      ],
      url: "/machines",
    },
    {
      // The drawing is the point: a machine whose sessions are in no pane says so and draws
      // nothing, which never runs the layout parser or the window drawing. The seeded session's
      // place names a window of three panes, so the page draws that window and the pane box
      // below is the session's own.
      route: "/machines/:machine",
      shows: (page) => [
        heading(page, machine),
        page
          .getByTestId("window-layout")
          .locator(`[data-testid="window-pane"][data-agent="${session.session_id}"]`),
      ],
      url: `/machines/${machine}`,
    },
    { route: "/issues/:key/*", shows: (page) => [issueHeading(page, shown.issue)], url: issue },
    {
      // The panel is already in IssuePage; the region inside it needs the DashboardTab chunk.
      loads: ["dashboard"],
      route: "/issues/:key/*",
      shows: (page) => [
        page.locator("#issue-dashboard-panel").getByRole("region", {
          exact: true,
          name: "Waiting on you",
        }),
      ],
      url: `${issue}/dashboard`,
    },
    {
      loads: ["editor"],
      route: "/issues/:key/*",
      shows: (page) => openDocument(page, shown.spec),
      url: `${issue}/spec`,
    },
    {
      // The message's diagram is the Mermaid worker's: without it the body shows its source. Its
      // code is the highlighter's: a block is coloured only once the highlighter's worker, its
      // engine, its themes and that block's grammar have run, and every language's grammar comes
      // from the build that did not serve this page. A build without the highlighter draws the
      // block plain (`highlightsCode`), so on its page the block itself is the landmark. Its list
      // is no worker's: a stored message arrives with the tree the server read it into and is
      // parsed nowhere (`longList`), so what the list proves here is that the whole of a long
      // stored body is drawn from the chunks of the build that did not serve this page, which is
      // the walk's whole point.
      loads: ["code-highlighting", "mermaid"],
      route: "/issues/:key/*",
      shows: (page) => [
        page.locator("#issue-conversation-panel").getByText(shown.comment),
        page.locator("#issue-conversation-panel li").nth(longListItems - 1),
        page
          .locator("#issue-conversation-panel")
          .getByRole("img", { exact: true, name: "Rendered Mermaid diagram" })
          .filter({ hasText: diagram.from })
          .filter({ hasText: diagram.to }),
        ...codeSamples.map(([language]) => {
          const block = page.locator(`#issue-conversation-panel pre[data-language="${language}"]`);
          return highlights ? block.locator(".proof-code-token").first() : block;
        }),
      ],
      url: `${issue}/conversation`,
    },
    {
      route: "/issues/:key/*",
      shows: (page) => [page.locator("#issue-children-panel").getByText(shown.child)],
      url: `${issue}/children`,
    },
    {
      route: "/issues/:key/*",
      shows: (page) => [page.getByTestId(`artifact-${seed.issueArtifact}`)],
      url: `${issue}/artifacts`,
    },
    {
      loads: ["editor"],
      route: "/issues/:key/*",
      shows: (page) => openDocument(page, shown.issueArtifact),
      url: `${issue}/artifacts/${seed.issueArtifact}`,
    },
    {
      route: "/issues/:key/*",
      shows: (page) => [page.getByRole("list", { name: "Issue activity" })],
      url: `${issue}/activity`,
    },
    {
      route: "/priorities",
      shows: (page) => [
        heading(page, "Priorities"),
        page.locator('section[aria-label="Priorities"]'),
        page.getByRole("table", { name: "Priorities table" }),
        page.getByRole("tablist", { name: "Priorities page" }),
      ],
      url: "/priorities",
    },
    {
      // Three reads, each its own request: the priority itself, whose title is the header's
      // heading and whose owner the chip under it, each a control that opens where it is read
      // (alice is a person, and every priority write is the deployment's), the issues advancing
      // it under them, and the history in the margin.
      route: "/priorities/:id",
      shows: (page) => [
        page.getByTestId("priority-header").getByRole("heading", { level: 1 }),
        page.getByTestId("priority-header").getByRole("button", { name: /^Owner / }),
        page.locator('section[aria-label="Description"]'),
        page.locator('section[aria-label="Work advancing this priority"]'),
        page.getByRole("complementary", { name: "Margin" }),
      ],
      url: `/priorities/${seed.priority}`,
    },
    {
      // A project with an architecture source opens on its Architecture tab.
      route: "/projects/:key",
      shows: (page) => [
        heading(page, "Core"),
        page.getByRole("tab", { name: "Architecture", selected: true }),
      ],
      url: "/projects/CORE",
    },
    {
      route: "/projects/:key/architecture",
      shows: (page) => [
        page.getByTestId("architecture-source").filter({ hasText: "acme/architecture/main" }),
      ],
      url: "/projects/CORE/architecture",
    },
    {
      route: "/projects/:key/issues",
      shows: (page) => [
        page.locator("#project-issues-panel").getByText(shown.issue, { exact: true }).first(),
      ],
      url: "/projects/CORE/issues",
    },
    {
      route: "/projects/:key/documents",
      shows: (page) => [
        page.locator("#project-documents-panel").getByRole("listitem", { name: "handbook.md" }),
      ],
      url: "/projects/CORE/documents",
    },
    {
      loads: ["editor"],
      route: "/projects/:key/documents/:slug",
      shows: (page) => openDocument(page, shown.document),
      url: `/projects/CORE/documents/${seed.document}`,
    },
    {
      route: "/credentials/*",
      shows: (page) => [heading(page, "Inbox")],
      url: "/credentials/record-old-broker",
    },
    {
      route: "/credentials/machine",
      shows: (page) => [heading(page, "Enter machine login code")],
      url: "/credentials/machine",
    },
    { route: "/settings", shows: (page) => [heading(page, "Settings")], url: "/settings" },
    {
      // ECharts draws the timeline on a canvas it creates inside the chart's host.
      loads: ["echarts"],
      route: "/delivery",
      shows: (page) => [
        heading(page, "Delivery timeline"),
        page.getByTestId("delivery-chart").locator("canvas").first(),
      ],
      url: `/delivery?${deliveryWindow}`,
    },
    { route: "/pipeline", shows: (page) => [heading(page, "Pipeline")], url: "/pipeline" },
    {
      // The walk is signed in as alice (`signIn` below), and alice is who `seedEveryRoute`
      // writes the issue's comment as (e2e/api.ts's default author), so her page lists that
      // comment. Its words are what says the page drew the store's answer rather than its
      // loading skeleton or its empty state.
      route: "/people/:login",
      shows: (page) => [
        heading(page, "alice"),
        page.getByRole("list", { name: "Person nodes" }).getByText(shown.comment),
      ],
      url: "/people/alice",
    },
    { route: "*", shows: (page) => [heading(page, "Page not found")], url: "/no-such-page" },
    {
      // Only a reader with the new issue page turned on loads its chunk (`IssueOutlinePage`), so
      // no visit above loads it. This visit is last because the choice stays on for the rest of
      // the walk: an issue visit after it would draw the new page rather than today's.
      outline: true,
      route: "/issues/:key/*",
      shows: (page) => [
        page
          .locator("[data-issue-page]")
          .getByRole("heading", { exact: true, level: 1, name: shown.issue }),
      ],
      url: issue,
    },
  ];
}

function isAsset(url: URL): boolean {
  return url.origin === dashboardOrigin && url.pathname.startsWith("/assets/");
}

const rumForwardPath = "/api/v2/rum/forward";

/** The RUM SDK's own chunk in a build's assets (`rumSDK` in web/vite.config.ts names it). */
const rumSDKChunk = /^\/assets\/dispatch-rum-sdk-[^/]+\.js$/;

/** Whether a page of `target` starts the real RUM SDK in this run. The harness hands both servers
 *  the fixture RUM settings only while B runs this tree's server (`rumInputs`,
 *  e2e/harness-listeners.ts). A's page is this tree's build, which always loads the SDK; B's is a
 *  release's, which loads it only once that release holds the SDK's chunk. */
function startsRum(target: DispatchProcess): boolean {
  if (binaryB !== undefined) return false;
  return target === "a" || [...given.dists.b.files.keys()].some((file) => rumSDKChunk.test(file));
}

async function expectInboxRum(
  page: Page,
  rumReplies: ReadonlyMap<string, number>,
  pageProcess: DispatchProcess
): Promise<void> {
  await expect
    .poll(
      () =>
        page.evaluate(
          () =>
            (window as Window & { DD_RUM?: DatadogRum }).DD_RUM?.getInternalContext()?.view?.name
        ),
      { message: "the real RUM SDK has started the Inbox view" }
    )
    .toBe("/");
  const direct = await page.evaluate(async () => {
    const response = await fetch("/api/v2/rum", { method: "POST" });
    return response.status;
  });
  expect(direct, "a browser cannot post directly to the fixture intake").toBe(403);
  // Trigger the SDK's own page-exit flush, keeping the page alive to read the forward's answer.
  await page.evaluate(() => {
    window.dispatchEvent(new PageTransitionEvent("pagehide"));
  });
  await expect
    .poll(() => [...rumReplies.values()], {
      message: "Dispatch's same-origin forward returned the local intake's Inbox view receipt",
    })
    .toContain(202);
  const log = await fetch(new URL("/_proxy/requests", baseUrl));
  expect(log.status).toBe(200);
  const forwarded = (await log.json()) as ProxiedRequest[];
  expect(
    forwarded.some(
      ({ method, path, upstream }) =>
        method === "POST" && upstream === pageProcess && rumReplies.get(path) === 202
    ),
    `Dispatch ${pageProcess.toUpperCase()} forwarded the Inbox view`
  ).toBe(true);
}

/** Every visit of a walk on pages of `dist`, held to e2e/two-builds-routes.ts: a visit for each
 *  route and for each lazy piece, and the visit that turns the new issue page on last of all. */
function walkOf(seed: Seeded, dist: Dist): readonly Visit[] {
  const planned = visits(seed, dist);
  expect(
    walkRoutes.filter((route) => !planned.some((visit) => visit.route === route.path)),
    "every route of e2e/two-builds-routes.ts has a visit"
  ).toEqual([]);
  expect(
    Object.keys(lazyPieces).filter((piece) =>
      planned.every((visit) => !visit.loads?.includes(piece as LazyPiece))
    ),
    "every lazy piece of e2e/two-builds-routes.ts has a visit that loads it"
  ).toEqual([]);
  expect(
    planned.findIndex((visit) => visit.outline),
    "the visit that turns the new issue page on is the walk's last"
  ).toBe(planned.length - 1);
  return planned;
}

/** Opens every visit with the page document, API calls and sockets on `pageProcess` (the pin
 *  cookie) and every `/assets/` request on `assetProcess` (the pin header, which wins over the
 *  cookie), and then asks that every script and stylesheet of `pageProcess`'s build was answered
 *  200: the page names only its own build's chunks. */
async function walk(
  browser: Browser,
  pageProcess: DispatchProcess,
  assetProcess: DispatchProcess
): Promise<void> {
  const dist = given.dists[pageProcess];
  const planned = walkOf(await seedEveryRoute(), dist);

  const assetsFrom = `Dispatch ${assetProcess.toUpperCase()}`;
  const context = await browser.newContext();
  await context.addCookies([{ name: processPinCookie, url: baseUrl, value: pageProcess }]);
  await signIn(context, "alice");
  const offOriginRum = new Set<string>();
  await context.route(
    (url) =>
      url.origin !== dashboardOrigin &&
      (url.pathname.startsWith("/api/v2/rum") || url.hostname.startsWith("browser-intake-")),
    (route) => {
      offOriginRum.add(new URL(route.request().url()).origin);
      return route.abort();
    }
  );
  await context.route(isAsset, (route) =>
    route.continue({ headers: { ...route.request().headers(), [processPinHeader]: assetProcess } })
  );
  const page = await context.newPage();

  /** Every status each asset path was answered with, across the walk. */
  const answers = new Map<string, number[]>();
  const rumReplies = new Map<string, number>();
  /** Asset requests not yet finished: a visit ends only once none is, so the next navigation
   *  never cancels one and reads as a failed request. Each is keyed to the document that made it
   *  (`documents`, counted at the main-frame commit each `goto` makes): a page being left can
   *  still start a lazy import between the wait and the next `goto`, and Chromium then cancels it
   *  with neither `requestfinished` nor `requestfailed`, so a request of a document already
   *  replaced is dropped at the commit rather than waited for. Its response, when one arrives, is
   *  still read below. Only the first commit after a `goto` starts counts: the app's own history
   *  navigations commit the main frame too, and its requests stay its document's. */
  const pending = new Map<Request, number>();
  let documents = 0;
  let awaitingCommit = false;
  /** What went wrong on the current visit. */
  let problems: string[] = [];
  page.on("framenavigated", (frame) => {
    if (frame !== page.mainFrame() || !awaitingCommit) return;
    awaitingCommit = false;
    documents += 1;
    for (const [request, document] of pending) if (document < documents) pending.delete(request);
  });
  page.on("request", (request) => {
    if (isAsset(new URL(request.url()))) pending.set(request, documents);
  });
  page.on("requestfinished", (request) => pending.delete(request));
  page.on("requestfailed", (request) => {
    const document = pending.get(request);
    pending.delete(request);
    const url = new URL(request.url());
    // A request of a document already replaced was cancelled by the navigation, not refused.
    if (isAsset(url) && document === documents) {
      problems.push(`${url.pathname} from ${assetsFrom} failed: ${request.failure()?.errorText}`);
    }
  });
  page.on("response", (response) => {
    const url = new URL(response.url());
    if (
      url.origin === dashboardOrigin &&
      url.pathname === rumForwardPath &&
      response.request().method() === "POST"
    ) {
      rumReplies.set(`${url.pathname}${url.search}`, response.status());
    }
    if (!isAsset(url)) return;
    answers.set(url.pathname, [...(answers.get(url.pathname) ?? []), response.status()]);
    if (response.status() >= 400) {
      problems.push(`${url.pathname} from ${assetsFrom} answered ${response.status()}`);
    }
  });
  page.on("pageerror", (error) => problems.push(`uncaught ${error.name}: ${error.message}`));

  const failures: { readonly url: string; readonly problems: readonly string[] }[] = [];
  try {
    for (const visit of planned) {
      problems = [];
      const shows = visit.shows(page);
      try {
        if (visit.outline) await withIssuePage(page.context(), "alice");
        awaitingCommit = true;
        await page.goto(visit.url);
        // A failed asset ends the visit at once: the landmark it keeps from rendering would
        // only add a timeout.
        await expect
          .poll(async () => {
            if (problems.length > 0) return true;
            for (const locator of shows) if (!(await locator.isVisible())) return false;
            return true;
          })
          .toBe(true);
        if (problems.length === 0) {
          await expect(page.locator("#root")).not.toBeEmpty();
          if (visit.route === "/" && startsRum(pageProcess)) {
            await expectInboxRum(page, rumReplies, pageProcess);
          }
          await expect.poll(() => pending.size).toBe(0);
        }
      } catch (error) {
        for (const locator of shows) {
          // The visit has already failed, so this reads once which landmarks are missing at the
          // failure, for its message: a wait here would only add a timeout to a failed visit.
          if (!(await locator.isVisible())) problems.push(`${locator} is not visible`);
        }
        if (problems.length === 0) problems.push(String(error));
      }
      if (problems.length > 0) failures.push({ problems, url: visit.url });
    }
  } finally {
    await context.close();
  }

  expect.soft([...offOriginRum], "the SDK did not try to send RUM off origin").toEqual([]);
  expect
    .soft(
      failures,
      `every route renders with its page from Dispatch ${pageProcess.toUpperCase()} and its ` +
        `assets from ${assetsFrom}`
    )
    .toEqual([]);
  const missed = [...dist.files.keys()].filter(
    (file) =>
      /\.(js|css)$/.test(file) &&
      !unreachable.some(({ file: pattern }) => pattern.test(file)) &&
      !answers.get(file)?.includes(200)
  );
  expect(
    missed,
    `every script and stylesheet of ${dist.dir}/assets was answered 200 by ${assetsFrom}`
  ).toEqual([]);
}

// A walk opens about twenty-five pages, each waiting on its own content, so it outlasts the
// suite's 60 s test timeout (e2e/playwright.config.ts) by design.
const walkTimeout = 300_000;

// SLOW(>=2s): a walk of every route, one page load each, each waiting on its own content.
test("every route renders with its page from Dispatch A and every asset from Dispatch B", async ({
  browser,
}) => {
  test.setTimeout(walkTimeout);
  await walk(browser, "a", "b");
});

// SLOW(>=2s): a walk of every route, one page load each, each waiting on its own content.
test("every route renders with its page from Dispatch B and every asset from Dispatch A", async ({
  browser,
}) => {
  test.setTimeout(walkTimeout);
  await walk(browser, "b", "a");
});

/** Opens the inbox in a signed-in tab whose page, API calls and sockets are all `process`'s (the
 *  pin cookie), so the tab runs that process's build, and focuses it, which makes it ask
 *  GET /api/v1/dashboard/builds (`deploymentChanged`). Returns the tab and that answer once the page
 *  has read it and had three frames to show what it decided. The wait for the answer starts before
 *  the page loads: a browser that focuses the new page itself has the check run then, and the
 *  focus sent here, within the minute, asks nothing more. */
async function focusedTab(
  browser: Browser,
  process: DispatchProcess
): Promise<{ readonly page: Page; readonly builds: unknown }> {
  const context = await browser.newContext();
  await context.addCookies([{ name: processPinCookie, url: baseUrl, value: process }]);
  await signIn(context, "alice");
  const page = await context.newPage();
  const answered = page.waitForResponse(
    (response) => new URL(response.url()).pathname === "/api/v1/dashboard/builds"
  );
  await page.goto("/");
  await expect(page.locator("#root")).not.toBeEmpty();
  await page.evaluate(() => window.dispatchEvent(new Event("focus")));
  const response = await answered;
  expect(response.status()).toBe(200);
  const builds: unknown = await response.json();
  await response.finished();
  await page.evaluate(async () => {
    for (let frame = 0; frame < 3; frame++) {
      const { promise, resolve } = Promise.withResolvers<void>();
      requestAnimationFrame(() => setTimeout(resolve, 0));
      await promise;
    }
  });
  return { builds, page };
}

// While a release overlaps two builds, a reload could land on either, so no tab is told to reload:
// the route names both builds, from whichever process answers, and the notice stays away. Under
// one build both processes serve one entry chunk, which the route names once.
test("a tab of build A focused while A and B are both live shows no new-version notice", async ({
  browser,
}) => {
  const { builds: answer, page } = await focusedTab(browser, "a");
  try {
    expect(answer).toEqual({
      live: [...new Set([given.dists.a.entry, given.dists.b.entry])].sort(),
      serving: given.dists.a.entry,
    });
    // The absence is read once the signed-in page has drawn, not off the shell's loading
    // skeleton, and after the page has read the builds answer (`focusedTab`).
    await expect(heading(page, "Inbox")).toBeVisible();
    // The waits above settled the content this reads, so one read is enough.
    expect(await page.getByRole("status", { name: "A new version is available" }).count()).toBe(0);
  } finally {
    await page.context().close();
  }
});

// The counterpart, so the row above cannot pass on a notice that never shows: once A's build is
// the one every live process serves, a tab of build B is offered the reload. B's registry row is
// made to name A's build for the length of the row (its heartbeat stamps only heartbeat_at), which
// is what the registry reads once B has been replaced by a process of build A. Under one build
// B's page is A's, which is live, so the tab is offered nothing: the notice is absent there, and
// the retention rows below are what show two builds.
test("a tab of build B focused once only build A is live shows the new-version notice", async ({
  browser,
}) => {
  const { a, b } = given.dists;
  for (const entry of [a.entry, b.entry]) {
    expect(entry, "an entry chunk path safe to name in SQL").toMatch(/^\/assets\/[\w.-]+$/);
  }
  const buildOf = (entry: string) =>
    `(select build from dashboard_builds where entry = '${entry}')`;
  const moved = (
    await sql(
      `update server_processes set dashboard_build = ${buildOf(a.entry)}
       where dashboard_build in ${buildOf(b.entry)} returning instance`
    )
  )
    .split("\n")
    .filter((instance) => /^[0-9a-f-]{36}$/.test(instance));
  let page: Page | undefined;
  try {
    expect(moved, "B's registry row").not.toEqual([]);
    const tab = await focusedTab(browser, "b");
    page = tab.page;
    expect(tab.builds).toEqual({ live: [a.entry], serving: b.entry });
    const notice = page.getByRole("status", { name: "A new version is available" });
    if (given.verdict.verdict === "one build") {
      // The absence is read once the signed-in page has drawn and has read the builds answer.
      await expect(heading(page, "Inbox")).toBeVisible();
      // The waits above settled the content this reads, so one read is enough.
      expect(await notice.count()).toBe(0);
    } else {
      await expect(notice).toBeVisible();
    }
  } finally {
    if (moved.length > 0) {
      await sql(
        `update server_processes set dashboard_build = ${buildOf(b.entry)}
         where instance in (${moved.map((instance) => `'${instance}'`).join(", ")})`
      );
    }
    await page?.context().close();
  }
});

/** A build one process serves in a roll: what the row's messages call it, and its web dist. */
interface Served {
  readonly name: string;
  readonly dist: Dist;
}

/** Every HTTP request the round-robin proxy forwarded since the row's reset (`beforeEach`), with
 *  the process that answered it. */
async function proxied(): Promise<ProxiedRequest[]> {
  return (await (await fetch(new URL("/_proxy/requests", baseUrl))).json()) as ProxiedRequest[];
}

/** The page `GET /` answers from `target`, pinned to it with `X-Dispatch-E2E-Process`. */
async function pageFrom(target: DispatchProcess): Promise<string> {
  const response = await fetch(new URL("/", baseUrl), { headers: pinnedTo(target) });
  expect(response.status, `GET / from Dispatch ${target.toUpperCase()}`).toBe(200);
  return response.text();
}

/** The live server processes, each by the entry chunk of the build it registered, sorted: the
 *  registry's rows whose heartbeat is inside the live window. It counts processes, not builds, so
 *  two processes of one build are that entry twice. */
async function liveEntries(): Promise<string[]> {
  const read = await sql(
    `select coalesce(b.entry, 'no dashboard build') from server_processes p
     left join dashboard_builds b on b.build = p.dashboard_build
     where p.heartbeat_at > now() - make_interval(secs => ${liveWindowSeconds})`
  );
  return read === "" ? [] : read.split("\n").sort();
}

/** What a lazy file answered a fetch from inside the tab: its status, its type and its bytes'
 *  sha256. */
interface Fetched {
  readonly file: string;
  readonly status: number;
  readonly type: string;
  readonly sha256: string;
}

/**
 * One roll: a tab of the build `outgoing` serves, pinned whole to it, is open when every process
 * of that build stops and the other is the only one live, as a tab open across a deploy is. The
 * tab then needs each of its own lazy files (`lazyFiles`) from the process left, which answers a
 * file its own dist lacks from the asset store the outgoing build published to. The tab fetches
 * every one from inside its document, uncached, and each must be the outgoing build's own file:
 * the witnesses, the lazy files the survivor's own dist does not hold with those bytes, are the
 * ones only that store can answer. Then the same document walks every visit by in-app navigation,
 * as a reader clicking on does, loading chunks on the way, and never reloads: a reload would load
 * the survivor's page and show nothing of the outgoing one. The caller starts the stopped process
 * again.
 */
async function roll(
  browser: Browser,
  served: Record<DispatchProcess, Served>,
  outgoing: DispatchProcess,
  witnesses: readonly string[]
): Promise<void> {
  const survivor: DispatchProcess = outgoing === "a" ? "b" : "a";
  const from = served[outgoing];
  const to = served[survivor];
  const direction = `${from.name}→${to.name}`;
  const survivorName = `Dispatch ${survivor.toUpperCase()}`;
  const lazy = lazyFiles(from.dist);
  if (lazy.length === 0) {
    throw new Error(
      `UNKNOWN: ${from.dist.dir} holds no lazy file, so the roll ${direction} has nothing to load`
    );
  }
  const planned = walkOf(await seedEveryRoute(), from.dist);

  const context = await browser.newContext();
  await context.addCookies([{ name: processPinCookie, url: baseUrl, value: outgoing }]);
  await signIn(context, "alice");
  const page = await context.newPage();
  const entryScript = page.locator('head > script[type="module"][src^="/assets/"]');

  /** Set as the outgoing process is told to stop: every asset request from then on is the
   *  survivor's to answer. */
  let stopped = false;
  let walking = false;
  /** The asset files the tab loaded before the stop, and in its walk after it. */
  const loaded = { beforeTheStop: new Set<string>(), inTheWalk: new Set<string>() };
  /** Asset requests not yet finished, so that the stop cuts none of the first load's. */
  const pending = new Set<Request>();
  /** Every asset request after the stop that failed or answered 400 or more. */
  const refused: string[] = [];
  const uncaught: string[] = [];
  /** Document requests of the tab's own frame: the first load alone, unless something reloads it. */
  let documents = 0;
  page.on("request", (request) => {
    if (request.isNavigationRequest() && request.frame() === page.mainFrame()) documents += 1;
    if (isAsset(new URL(request.url()))) pending.add(request);
  });
  page.on("requestfinished", (request) => pending.delete(request));
  page.on("requestfailed", (request) => {
    pending.delete(request);
    const url = new URL(request.url());
    if (stopped && isAsset(url)) {
      refused.push(`${url.pathname} failed: ${request.failure()?.errorText}`);
    }
  });
  page.on("response", (response) => {
    const url = new URL(response.url());
    if (!isAsset(url)) return;
    if (!stopped) loaded.beforeTheStop.add(url.pathname);
    else if (walking) loaded.inTheWalk.add(url.pathname);
    if (stopped && response.status() >= 400) {
      refused.push(`${url.pathname} answered ${response.status()}`);
    }
  });
  page.on("pageerror", (error) => uncaught.push(`uncaught ${error.name}: ${error.message}`));

  try {
    await page.goto("/");
    await expect(heading(page, "Inbox")).toBeVisible();
    const entry = await entryScript.getAttribute("src");
    expect(entry, `the tab runs ${from.name}'s page`).toBe(from.dist.entry);
    await expect.poll(() => pending.size, "the first load's assets have all arrived").toBe(0);

    // A process that drains deletes its registry row as it exits, and one killed at the end of
    // the stop's grace keeps it until its last heartbeat leaves the live window, so each read of
    // the registry may outlast that window once.
    const registry = { timeout: 2 * liveWindowSeconds * 1000 };
    await expect
      .poll(liveEntries, { ...registry, message: "both processes are live before the stop" })
      .toEqual([from.dist.entry, to.dist.entry].sort());
    const mark = (await proxied()).length;
    stopped = true;
    await stopProcess(outgoing);
    await expect
      .poll(liveEntries, { ...registry, message: `only ${survivorName} is live after the stop` })
      .toEqual([to.dist.entry]);
    expect(await pageFrom(survivor), `${survivorName} serves ${to.name}'s page`).toContain(
      `src="${to.dist.entry}"`
    );
    expect(
      (await fetch(new URL("/healthz", baseUrl), { headers: pinnedTo(survivor) })).status,
      `${survivorName} answers /healthz`
    ).toBe(200);

    // Every lazy file of the outgoing build, from inside the tab that needs them. `no-store` keeps
    // the browser's cache out of it, so each answer is the survivor's, now. One file at a time,
    // so each answer is the survivor's verdict on that file rather than its memory cap's on a
    // burst (`serveRetainedAsset`, packages/envoy/internal/dispatch/routes/router.go).
    const fetched = await page.evaluate(async (files) => {
      const answers: Fetched[] = [];
      for (const file of files) {
        const response = await fetch(file, { cache: "no-store" });
        const digest = await crypto.subtle.digest("SHA-256", await response.arrayBuffer());
        answers.push({
          file,
          sha256: Array.from(new Uint8Array(digest), (byte) =>
            byte.toString(16).padStart(2, "0")
          ).join(""),
          status: response.status,
          type: response.headers.get("content-type") ?? "",
        });
      }
      return answers;
    }, lazy);
    const wrong = fetched.flatMap(({ file, sha256, status, type }) => {
      const kind = file.endsWith(".css") ? "text/css" : "text/javascript";
      const problems = [
        ...(status === 200 ? [] : [`answered ${status}`]),
        ...(type === kind || type.startsWith(`${kind};`) ? [] : [`is typed ${type || "nothing"}`]),
        ...(sha256 === from.dist.files.get(file) ? [] : [`holds other bytes than ${from.name}'s`]),
      ];
      return problems.length === 0 ? [] : [`${file} ${problems.join(", ")}`];
    });
    expect(
      wrong,
      `every lazy file of ${from.name} answered 200 by ${survivorName}, typed, with its own bytes`
    ).toEqual([]);
    const log = (await proxied()).slice(mark);
    expect(
      lazy.filter((file) => {
        const answers = log.filter((request) => request.path === file);
        return answers.length === 0 || answers.some((request) => request.upstream !== survivor);
      }),
      `/_proxy/requests names ${survivorName} for every lazy file of ${from.name}`
    ).toEqual([]);
    const said =
      `${direction}: ${lazy.length} lazy files of ${from.name} answered 200 by ${survivorName} ` +
      `with ${from.name}'s bytes; witnesses ${witnesses.length}: ${witnesses.join(", ") || "none"}`;
    test.info().annotations.push({ description: said, type: `${direction} witnesses` });
    console.log(said);

    walking = true;
    const failures: { readonly url: string; readonly problems: readonly string[] }[] = [];
    for (const visit of planned) {
      const before = { refused: refused.length, uncaught: uncaught.length };
      const shows = visit.shows(page);
      const problems: string[] = [];
      try {
        // What `withIssuePage`'s init script sets for a new document, set in this one.
        if (visit.outline) {
          await page.evaluate(() =>
            window.localStorage.setItem("dispatch.issue.page:alice", "outline")
          );
        }
        await navigateInApp(page, visit.url);
        // A refused asset ends the visit at once: the landmark it keeps from rendering would
        // only add a timeout.
        await expect
          .poll(async () => {
            if (refused.length > before.refused) return true;
            for (const locator of shows) if (!(await locator.isVisible())) return false;
            return true;
          })
          .toBe(true);
      } catch (error) {
        for (const locator of shows) {
          // The visit has already failed, so this reads once which landmarks are missing at the
          // failure, for its message: a wait here would only add a timeout to a failed visit.
          if (!(await locator.isVisible())) problems.push(`${locator} is not visible`);
        }
        if (problems.length === 0) problems.push(String(error));
      }
      problems.push(...refused.slice(before.refused));
      if (problems.length > 0) {
        failures.push({
          problems: [...problems, ...uncaught.slice(before.uncaught)],
          url: visit.url,
        });
      }
    }
    expect
      .soft(failures, `every visit renders in the tab of ${from.name} after the roll to ${to.name}`)
      .toEqual([]);
    expect
      .soft(refused, "no asset request after the stop failed or answered 400 or more")
      .toEqual([]);
    expect(documents, "the tab made one document request in all: nothing reloaded it").toBe(1);
    expect(await entryScript.getAttribute("src"), `the tab still runs ${from.name}'s page`).toBe(
      entry
    );
    const walked =
      `${direction}: the tab loaded ${loaded.beforeTheStop.size} asset files before the stop and ` +
      `${loaded.inTheWalk.size} in its walk of ${planned.length} visits after it, ` +
      `${lazy.filter((file) => loaded.inTheWalk.has(file)).length} of them lazy files of ${from.name}`;
    test.info().annotations.push({ description: walked, type: `${direction} walk` });
    console.log(walked);
  } finally {
    await context.close();
  }
}

// The deploy's own moment: every process of a tab's build has stopped, the other build's process
// is the only one live, and the tab, still on its own build's page, needs its own lazy files.
// Under one build these rolls run as they are and name no witness, and the retention rows below
// show both directions.
// SLOW(>=2s): a stop and a start of one Dispatch process, every lazy file of a build fetched, and
// a walk of every route in one tab.
test("a tab of build A loads each of its lazy files from build B after a roll that stopped every process of A", async ({
  browser,
}) => {
  test.setTimeout(walkTimeout);
  try {
    await roll(
      browser,
      { a: { dist: given.dists.a, name: "A" }, b: { dist: given.dists.b, name: "B" } },
      "a",
      given.verdict.aToB
    );
  } finally {
    await startProcess("a");
  }
});

// SLOW(>=2s): a stop and a start of one Dispatch process, every lazy file of a build fetched, and
// a walk of every route in one tab.
test("a tab of build B loads each of its lazy files from build A after a roll that stopped every process of B", async ({
  browser,
}) => {
  test.setTimeout(walkTimeout);
  try {
    await roll(
      browser,
      { a: { dist: given.dists.a, name: "A" }, b: { dist: given.dists.b, name: "B" } },
      "b",
      given.verdict.bToA
    );
  } finally {
    await startProcess("b");
  }
});

// A tab whose build has gone asks for its chunks by name, and a chunk no build holds must fail as
// a missing file, which the page's loader reports as one: the app's page answered in its place
// would be run as a script and fail on its first `<`. Each request here is a navigation, which
// asks for HTML first, so a server that answers a missing asset with its page fails the row.
test("a missing asset answers 404 with a JSON body from each build's process, never HTML", async ({
  page,
}) => {
  const missing = "/assets/index-missing.js";
  for (const target of dispatchProcesses) {
    const from = `GET ${missing} from Dispatch ${target.toUpperCase()}`;
    await page.setExtraHTTPHeaders(pinnedTo(target));
    const response = await page.goto(missing);
    if (response === null) throw new Error(`${from} made no request`);
    const body = await response.text();
    expect(response.status(), from).toBe(404);
    expect(response.headers()["content-type"], from).toMatch(/^application\/json/);
    expect(body.trimStart().startsWith("<"), `${from} answered markup: ${body}`).toBe(false);
    expect(JSON.parse(body), from).toMatchObject({ code: "STATIC_NOT_FOUND" });
  }
  expect(
    (await proxied())
      .filter((request) => request.path === missing)
      .map((request) => request.upstream),
    "each process answered the request pinned to it"
  ).toEqual(dispatchProcesses);
});

/** The variable that names the retention build `<R>`: a directory build-dispatch-build.sh wrote,
 *  its `web/` beside its `COMMIT`. CI sets it from its own run of e2e/tools/retention-pair.ts, so
 *  its browser step builds nothing; where it is unset or empty, the retention rows run that tool. */
const retentionBuildVariable = "DISPATCH_E2E_RETENTION_BUILD";

/** This package, where the retention tool runs, in the repository whose release tags it reads. */
const packageDirectory = fileURLToPath(new URL("..", import.meta.url));

// The tool builds the candidate releases one after another, newest first, and counts none of them
// (e2e/tools/retention-pair.ts): its bound is the wall clock of whoever runs it, here an hour, a
// dozen builds of a release at a few minutes each.
const retentionToolTimeout = 60 * 60_000;

/** How much of the tool's stderr, which relays each build's own output, an UNKNOWN repeats. */
const toolStderrKept = 20_000;

/** A run of e2e/tools/retention-pair.ts: what it printed, and the build it took or why it took
 *  none. */
type ToolRun = { readonly stdout: string; readonly stderr: string } & (
  | { readonly dir: string }
  | { readonly failure: string }
);

/** Runs e2e/tools/retention-pair.ts over the given pair, building into `out`, under a deadline of
 *  its own. Its stderr, which relays each build as it runs, is relayed here too, so a run of
 *  minutes shows where it is. */
async function runRetentionTool(out: string): Promise<ToolRun> {
  const command = "bun e2e/tools/retention-pair.ts";
  // A process group of its own, so the deadline stops the builds the tool started with it.
  const tool = spawn(
    "bun",
    ["e2e/tools/retention-pair.ts", "--a", webDists.a, "--b", webDists.b, "--out", out],
    { cwd: packageDirectory, detached: true, stdio: ["ignore", "pipe", "pipe"] }
  );
  let stdout = "";
  let stderr = "";
  tool.stdout.setEncoding("utf8").on("data", (chunk: string) => {
    stdout += chunk;
  });
  tool.stderr.setEncoding("utf8").on("data", (chunk: string) => {
    process.stderr.write(chunk);
    stderr = (stderr + chunk).slice(-toolStderrKept);
  });
  const stopTool = () => {
    try {
      if (tool.pid !== undefined) process.kill(-tool.pid, "SIGKILL");
    } catch {
      // The group has already gone.
    }
  };
  let timedOut = false;
  const deadline = setTimeout(() => {
    timedOut = true;
    stopTool();
  }, retentionToolTimeout);
  // A worker that leaves before the tool ends stops it, rather than leave its builds running.
  process.once("exit", stopTool);
  let failure: string | undefined;
  try {
    const [code, signal] = (await once(tool, "close")) as [number | null, NodeJS.Signals | null];
    if (timedOut) {
      failure = `${command} ran past its ${retentionToolTimeout / 60_000} minutes and was stopped`;
    } else if (code !== 0) {
      failure = `${command} ${signal === null ? `exited ${code}` : `was killed by ${signal}`}`;
    }
  } catch (error) {
    failure = `${command} did not start: ${error instanceof Error ? error.message : String(error)}`;
  } finally {
    clearTimeout(deadline);
    process.off("exit", stopTool);
  }
  if (failure !== undefined) return { failure, stderr, stdout };
  // The last line is the tool's contract: the retention build's directory, or empty where the
  // pair needs none.
  const last = stdout.replace(/\n$/, "").split("\n").at(-1) ?? "";
  if (!isAbsolute(last)) {
    return {
      failure: `${command} took no retention build, though the given pair needs one; its last line is ${JSON.stringify(last)}`,
      stderr,
      stdout,
    };
  }
  return { dir: last, stderr, stdout };
}

/** The retention build the retention rows roll over: its directory, its web dist, and its pair
 *  with A, which holds witnesses both ways. */
interface RetentionPair {
  readonly dir: string;
  readonly dist: Dist;
  readonly verdict: PairVerdict;
}

// Where the given pair lacks a witness in either direction, its own roll rows cannot show that
// direction, and these rows run the roll over A and the retention build R instead: the newest
// earlier release that holds witnesses both ways with A. They are declared in every run, run
// where the given pair needs them, and skip elsewhere with the verdict as their reason.
test.describe(() => {
  /** The retention pair, or the UNKNOWN each row fails with, read once in `beforeAll`. */
  let retention: RetentionPair | { readonly unknown: string } | undefined;
  /** The directory this run built the candidates in, its own, made in `beforeAll`. */
  let out: string | undefined;

  test.beforeAll(async () => {
    if (!given.verdict.needsRetention) return;
    // The tool's own deadline ends it first, so the rows fail as UNKNOWN rather than the hook
    // as a timeout.
    test.setTimeout(retentionToolTimeout + 60_000);
    let dir = process.env[retentionBuildVariable] ?? "";
    let output = `${retentionBuildVariable} names ${dir}`;
    if (dir === "") {
      out = mkdtempSync(join(tmpdir(), "dispatch-retention-"));
      const ran = await runRetentionTool(out);
      output =
        `the tool's stdout:\n${ran.stdout}\n` +
        `the tool's stderr, at most its last ${toolStderrKept} characters:\n${ran.stderr}`;
      if ("failure" in ran) {
        retention = { unknown: `UNKNOWN: ${ran.failure}.\n${output}` };
        return;
      }
      console.log(ran.stdout);
      dir = ran.dir;
    }
    dir = resolve(dir);
    const web = join(dir, "web");
    let dist: Dist;
    let commit: string | undefined;
    try {
      dist = readDist(web);
      commit = distCommit(web);
    } catch (error) {
      const why = error instanceof Error ? error.message : String(error);
      retention = {
        unknown: `UNKNOWN: the retention build ${dir} is unreadable: ${why}.\n${output}`,
      };
      return;
    }
    const verdict = pairVerdict(given.dists.a, dist);
    const line =
      `retention pair: R ${dist.entry} (${commit ?? "provenance unknown"}) in ${dir}; ` +
      `${witnessCount("A→R", verdict.aToB)}, ${witnessCount("R→A", verdict.bToA)}`;
    if (verdict.needsRetention) {
      retention = { unknown: `UNKNOWN: ${line}, so it lacks a witness.\n${output}` };
      return;
    }
    retention = { dir, dist, verdict };
    test.info().annotations.push({ description: line, type: "the retention pair" });
    console.log(line);
  });

  // The candidates' builds are large, and nothing after these rows reads them: each row's
  // `finally` has put back the build the run gave B.
  test.afterAll(() => {
    if (out !== undefined) rmSync(out, { force: true, recursive: true });
  });

  /** A retention row: B serves R for the row, and the roll of the rows above runs over A and R. */
  async function rollBesideRetention(browser: Browser, outgoing: DispatchProcess): Promise<void> {
    test.skip(
      !given.verdict.needsRetention,
      `${given.line}: the given pair holds witnesses both ways, so its own roll rows show both`
    );
    test.setTimeout(walkTimeout);
    if (retention === undefined || "unknown" in retention) {
      throw new Error(retention?.unknown ?? "UNKNOWN: the retention pair was never read");
    }
    const pair = retention;
    try {
      // The row's own reset put back the build the run gave each process (e2e/seed.ts), so R is
      // started here, in the row.
      await startProcess("b", { webDist: join(pair.dir, "web") });
      expect(await pageFrom("b"), "Dispatch B serves R's page").toContain(
        `src="${pair.dist.entry}"`
      );
      await roll(
        browser,
        { a: { dist: given.dists.a, name: "A" }, b: { dist: pair.dist, name: "R" } },
        outgoing,
        outgoing === "a" ? pair.verdict.aToB : pair.verdict.bToA
      );
    } finally {
      await restoreProcesses();
    }
  }

  // SLOW(>=2s): Dispatch B started again on R, a stop and a start of one Dispatch process, every
  // lazy file of a build fetched, and a walk of every route in one tab.
  test("a tab of build A loads each of its lazy files from the retention build R after a roll that stopped every process of A, beside the retention pair", async ({
    browser,
  }) => {
    await rollBesideRetention(browser, "a");
  });

  // SLOW(>=2s): Dispatch B started again on R, a stop and a start of one Dispatch process, every
  // lazy file of a build fetched, and a walk of every route in one tab.
  test("a tab of the retention build R loads each of its lazy files from build A after a roll that stopped every process of R, beside the retention pair", async ({
    browser,
  }) => {
    await rollBesideRetention(browser, "b");
  });
});

/** @stack real uploads, version compare, document sockets and a 503 refetch */
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import { setTimeout as sleep } from "node:timers/promises";

import { RECONNECT_SPREAD_MS } from "../web/src/api/live-socket";
import { QUERY_RETRY_DELAY_MS } from "../web/src/api/query-client";

import {
  createAsk,
  createComment,
  createIssue,
  createIssueArtifact,
  createProject,
  dashboardOrigin,
  documentBase,
  editArtifact,
  getArtifactText,
  requestApproval,
  uploadIssueFile,
  withOpenedAsk,
} from "./api";
import { type CliRun, runDispatch } from "./dispatch-cli";
import { countDocumentSockets, documentEditor, documentTransport, typeAtEnd } from "./editor";
import { barAction } from "./filters";
import { drawer } from "./inbox-drawer";
import { answerTo } from "./keyed-writes";
import { ONE_PIXEL_PNG } from "./one-pixel-png";
import { openInboxDrawer } from "./pick-writes";
import { sql } from "./psql";
import { sqlLiteral } from "./seed";
import { navigateInApp } from "./sends";
import { expandedState } from "./settled";
import {
  expect,
  type Locator,
  type Page,
  type Request,
  type Response,
  type TestInfo,
  test,
} from "./test";
import { assertPageFits } from "./unclipped";

// The files a row uploads are written in that row's own output directory, which Playwright gives
// each row of each worker (`testInfo.outputPath`): two workers running these rows at once would
// otherwise write one path in the checkout, and a run must leave no file changed under e2e/.
async function diagramFile(testInfo: TestInfo): Promise<string> {
  const path = testInfo.outputPath("diagram.png");
  await writeFile(path, Buffer.from(ONE_PIXEL_PNG, "base64"));
  return path;
}

async function notesFile(testInfo: TestInfo): Promise<string> {
  const path = testInfo.outputPath("notes.md");
  await writeFile(path, "# Review notes\n\nThese notes replace the initial spec.\n");
  return path;
}

/** The phone's review panel toggle, whose name says Open or Close as the panel is shut or open. */
function reviewPanelToggle(page: Page): Locator {
  return page.getByRole("button", { name: /review panel/i });
}

/** Shuts the phone's review panel where it is open over the page. The toggle says which it is,
 *  and is read once the page has drawn it rather than at the instant it attaches. */
async function shutReviewPanel(page: Page): Promise<void> {
  const toggle = reviewPanelToggle(page);
  if ((await expandedState("the review panel", toggle)) === "open") await toggle.click();
}

async function openArtifacts(page: Page, isPhone: boolean) {
  if (isPhone) await shutReviewPanel(page);
  await page.getByRole("tab", { name: "Artifacts" }).click();
}

// Choosing a file only stages it; the row then shows a Summary field plus a confirming
// "Upload" button (or "Cancel" to discard the pick) before it actually creates the version.
async function confirmUpload(page: Page): Promise<void> {
  await page.getByRole("button", { exact: true, name: "Upload" }).click();
}

// Whole inside the window: no part of `control` left of the window's left edge or past its right
// edge, where a phone reader can neither see nor press it. `name` is what a failure calls it. The
// window is the width the browser was given, not `window.innerWidth`: a page wider than a phone's
// window widens `innerWidth` to the page (`assertPageFits`, `unclipped.ts`), so a 480 px control
// on a 390 px phone sits inside an `innerWidth` of 504. The failure names both.
async function expectWithinWindow(page: Page, control: Locator, name: string): Promise<void> {
  await expect(control).toBeVisible();
  const [box, innerWidth] = await Promise.all([
    control.boundingBox(),
    page.evaluate(() => window.innerWidth),
  ]);
  const windowWidth = page.viewportSize()?.width;
  if (box === null || windowWidth === undefined) {
    throw new Error(`expected ${name} to have a box in a window of a set width`);
  }
  const right = box.x + box.width;
  const where = `${name} spans ${box.x}px to ${right}px (${box.width}px wide) in a ${windowWidth}px window (innerWidth ${innerWidth}px)`;
  expect(box.x, where).toBeGreaterThanOrEqual(0);
  expect(right, where).toBeLessThanOrEqual(windowWidth);
}

// `page.request` sends the page's session cookie and no `Origin`, and the server refuses a
// cookie-authenticated write whose `Origin` is not the dashboard's (enforceCookieOrigin).
function postAsPage(page: Page, path: string, data?: object) {
  return page.request.post(path, { data, headers: { Origin: dashboardOrigin } });
}

// SLOW(>=2s): three real uploads with the versions they build, the artifact page's version list
// and comparison, and the references and phone layout read after them.
// @pr: Upload and download: three real uploads, the versions they build, the Download link on a version, and the references that cite them.
test("artifacts upload, version, references, and phone layout @phone @pr", async ({
  page,
}, testInfo) => {
  const sockets = countDocumentSockets(page);
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    spec: "# Initial spec\n\nThe original document.",
    title: "Artifact review",
  });
  await createAsk(issue.key, { question: "Can this ship?" });

  await page.goto(`/issues/${issue.key}`);
  await page.getByRole("tab", { name: "Spec" }).click();
  await expect(documentEditor(page)).toContainText("The original document.");
  await expect.poll(sockets).toBe(1);
  await openArtifacts(page, testInfo.project.name === "iphone");
  // The tab's own slot of the control row ran a staged upload off a 390 px window once (CI run
  // 43204682061), and #3508 put the `New document` control in that same slot beside `Upload`. So
  // on the phone each control there lies whole inside the window and takes a press, and the form
  // `New document` opens fits too. Both are now actions of the tab's control bar, items of its
  // More below 640 px of the bar's width, as at the phone's width (R8).
  if (testInfo.project.name === "iphone") {
    const newDocument = await barAction(page, "New document");
    const pickFile = await barAction(page, "Upload");
    await expectWithinWindow(page, newDocument, "New document");
    await expectWithinWindow(page, pickFile, "Upload");
    // Playwright holds the chooser the press opens, and it is left unanswered: nothing is staged.
    const chooser = page.waitForEvent("filechooser");
    await pickFile.click();
    await chooser;
    await (await barAction(page, "New document")).click();
    const newDocumentForm = page.getByRole("form", { name: "New document" });
    await expectWithinWindow(
      page,
      newDocumentForm.getByRole("textbox", { exact: true, name: "Title" }),
      "the New document form's Title field"
    );
    await expectWithinWindow(
      page,
      newDocumentForm.getByRole("button", { exact: true, name: "Create" }),
      "the New document form's Create"
    );
    await newDocumentForm.getByRole("button", { exact: true, name: "Cancel" }).click();
    await expect(newDocumentForm).toHaveCount(0);
  }

  const upload = page.getByLabel("Upload artifact");
  const diagramUpload = await diagramFile(testInfo);
  await upload.setInputFiles(diagramUpload);
  // What run 43204682061 caught: the staged file takes the slot's line, and its Summary field and
  // the two presses that store or discard it stay inside the window.
  if (testInfo.project.name === "iphone") {
    await expectWithinWindow(
      page,
      page.getByRole("textbox", { exact: true, name: "Summary (optional)" }),
      "the staged upload's Summary field"
    );
    await expectWithinWindow(
      page,
      page.getByRole("button", { exact: true, name: "Upload" }),
      "the staged upload's Upload"
    );
    await expectWithinWindow(
      page,
      page.getByRole("button", { exact: true, name: "Cancel" }),
      "the staged upload's Cancel"
    );
  }
  await confirmUpload(page);
  const diagram = page.getByTestId("artifact-diagram-png");
  await expect(diagram).toContainText("diagram.png");
  await expect(diagram).toContainText("1 version");
  await expect(diagram.getByRole("img", { name: "diagram.png version 1" })).toBeVisible();

  await upload.setInputFiles(diagramUpload);
  await confirmUpload(page);
  await expect(diagram).toContainText("2 versions");
  await expect(diagram.getByRole("link", { name: "Download version 2" })).toHaveAttribute(
    "download",
    ""
  );
  // The tab is a compact row list now — versions, compare, and references live on the
  // artifact's own page, not stacked under every row.
  await expect(diagram.getByRole("button", { name: "Show all versions" })).toHaveCount(0);
  await expect(page.getByLabel("Filter artifacts")).toBeVisible();

  await navigateInApp(page, `/issues/${issue.key}/artifacts/diagram-png`);
  await expect(page).toHaveURL(`/issues/${issue.key}/artifacts/diagram-png`);
  await expect(page.getByTestId("artifact-header")).toContainText("diagram.png");
  expect(sockets()).toBe(1);
  await page.getByRole("button", { name: "Show all versions" }).click();
  const versions = page.getByRole("region", { exact: true, name: "Versions for diagram.png" });
  await expect(versions).toContainText("Version 1");
  await expect(versions).toContainText("Version 2");
  await expect(versions).toContainText("SHA-256");
  await expect(versions.getByRole("link", { name: "Download version 2" })).toHaveAttribute(
    "download",
    ""
  );
  const compare = page.getByRole("region", { name: "Compare versions for diagram.png" });
  await expect(compare).toBeVisible();
  await expect(compare).not.toContainText("From · Version");
  await compare.getByRole("button", { name: "Show comparison" }).click();
  await expect(compare).toContainText("From · Version");
  await expect(compare).toContainText("To · Version");

  await navigateInApp(page, `/issues/${issue.key}`);
  await openArtifacts(page, testInfo.project.name === "iphone");

  await upload.setInputFiles(await notesFile(testInfo));
  await confirmUpload(page);
  const notes = page.getByTestId("artifact-notes-md");
  await expect(notes).toContainText("notes.md");
  await expect(notes.getByRole("button", { name: /make primary/i })).toHaveCount(0);
  await page.getByRole("tab", { name: "Spec" }).click();
  await expect(documentEditor(page)).toContainText("The original document.");

  await createComment(issue.key, {
    body: `See dispatch://${issue.key}/artifact/notes-md@v1 before deciding.`,
  });

  await createComment(issue.key, {
    body: `See dispatch://${issue.key}/artifact/diagram-png before deciding.`,
  });
  // No reload: both citations reach the open page on its event feed, and the panel below reads
  // what the feed left.
  await openArtifacts(page, testInfo.project.name === "iphone");

  await diagram.getByRole("link", { name: "diagram.png" }).click();
  await expect(page).toHaveURL(`/issues/${issue.key}/artifacts/diagram-png`);
  // The panel names the record that cites this artifact and quotes it; its link goes to that
  // source, not back to the artifact the reader is already on. The quote is the head of the
  // comment's body, drawn by the renderer, so the citation in it is a reference to the artifact
  // and no address is left as text.
  const diagramReferencedBy = page.getByRole("region", { name: "Referenced by" });
  await expect(diagramReferencedBy).toContainText(`Comment · ${issue.key}`);
  const diagramExcerpt = diagramReferencedBy.locator(".dispatch-markdown");
  await expect(diagramExcerpt).toContainText("before deciding.");
  await expect(diagramExcerpt.locator("[data-dispatch-ref]")).toHaveAttribute(
    "data-dispatch-ref",
    `dispatch://${issue.key}/artifact/diagram-png`
  );
  await expect(diagramExcerpt).not.toContainText("dispatch://");
  await diagramReferencedBy.getByRole("link", { name: `Comment · ${issue.key}` }).click();
  await expect(page).toHaveURL(new RegExp(`/issues/${issue.key}/comments/`));

  // One cold load, so the notes.md panel below is read by a page that cached nothing.
  await page.goto(`/issues/${issue.key}`);
  await openArtifacts(page, testInfo.project.name === "iphone");
  await notes.getByRole("link", { name: "notes.md" }).click();
  await expect(page).toHaveURL(`/issues/${issue.key}/artifacts/notes-md`);
  const notesReferencedBy = page.getByRole("region", { name: "Referenced by" });
  await expect(notesReferencedBy).toContainText(`Comment · ${issue.key}`);
  const notesExcerpt = notesReferencedBy.locator(".dispatch-markdown");
  await expect(notesExcerpt).toContainText("before deciding.");
  await expect(notesExcerpt.locator("[data-dispatch-ref]")).toHaveAttribute(
    "data-dispatch-ref",
    `dispatch://${issue.key}/artifact/notes-md@v1`
  );
  await expect(notesExcerpt).not.toContainText("dispatch://");
  await navigateInApp(page, `/issues/${issue.key}`);
  await openArtifacts(page, testInfo.project.name === "iphone");
  await page.screenshot({ path: testInfo.outputPath("artifacts-tab.png"), fullPage: true });

  if (testInfo.project.name === "iphone") {
    await page.goto("/");
    // A phone's Inbox lists short rows; the question reads on its row's first line.
    await expect(page.locator("[data-inbox-row]").first()).toContainText("Can this ship?");
    await page.screenshot({ path: testInfo.outputPath("iphone-inbox.png"), fullPage: true });

    const openNavigation = page.getByRole("button", { name: "Open navigation" });
    await expect(openNavigation).toBeVisible();
    await openNavigation.click();
    await expect(page.getByRole("navigation", { name: "Navigation" })).toBeVisible();
    await page.getByRole("button", { name: "Close navigation" }).click();
    await navigateInApp(page, `/issues/${issue.key}`);
    const openMargin = reviewPanelToggle(page);
    await shutReviewPanel(page);
    const [navigationBox, marginBox] = await Promise.all([
      openNavigation.boundingBox(),
      openMargin.boundingBox(),
    ]);
    expect(navigationBox?.width).toBeGreaterThanOrEqual(44);
    expect(navigationBox?.height).toBeGreaterThanOrEqual(44);
    expect(marginBox?.width).toBeGreaterThanOrEqual(44);
    expect(marginBox?.height).toBeGreaterThanOrEqual(44);
    await openMargin.click();
    await expect(page.getByTestId("margin-sheet")).toHaveAttribute("data-expanded", "true");
    await page.screenshot({ path: testInfo.outputPath("iphone-margin-sheet.png"), fullPage: true });
    // `scrollWidth <= innerWidth` cannot fail on a phone, which widens `innerWidth` to a page
    // wider than its window; `assertPageFits` holds `innerWidth` to the window as well.
    await assertPageFits(page);
  }
});

// The base a multipart upload names: the value of its `precondition` form field, parsed, and
// null when the upload carries no such field. The page posts a `FormData` for a picked file, and
// the server reads the base from that field (`multipartArtifactUpload` in the server's
// `api/artifacts.go`), so this is the base as the server receives it rather than as the page
// meant it. No unit test reads this: every one of them mocks the client the page uploads
// through, so what the request carries is read here or nowhere.
function uploadedBase(request: Request): unknown {
  const field = /name="precondition"\r?\n\r?\n([^\r\n]*)/.exec(request.postData() ?? "");
  return field === null ? null : JSON.parse(field[1] ?? "");
}

// A person uploading a markdown document over a name the issue already holds must name the
// token of the version they are replacing, so what the page sends and what it shows are read
// here rather than in jsdom alone. The page reads that token when the person chooses the file
// and every attempt of the press sends the one it read; the upload is then held in its own
// route while an agent changes the document under it, so the change lands between the page's
// read and the server's reading of the request, and no wall clock decides it. The second half
// is what `web/src/features/artifacts/ArtifactUpload.test.tsx` asserts against a mocked client
// - the server's own sentence names `dispatch doc-read` and `--precondition-json`, and a person
// at a browser runs no command and pastes no token, so the row must say what the refusal means
// instead.
test("an upload over a document carries the token the page read, and says what a change under it means", async ({
  page,
}, testInfo) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Upload over a document" });
  const notes = await createIssueArtifact(issue.key, {
    content: "# Review notes\n\nThe ledger keeps three leases.\n",
    name: "notes.md",
  });

  const bases: unknown[] = [];
  // What the next upload meets at the server: the first one meets nothing and is taken, and the
  // second meets this edit, made after the page read its token.
  let changeUnderTheUpload: (() => Promise<unknown>) | null = null;
  await page.route(`**/api/v1/issues/${issue.key}/artifacts`, async (route) => {
    if (route.request().method() !== "POST") return route.fallback();
    bases.push(uploadedBase(route.request()));
    const change = changeUnderTheUpload;
    changeUnderTheUpload = null;
    if (change !== null) {
      await change();
    }
    return route.fallback();
  });

  await page.goto(`/issues/${issue.key}`);
  await openArtifacts(page, false);
  const upload = page.getByLabel("Upload artifact");
  const row = page.getByTestId("artifact-notes-md");
  await expect(row).toContainText("1 version");

  // The base the live document holds now, which is what the page reads for itself before it
  // posts: the upload names it, and the version it writes is the proof the server took it.
  const base = await documentBase(notes.artifact.id);
  await upload.setInputFiles(await notesFile(testInfo));
  await confirmUpload(page);
  await expect(row).toContainText("2 versions");
  expect(bases).toEqual([base]);
  expect((await getArtifactText(notes.artifact.id)).markdown).toBe(
    "# Review notes\n\nThese notes replace the initial spec.\n"
  );

  // The second upload names the token the document holds now, and an agent moves the document
  // past it while the upload is held, so the server reads a base that is one version behind.
  const held = await documentBase(notes.artifact.id);
  changeUnderTheUpload = () =>
    editArtifact(
      notes.artifact.id,
      {
        ops: [
          {
            find: "These notes replace the initial spec.",
            op: "replace",
            with: "The reviewer rewrote these notes.",
          },
        ],
        summary: "The reviewer's own words",
      },
      { as: "agent" }
    );
  await upload.setInputFiles(await notesFile(testInfo));
  await confirmUpload(page);

  const refusal = page.getByRole("alert");
  await expect(refusal).toContainText("changed");
  await expect(refusal).not.toContainText("dispatch doc-read");
  await expect(refusal).not.toContainText("--precondition-json");
  expect(bases).toEqual([base, held]);
  // Nothing of the refused upload was written: the document still says what the agent left.
  expect((await getArtifactText(notes.artifact.id)).markdown).toBe(
    "# Review notes\n\nThe reviewer rewrote these notes.\n"
  );
});

// The From/To compare of a document shows what changed as the change view, word by word. It is
// seeded on a document that is not the issue's primary one, because `ArtifactRoutePanel` mounts
// `ArtifactDetails` - the version history and this compare - only off the primary document's own
// route (`isPrimaryDocumentArtifactRoute`, `features/refs/page-routes.ts`).
test("the version history compares two versions of a document with the change view", async ({
  page,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    spec: "# Lease handover\n\nThe spec itself is the primary document.\n",
    title: "Version compare",
  });
  const notes = await createIssueArtifact(issue.key, {
    content: "# Review notes\n\nThe ledger keeps three leases.\n",
    name: "notes.md",
  });
  await editArtifact(
    notes.artifact.id,
    {
      ops: [
        {
          find: "The ledger keeps three leases.",
          op: "replace",
          with: "The ledger keeps seven leases.",
        },
      ],
      summary: "Seven leases",
    },
    { as: "agent" }
  );

  await page.goto(`/issues/${issue.key}/artifacts/notes-md`);
  const compare = page.getByRole("region", { name: "Compare versions for notes.md" });
  await compare.getByRole("button", { name: "Show comparison" }).click();
  // Each side is a list, portalled out of the region, and the one open list's options are the
  // ones pressed.
  await compare.getByRole("button", { name: "Compare notes.md from" }).click();
  await page.getByRole("option", { name: /^Version 1(?: — |$)/ }).click();
  await compare.getByRole("button", { name: "Compare notes.md to" }).click();
  await page.getByRole("option", { name: /^Version 2(?: — |$)/ }).click();
  const changed = compare.getByTestId("change-view").locator('[data-change="changed"]');
  await expect(changed).toHaveCount(1);
  await expect(changed.locator("del")).toHaveText(["three"]);
  await expect(changed.locator("ins")).toHaveText(["seven"]);
});

/** A plan saved as a JSON file: its fields spell a document version holding "", which only its
 *  answer's `Content-Disposition` tells from one. */
const planSavedAsJson = '{"markdown":"","number":1,"version":{"number":1},"blocks":[]}';

/** `pmdoc`'s Markdown corpus: a markdown shape is a file there and never a string in a spec
 *  (docs/testing/a-dispatch-browser-row.md). */
const corpus = new URL("../../envoy/internal/dispatch/pmdoc/testdata/corpus/", import.meta.url);

/** Stores `name` on `issueKey` by SQL as a file with no role, a row the upload route refuses to
 *  write under a role's name: an artifact of kind file whose version 1 holds `bytes` in its row
 *  under `contentType`, with their SHA-256 beside them where `hashed` says so. The statements are
 *  `apitest.SeedRoleDocumentAsFile`'s (packages/envoy/internal/dispatch/api/apitest/role_file.go).
 *  Answers the artifact's id. */
async function seedRoleFile(
  issueKey: string,
  name: "plan.md" | "verification.md",
  contentType: string,
  bytes: Buffer,
  hashed: boolean
): Promise<string> {
  const sha256 = hashed ? sqlLiteral(createHash("sha256").update(bytes).digest("hex")) : "NULL";
  return sql(`WITH seeded_artifact AS (
      INSERT INTO artifacts (issue_key, project_key, slug, name, kind, created_by)
      SELECT key, project_key, ${sqlLiteral(name.replace(".", "-"))}, ${sqlLiteral(name)}, 'file',
             '{"kind":"user","id":"alice"}'::jsonb
        FROM issues WHERE key = ${sqlLiteral(issueKey)}
      RETURNING id
    ), seeded_version AS (
      INSERT INTO artifact_versions (artifact_id, number, content, mime, size, sha256, authors)
      SELECT id, 1, decode(${sqlLiteral(bytes.toString("hex"))}, 'hex'), ${sqlLiteral(contentType)},
             ${bytes.length}, ${sha256}, '[{"kind":"user","id":"alice"}]'::jsonb
        FROM seeded_artifact
      RETURNING artifact_id
    )
    SELECT artifact_id::text FROM seeded_version`);
}

/** The address of the page's own read of version `number` of the artifact `id`
 *  (`getArtifactVersion`, web/src/api/client.ts). */
function versionPath(id: string, number: number): string {
  return `/api/v1/artifacts/${id}/versions/${number}`;
}

/** Opens version `number` of the plan `artifactId` of `issueKey` at its page address, and answers
 *  the answer to the page's own read of that version, whose wait is set before the page is asked
 *  for, so the answer cannot come before it. */
async function openPlanVersion(
  page: Page,
  issueKey: string,
  artifactId: string,
  number: number
): Promise<Response> {
  const served = answerTo(page, "GET", versionPath(artifactId, number));
  await page.goto(`/issues/${issueKey}/artifacts/plan-md?v=${number}`);
  return served;
}

/** Reads the same version bytes with the page's cookies and checks its type and disposition.
 *  Chromium 156 can hide a Response.blob() body from DevTools, so the page's own answer is
 *  checked separately for its headers and exact Content-Length. */
async function servedBytes(page: Page, answer: Response): Promise<Buffer> {
  const again = await page.request.get(answer.url());
  expect(again.status(), `a second GET of ${answer.url()}`).toBe(200);
  expect(again.headers()["content-type"]).toBe(answer.headers()["content-type"]);
  expect(again.headers()["content-disposition"]).toBe(answer.headers()["content-disposition"]);
  return again.body();
}

/** A run of the command as a failed assertion prints it: its status, then what it wrote. */
function printed(run: CliRun): string {
  return `exit ${run.code}\n${run.stdout}${run.stderr}`;
}

// A document that a Markdown upload under a role's name made from a file keeps the file's
// versions, and Dispatch serves each as the file's bytes under `Content-Disposition: attachment`,
// whatever their type (`serveFileVersion`); a document version's own JSON carries no such header.
// The page and the `dispatch` command tell the two apart by that header and never by the body: a
// plan saved as JSON spells a document version holding "", which a page that reads the body draws
// as an empty document. The upload route refuses a file under a role's name, so each plan below is
// seeded by SQL as such a file and made its issue's plan by the real upload. What each version's
// page shows is read beside the answer the page's own read got and the bytes Dispatch serves at
// its address (`servedBytes`), and so is the page's compare of the JSON file's version with the
// Markdown after it. The JSON file is read first, so a build that reads it as text fails on its own
// message. A build whose page waits on the text of a version that holds none fails on the page's
// loading message, and a build whose compare waits so fails on the compare's, before any later
// check.
// SLOW(>=2s): three plans seeded and converted, four page loads of a version, the compare on one
// of them, and three runs of the real `dispatch` command.
test("stored file versions are not document text, and empty Markdown remains text", async ({
  page,
}, testInfo) => {
  await createProject({ key: "CORE", name: "Core" });
  const jsonIssue = await createIssue({ project: "CORE", title: "A plan saved as JSON" });
  const textIssue = await createIssue({ project: "CORE", title: "A plan saved as text" });
  const hashless = await createIssue({ project: "CORE", title: "A plan saved with no hash" });
  const storedJson = Buffer.from(planSavedAsJson);
  const storedText = Buffer.from("The plan, typed in an editor and saved as plan.txt.\n");
  const textType = "text/plain; charset=utf-8";
  const jsonPlan = await seedRoleFile(
    jsonIssue.key,
    "plan.md",
    "application/json",
    storedJson,
    true
  );
  const textPlan = await seedRoleFile(textIssue.key, "plan.md", textType, storedText, true);
  const hashlessPlan = await seedRoleFile(
    hashless.key,
    "plan.md",
    "application/json",
    storedJson,
    false
  );
  // The first two become plans holding the corpus's paragraphs. The third becomes an empty plan,
  // recorded as "": an empty plan.md, which only the multipart upload takes onto an artifact that
  // exists. Each keeps its artifact, which becomes its issue's plan document at version 2.
  const markdownPlan = {
    content: readFileSync(new URL("paragraphs.md", corpus), "utf8"),
    name: "plan.md",
  };
  const conversions = [
    [jsonPlan, await createIssueArtifact(jsonIssue.key, markdownPlan)],
    [textPlan, await createIssueArtifact(textIssue.key, markdownPlan)],
    [
      hashlessPlan,
      await uploadIssueFile(hashless.key, {
        bytes: new Uint8Array(readFileSync(new URL("empty.md", corpus))),
        contentType: "text/markdown",
        name: "plan.md",
      }),
    ],
  ] as const;
  for (const [plan, converted] of conversions) {
    expect(converted.artifact).toMatchObject({ id: plan, kind: "doc", role: "plan" });
    expect(converted.version.number).toBe(2);
  }

  // The JSON file: served as the file it is, its type, its disposition and its bytes as stored,
  // and drawn as no document version. The page asked for it while it showed the version loading,
  // so once the answer's body is whole the page is past loading it. It then shows one of two
  // outcomes, and the shot is taken there, so a build that reads the file as text leaves its empty
  // document on record too.
  const loading = page.getByText("Loading version…", { exact: true });
  const unavailable = page.getByText("Could not load this document version.", { exact: true });
  const firstVersion = page.getByRole("region", { name: "Document version 1" });
  const jsonFile = await openPlanVersion(page, jsonIssue.key, jsonPlan, 1);
  expect(jsonFile.status()).toBe(200);
  expect(jsonFile.headers()["content-type"]).toBe("application/json");
  expect(jsonFile.headers()["content-disposition"]).toMatch(/^attachment;/);
  expect(await jsonFile.headerValue("content-length")).toBe(String(storedJson.length));
  expect(await servedBytes(page, jsonFile)).toEqual(storedJson);
  await jsonFile.finished();
  await expect(loading, "a version whose answer came is not left loading").toHaveCount(0);
  await expect(unavailable.or(firstVersion)).toBeVisible();
  await page.screenshot({ path: testInfo.outputPath("json-file-version.png") });
  await expect(firstVersion, "a JSON file is not document text").toHaveCount(0);
  await expect(unavailable, "a JSON file is not document text").toBeVisible();

  // The compare on the same page, from that version to the plan's Markdown after it, picked as a
  // reader picks them: the file's version has no text to compare, so once the Markdown's answer
  // came too the compare says it could not load them rather than loading on.
  const compare = page.getByRole("region", { name: "Compare versions for plan.md" });
  const markdownRead = answerTo(page, "GET", versionPath(jsonPlan, 2));
  await compare.getByRole("button", { name: "Show comparison" }).click();
  await compare.getByRole("button", { name: "Compare plan.md from" }).click();
  await page.getByRole("option", { name: /^Version 1(?: — |$)/ }).click();
  await compare.getByRole("button", { name: "Compare plan.md to" }).click();
  await page.getByRole("option", { name: /^Version 2(?: — |$)/ }).click();
  const markdownAnswer = await markdownRead;
  expect(markdownAnswer.headers()["content-disposition"]).toBeUndefined();
  await markdownAnswer.finished();
  await expect(
    compare.getByText("Loading versions to compare…", { exact: true }),
    "a compare whose versions came is not left loading"
  ).toHaveCount(0);
  await expect(
    compare.getByText("Could not load versions to compare.", { exact: true }),
    "a JSON file is no document text to compare"
  ).toBeVisible();
  await expect(compare.getByTestId("change-view")).toHaveCount(0);

  // The file saved as text, the control: the same answer and the same page.
  const textFile = await openPlanVersion(page, textIssue.key, textPlan, 1);
  expect(textFile.headers()["content-type"]).toBe(textType);
  expect(textFile.headers()["content-disposition"]).toMatch(/^attachment;/);
  expect(await textFile.headerValue("content-length")).toBe(String(storedText.length));
  expect(await servedBytes(page, textFile)).toEqual(storedText);
  await expect(unavailable).toBeVisible();
  await expect(firstVersion).toHaveCount(0);
  await expect(loading).toHaveCount(0);

  // The plan's Markdown, version 2: a document version's JSON, drawn read-only with its words,
  // the last paragraph of the corpus file.
  const markdown = await openPlanVersion(page, jsonIssue.key, jsonPlan, 2);
  expect(markdown.headers()["content-disposition"]).toBeUndefined();
  const secondVersion = page.getByRole("region", { name: "Document version 2" });
  const secondEditor = secondVersion.getByRole("textbox", { name: "Document editor" });
  await expect(secondVersion).toContainText("Second paragraph.");
  await expect(secondEditor).toHaveAttribute("contenteditable", "false");
  await page.screenshot({ path: testInfo.outputPath("markdown-version.png") });

  // The version recorded as "": a document version's JSON, which is text, drawn as a mounted
  // read-only editor that holds nothing. The editor is read, not the error's absence alone.
  const empty = await openPlanVersion(page, hashless.key, hashlessPlan, 2);
  expect(empty.headers()["content-type"]).toContain("application/json");
  expect(empty.headers()["content-disposition"]).toBeUndefined();
  expect(await empty.json()).toMatchObject({ markdown: "" });
  await expect(secondEditor).toBeVisible();
  await expect(secondEditor).toHaveAttribute("contenteditable", "false");
  await expect(secondEditor).toHaveText("");
  await expect(unavailable).toHaveCount(0);
  await page.screenshot({ path: testInfo.outputPath("empty-markdown-version.png") });

  // The command an agent runs, as a pane runs it, against the same server. Every run shares the
  // one state directory under the row's own output, so each run waits for the one before it.
  const home = testInfo.outputPath("dispatch-home");
  mkdirSync(home, { recursive: true });
  const docRead = (issue: string, version: number) =>
    runDispatch(
      ["doc-read", "--issue", issue, "--artifact", "plan-md", "--version", String(version)],
      home
    );
  // The hashed JSON file: the version list names its hash, so the command reads it as the file
  // it is and prints its bytes after its header unchanged, but for the line feed it adds after
  // a file that ends without one.
  const file = await docRead(jsonIssue.key, 1);
  expect(file.code, printed(file)).toBe(0);
  expect(file.stdout).toContain(
    `Content: sha256:${createHash("sha256").update(storedJson).digest("hex")}`
  );
  expect(file.stdout.split("\n\n").slice(1).join("\n\n")).toBe(`${planSavedAsJson}\n`);
  // The JSON file stored with no hash: the version list names none, so the command reads it as
  // a document version, and the reader refuses the stored file's bytes rather than print "".
  const hashlessFile = await docRead(hashless.key, 1);
  expect(hashlessFile.code, printed(hashlessFile)).toBe(1);
  expect(printed(hashlessFile)).toContain("Content-Disposition: attachment");
  // The version recorded as "" is a document's text: the read succeeds, and the text it prints
  // first is empty.
  const emptyText = await docRead(hashless.key, 2);
  expect(emptyText.code, printed(emptyText)).toBe(0);
  expect(emptyText.stdout.split("\n")[0], printed(emptyText)).toBe("");
});

// An approval request on a document that a person approved at a version it keeps from a stored
// file. The diff behind the request's Show diff reads both versions, and the approved one answers
// the file's bytes, no text, so once that answer came the card says it could not load them rather
// than loading on. The upload route refuses a file under a role's name, so the Verification
// document is seeded by SQL as a JSON file and made a document by the real upload. The approval is
// seeded by SQL too, since no route writes it: a review records only a document's latest version
// (`recordReview`, the server's `api/reviews.go`), and the file was no document while it was the
// latest. The request's card is read in the Inbox drawer, the Inbox that draws a request as a card
// at every width.
// SLOW(>=2s): a Verification document seeded and converted, its approval request, the Agents page
// loaded with the Inbox drawer over it, and the two version reads behind Show diff.
test("an approval diff stops loading when a completed version contains no text", async ({
  page,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "A Verification saved as JSON" });
  const storedJson = Buffer.from(planSavedAsJson);
  const verification = await seedRoleFile(
    issue.key,
    "verification.md",
    "application/json",
    storedJson,
    true
  );
  const converted = await createIssueArtifact(issue.key, {
    content: readFileSync(new URL("paragraphs.md", corpus), "utf8"),
    name: "verification.md",
  });
  expect(converted.artifact).toMatchObject({ id: verification, kind: "doc", role: "verification" });
  expect(converted.version.number).toBe(2);
  expect(
    await sql(`WITH seeded_review AS (
        INSERT INTO artifact_reviews (artifact_id, version, state, actor)
        VALUES (${sqlLiteral(verification)}::uuid, 1, 'approved', '{"kind":"user","id":"alice"}'::jsonb)
        RETURNING version
      )
      SELECT version FROM seeded_review`)
  ).toBe("1");
  const requested = withOpenedAsk(
    await requestApproval(
      verification,
      {},
      { actor: { id: "e2e-approval-diff", kind: "session" }, as: "agent" }
    )
  );
  expect(requested.version).toBe(2);
  expect(requested.ask.approval).toMatchObject({ approved: { version: 1 }, version: 2 });

  await page.goto("/agents");
  await openInboxDrawer(page);
  const card = drawer(page).getByTestId(`ask-${requested.ask.id}`);
  await expect(card.getByText(/^Approved at version 1 on /)).toBeVisible();
  const approvedRead = answerTo(page, "GET", versionPath(verification, 1));
  const requestedRead = answerTo(page, "GET", versionPath(verification, 2));
  await card.getByRole("button", { name: "Show diff" }).click();
  // The approved version: the file's bytes as stored, under their type, as an attachment.
  const approvedFile = await approvedRead;
  expect(approvedFile.status()).toBe(200);
  expect(approvedFile.headers()["content-type"]).toBe("application/json");
  expect(approvedFile.headers()["content-disposition"]).toMatch(/^attachment;/);
  expect(await approvedFile.headerValue("content-length")).toBe(String(storedJson.length));
  expect(await servedBytes(page, approvedFile)).toEqual(storedJson);
  // The requested version: a document version's JSON, which is its text.
  const requestedText = await requestedRead;
  expect(requestedText.headers()["content-disposition"]).toBeUndefined();
  expect(await requestedText.json()).toMatchObject({
    markdown: expect.stringContaining("Second paragraph."),
  });
  await approvedFile.finished();
  await expect(
    card.getByText("Loading versions to compare…", { exact: true }),
    "a diff whose versions came is not left loading"
  ).toHaveCount(0);
  await expect(
    card.getByText("Could not load versions to compare.", { exact: true }),
    "a JSON file is no document text to compare"
  ).toBeVisible();
  await expect(card.getByTestId("change-view")).toHaveCount(0);
});

test("the artifacts tab filter narrows rows by name and kind", async ({ page }, testInfo) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Artifact filtering" });
  await page.goto(`/issues/${issue.key}`);
  await openArtifacts(page, false);

  const upload = page.getByLabel("Upload artifact");
  await upload.setInputFiles(await diagramFile(testInfo));
  await confirmUpload(page);
  await expect(page.getByTestId("artifact-diagram-png")).toBeVisible();
  await upload.setInputFiles(await notesFile(testInfo));
  await confirmUpload(page);
  await expect(page.getByTestId("artifact-notes-md")).toBeVisible();

  const filter = page.getByLabel("Filter artifacts");
  await filter.fill("notes");
  await expect(page.getByTestId("artifact-notes-md")).toBeVisible();
  await expect(page.getByTestId("artifact-diagram-png")).toHaveCount(0);

  await filter.fill("image");
  await expect(page.getByTestId("artifact-diagram-png")).toBeVisible();
  await expect(page.getByTestId("artifact-notes-md")).toHaveCount(0);

  await filter.fill("");
  await expect(page.getByTestId("artifact-diagram-png")).toBeVisible();
  await expect(page.getByTestId("artifact-notes-md")).toBeVisible();
});

// The tour's 390 px read is a phone's: with touch on, as a phone has it, below 1280 px each tab
// keeps the 44 px floor, which holds only for a coarse pointer.
test.describe("with touch on, as on a phone", () => {
  test.use({ hasTouch: true });

  // SLOW(>=2s): a real upload the live feed counts into the tab, and the keyboard tour of eleven
  // tabs with each tab's box measured, at 390 px and back, then the comment margin hidden and shown
  // again.
  test("an uploaded document is linked from the Activity tab and counted on its own tab", async ({
    page,
  }, testInfo) => {
    await createProject({ key: "OPS", name: "Ops" });
    const issue = await createIssue({ project: "OPS", title: "Customer update" });
    await page.goto(`/issues/${issue.key}/conversation`);
    // Every issue has its own document, so the tab opens counting one.
    await expect(page.getByRole("tab", { exact: true, name: "Artifacts 1" })).toBeVisible();

    const name = "cu-update-2026-09-15.md";
    const upload = await createIssueArtifact(issue.key, {
      content: "# Draft\n\nHi team, here is this week's update.\n",
      name,
    });

    // The live event feed refreshes the issue and its tabs: no reload.
    await expect(page.getByRole("tab", { exact: true, name: "Artifacts 2" })).toBeVisible();
    const tablist = page.getByRole("tablist", { name: "Issue detail" });
    const tabs = tablist.getByRole("tab");
    await expect(tabs).toHaveCount(11);
    // Every tab lies whole inside the tablist, which never scrolls sideways: eleven tabs that do not
    // fit its width wrap onto a further line (dispatch://INFRA-5200, the layout rule's 4). A tab is
    // one line, at most 48 px tall: the tabs wrap between tabs, never inside one.
    const wholeInTablist = (tab: Locator) =>
      expect
        .poll(async () => {
          const [listBox, box, scrolls] = await Promise.all([
            tablist.boundingBox(),
            tab.boundingBox(),
            tablist.evaluate((node) => node.scrollWidth > node.clientWidth + 0.5),
          ]);
          const listLeft = listBox?.x ?? 0;
          const listRight = listLeft + (listBox?.width ?? 0);
          const left = box?.x ?? Number.NEGATIVE_INFINITY;
          const right = left + (box?.width ?? 0);
          return (
            !scrolls &&
            left >= listLeft - 0.5 &&
            right <= listRight + 0.5 &&
            (box?.height ?? Number.POSITIVE_INFINITY) <= 48
          );
        })
        .toBe(true);
    const viewport = page.viewportSize();
    await page.setViewportSize({ height: viewport?.height ?? 800, width: 390 });
    await expect(tabs).toHaveText([
      "Dashboard",
      "Spec",
      "Verification",
      "Plan",
      "Steps",
      "Conversation",
      "Children",
      "Artifacts 2",
      "Activity",
      "Decisions",
      "Collaborators",
    ]);
    // At 390 px the eleven tabs take more than one line.
    const tops = await tabs.evaluateAll((nodes) =>
      nodes.map((node) => Math.round(node.getBoundingClientRect().top))
    );
    expect(new Set(tops).size).toBeGreaterThan(1);
    const conversationTab = page.getByRole("tab", { exact: true, name: "Conversation" });
    await expect(conversationTab).toHaveAttribute("aria-selected", "true");
    await wholeInTablist(conversationTab);
    await page.getByRole("tab", { name: "Spec" }).focus();
    for (const label of [
      "Verification",
      "Plan",
      "Steps",
      "Conversation",
      "Children",
      "Artifacts 2",
      "Activity",
      "Decisions",
      "Collaborators",
    ] as const) {
      await page.keyboard.press("ArrowRight");
      const tab = page.getByRole("tab", { exact: true, name: label });
      await expect(tab).toBeFocused();
      await wholeInTablist(tab);
      expect((await tab.boundingBox())?.height ?? 0).toBeGreaterThanOrEqual(44);
    }
    await page.keyboard.press("Home");
    const dashboardTab = page.getByRole("tab", { exact: true, name: "Dashboard" });
    await expect(dashboardTab).toBeFocused();
    await wholeInTablist(dashboardTab);
    expect((await dashboardTab.boundingBox())?.height ?? 0).toBeGreaterThanOrEqual(44);
    await page.keyboard.press("End");
    await expect(page.getByRole("tab", { exact: true, name: "Collaborators" })).toBeFocused();
    await page.setViewportSize({ height: viewport?.height ?? 800, width: viewport?.width ?? 1280 });
    // The comment margin coming back narrows the tablist with no change of tab, and Activity, chosen
    // with the margin hidden, is still whole inside it.
    await page.getByRole("button", { name: "Hide margin" }).click();
    await expect(page.getByTestId("margin-rail")).toBeVisible();
    const activityTab = page.getByRole("tab", { name: "Activity" });
    await activityTab.click();
    await expect(activityTab).toHaveAttribute("aria-selected", "true");
    await page.getByRole("button", { name: "Show margin" }).click();
    // The count of eleven above settled the tabs, so one read lists them all.
    for (const tab of await tabs.all()) {
      await wholeInTablist(tab);
    }

    const rows = page.getByRole("list", { name: "Issue activity" }).getByRole("listitem");
    const added = rows.filter({ hasText: `added ${name}` });
    await expect(added).toHaveCount(1);
    await page.screenshot({ path: testInfo.outputPath("activity-added-artifact.png") });

    // A second upload under the same name is a new version; its line links that version. It
    // replaces the whole document, so it names the token of the version it replaces.
    await createIssueArtifact(issue.key, {
      content: "# Draft\n\nRevised.\n",
      name,
      precondition: await documentBase(upload.artifact.id),
    });
    const saved = rows.filter({ hasText: `saved ${name} v2` });
    await expect(saved).toHaveCount(1);
    await expect(page.getByRole("tab", { exact: true, name: "Artifacts 2" })).toBeVisible();
    await expect(saved.getByRole("link", { name })).toHaveAttribute(
      "href",
      `/issues/${issue.key}/artifacts/${upload.artifact.slug}?v=2`
    );

    // The upload is an Activity line and nothing else: the Conversation draws no row for it.
    await page.getByRole("tab", { name: "Conversation" }).click();
    await expect(
      page.getByRole("list", { name: "Conversation turns" }).getByText(`added ${name}`)
    ).toHaveCount(0);
    await page.getByRole("tab", { name: "Activity" }).click();

    await added.getByRole("link", { name }).click();
    await expect(page).toHaveURL(`/issues/${issue.key}/artifacts/${upload.artifact.slug}`);
    await expect(page.getByTestId("artifact-header")).toContainText(name);
  });
});

test("the Artifacts badge counts the rows the tab lists, and a row's details are not truncated @phone", async ({
  page,
}) => {
  await createProject({ key: "OPS", name: "Ops" });
  const issue = await createIssue({
    project: "OPS",
    spec: "# Spec\n\nThe issue's own document.\n",
    title: "Counted tab",
  });
  await createIssueArtifact(issue.key, { content: "# Audit\n\nOne more.\n", name: "audit.md" });

  await page.goto(`/issues/${issue.key}/artifacts`);
  const rows = page.locator("[data-testid^='artifact-']");
  await expect(rows).toHaveCount(2);
  await expect(page.getByRole("tab", { exact: true, name: "Artifacts 2" })).toBeVisible();

  // Every row shows its whole detail line: it wraps where it must rather than truncating on a
  // row with room beside it. The count of two above waited for both rows, so one read lists them.
  for (const row of await rows.all()) {
    const details = row.locator("p").first();
    await expect(details).toContainText("Updated");
    expect(await details.evaluate((element) => element.scrollWidth <= element.clientWidth)).toBe(
      true
    );
  }
});

// The repair replaces the unreadable document whatever the picked file is called: a second
// document beside the broken one would leave it unreadable.
test("an out-of-schema document names its repair and uploads replacement markdown", async ({
  page,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Repair an unreadable document" });
  const upload = await createIssueArtifact(issue.key, {
    content: "before\n",
    name: "repair.md",
  });
  const corrupted = await postAsPage(
    page,
    `/api/v1/artifacts/${upload.artifact.id}/_test/outside-schema`
  );
  expect(corrupted.status()).toBe(204);

  await page.goto(`/issues/${issue.key}/artifacts/${upload.artifact.slug}`);
  await expect(page.getByText("A person decides whether to replace the document")).toBeVisible();
  await page.getByLabel("Upload artifact").setInputFiles({
    buffer: Buffer.from("repaired\n"),
    mimeType: "text/markdown",
    name: "repair (1).md",
  });
  await confirmUpload(page);
  await expect(documentEditor(page)).toContainText("repaired");
  expect((await getArtifactText(upload.artifact.id)).markdown).toBe("repaired\n");
});

// The reader leaves the document and opens it again without a page load, so the page still holds
// the text it read on the first visit. The second admission reads the text afresh and shows the
// repair; connecting on the cached text would open a socket into a tree outside the schema. The
// count is this document's sockets alone: the issue's own spec holds a socket of its own.
test("an out-of-schema document does not reconnect from cached text", async ({ page }) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Do not reconnect from stale text" });
  const upload = await createIssueArtifact(issue.key, {
    content: "before\n",
    name: "cached-repair.md",
  });
  const sockets = countDocumentSockets(page, upload.artifact.id);
  const row = page.getByTestId(`artifact-${upload.artifact.slug}`);
  const openDocument = () => row.getByRole("link", { name: "cached-repair.md" }).click();

  await page.goto(`/issues/${issue.key}`);
  await openArtifacts(page, false);
  // A page load would drop this marker, and the page's cached reads with it.
  await page.evaluate(() => Object.assign(window, { __e2eNavMarker: true }));
  await openDocument();
  await expect(documentEditor(page)).toContainText("before");
  await expect.poll(sockets).toBe(1);

  await page.goBack();
  await expect(row).toBeVisible();
  const corrupted = await postAsPage(
    page,
    `/api/v1/artifacts/${upload.artifact.id}/_test/outside-schema`
  );
  expect(corrupted.status()).toBe(204);
  await openDocument();

  await expect(page.getByText("A person decides whether to replace the document")).toBeVisible();
  await expect(documentEditor(page)).toBeHidden();
  expect(await page.evaluate(() => "__e2eNavMarker" in window)).toBe(true);
  expect(sockets()).toBe(1);
});

// A mounted editor's provider reconnects on its own after a dropped socket. Another client makes
// the stored tree invalid while that socket is down; the server refuses the reconnect before any
// sync, so the browser never holds the tree it would normalize and write back, and the page turns
// the refusal into the repair message instead of reconnecting again.
test("a mounted editor does not reconnect into a document made unreadable while its socket was down", async ({
  page,
}) => {
  const sockets = countDocumentSockets(page);
  const transport = await documentTransport(page);
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    title: "No reconnect into an unreadable room",
  });
  const upload = await createIssueArtifact(issue.key, {
    content: "before\n",
    name: "reconnect-repair.md",
  });

  // The reconnect below waits a draw from [0, RECONNECT_SPREAD_MS) set at the previous open
  // (`packages/proof-editor/src/transport.ts`, `createDocumentConnection`), which the page's own
  // clock spends.
  await page.clock.install();
  await page.goto(`/issues/${issue.key}/artifacts/${upload.artifact.slug}`);
  await expect(documentEditor(page)).toContainText("before");
  await expect.poll(sockets).toBe(1);

  // The reconnect the drop starts is held, so it reaches the server only after the tree is made
  // invalid. A held socket opens no network connection, so it is counted once it is released.
  transport.hold();
  await transport.sever();
  const corrupted = await postAsPage(
    page,
    `/api/v1/artifacts/${upload.artifact.id}/_test/outside-schema`
  );
  expect(corrupted.status()).toBe(204);
  await transport.release();
  // Exactly the spread: a longer jump would arm the refusal's next re-admission and open a third
  // socket, which is the count this row reads.
  await page.clock.fastForward(RECONNECT_SPREAD_MS);

  await expect(page.getByText("A person decides whether to replace the document")).toBeVisible();
  await expect(documentEditor(page)).toBeHidden();
  const text = await page.request.get(`/api/v1/artifacts/${upload.artifact.id}/text`);
  expect(text.status()).toBe(409);
  await expect(text.text()).resolves.toContain(`"code":"DOC_SCHEMA"`);
  expect(sockets()).toBe(2);
});

// A refetch of the document's text that fails says nothing about the editor already connected:
// an edit typed while its socket was down lives only in the editor, so an outage that answers the
// refetch 503 leaves the editor, and the edit reaches the server once the socket is back.
test("an edit typed while the socket was down survives a text refetch the server answers 503", async ({
  page,
}) => {
  const transport = await documentTransport(page);
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Keep an offline edit" });
  const upload = await createIssueArtifact(issue.key, {
    content: "before\n",
    name: "offline-edit.md",
  });

  // Two page timers below are the page's, not the server's: the read's two retries
  // (`QUERY_RETRY_DELAY_MS`) and the reconnect draw from [0, RECONNECT_SPREAD_MS).
  await page.clock.install();
  await page.goto(`/issues/${issue.key}/artifacts/${upload.artifact.slug}`);
  await expect(documentEditor(page)).toContainText("before");

  transport.hold();
  await transport.sever();
  await typeAtEnd(page, "offline edit");
  let refused = 0;
  const textRoute = `**/api/v1/artifacts/${upload.artifact.id}/text`;
  await page.route(textRoute, async (route) => {
    refused += 1;
    await route.fulfill({
      body: JSON.stringify({
        code: "DOC_SERVICE_UNAVAILABLE",
        error: "document service is unavailable",
      }),
      contentType: "application/json",
      status: 503,
    });
  });
  // A comment anchored in the document names it, so its event refreshes the document's reads, its
  // text among them; the app retries a 5xx twice before it fails the read. A drop of the page's
  // live socket would not: Dispatch replays every event the page missed (`replay_complete`), so a
  // gap that replay covers refreshes nothing.
  await createComment(issue.key, {
    anchor: { artifact: upload.artifact.slug, quote: "before" },
    body: "On the text.",
  });
  // Each refusal arms the next retry, so the jump repeats until the read has been given up.
  await expect
    .poll(
      async () => {
        await page.clock.runFor(QUERY_RETRY_DELAY_MS + 50);
        return refused;
      },
      { intervals: [50, 50, 100, 200, 500] }
    )
    .toBeGreaterThanOrEqual(3);
  // The third answer fails the read; nothing on a page that keeps its editor marks that moment, so
  // the page is given a moment of real time to render the failure before what it shows is read.
  await sleep(250);
  await expect(documentEditor(page)).toBeVisible();
  await expect(documentEditor(page)).toContainText("offline edit");
  await expect(page.getByRole("button", { name: "Rebuild from the latest version" })).toHaveCount(
    0
  );
  await expect(page.getByText("This document could not load")).toHaveCount(0);

  await page.unroute(textRoute);
  await transport.release();
  await page.clock.fastForward(RECONNECT_SPREAD_MS);
  await expect
    .poll(async () => (await getArtifactText(upload.artifact.id)).markdown)
    .toBe("before\n\noffline edit\n");
  await expect(documentEditor(page)).toContainText("offline edit");
});

test("a live document refuses a rebuild", async ({ page }) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Refuse live rebuild" });
  const upload = await createIssueArtifact(issue.key, {
    content: "before\n",
    name: "live-rebuild.md",
  });

  await page.goto(`/issues/${issue.key}/artifacts/${upload.artifact.slug}`);
  await expect(documentEditor(page)).toContainText("before");
  const rebuilt = await postAsPage(page, `/api/v1/artifacts/${upload.artifact.id}/rebuild`, {});
  expect(rebuilt.status()).toBe(409);
  await expect(rebuilt.text()).resolves.toContain(`"code":"DOCUMENT_LIVE"`);
  await expect(documentEditor(page)).toContainText("before");
});

/** @stack real sends a BTW message and asserts the exchange; Clear is a write re-read after a
 *  reload; needs a session reply delivered live */
import { setTimeout as sleep } from "node:timers/promises";

import type { CreateBroadcastInput, Message } from "../web/src/api/types";
import {
  agentFilter,
  agentGroupToggle,
  agentRow,
  BROADCAST_REFUSED,
  broadcastSends,
  type FakeSession,
  getSentMessages,
  isBroadcastInput,
  openAgentFilter,
  openAgentFilters,
  pickAgentFilter,
  postedBroadcasts,
  QUEUED,
  refuseBroadcasts,
  setLiveSessions,
  setSessionLive,
  setSessionRecord,
  shownAgentRows,
  toggleAgentGroup,
} from "./agents";
import {
  createAgentMessage,
  createAsk,
  createComment,
  createIssue,
  createMessage,
  createProject,
  disconnectLiveSockets,
  getAgentStates,
  listAgentMessages,
  putAgentState,
  queuedEnvelopesOf,
  replyToMessageDelivery,
} from "./api";
import { recordClipboard } from "./clipboard";
import { holdFirstRequest } from "./editor";
import { listTrigger, pickFromList } from "./filters";
import { inboxList } from "./inbox-pane";
import { distinctKeys, type KeyedWrite, keyedWrite } from "./keyed-writes";
import { setCreatedAt } from "./seed";
import { sessionIds } from "./session-ids";
import { closeControlPanel } from "./table-controls";
import { type Browser, expect, type Locator, type Page, test } from "./test";
import { assertPageFits } from "./unclipped";
import { asUser } from "./users";

/** The margin an absence - a request the page must not make, a navigation it must not take - is
 *  read after. Each is the work of the click's own task, so a margin in Node, which the page's
 *  own clock cannot skip, covers one deferred a task or two past it. */
const ABSENCE_MARGIN_MS = 150;

const planner: FakeSession = {
  capabilities: ["aside", "btw"],
  dir: "/workspaces/planner",
  last_seen: Date.now() - 30_000,
  machine_id: "planner-host",
  roles: ["planner"],
  session_id: sessionIds.planner,
  title: "Planner",
};
const reviewer: FakeSession = {
  capabilities: ["aside"],
  dir: "/workspaces/reviewer",
  last_seen: Date.now() - 5 * 60_000,
  machine_id: "reviewer-host",
  roles: ["reviewer"],
  session_id: sessionIds.reviewer,
  title: "Reviewer",
};
const silent: FakeSession = {
  capabilities: ["aside", "btw"],
  dir: "/workspaces/silent",
  last_seen: Date.now() - 10_000,
  machine_id: "silent-host",
  roles: [],
  session_id: sessionIds.silent,
  title: "Silent",
};
const archivist: FakeSession = {
  capabilities: ["aside", "btw"],
  dir: "/workspaces/archivist",
  last_seen: Date.now() - 45 * 60_000,
  machine_id: "archivist-host",
  roles: [],
  session_id: sessionIds.archivist,
  title: "Archivist",
};

// SLOW(>=2s): one page tour over four sessions - order, groups, pills, pin, clipboard and an
// issue-less BTW conversation. Every second is a step the row asserts, and the seed's order is
// what "who needs you first" is read against, so its writes keep theirs.
// @pr: The Agents page's own tour - order, groups, pills, a pin and a BTW conversation - so the page is never silent on a pull request.
test("Agents puts who needs you first, groups the rest by what each is doing, shows one whose-turn pill per side, pins a card, copies identifiers, and holds an issue-less BTW conversation @pr", async ({
  browser,
}, testInfo) => {
  await setLiveSessions([planner, reviewer, silent, archivist]);
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Agent page activity" });
  const asPlanner = {
    actor: { id: planner.session_id, kind: "session" as const },
    as: "agent" as const,
  };
  await createAsk(issue.key, { question: "First" }, asPlanner);
  // Alice has replied to the second ask, so its next move is the Planner's.
  const answered = await createAsk(issue.key, { question: "Second" }, asPlanner);
  await createComment(issue.key, { ask_id: answered.id, body: "Which release?" });
  // The same two turns on an issue Bob holds: the card's first number is Alice's own work, so
  // neither of these is in it, while the second counts what waits on the Planner whoever holds
  // the issue.
  const theirs = await createIssue(
    { project: "CORE", title: "Bob's agent work" },
    { login: "bob" }
  );
  await createAsk(theirs.key, { question: "Third" }, asPlanner);
  const theirsAnswered = await createAsk(theirs.key, { question: "Fourth" }, asPlanner);
  await createComment(
    theirs.key,
    { ask_id: theirsAnswered.id, body: "Bob replied." },
    { login: "bob" }
  );
  // The Reviewer's only Dispatch activity is newer than anything the Planner did: recency alone
  // would list it first.
  await createComment(
    issue.key,
    { body: "Reviewing the diff." },
    { actor: { id: reviewer.session_id, kind: "session" }, as: "agent" }
  );

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const copied = await recordClipboard(page);
    await page.goto("/agents");
    const width = "1280";

    const agents = page.getByRole("region", { name: "Agents" });
    await expect(page.getByRole("link", { name: "Agents", exact: true })).toBeVisible();
    // Each card is its row by session, drawn or not, so every assertion below says which.
    const plannerCard = agentRow(page, planner.session_id);
    const reviewerCard = agentRow(page, reviewer.session_id);
    await expect(plannerCard).toBeVisible();
    await expect(reviewerCard).toBeVisible();

    // Who needs you comes first, whatever Dispatch heard most recently, and the other three
    // groups follow in the order a person reads them: the Reviewer spoke a moment ago, the
    // Silent session is one Dispatch has never heard from, and the Archivist was last seen
    // forty-five minutes ago.
    const silentCard = agentRow(page, silent.session_id);
    const archivistCard = agentRow(page, archivist.session_id);
    const idleToggle = agentGroupToggle(page, "idle");
    const quietToggle = agentGroupToggle(page, "quiet");
    await expect(agentGroupToggle(page, "needs-you")).toHaveAccessibleName("Needs you (1)");
    await expect(agentGroupToggle(page, "active")).toHaveAccessibleName("Active (1)");
    await expect(idleToggle).toHaveAccessibleName("Idle (1)");
    await expect(quietToggle).toHaveAccessibleName("Quiet (1)");
    // Every group is open when the page loads (R7): all four rows are drawn, in group order.
    const shownTitles = shownAgentRows(page).locator("h2");
    await expect(shownTitles).toHaveText(["Planner", "Reviewer", "Silent", "Archivist"]);
    // Each heading owns its own row: a group's heading starts below the row above it.
    await expect(idleToggle).toBeVisible();
    await expect(quietToggle).toBeVisible();
    // The waits above drew both headings, and a drawn element has a box, so each has one.
    const idleBox = await idleToggle.boundingBox();
    // The Quiet heading was waited for above too, so its box is there as the Idle one's is.
    const quietBox = await quietToggle.boundingBox();
    if (idleBox === null || quietBox === null) throw new Error("group headings not laid out");
    expect(quietBox.y).toBeGreaterThanOrEqual(idleBox.y + idleBox.height);
    await page.screenshot({
      fullPage: true,
      path: testInfo.outputPath(`agents-groups-${width}.png`),
    });

    // The windowed list draws no row of a closed group the reader has not opened: those rows
    // are in no part of the page, which is what `toHaveCount(0)` says and `toBeHidden` would
    // not.
    await toggleAgentGroup(page, "idle");
    await expect(shownTitles).toHaveText(["Planner", "Reviewer", "Archivist"]);
    await expect(silentCard).toHaveCount(0);
    await toggleAgentGroup(page, "idle");
    await expect(shownTitles).toHaveText(["Planner", "Reviewer", "Silent", "Archivist"]);
    await expect(silentCard.getByText("No Dispatch activity", { exact: true })).toBeVisible();
    // The row's state is the shared running state: the session is listed, so it is running.
    await expect(silentCard.getByRole("img", { exact: true, name: "Running" })).toBeVisible();

    // Still listed, so still running: the group says it has been quiet, and the mark's `title`
    // says for how long.
    const archivistState = archivistCard.getByRole("img", { exact: true, name: "Running" });
    await expect(archivistState).toBeVisible();
    await expect(archivistState).toHaveAttribute("title", /^Running · seen \d+ minutes ago$/);
    await archivistCard.getByRole("button", { exact: true, name: "Archivist" }).click();
    await expect(archivistCard.getByRole("textbox", { name: "Comment" })).toBeVisible();
    // A row the reader opened and a closed group now hides stays mounted, hidden, with
    // everything it holds.
    await toggleAgentGroup(page, "quiet");
    await expect(archivistCard).toHaveCount(1);
    await expect(archivistCard).toBeHidden();
    await expect(plannerCard.getByRole("img", { exact: true, name: "Running" })).toBeVisible();
    // The row's live link, beside its toggle, opens the session's live conversation.
    await expect(
      plannerCard.getByRole("link", { name: "Open live conversation with Planner" })
    ).toHaveAttribute("href", `/agents/${planner.session_id}/live`);

    // Collapsed by default: no conversation or composer on screen until a card's title is
    // expanded. The Archivist's, opened above and folded away with its row, is kept - with any
    // draft in it - hidden; no card that was never opened has one at all.
    const composers = agents.getByRole("textbox", { includeHidden: true, name: "Comment" });
    await expect(composers).toHaveCount(1);
    const archivistComposer = archivistCard.getByRole("textbox", {
      includeHidden: true,
      name: "Comment",
    });
    await expect(archivistComposer).toHaveCount(1);
    await expect(archivistComposer).toBeHidden();
    await page.screenshot({
      fullPage: true,
      path: testInfo.outputPath(`agents-collapsed-${width}.png`),
    });
    const reviewerToggle = reviewerCard.getByRole("button", { exact: true, name: "Reviewer" });
    await expect(reviewerToggle).toHaveAttribute("aria-expanded", "false");
    await reviewerToggle.click();
    await expect(reviewerToggle).toHaveAttribute("aria-expanded", "true");
    await expect(reviewerCard.getByRole("form", { name: "Comment composer" })).toBeVisible();
    await expect(
      plannerCard.getByRole("textbox", { includeHidden: true, name: "Comment" })
    ).toHaveCount(0);
    await reviewerToggle.click();
    // A card opened once keeps its composer - and its draft - when it collapses, hidden.
    const reviewerComposer = reviewerCard.getByRole("textbox", {
      includeHidden: true,
      name: "Comment",
    });
    await expect(reviewerComposer).toHaveCount(1);
    await expect(reviewerComposer).toBeHidden();

    // The identifiers copy from the collapsed row.
    await plannerCard
      .getByRole("button", { name: `Copy session ID ${planner.session_id}` })
      .click();
    await expect(plannerCard.getByText("Copied", { exact: true })).toBeVisible();
    await plannerCard.getByRole("button", { name: "Copy session title Planner" }).click();
    await expect.poll(copied).toEqual([planner.session_id, "Planner"]);

    // One pill per side of the turn, each counted in its own right: what waits on the reader
    // themselves - a question whose next move is a person's, on an issue assigned to them - and
    // what waits on the session, on anybody's issue. A card with no open asks shows neither.
    const needsYou = plannerCard.getByRole("link", { name: "Needs you 1" });
    await expect(needsYou).toHaveAttribute("href", `/?agent=${planner.session_id}`);
    const waitingOnAgent = plannerCard.getByRole("link", { name: "Waiting on agent 2" });
    // The Inbox opens on the reader's own work, and these two questions are on two people's
    // issues, so the link clears the filter: nothing it counted is left out of the list it
    // opens (the rows are counted below, where it is followed).
    await expect(waitingOnAgent).toHaveAttribute(
      "href",
      `/?agent=${planner.session_id}&assignee=everyone`
    );
    await expect(plannerCard.getByText(/^Open asks/)).toHaveCount(0);
    // Every card carries the Open action; what this card must not carry is a whose-turn pill.
    await expect(
      reviewerCard.getByRole("link", { name: /Needs you|Waiting on agent/ })
    ).toHaveCount(0);
    await expect(reviewerCard.getByText(/^(Needs you|Waiting on agent|Open asks)/)).toHaveCount(0);

    await reviewerCard.getByRole("button", { name: "Pin Reviewer" }).click();
    await expect(reviewerCard.getByRole("button", { name: "Unpin Reviewer" })).toHaveAttribute(
      "aria-pressed",
      "true"
    );
    // A pin no longer lifts a row out of its group (D3): the Reviewer stays under Active,
    // below the Planner that needs the reader, with the Silent row under it. The Archivist's
    // group is still closed, so its row is not drawn.
    await expect(shownTitles).toHaveText(["Planner", "Reviewer", "Silent"]);

    const plannerToggle = plannerCard.getByRole("button", { exact: true, name: "Planner" });
    await plannerToggle.click();
    await expect(plannerCard.getByRole("form", { name: "Comment composer" })).toBeVisible();
    // Until a message is typed the hint's line says why Send waits; then it says how to send.
    await expect(plannerCard).toContainText("Type a message first.");
    const body = "Please inspect the current implementation.";
    const sentBody = `${body}\n`;
    const sent = page.waitForResponse(
      (response) =>
        response.request().method() === "POST" &&
        response.url().endsWith(`/api/v1/agents/${planner.session_id}/messages`) &&
        response.status() === 201
    );
    const composer = plannerCard.getByRole("textbox", { name: "Comment" });
    await composer.fill(`/btw ${body}`);
    await expect(plannerCard).toContainText("Ctrl/Cmd+Enter to send · Enter for a new line");
    await composer.press("Enter");
    await expect(composer).toHaveValue(`/btw ${sentBody}`);
    await composer.press("Control+Enter");
    const request = await sent;
    expect(keyedWrite(request.request())).toEqual({
      input: { body: sentBody, delivery: "btw" },
      key: expect.any(String),
    });
    const message = (await request.json()) as { id: string };
    expect(await getSentMessages()).toMatchObject([{ target_session: planner.session_id }]);

    await replyToMessageDelivery(
      message.id,
      { attempt: 1, body: "The implementation is ready." },
      { id: planner.session_id, kind: "session" }
    );
    const conversation = plannerCard.getByRole("list", { name: "Conversation with Planner" });
    await expect(conversation).toContainText(body);
    await expect(conversation).toContainText("The implementation is ready.");

    await page.screenshot({
      fullPage: true,
      path: testInfo.outputPath(`agents-expanded-${width}.png`),
    });

    // Needs you opens both turns for this session, but its badge counts only the reader's
    // turn. At reading-column widths the Inbox can add `item` to the URL without changing
    // the narrowing. Scope the text checks to the list because the pane repeats the selected row.
    const selected = "(?:item=[^&]+&)?";
    const list = inboxList(page);
    await needsYou.click();
    await expect(page).toHaveURL(
      new RegExp(`\\?agent=${planner.session_id}(?:&item=[^&]+)?$`, "u")
    );
    await expect(page.locator("[data-inbox-row]")).toHaveCount(2);
    await expect(list.getByText("First", { exact: true })).toBeVisible();
    await expect(list.getByText("Second", { exact: true })).toBeVisible();
    await expect(page.getByRole("group", { name: "Inbox section" })).toHaveCount(0);
    await page.goBack();
    await expect(plannerCard.getByRole("link", { name: "Needs you 1" })).toBeVisible();

    // Waiting on agent opens this session's questions with the filter cleared, where the two it
    // counted are both listed - Bob's included - under the band it named.
    await waitingOnAgent.click();
    await expect(page).toHaveURL(
      new RegExp(`\\?agent=${planner.session_id}&${selected}assignee=everyone$`, "u")
    );
    const inbox = page.locator("main");
    const chip = inbox.getByRole("button", { name: "Remove Asks from Planner filter" });
    await expect(chip).toHaveText("Asks from Planner×");
    await expect(inbox.locator('[data-inbox-section="agent"]')).toHaveCount(2);
    await expect(list.getByText("Second", { exact: true })).toBeVisible();
    await expect(list.getByText("Fourth", { exact: true })).toBeVisible();
    await expect(list.getByText("First", { exact: true })).toBeVisible();
    await page.screenshot({
      fullPage: true,
      path: testInfo.outputPath(`inbox-agent-filter-${width}.png`),
    });
    // Clearing the agent keeps the filter the pill arrived with, and the row it was reading.
    await chip.click();
    await expect(page).toHaveURL(new RegExp(`/\\?${selected}assignee=everyone$`, "u"));
    await expect(
      inbox.getByRole("button", { name: "Remove Asks from Planner filter" })
    ).toHaveCount(0);
  } finally {
    await alice.close();
  }
});

// INFRA-3740: a person's message to an agent that neither the listener's registry nor its
// known-session store holds any more - its session ended after the page listed it - is queued
// rather than failed. Dispatch makes no send, since its registry read answers `no live session`,
// and publishes on the session's own agent subject the envelope the listener's send would have
// stored, so the listener waits once, reports the agent wake, and the session reads it when it
// runs again. The card reads the one queued sentence a person reads for every stopped session. The
// harness runs Dispatch with NATS disabled, so the row reads what the server published from its
// test hook rather than from a stream.
// SLOW(>=2s): the Agents page's load and an opened card, then a send Dispatch answers only after
// it has read the ended session again within the harness's half-second take-over window.
test("a message to an agent no store knows any more is queued for it, and its card says so", async ({
  browser,
}) => {
  // This Planner takes Send, so a plain message to it goes as Send; the one above takes only
  // Aside and BTW, and a plain message to it would go as Aside.
  await setLiveSessions([{ ...planner, capabilities: ["aside", "btw", "steer"] }]);
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.goto("/agents");
    const card = agentRow(page, planner.session_id);
    await card.getByRole("button", { exact: true, name: "Planner" }).click();
    const composer = card.getByRole("textbox", { name: "Comment" });
    await expect(composer).toBeVisible();
    // The session ends after the page listed it, with no record left in the registry or the
    // known-session store, so the page still offers it Send and the registry read Dispatch makes
    // before it sends answers 404 `no live session`.
    await setSessionRecord(planner.session_id, "absent");

    const body = "Pick up the release notes when you are back.";
    const sent = page.waitForResponse(
      (response) =>
        response.request().method() === "POST" &&
        response.url().endsWith(`/api/v1/agents/${planner.session_id}/messages`)
    );
    await composer.fill(body);
    await composer.press("Control+Enter");
    const response = await sent;
    expect(response.status()).toBe(201);
    expect(keyedWrite(response.request())).toEqual({
      input: { body, delivery: "steer" },
      key: expect.any(String),
    });
    const message = (await response.json()) as {
      deliveries: { delivery: string; state: string }[];
      id: string;
    };
    expect(message.deliveries).toEqual([
      expect.objectContaining({ delivery: "steer", state: "queued" }),
    ]);

    const conversation = card.getByRole("list", { name: "Conversation with Planner" });
    await expect(conversation).toContainText(body);
    await expect(conversation.getByText(QUEUED("Planner"), { exact: true })).toBeVisible();
    await expect(conversation).not.toContainText("Failed");
    expect(
      (await getSentMessages()).filter((send) => send.target_session === planner.session_id)
    ).toEqual([]);

    // What Dispatch published is the envelope the listener's send would have stored: on the
    // session's own subject, under the send's dedupe key, carrying the delivery frame.
    const queued = await queuedEnvelopesOf(message.id);
    expect(queued).toEqual([
      expect.objectContaining({
        dedupe_key: `agent.${planner.session_id}.${message.id}:steer`,
        source: "dispatch",
        subject: `notifications.agent.${planner.session_id}`,
      }),
    ]);
    expect(JSON.parse(queued[0]?.payload ?? "null")).toMatchObject({
      delivery: { mode: "steer" },
      event: { payload: { id: message.id }, type: "message.created" },
    });
  } finally {
    await alice.close();
  }
});

test("Agents shows the newest exchange, folds the older ones, and lets the viewer clear the conversation", async ({
  browser,
}, testInfo) => {
  await setLiveSessions([planner]);
  const plannerActor = { id: planner.session_id, kind: "session" as const };
  const first = await createAgentMessage(planner.session_id, {
    body: "First question",
    delivery: "btw",
  });
  const firstAnswer = (await replyToMessageDelivery(
    first.id,
    { attempt: 1, body: "First answer" },
    plannerActor
  )) as Message;
  await createAgentMessage(planner.session_id, { body: "Second question", delivery: "btw" });
  // Alice has read the first answer (on another device, say): an exchange holding an unread
  // reply opens unfolded, so the fold is shown over one already read.
  await putAgentState(planner.session_id, { read_through: firstAnswer.created_at });

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.goto("/agents");
    const width = "1280";
    const plannerCard = agentRow(page, planner.session_id);
    const conversation = plannerCard.getByRole("list", { name: "Conversation with Planner" });
    const expand = async () => {
      await plannerCard.getByRole("button", { exact: true, name: "Planner" }).click();
    };
    await expand();

    // Only the newest exchange is open; the rest sit behind one fold.
    await expect(conversation).toContainText("Second question");
    await expect(conversation).not.toContainText("First question");
    const older = plannerCard.getByRole("button", { name: "Show 1 older" });
    await expect(older).toHaveAttribute("aria-expanded", "false");
    await page.screenshot({
      fullPage: true,
      path: testInfo.outputPath(`agents-fold-${width}.png`),
    });
    await older.click();
    await expect(older).toHaveAttribute("aria-expanded", "true");
    await expect(conversation).toContainText("First question");
    await expect(conversation).toContainText("First answer");
    await older.click();
    await expect(conversation).not.toContainText("First question");

    // Clear hides everything so far for this viewer and keeps the cutoff on the server.
    const clearButton = plannerCard.getByRole("button", { name: "Clear conversation" });
    const saved = page.waitForResponse(
      (response) =>
        response.request().method() === "PUT" &&
        response.url().endsWith(`/api/v1/me/agents/${planner.session_id}/state`) &&
        response.ok()
    );
    await clearButton.click();
    const state = (await (await saved).json()) as { cleared_before: string };
    expect(Date.parse(state.cleared_before)).toBeLessThanOrEqual(Date.now());
    await expect(conversation).toHaveCount(0);
    await expect(clearButton).toHaveCount(0);
    await expect(plannerCard.getByText(/^Cleared/)).toContainText("just now");
    await page.screenshot({
      fullPage: true,
      path: testInfo.outputPath(`agents-cleared-${width}.png`),
    });

    // Looking back is a local toggle; the history is intact and folded as before.
    const showAnyway = plannerCard.getByRole("button", { name: "Show anyway" });
    await showAnyway.click();
    await expect(conversation).toContainText("Second question");
    await expect(plannerCard.getByRole("button", { name: "Show 1 older" })).toBeVisible();
    await plannerCard.getByRole("button", { name: "Hide again" }).click();
    await expect(conversation).toHaveCount(0);

    // A message after the Clear is news and renders normally; the cleared ones stay hidden.
    const composer = plannerCard.getByRole("textbox", { name: "Comment" });
    await composer.fill("Third question");
    await composer.press("Control+Enter");
    await expect(conversation).toContainText("Third question");
    await expect(conversation).not.toContainText("Second question");
    await expect(plannerCard.getByRole("button", { name: /older$/ })).toHaveCount(0);
    await expect(showAnyway).toBeVisible();
    await expect(clearButton).toBeVisible();

    // The cutoff follows the viewer: a fresh load (another device) sees the same view.
    await page.reload();
    await expand();
    await expect(conversation).toContainText("Third question");
    await expect(conversation).not.toContainText("Second question");
    await expect(showAnyway).toBeVisible();
    await page.screenshot({
      fullPage: true,
      path: testInfo.outputPath(`agents-after-clear-${width}.png`),
    });
  } finally {
    await alice.close();
  }
});

test("a session's untargeted reply lands in the open conversation", async ({ browser }) => {
  await setLiveSessions([planner]);
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Untargeted reply" });
  // Dispatch activity of its own, so the card sits under `Active` at the top of the list.
  await createComment(
    issue.key,
    { body: "Looking at it." },
    { actor: { id: planner.session_id, kind: "session" }, as: "agent" }
  );
  const root = await createMessage(issue.key, {
    body: "Can this ship?",
    delivery: "btw",
    target: `session:${planner.session_id}`,
  });

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.goto("/agents");
    const plannerCard = agentRow(page, planner.session_id);
    await plannerCard.getByRole("button", { exact: true, name: "Planner" }).click();
    const conversation = plannerCard.getByRole("list", { name: "Conversation with Planner" });
    await expect(conversation).toContainText("Can this ship?");

    // The session answers on the issue with `in_reply_to` and no target: the target would be
    // itself, so the event names no session of its own and only the thread root does.
    await createMessage(
      issue.key,
      { body: "Once the build is green.", in_reply_to: root.id },
      { actor: { id: planner.session_id, kind: "session" }, as: "agent" }
    );
    await expect(conversation).toContainText("Once the build is green.");
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): a seed, one page load and the live delivery the row observes; the disconnect hook
// already stands in for every wait a reconnect would otherwise cost.
test("a reconnect picks up a Clear made from another device", async ({ browser }) => {
  await setLiveSessions([planner]);
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Cleared elsewhere" });
  await createComment(
    issue.key,
    { body: "Looking at it." },
    { actor: { id: planner.session_id, kind: "session" }, as: "agent" }
  );
  await createMessage(issue.key, {
    body: "Can this ship?",
    delivery: "btw",
    target: `session:${planner.session_id}`,
  });

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.goto("/agents");
    const plannerCard = agentRow(page, planner.session_id);
    await plannerCard.getByRole("button", { exact: true, name: "Planner" }).click();
    const conversation = plannerCard.getByRole("list", { name: "Conversation with Planner" });
    await expect(conversation).toContainText("Can this ship?");

    // Another of alice's devices clears the conversation. The Clear appends her
    // `user_agent_state.updated`, which refreshes her per-agent state in this tab
    // (`api/event-refresh.ts`), whether the feed carries it live or replays it after the socket
    // drops: a resume Dispatch replays in full refreshes nothing else.
    await putAgentState(planner.session_id, { cleared_before: new Date().toISOString() });
    await disconnectLiveSockets();
    await expect(plannerCard.getByRole("button", { name: "Show anyway" })).toBeVisible();
    await expect(conversation).toHaveCount(0);
  } finally {
    await alice.close();
  }
});

// The server's times carry microseconds. Opening a row marks read through the newest reply, so of
// two replies written in one millisecond it names the newer, or that one would stay unread.
test("opening a row marks read the newer of two replies written in one millisecond", async ({
  browser,
}) => {
  await setLiveSessions([planner]);
  const plannerActor = { id: planner.session_id, kind: "session" as const };
  const askA = await createAgentMessage(planner.session_id, {
    body: "Question A",
    delivery: "aside",
  });
  const answerA = (await replyToMessageDelivery(
    askA.id,
    { attempt: 1, body: "Answer A" },
    plannerActor
  )) as Message;
  const askB = await createAgentMessage(planner.session_id, {
    body: "Question B",
    delivery: "aside",
  });
  const answerB = (await replyToMessageDelivery(
    askB.id,
    { attempt: 1, body: "Answer B" },
    plannerActor
  )) as Message;
  // Alice's follow-up moves exchange A above B in the server's order, so the page meets the older
  // reply first: a comparison to the millisecond would keep it.
  const followUp = await createAgentMessage(planner.session_id, {
    body: "Follow-up on A",
    delivery: "aside",
    in_reply_to: answerA.id,
  });
  const second = Math.floor((Date.now() - 120_000) / 1000) * 1000;
  const at = (offsetSeconds: number, fraction = "") =>
    `${new Date(second + offsetSeconds * 1000).toISOString().slice(0, 19)}${fraction}Z`;
  const replyA = at(0, ".123456");
  const replyB = at(0, ".1235");
  await setCreatedAt("messages", askA.id, at(-60));
  await setCreatedAt("messages", askB.id, at(-30));
  await setCreatedAt("messages", answerA.id, replyA);
  await setCreatedAt("messages", answerB.id, replyB);
  await setCreatedAt("messages", followUp.id, at(30));
  // The fixture holds only if the server lists A first, with both replies unread.
  expect(
    (await listAgentMessages(planner.session_id)).map((read) => [
      read.message.body,
      (read.replies ?? [])
        .filter((reply) => reply.author.id === planner.session_id)
        .map((reply) => reply.created_at),
      read.unread,
    ])
  ).toEqual([
    ["Question A", [replyA], true],
    ["Question B", [replyB], true],
  ]);
  expect((await getAgentStates())[planner.session_id]?.unread_replies).toBe(2);

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.goto("/agents");
    await expect(page.getByText("New replies 2").first()).toBeVisible();
    const plannerCard = page
      .locator("article")
      .filter({ has: page.getByRole("heading", { level: 2, name: "Planner" }) });
    const marked = page.waitForRequest(
      (request) =>
        request.method() === "PUT" &&
        request.url().endsWith(`/api/v1/me/agents/${planner.session_id}/state`)
    );
    await plannerCard.getByRole("button", { name: "New replies 2 from Planner" }).click();
    expect((await marked).postDataJSON()).toEqual({ read_through: replyB });
    await expect(
      plannerCard.getByRole("list", { name: "Conversation with Planner" })
    ).toContainText("Answer B");
    await expect(page.getByText(/^New repl/)).toHaveCount(0);
    await expect
      .poll(async () => (await getAgentStates())[planner.session_id]?.unread_replies)
      .toBe(0);
  } finally {
    await alice.close();
  }
});

// INFRA-5200: the compact top bar's counts are one group - Peek, the Inbox and the new replies -
// that moves under the title whole when it does not fit beside it, never one count alone; the
// replies count is still the link that opens the Agents page. Two replies make the count.
test("on a phone the top bar keeps its counts on one line, and New replies opens the Agents page @phone @phone-only", async ({
  browser,
}) => {
  await setLiveSessions([planner]);
  const plannerActor = { id: planner.session_id, kind: "session" as const };
  for (const body of ["Question A", "Question B"]) {
    const ask = await createAgentMessage(planner.session_id, { body, delivery: "aside" });
    await replyToMessageDelivery(ask.id, { attempt: 1, body: `Answer to ${body}` }, plannerActor);
  }
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.goto("/settings");
    const bar = page.locator("header").first();
    const replies = bar.getByRole("link", { exact: true, name: "New replies 2" });
    await expect(replies).toBeVisible();
    const counts = [
      bar.getByRole("button", { name: "Peek at the inbox without leaving this page" }),
      bar.getByRole("link", { name: /^Inbox/ }),
      replies,
    ];
    const tops: number[] = [];
    for (const count of counts) {
      // The wait above drew the bar, and each count is drawn with it.
      const box = await count.boundingBox();
      if (box === null) throw new Error("a count of the top bar has no box");
      tops.push(Math.round(box.y));
    }
    expect(new Set(tops).size, `the counts' tops: ${tops.join(", ")}`).toBe(1);
    await assertPageFits(page);

    await replies.click();
    await expect(page).toHaveURL(/\/agents$/);
    await expect(page.getByRole("heading", { level: 1, name: "Agents" })).toBeVisible();
  } finally {
    await alice.close();
  }
});

// The Layout rule (`web/src/AGENTS.md`), point 2: a role with no break in it shortens to an
// ellipsis inside its own pill, with the whole role as its title, so it never runs past its row
// at 360 px.
test("a role with no break in it ends in an ellipsis inside its pill and stays inside its row at 360 px", async ({
  browser,
}) => {
  const role = `legion-${"infrastructure".repeat(6)}`;
  await setLiveSessions([{ ...planner, roles: [role] }]);
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ width: 360, height: 800 });
    await page.goto("/agents");
    const row = page.locator(`[data-agent-row="${planner.session_id}"]`);
    const words = row.getByText(role, { exact: true });
    await expect(words).toBeVisible();
    const read = await words.evaluate((element) => {
      const box = element.getBoundingClientRect();
      const card = element.closest("[data-agent-row]")?.getBoundingClientRect();
      return {
        cut: element.scrollWidth > element.clientWidth,
        inside: card !== undefined && box.right <= card.right + 0.5,
        sideways: document.documentElement.scrollWidth > document.documentElement.clientWidth,
      };
    });
    expect(read).toEqual({ cut: true, inside: true, sideways: false });
    await expect(words).toHaveAttribute("title", role);
  } finally {
    await alice.close();
  }
});

test("the header checkbox selects and clears only the rows the filters match, by pointer and by Space", async ({
  browser,
}) => {
  // No `last_seen`: the fixture answers every read with the current time, so none of them ages
  // into Quiet.
  const session = (id: string, title: string, role: string): FakeSession => ({
    capabilities: ["aside", "btw"],
    dir: `/workspaces/${id}`,
    machine_id: "build-host",
    roles: [role],
    session_id: `${id}-session`,
    title,
  });
  await setLiveSessions([
    session("planner-a", "Planner A", "planner"),
    session("planner-b", "Planner B", "planner"),
    session("reviewer", "Reviewer", "reviewer"),
    session("tester", "Tester", "tester"),
  ]);

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const header = agents.getByRole("checkbox", { name: "Select all matching agents" });
    const row = (title: string) =>
      agents.getByRole("checkbox", { name: `Select ${title} for broadcast` });
    const composer = page.getByRole("region", { name: "Broadcast" });
    const chips = composer.getByRole("list", { name: "Selected agents" }).getByRole("button");
    // The count is the header checkbox's own description, so these reads are exact and cannot
    // match the composer's `Broadcast to X of Y selected` heading.
    const count = (text: string) => expect(header).toHaveAccessibleDescription(text);

    // Dispatch has heard from none of them, so all four are Idle, and the header counts them:
    // matching means what the filters match, in a closed group or an open one. Selecting them
    // says so on the group's heading, so nothing is picked out of sight.
    await count("4 matching");
    await expect(agents.getByRole("button", { name: /^Select all/ })).toHaveCount(0);
    await header.click();
    await count("4 of 4 matching selected");
    await expect(agentGroupToggle(page, "idle")).toHaveAccessibleName("Idle (4, 4 selected)");
    await agents.getByRole("button", { name: "Clear selection" }).click();
    await count("4 matching");

    // A row ticked under no filter, which the role filter below hides.
    await row("Reviewer").check();
    await expect(agentGroupToggle(page, "idle")).toHaveAccessibleName("Idle (4, 1 selected)");
    await pickAgentFilter(page, "role", "planner");
    await expect(row("Reviewer")).toBeHidden();
    await count("2 matching · 1 selected outside the filter");
    await expect(header).not.toBeChecked();

    await header.click();
    // The send set is the two matching planners plus the hand-ticked Reviewer, never the Tester
    // the filter hides: a select-all over the unfiltered list would read `Send to 4` here.
    await expect(composer.getByRole("button", { name: "Send to 3" })).toBeVisible();
    await expect(row("Planner A")).toBeChecked();
    await expect(row("Planner B")).toBeChecked();
    await expect(header).toBeChecked();
    await count("2 of 2 matching selected · 1 more selected outside the filter");
    await expect(chips).toHaveText(["Reviewer ✕", "Planner A ✕", "Planner B ✕"]);

    await row("Planner B").uncheck();
    await expect(header).toBeChecked({ indeterminate: true });
    await expect(header).toHaveJSProperty("indeterminate", true);
    await count("1 of 2 matching selected · 1 more selected outside the filter");

    // Space on the focused header toggles it like a click: mixed becomes all matching.
    await header.focus();
    await page.keyboard.press("Space");
    await expect(header).toBeChecked();
    await expect(row("Planner B")).toBeChecked();
    await count("2 of 2 matching selected · 1 more selected outside the filter");

    // Once more clears the matching rows and nothing else: the Reviewer stays selected and named.
    await page.keyboard.press("Space");
    await expect(header).not.toBeChecked();
    await expect(row("Planner A")).not.toBeChecked();
    await expect(row("Planner B")).not.toBeChecked();
    await count("2 matching · 1 selected outside the filter");
    await expect(chips).toHaveText(["Reviewer ✕"]);

    // Clear selection takes the hidden row too.
    await agents.getByRole("button", { name: "Clear selection" }).click();
    await expect(composer).toHaveCount(0);

    // Build the filtered selection again and send it. The set the server receives is pinned by
    // name, not by the `Send to N` count the page computes: the matching planners plus the
    // hand-ticked Reviewer, never the Tester the filter hides.
    await pickAgentFilter(page, "role", "planner");
    await row("Reviewer").check();
    await pickAgentFilter(page, "role", "planner");
    await header.click();
    await expect(chips).toHaveText(["Reviewer ✕", "Planner A ✕", "Planner B ✕"]);
    await composer.getByRole("textbox", { name: "Broadcast message" }).fill("Report status.");
    await composer.getByRole("button", { name: "Send to 3" }).click();
    await page.waitForURL(/\/agents\/broadcasts\/[0-9a-f-]+$/);
    const view = page.getByRole("region", { name: "Broadcast" });
    await expect(view.getByRole("heading", { name: "Broadcast to 3 agents" })).toBeVisible();
    for (const title of ["Reviewer", "Planner A", "Planner B"]) {
      await expect(view.getByRole("article", { name: title })).toBeVisible();
    }
    await expect(view.getByRole("article", { name: "Tester" })).toHaveCount(0);
    await expect
      .poll(async () => (await getSentMessages()).map((entry) => entry.target_session).sort())
      .toEqual(["planner-a-session", "planner-b-session", "reviewer-session"]);
  } finally {
    await alice.close();
  }
});

/** The select-all header's height before a tick and once Clear selection is drawn, at 1024x768
 *  in a context with touch or with a mouse; and the first row of the list does not move. Below
 *  1280 px, where a pointer of the device is coarse, every button keeps its 44 px floor
 *  (`styles.css`'s `touch-floor`), so a header lower than that would grow under Clear selection
 *  as it appears and move every row of the list (R4). Chromium reads touch as a coarse pointer. */
async function headerAcrossATick(
  browser: Browser,
  hasTouch: boolean
): Promise<{ after: number; before: number }> {
  const session = (id: string, title: string): FakeSession => ({
    capabilities: ["aside", "btw"],
    dir: `/workspaces/${id}`,
    machine_id: "build-host",
    roles: ["planner"],
    session_id: `${id}-session`,
    title,
  });
  await setLiveSessions([session("planner-a", "Planner A"), session("planner-b", "Planner B")]);
  const alice = await asUser(browser, "alice", { hasTouch });
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 768, width: 1024 });
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const header = agents
      .getByRole("checkbox", { name: "Select all matching agents" })
      .locator("xpath=..");
    const height = async () => Math.round((await header.boundingBox())?.height ?? Number.NaN);
    const first = shownAgentRows(page).first();
    await expect(first).toBeVisible();
    const top = async () => Math.round((await first.boundingBox())?.y ?? Number.NaN);
    const before = await top();
    const heightBefore = await height();
    await agents.getByRole("checkbox", { name: "Select Planner B for broadcast" }).check();
    await expect(agents.getByRole("button", { name: "Clear selection" })).toBeVisible();
    await expect.poll(top, { message: "ticking a row moved the first row" }).toBe(before);
    return { after: await height(), before: heightBefore };
  } finally {
    await alice.close();
  }
}

test("at 1024 px ticking a row moves no row: the select-all header keeps its height as Clear selection appears", async ({
  browser,
}) => {
  expect(
    await headerAcrossATick(browser, true),
    "with touch the select-all header is not Clear selection's 44 px before and after a tick"
  ).toEqual({ after: 44, before: 44 });
});

test("at 1024 px ticking a row moves no row with a mouse: the select-all header stays 32 px", async ({
  browser,
}) => {
  expect(
    await headerAcrossATick(browser, false),
    "with a mouse the select-all header is not its own 32 px before and after a tick"
  ).toEqual({ after: 32, before: 32 });
});

// Select-all ticks rows in `toggleMatching`'s order, and the chips name the selection in the order
// it was ticked, so the two agree only if the set it walks is ordered the way the page shows it.
// The registry's own order is not that order, which is what this seeds.
test("select-all ticks the rows in the order the page shows them, not the order the registry lists them", async ({
  browser,
}) => {
  const session = (id: string, title: string): FakeSession => ({
    capabilities: ["aside", "btw"],
    dir: `/workspaces/${id}`,
    machine_id: "build-host",
    roles: ["planner"],
    session_id: `${id}-session`,
    title,
  });
  // Each speaks on an issue, oldest first, so the page lists them newest-activity-first - Alpha,
  // Mid, Zeta - while the registry is seeded in the opposite order, which is the order select-all
  // used to walk.
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Ordering" });
  for (const id of ["zeta", "mid", "alpha"]) {
    await createComment(
      issue.key,
      { body: `${id} reporting.` },
      { actor: { id: `${id}-session`, kind: "session" }, as: "agent" }
    );
  }
  await setLiveSessions([
    session("zeta", "Zeta"),
    session("mid", "Mid"),
    session("alpha", "Alpha"),
  ]);

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    await expect(shownAgentRows(page).locator("h2")).toHaveText(["Alpha", "Mid", "Zeta"]);

    // A pin is the reader's own, held in the browser, so it reorders the rows and nothing the
    // server sends knows about it: the rendered order and the listed order now differ for sure.
    await agents.getByRole("button", { name: "Pin Zeta" }).click();
    await expect(shownAgentRows(page).locator("h2")).toHaveText(["Zeta", "Alpha", "Mid"]);

    await agents.getByRole("checkbox", { name: "Select all matching agents" }).check();
    const chips = page
      .getByRole("region", { name: "Broadcast" })
      .getByRole("list", { name: "Selected agents" })
      .getByRole("button");
    await expect(chips).toHaveText(["Zeta ✕", "Alpha ✕", "Mid ✕"]);

    // The composer speaks for the same set, in the same order the rows are in.
    await expect(
      page.getByRole("region", { name: "Broadcast" }).getByRole("button", { name: "Send to 3" })
    ).toBeVisible();
  } finally {
    await alice.close();
  }
});

test("the header checkbox stays under the pointer on a phone when its click opens the composer", async ({
  browser,
}) => {
  await setLiveSessions(
    ["a", "b", "c"].map((id) => ({
      capabilities: ["aside", "btw"],
      dir: `/workspaces/${id}`,
      machine_id: "build-host",
      roles: ["planner"],
      session_id: `${id}-session`,
      title: `Planner ${id.toUpperCase()}`,
    }))
  );

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 664, width: 390 });
    await page.goto("/agents");
    const header = page
      .getByRole("region", { name: "Agents" })
      .getByRole("checkbox", { name: "Select all matching agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    await expect(header).toBeVisible();
    const before = await header.boundingBox();
    expect(before).not.toBeNull();

    // The composer appears and goes away with alternate clicks; the header never moves.
    for (const opened of [true, false, true]) {
      await header.click();
      await expect(composer).toHaveCount(opened ? 1 : 0);
      expect(await header.boundingBox()).toEqual(before);
    }
    await expect(header).toBeInViewport();
  } finally {
    await alice.close();
  }
});

/** `count` silent planners, `capable` of them advertising BTW and the rest `aside` only,
 *  numbered to `count`'s width so the list sorts in order. Each has a role and a directory, so
 *  every card at 390 px is 166 px tall; a fixture with shorter cards gives different row counts. */
function planners(count: number, capable: number): FakeSession[] {
  return Array.from({ length: count }, (_, index) => {
    const number = String(index + 1).padStart(String(count).length, "0");
    return {
      capabilities: index < capable ? ["aside", "btw"] : ["aside"],
      dir: `/workspaces/planner-${number}`,
      machine_id: "build-host",
      roles: ["planner"],
      session_id: `planner-${number}-session`,
      title: `Planner ${number}`,
    };
  });
}

/** Fills the message box past the line count its height caps at, so the composer is measured at
 *  its tallest, the way it is while someone writes a long message. The box's height is a CSS
 *  maximum, so it is reached by filling the most lines any caller's box takes and shown by one
 *  more line leaving the height where it was - two fills rather than a line-by-line climb. A box
 *  that is not there is the degenerate case, and it throws: defaulting its height to 0 would
 *  agree with the next 0 and report stability, leaving every caller to measure an unfilled
 *  composer and pass. */
async function fillUntilStable(textarea: Locator): Promise<void> {
  const height = async (lines: number) => {
    await textarea.fill(Array.from({ length: lines }, (_, line) => `Line ${line + 1}`).join("\n"));
    // The fill above waited for the box to be visible and editable, so the box is drawn.
    const box = await textarea.boundingBox();
    if (box === null) throw new Error("the message box is not on screen to measure");
    return box.height;
  };
  const capped = await height(40);
  if ((await height(41)) !== capped) throw new Error("the message box never stopped growing");
}

/** Whether a box sits wholly above the composer: top >= 0 and bottom <= the composer's top edge. */
function wholeAbove(box: { y: number; height: number } | null, composerTop: number): boolean {
  return box !== null && box.y >= 0 && box.y + box.height <= composerTop;
}

/** Measure the elements from one query, not indexed locators, because scrolling redraws the
 *  window. Detached or undrawn rows have no layout box and must not count as zero-sized cards
 *  above the composer. */
async function wholeCardsAbove(agents: Locator, composer: Locator): Promise<number> {
  const composerTop = (await composer.boundingBox())?.y ?? 0;
  const boxes = await shownAgentRows(agents.page()).evaluateAll((cards) =>
    cards.map((card) => {
      if (card.getClientRects().length === 0) return null;
      const { height, y } = card.getBoundingClientRect();
      return { height, y };
    })
  );
  return boxes.filter((box) => wholeAbove(box, composerTop)).length;
}

// SLOW(>=2s): 40 recipient chips rendered for real and the composer measured empty and filled
// at each compact size; the layout under measurement is what the row proves.
test("on a phone the open composer keeps its height budget at forty recipients, empty or filled, keeps its message box steady, and keeps every chip reachable", async ({
  browser,
}) => {
  await setLiveSessions(planners(40, 40));

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const viewport = { height: 664, width: 390 };
    await page.setViewportSize(viewport);
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    const message = composer.getByRole("textbox", { name: "Broadcast message" });
    const row = (index: number) =>
      agents.getByRole("checkbox", {
        name: `Select Planner ${String(index + 1).padStart(2, "0")} for broadcast`,
      });
    const composerHeight = async () => (await composer.boundingBox())?.height ?? Infinity;
    const composerTop = async () => (await composer.boundingBox())?.y ?? 0;
    const checkboxAbove = async (index: number) =>
      wholeAbove(await row(index).boundingBox(), await composerTop());
    const scrollFirstCardToTop = () =>
      row(0).evaluate((element) => element.closest("article")?.scrollIntoView({ block: "start" }));

    // All forty are Idle, and every group is open when the page loads (R7), so the window has
    // drawn the first rows already.
    await expect(agentGroupToggle(page, "idle")).toHaveAccessibleName("Idle (40)");
    await row(0).check();
    await row(1).check();
    await expect(
      composer.getByRole("heading", { name: "Broadcast to 2 of 2 selected" })
    ).toBeVisible();
    const heightAtTwo = await composerHeight();
    expect(heightAtTwo).toBeLessThanOrEqual(viewport.height * 0.4);

    // Forty recipients: the count stays exact, and one line of chips keeps the composer at the
    // height two gave it (222.0 px, 33.43%).
    await agents.getByRole("checkbox", { name: "Select all matching agents" }).click();
    await expect(
      composer.getByRole("heading", { name: "Broadcast to 40 of 40 selected" })
    ).toBeVisible();
    expect(await composerHeight()).toBe(heightAtTwo);

    // The message box keeps its height when the first character goes in.
    const emptyMessage = (await message.boundingBox())?.height;
    await message.fill("S");
    expect((await message.boundingBox())?.height).toBe(emptyMessage);
    await message.fill("");

    // At the top of the page the composer covers none of the selection header.
    await page.evaluate(() => window.scrollTo(0, 0));
    for (const control of [
      agents.getByRole("checkbox", { name: "Select all matching agents" }),
      agents.getByRole("button", { name: "Clear selection" }),
    ]) {
      const box = await control.boundingBox();
      expect((box?.y ?? Infinity) + (box?.height ?? 0)).toBeLessThanOrEqual(await composerTop());
    }

    // Row counts below are whole `article` cards with top >= 0 and bottom <= the composer's top
    // edge, with the fold expanded and forty selected; the height clause is the discriminating
    // one, the row clauses record intent. A third whole card is bounded by the 166 px card, not
    // by the composer. The list is windowed, so the cards on the page are the ones it drew, of
    // the forty the heading above counts and the select-all ticked.
    // The floor is polled: the window draws its cards after the scroll above, so a count read at
    // once can be of a window still drawing. Once that poll has seen the window draw, one read of
    // the ceiling catches a moment with more than 40 cards, which a poll would wait out.
    const drawn = shownAgentRows(page);
    await expect.poll(() => drawn.count()).toBeGreaterThan(2);
    expect(await drawn.count()).toBeLessThanOrEqual(40);

    // The defined offset: the first card scrolled to the top of the viewport (scrollY 431),
    // message empty. Two whole cards and the third card's checkbox are above the composer.
    await scrollFirstCardToTop();
    expect(await wholeCardsAbove(agents, composer)).toBeGreaterThanOrEqual(2);
    expect(await checkboxAbove(2)).toBe(true);

    // The operator's moment: from that offset, a message filled until the box stops growing,
    // with no re-scroll (focusing and filling the box scrolls the page, to scrollY 461 here).
    // The composer is then at its tallest, 286 px or 43.1% of 664, under a 45% budget; filling
    // lifts its top by exactly the 64 px the box grew (442 to 378). One whole card is above it,
    // and the next card's checkbox.
    await fillUntilStable(message);
    expect(await composerHeight()).toBeLessThanOrEqual(viewport.height * 0.45);
    expect(await wholeCardsAbove(agents, composer)).toBeGreaterThanOrEqual(1);
    expect(await checkboxAbove(2)).toBe(true);

    // The defined offset again, filled (scrollY 431, cards at 0-166 and 178-344, composer top
    // 378). This clause has 34 px of slack and no more: anything that later adds composer height
    // (another chrome line, taller chips, an inline error) turns it red, and that is the budget
    // working, not a flaky test. Empty, the height clause does the discriminating.
    await scrollFirstCardToTop();
    expect(await wholeCardsAbove(agents, composer)).toBeGreaterThanOrEqual(2);

    // The recipients are one line that never scrolls sideways: the first chip and a "+39" that
    // shows the rest. Opened, they wrap inside the composer, and the last chip is reachable
    // there, whole and still inside the list's own width.
    const chips = composer.getByRole("list", { name: "Selected agents" });
    const sideways = () => chips.evaluate((element) => element.scrollWidth > element.clientWidth);
    expect(await sideways()).toBe(false);
    const more = chips.getByRole("button", { name: "+39, show all 40 agents" });
    const [moreBox, firstBox] = [
      await more.boundingBox(),
      await chips.getByRole("button", { name: /^Planner 01/ }).boundingBox(),
    ];
    expect(Math.abs((moreBox?.y ?? Infinity) - (firstBox?.y ?? 0))).toBeLessThan(1);
    await more.click();
    const last = chips.getByRole("button", { name: /^Planner 40/ });
    await last.scrollIntoViewIfNeeded();
    await expect(last).toBeInViewport();
    expect(await sideways()).toBe(false);
    const [lastBox, lineBox] = [await last.boundingBox(), await chips.boundingBox()];
    expect((lastBox?.x ?? Infinity) + (lastBox?.width ?? 0)).toBeLessThanOrEqual(
      (lineBox?.x ?? 0) + (lineBox?.width ?? 0) + 0.5
    );
  } finally {
    await alice.close();
  }
});

test("a narrow or short screen gets the compact composer, filled within 45% of its height", async ({
  browser,
}) => {
  await setLiveSessions(planners(40, 40));

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 664, width: 390 });
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    const message = composer.getByRole("textbox", { name: "Broadcast message" });
    await agents.getByRole("checkbox", { name: "Select all matching agents" }).click();
    await expect(
      composer.getByRole("heading", { name: "Broadcast to 40 of 40 selected" })
    ).toBeVisible();
    const phoneMessage = (await message.boundingBox())?.height;

    // 640 and 700 are the band below `md`; 844x390 and 667x375 are phones in landscape, where
    // height is the constraint.
    // Soft, so each viewport reports on its own.
    for (const size of [
      { height: 664, width: 640 },
      { height: 664, width: 700 },
      { height: 390, width: 844 },
      { height: 375, width: 667 },
    ]) {
      await page.setViewportSize(size);
      await message.fill("");
      expect
        .soft((await message.boundingBox())?.height, `${size.width}x${size.height}`)
        .toBe(phoneMessage);
      await fillUntilStable(message);
      expect
        .soft((await composer.boundingBox())?.height ?? Infinity, `${size.width}x${size.height}`)
        .toBeLessThanOrEqual(size.height * 0.45);
    }
  } finally {
    await alice.close();
  }
});

// The budget is what stays on screen, so this measures the outermost box that sticks, found by
// its computed style, not the composer by name: with a refused send's row present, which the rows
// above never have, a strip inside that box would count against the 45%. A `display: contents`
// element generates no box, so it sticks nothing.
test("on a narrow or short screen a refused send's row stays out of the sticky block, which holds 45% with the message filled", async ({
  browser,
}) => {
  await setLiveSessions(planners(40, 40));

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 664, width: 390 });
    await refuseBroadcasts(page);
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const header = agents.getByRole("checkbox", { name: "Select all matching agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    const message = composer.getByRole("textbox", { name: "Broadcast message" });
    const sends = page.getByRole("region", { name: "Sends" });
    await header.click();
    await message.fill("Refused before the measure.");
    await composer.getByRole("button", { name: "Send to 40" }).click();
    await expect(sends.getByRole("status")).toHaveText(/^Could not send to 40 agents: /);
    await header.click();

    for (const size of [
      { height: 664, width: 390 },
      { height: 664, width: 640 },
      { height: 664, width: 700 },
      { height: 390, width: 844 },
      { height: 375, width: 667 },
    ]) {
      const at = `${size.width}x${size.height}`;
      await page.setViewportSize(size);
      await fillUntilStable(message);
      const block = await composer.evaluate((section) => {
        let sticky: Element | null = null;
        for (let node: Element | null = section; node !== null; node = node.parentElement) {
          const style = getComputedStyle(node);
          if (style.position === "sticky" && style.display !== "contents") sticky = node;
        }
        const strip = document.querySelector('section[aria-label="Sends"]');
        return {
          height: sticky?.getBoundingClientRect().height ?? Number.POSITIVE_INFINITY,
          holdsStrip: strip === null || sticky === null || sticky.contains(strip),
          stripHeight: strip?.getBoundingClientRect().height ?? 0,
        };
      });
      expect.soft(block.stripHeight, `${at}: the refused row is on the page`).toBeGreaterThan(0);
      expect.soft(block.holdsStrip, `${at}: the strip is outside the sticky block`).toBe(false);
      expect.soft(block.height, at).toBeLessThanOrEqual(size.height * 0.45);
    }
  } finally {
    await alice.close();
  }
});

const NOTICE = /^(At most \d+ recipients|Excluded:)/;
const NOTICE_SIZES = [
  { height: 664, width: 390 },
  { height: 390, width: 844 },
  { height: 375, width: 667 },
];

/**
 * At each compact size, with the message filled until it stops growing: the composer is within
 * 45% of the viewport, exactly one notice renders, and the notice adds no grid row on a narrow
 * screen (heading, chips, message, controls: four) and at most one on a short one (three).
 *
 * Every default here points at failure. `NOTICE` crosses into the page whole rather than as a
 * source string, so a pattern that matches nothing cannot collapse the count to a passing 0;
 * the count is `toBe(1)`, not a one-sided bound a 0 would satisfy; and the row budget asserts
 * the grid it is counting, since `gridTemplateRows` reads `none` off a non-grid element and
 * `none` splits to one passing token.
 */
async function expectNoticeWithinBudget(
  page: Page,
  composer: Locator,
  check: (at: string) => Promise<void>
): Promise<void> {
  const message = composer.getByRole("textbox", { name: "Broadcast message" });
  for (const size of NOTICE_SIZES) {
    const at = `${size.width}x${size.height}`;
    await page.setViewportSize(size);
    await fillUntilStable(message);
    expect
      .soft((await composer.boundingBox())?.height ?? Infinity, at)
      .toBeLessThanOrEqual(size.height * 0.45);
    const shape = await composer.evaluate(
      (section, notice) => ({
        display: getComputedStyle(section).display,
        notices: [...section.querySelectorAll("p")].filter((line) =>
          notice.test(line.textContent ?? "")
        ).length,
        rows: getComputedStyle(section).gridTemplateRows.split(" ").filter(Boolean).length,
      }),
      NOTICE
    );
    expect.soft(shape.notices, at).toBe(1);
    expect.soft(shape.display, at).toBe("grid");
    expect.soft(shape.rows, at).toBeLessThanOrEqual(size.height <= 500 ? 3 : 4);
    await check(at);
  }
}

/** The Agents page at 390x664 with every session selected and BTW picked, and the notice slot's
 *  parts. BTW is picked because these specs measure its exclusions: left unpicked, a selection
 *  holding an Aside-only session goes as an Aside and excludes nobody. */
async function openNoticeFixture(page: Page, sessions: FakeSession[]) {
  const agents = page.getByRole("region", { name: "Agents" });
  const composer = page.getByRole("region", { name: "Broadcast" });
  await setLiveSessions(sessions);
  await page.setViewportSize({ height: 664, width: 390 });
  await page.goto("/agents");
  await agents.getByRole("checkbox", { name: "Select all matching agents" }).click();
  await expect(composer).toBeVisible();
  await pickFromList(listTrigger(composer, "Delivery mode"), "BTW");
  return {
    agents,
    composer,
    excludedChip: (title: string) =>
      composer.getByRole("button", { name: new RegExp(`^${title} · does not advertise BTW`) }),
    excludedLine: composer.getByText(/^Excluded:/),
    limit: composer.getByText(/^At most 100 recipients per broadcast/),
    notice: composer.getByText(NOTICE),
  };
}

test("with half the recipients unable to take the mode, the compact composer keeps its budget, and the last exclusion and its reason can be read on a phone, in the notice and on its own chip", async ({
  browser,
}) => {
  // A phone's touch screen keeps the 44 px floor below 1280 px, which the row budget counts on.
  const alice = await asUser(browser, "alice", { hasTouch: true });
  try {
    const page = await alice.newPage();
    // Planners 21 to 40 advertise `aside` only, so the fixture's BTW excludes them. Every earlier
    // budget fixture excluded nobody, so the Excluded line never rendered there.
    const fixture = await openNoticeFixture(page, planners(40, 20));
    await expect(
      fixture.composer.getByRole("heading", { name: "Broadcast to 20 of 40 selected" })
    ).toBeVisible();
    // Tight at 667x375: 166 of 168.75. The short grid is rows 44 + 64 + 16, two 8 px gaps, 24 px
    // of padding and a 2 px border. A fourth row costs 24 px whatever its height, so the next
    // element added to the compact composer has no room: the budget goes red while the composer
    // is still inside its 50vh cap and nothing on screen looks wrong.
    await expectNoticeWithinBudget(page, fixture.composer, async (at) => {
      // The notice names all twenty. It is bounded, not cut: a touch reader scrolls it, and its
      // last name, scrolled to, stands whole inside the notice's own box, with no title to ask.
      for (let index = 21; index <= 40; index += 1) {
        await expect
          .soft(fixture.excludedLine, at)
          .toContainText(`Planner ${index} (does not advertise BTW)`);
      }
      const last = await fixture.excludedLine.evaluate((element) => {
        const style = getComputedStyle(element);
        // Each excluded agent is drawn by `AgentName`: its name is the text of its live link.
        const link = [...element.querySelectorAll("[data-agent-name] a")].find(
          (node) => node.textContent === "Planner 40"
        );
        if (link === undefined) {
          return { boxes: "no link", clamped: true, scrollable: false, visible: false };
        }
        // The name's words, not the link's box: an inline link's padding runs past its line, and
        // what a reader reads is the text. Scroll the notice so the words' top edge meets the
        // notice's, as a reader's swipe would, then read both again.
        const words = document.createRange();
        words.selectNodeContents(link);
        element.scrollTop +=
          words.getBoundingClientRect().top - element.getBoundingClientRect().top;
        const [name, line] = [words.getBoundingClientRect(), element.getBoundingClientRect()];
        return {
          boxes: `the name at ${name.top}-${name.bottom} in the notice at ${line.top}-${line.bottom}`,
          clamped: style.webkitLineClamp !== "none" || style.textOverflow === "ellipsis",
          scrollable: style.overflowY === "auto" || style.overflowY === "visible",
          visible:
            name.top >= line.top - 0.5 &&
            name.bottom <= line.bottom + 0.5 &&
            element.scrollWidth <= element.clientWidth + 1,
        };
      });
      const { boxes, ...read } = last;
      expect.soft(read, `${at}: ${boxes}`).toEqual({
        clamped: false,
        scrollable: true,
        visible: true,
      });
    });
    // Each exclusion is on its excluded agent's own chip, which says its reason in words: "+39"
    // opens the recipients, and the last excluded chip shows its whole text, nothing cut, inside
    // the screen once it is in view.
    await page.setViewportSize({ height: 664, width: 390 });
    await fixture.composer.getByRole("button", { name: "+39, show all 40 agents" }).click();
    for (let index = 21; index <= 40; index += 1) {
      await expect(fixture.excludedChip(`Planner ${index}`)).toHaveCount(1);
    }
    const lastChip = fixture.excludedChip("Planner 40");
    await lastChip.scrollIntoViewIfNeeded();
    await expect(lastChip).toBeInViewport({ ratio: 1 });
    const drawn = await lastChip.evaluate((chip) => {
      const parts = [chip, ...chip.querySelectorAll("*")] as HTMLElement[];
      return {
        cut: parts.some(
          (part) =>
            part.scrollWidth > part.clientWidth + 1 ||
            getComputedStyle(part).textOverflow === "ellipsis"
        ),
        text: (chip as HTMLElement).innerText.replace(/\s+/g, " ").trim(),
      };
    });
    expect(drawn).toEqual({ cut: false, text: "Planner 40 · does not advertise BTW ✕" });
  } finally {
    await alice.close();
  }
});

// The closed compact composer shows one chip, the first chosen agent's, and a session's real
// title runs past seventy characters ("Legion architect · INFRA-5201 · …"), where every other
// budget row names its sessions `Planner NN`. That chip, here an excluded one that carries its
// reason too, stays one line, so the composer keeps its budget at every compact size.
test("on a phone the closed composer keeps its budget and its one chip one line when the first chosen agent's title is seventy characters", async ({
  browser,
}) => {
  // With touch on, as on a phone: one line of a chip is then its 44 px floor.
  const alice = await asUser(browser, "alice", { hasTouch: true });
  try {
    const page = await alice.newPage();
    const long = "Planner 01 · Legion architect · INFRA-5201 · Dispatch layout rule and its seed";
    const sessions = planners(40, 20).map((session, index) =>
      index === 0 ? { ...session, capabilities: ["aside"], title: long } : session
    );
    const fixture = await openNoticeFixture(page, sessions);
    const first = fixture.excludedChip(long);
    await expect(first).toBeVisible();
    await expectNoticeWithinBudget(page, fixture.composer, async (at) => {
      // One line of a chip is its 44 px touch target; a wrapped title would be two or more.
      expect.soft((await first.boundingBox())?.height ?? Infinity, at).toBeLessThanOrEqual(44.5);
    });
  } finally {
    await alice.close();
  }
});

test.describe("the composer's notices share one slot, highest first, within budget on compact screens", () => {
  test("the limit alone: 120 recipients", async ({ browser }) => {
    const alice = await asUser(browser, "alice");
    try {
      const page = await alice.newPage();
      const fixture = await openNoticeFixture(page, planners(120, 120));
      await expectNoticeWithinBudget(page, fixture.composer, async (at) => {
        await expect.soft(fixture.limit, at).toHaveCount(1);
        await expect.soft(fixture.notice, at).toHaveCount(1);
      });
    } finally {
      await alice.close();
    }
  });

  test("the limit over exclusions: 120 selected, 110 recipients, each excluded chip still names its reason", async ({
    browser,
  }) => {
    const alice = await asUser(browser, "alice");
    try {
      const page = await alice.newPage();
      const fixture = await openNoticeFixture(page, planners(120, 110));
      await expectNoticeWithinBudget(page, fixture.composer, async (at) => {
        await expect.soft(fixture.limit, at).toHaveCount(1);
        await expect.soft(fixture.excludedLine, at).toHaveCount(0);
      });
      // The excluded chip is behind the recipients' "+N", which opens them where they are.
      await fixture.composer.getByRole("button", { name: "+119, show all 120 agents" }).click();
      await expect(fixture.excludedChip("Planner 111")).toHaveCount(1);
    } finally {
      await alice.close();
    }
  });

  // SLOW(>=2s): 111 recipient chips rendered for real at each of three compact sizes, twice over
  // the boundary; the layout under measurement is what the row proves.
  test("the boundary with exclusions: 101 recipients show the limit, exactly 100 the Excluded line", async ({
    browser,
  }) => {
    const alice = await asUser(browser, "alice");
    try {
      const page = await alice.newPage();
      const fixture = await openNoticeFixture(page, planners(111, 101));
      await expectNoticeWithinBudget(page, fixture.composer, async (at) => {
        await expect.soft(fixture.limit, at).toHaveCount(1);
        await expect.soft(fixture.excludedLine, at).toHaveCount(0);
      });
      await page.setViewportSize({ height: 664, width: 390 });
      // One recipient off the selection, taken out at the chip the composer shows for it: the
      // list is windowed, and the hundred-and-first row is not drawn at this scroll position. The
      // chip is behind the recipients' "+N", which opens them where they are and folds them
      // again, so the second budget reads the composer as the reader leaves it.
      await fixture.composer.getByRole("button", { name: "+110, show all 111 agents" }).click();
      await fixture.composer.getByTitle("Remove Planner 101 from this broadcast").click();
      await expect(
        fixture.composer.getByRole("heading", { name: "Broadcast to 100 of 110 selected" })
      ).toBeVisible();
      await fixture.composer.getByRole("button", { name: "Show fewer agents" }).click();
      await expectNoticeWithinBudget(page, fixture.composer, async (at) => {
        await expect.soft(fixture.limit, at).toHaveCount(0);
        await expect.soft(fixture.excludedLine, at).toHaveCount(1);
      });
    } finally {
      await alice.close();
    }
  });
});

test("a typed broadcast survives clearing the selection and picking again, and a refused send gives it back", async ({
  browser,
}) => {
  const pair = planners(40, 40).slice(0, 2);
  await setLiveSessions(pair);

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const header = agents.getByRole("checkbox", { name: "Select all matching agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    const message = composer.getByRole("textbox", { name: "Broadcast message" });
    const mode = listTrigger(composer, "Delivery mode");
    const sends = page.getByRole("region", { name: "Sends" });

    await header.click();
    await message.fill("Keep this draft.");
    await pickFromList(mode, "Aside");
    // Clearing the selection takes the composer away; picking again brings the draft back.
    await header.click();
    await expect(composer).toHaveCount(0);
    await header.click();
    await expect(message).toHaveValue("Keep this draft.");
    await expect(mode).toHaveAccessibleName("Delivery mode Aside");

    // Send hands the draft to the queue, so the composer goes with the selection. The server
    // refuses it, and the send's row keeps it: Restore draft puts the message, its mode and its
    // recipients back.
    const refusal = await refuseBroadcasts(page);
    await composer.getByRole("button", { name: "Send to 2" }).click();
    await expect(composer).toHaveCount(0);
    const failed = sends.getByRole("listitem").filter({ hasText: "Keep this draft." });
    await expect(failed.getByRole("status")).toHaveText(
      `Could not send to 2 agents: ${BROADCAST_REFUSED}`
    );
    // A message or a selection started since that press would be lost to Restore draft, so it
    // refuses, and says why under its row, until both are cleared. Playwright waits out a click
    // on an `aria-disabled` button, so the refused press is forced.
    const restore = failed.getByRole("button", { name: "Restore draft" });
    const why =
      "Restore draft would replace the broadcast you have started. Send it, or clear its message and selection, first.";
    await header.click();
    await message.fill("Started since.");
    await expect(restore).toBeDisabled();
    await expect(restore).toHaveAccessibleDescription(why);
    await expect(failed.getByText(why, { exact: true })).toBeVisible();
    await restore.click({ force: true });
    await expect(message).toHaveValue("Started since.");
    await message.fill("");
    await expect(restore).toBeDisabled();
    await restore.click({ force: true });
    await expect(
      composer.getByRole("heading", { name: "Broadcast to 2 of 2 selected" })
    ).toBeVisible();
    await expect(message).toHaveValue("");
    await header.click();
    await expect(composer).toHaveCount(0);
    await expect(restore).toBeEnabled();
    await restore.click();
    await expect(message).toHaveValue("Keep this draft.");
    await expect(mode).toHaveAccessibleName("Delivery mode Aside");
    await expect(
      composer.getByRole("heading", { name: "Broadcast to 2 of 2 selected" })
    ).toBeVisible();
    await expect(sends).toHaveCount(0);

    // A single send that succeeds leaves the page; coming back finds an empty draft.
    refusal.allow();
    await composer.getByRole("button", { name: "Send to 2" }).click();
    await page.waitForURL(/\/agents\/broadcasts\/[0-9a-f-]+$/);
    await page.goBack();
    await header.click();
    await expect(message).toHaveValue("");
  } finally {
    await alice.close();
  }
});

test("a second broadcast pressed while the first is on the wire waits its turn, and each send keeps its own row", async ({
  browser,
}) => {
  const pair = planners(40, 40).slice(0, 2);
  await setLiveSessions(pair);

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    // Each send's first POST waits until the test lets it through, so each row's states can be
    // read in turn and the second press lands while the first is still on the wire. A repeat under
    // a key already let through goes straight on: the page asks again while Dispatch's answer
    // shows a recipient still pending (`broadcastSends`).
    const held = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
    const posted: KeyedWrite<CreateBroadcastInput>[] = [];
    await page.route("**/api/v1/broadcasts", async (route) => {
      if (route.request().method() !== "POST") return route.fallback();
      const send = keyedWrite(route.request(), isBroadcastInput);
      if (posted.some(({ key }) => key === send.key)) {
        return route.fallback();
      }
      const index = posted.push(send) - 1;
      await held[index]?.promise;
      return route.fallback();
    });
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const header = agents.getByRole("checkbox", { name: "Select all matching agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    const message = composer.getByRole("textbox", { name: "Broadcast message" });
    const sends = page.getByRole("region", { name: "Sends" });
    const row = (body: string) => sends.getByRole("listitem").filter({ hasText: body });

    await header.click();
    await message.fill("First.");
    // Two clicks in one task, before React re-renders: one send, not two.
    await composer.getByRole("button", { name: "Send to 2" }).evaluate((button: HTMLElement) => {
      button.click();
      button.click();
    });
    // The press hands the message off: the draft and the selection go with it.
    await expect(composer).toHaveCount(0);
    await expect(row("First.").getByRole("status")).toHaveText("Sending to 2 agents…");
    await expect(sends.getByRole("listitem")).toHaveCount(1);

    await header.click();
    await expect(message).toHaveValue("");
    await message.fill("Second.");
    await composer.getByRole("button", { name: "Send to 2" }).click();
    await expect(row("Second.").getByRole("status")).toHaveText("Queued: to 2 agents");
    // One at a time: the second has not left the browser while the first is unanswered.
    expect(posted).toMatchObject([{ input: { body: "First." } }]);
    // The reader switches to another tab while the first is on the wire. The second still goes
    // the moment the first is answered: a hidden tab holds nothing back. This sets the two inputs
    // TanStack's `focusManager` reads.
    const setVisibility = (state: "hidden" | "visible") =>
      page.evaluate((value) => {
        Object.defineProperty(document, "visibilityState", { configurable: true, value });
        document.dispatchEvent(new Event("visibilitychange", { bubbles: true }));
      }, state);
    await setVisibility("hidden");
    held[0]?.resolve();
    await expect(row("First.").getByRole("link", { name: "Sent to 2 agents" })).toBeVisible();
    await expect(row("Second.").getByRole("status")).toHaveText("Sending to 2 agents…");
    await expect
      .poll(() => posted)
      .toMatchObject([{ input: { body: "First." } }, { input: { body: "Second." } }]);
    // Nothing navigates while a send is still out.
    await expect(page).toHaveURL(/\/agents$/);
    await setVisibility("visible");

    held[1]?.resolve();
    await expect(row("Second.").getByRole("link", { name: "Sent to 2 agents" })).toBeVisible();
    // After more than one send the page stays, and each row links its own broadcast.
    await sleep(ABSENCE_MARGIN_MS);
    await expect(page).toHaveURL(/\/agents$/);
    await row("First.").getByRole("link", { name: "Sent to 2 agents" }).click();
    await page.waitForURL(/\/agents\/broadcasts\/[0-9a-f-]+$/);
    const view = page.getByRole("region", { name: "Broadcast" });
    await expect(view.getByRole("heading", { name: "Broadcast to 2 agents" })).toBeVisible();
    await expect(view.locator("header")).toContainText("First.");
  } finally {
    await alice.close();
  }
});

// @pr: A write the server refuses: the refused broadcast keeps its row after a later send lands, and Retry sends exactly what was refused.
test("a send the server refuses keeps its row after a later send succeeds, and Retry sends it again as it was @pr", async ({
  browser,
}) => {
  const pair = planners(40, 40).slice(0, 2);
  await setLiveSessions(pair);

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const posted = broadcastSends(page);
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const header = agents.getByRole("checkbox", { name: "Select all matching agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    const message = composer.getByRole("textbox", { name: "Broadcast message" });
    const sends = page.getByRole("region", { name: "Sends" });
    const row = (body: string) => sends.getByRole("listitem").filter({ hasText: body });

    await header.click();
    await message.fill("Refused first.");
    await pickFromList(listTrigger(composer, "Delivery mode"), "Aside");
    const refusal = await refuseBroadcasts(page);
    await composer.getByRole("button", { name: "Send to 2" }).click();
    const failed = row("Refused first.");
    await expect(failed.getByRole("status")).toHaveText(
      `Could not send to 2 agents: ${BROADCAST_REFUSED}`
    );

    refusal.allow();
    await header.click();
    await message.fill("Second.");
    await composer.getByRole("button", { name: "Send to 2" }).click();
    await expect(row("Second.").getByRole("link", { name: "Sent to 2 agents" })).toBeVisible();
    // A later success neither hides the failure nor navigates away from it.
    await sleep(ABSENCE_MARGIN_MS);
    await expect(page).toHaveURL(/\/agents$/);
    await expect(failed.getByRole("status")).toHaveText(/^Could not send to 2 agents: /);
    await expect(failed.getByRole("button", { name: "Restore draft" })).toBeVisible();

    // Retry sends the very message again: the same body, mode and recipients, under a new key,
    // since Dispatch keeps the answer it gave the refused one and would only refuse it again.
    await failed.getByRole("button", { name: "Retry" }).click();
    await expect(
      row("Refused first.").getByRole("link", { name: "Sent to 2 agents" })
    ).toBeVisible();
    await expect(sends.getByText(/^Could not send/)).toHaveCount(0);
    // Three writes, counted by key: a request the store sent again under its key, after a dropped
    // answer, is the same write. The third is the refused one's message under a key of its own.
    const keys = distinctKeys(posted);
    expect(keys).toHaveLength(3);
    const refused = posted[0];
    expect(refused).toEqual({
      input: {
        body: "Refused first.",
        delivery: "aside",
        session_ids: pair.map((session) => session.session_id),
      },
      key: expect.any(String),
    });
    expect(posted.find((write) => write.key === keys[2])).toEqual({
      input: refused?.input,
      key: expect.any(String),
    });
  } finally {
    await alice.close();
  }
});

test("a human-paced double click on one Retry sends that message once, and never the refused row beside it", async ({
  browser,
}) => {
  const pair = planners(40, 40).slice(0, 2);
  await setLiveSessions(pair);

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const posted = broadcastSends(page);
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const header = agents.getByRole("checkbox", { name: "Select all matching agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    const message = composer.getByRole("textbox", { name: "Broadcast message" });
    const sends = page.getByRole("region", { name: "Sends" });
    const row = (body: string) => sends.getByRole("listitem").filter({ hasText: body });

    const refusal = await refuseBroadcasts(page);
    for (const body of ["Retried once.", "Never retried."]) {
      await header.click();
      await message.fill(body);
      await composer.getByRole("button", { name: "Send to 2" }).click();
      await expect(row(body).getByRole("status")).toHaveText(/^Could not send to 2 agents: /);
    }
    refusal.allow();

    // Newest first, so the row double-clicked is the lower one and the other refused row sits
    // right above it. Two clicks 120 ms apart at one point, as a hand makes them: the retried row
    // keeps its place rather than jumping to the top as a new press would, so nothing shifts down
    // into the pointer and the second click lands on that row again.
    await expect(sends.getByRole("listitem").first()).toContainText("Never retried.");
    const retry = row("Retried once.").getByRole("button", { name: "Retry" });
    await expect(retry).toBeVisible();
    // The wait above drew Retry, and a drawn element has a box, so the box is there.
    const box = await retry.boundingBox();
    if (box === null) throw new Error("Retry has no box to click");
    const point = { x: box.x + box.width / 2, y: box.y + box.height / 2 };
    await page.mouse.click(point.x, point.y);
    // The hand's own pause between the two clicks, as the comment above sets out: 120 ms is the
    // pace of the gesture this row is about, and nothing of the page is being waited for.
    await page.waitForTimeout(120);
    await page.mouse.click(point.x, point.y);
    await expect(
      row("Retried once.").getByRole("link", { name: "Sent to 2 agents" })
    ).toBeVisible();
    // The absence `ABSENCE_MARGIN_MS` is named for, repeated at the call: a third send the
    // second click might have made would be the work of that click's own task, so this window
    // in Node - which the page's clock cannot skip - covers one deferred a task or two past it.
    await sleep(ABSENCE_MARGIN_MS);
    expect(posted.map((request) => request.input.body)).toEqual([
      "Retried once.",
      "Never retried.",
      "Retried once.",
    ]);
    await expect(sends.getByRole("listitem")).toHaveCount(2);
    await expect(sends.getByRole("listitem").last()).toContainText("Retried once.");
    await expect(row("Never retried.").getByRole("status")).toHaveText(
      /^Could not send to 2 agents: /
    );
  } finally {
    await alice.close();
  }
});

test("a selection over the broadcast limit says so and never asks the server", async ({
  browser,
}) => {
  await setLiveSessions(planners(101, 101));

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const posts = postedBroadcasts(page);
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    await agents.getByRole("checkbox", { name: "Select all matching agents" }).click();
    await expect(
      composer.getByRole("heading", { name: "Broadcast to 101 of 101 selected" })
    ).toBeVisible();
    await composer.getByRole("textbox", { name: "Broadcast message" }).fill("Too many.");
    const send = composer.getByRole("button", { name: "Send to 101" });
    await expect(send).toBeDisabled();
    await send.click({ force: true });
    // A selection over the limit asks nothing of the server, and a request that never leaves
    // marks nothing to wait on: `ABSENCE_MARGIN_MS` is the window a POST made in the forced
    // click's own task would show in, taken in Node so the page's clock cannot skip it.
    await sleep(ABSENCE_MARGIN_MS);
    expect(posts).toEqual([]);
    expect(await getSentMessages()).toEqual([]);
    await expect(
      composer.getByText("At most 100 recipients per broadcast; this one would reach 101.")
    ).toBeVisible();

    // One fewer is within the limit: the reason goes and Send comes back. The row itself is not
    // drawn - the list is windowed and the hundred-and-first row is far below the window - so
    // the recipient comes off at the chip the composer shows for it, behind the recipients' "+N".
    await composer.getByRole("button", { name: "+91, show all 101 agents" }).click();
    await composer.getByTitle("Remove Planner 101 from this broadcast").click();
    await expect(composer.getByText(/^At most 100 recipients/)).toHaveCount(0);
    await expect(composer.getByRole("button", { name: "Send to 100" })).toBeEnabled();
  } finally {
    await alice.close();
  }
});

/** A live session advertising only `capabilities`, titled `Builder <ID>`. */
function builder(id: string, capabilities: string[]): FakeSession {
  return {
    capabilities,
    dir: `/workspaces/${id}`,
    machine_id: "build-host",
    roles: ["builder"],
    session_id: `${id}-session`,
    title: `Builder ${id.toUpperCase()}`,
  };
}

test("a mode no selected agent advertises leaves Send dead, and Send says so and names the mode that would reach them", async ({
  browser,
}) => {
  // Both advertise `steer` only, so the default BTW mode leaves every selected agent out.
  await setLiveSessions([builder("a", ["steer"]), builder("b", ["steer"])]);

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const posts = postedBroadcasts(page);
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    const mode = listTrigger(composer, "Delivery mode");
    const message = composer.getByRole("textbox", { name: "Broadcast message" });
    await agents.getByRole("checkbox", { name: "Select all matching agents" }).click();
    await message.fill("Report status.");
    await expect(mode).toHaveAccessibleName("Delivery mode BTW");

    // The label refuses rather than counting, and the reason rides the button itself: the
    // Excluded line, which names each agent, why, and the mode that would reach them. The line
    // draws each agent through `AgentName`, so the description the button reads from it carries
    // each agent's running state before its name; the `title` is the line as plain text.
    const dead = composer.getByRole("button", { name: "No recipient" });
    const why =
      "Excluded: Builder A (does not advertise BTW), Builder B (does not advertise BTW). Nothing is sent to them, and no other mode is substituted. Sending as Send would reach 2 of them.";
    await expect(dead).toBeDisabled();
    await expect(dead).toHaveAccessibleDescription(
      "Excluded: Running Builder A (does not advertise BTW), Running Builder B (does not advertise BTW). Nothing is sent to them, and no other mode is substituted. Sending as Send would reach 2 of them."
    );
    await expect(dead).toHaveAttribute("title", why);
    // A keyboard reaches it, so the reason does too: Tab from the message passes the line's two
    // agent links and lands on Send.
    await message.press("Tab");
    await expect(composer.getByRole("link", { exact: true, name: "Builder A" })).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(composer.getByRole("link", { exact: true, name: "Builder B" })).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(dead).toBeFocused();
    // Refused, not merely grey: pressing it anyway asks nothing of the server.
    await dead.click({ force: true });
    await dead.press("Enter");
    // Refused, not merely grey: nothing is sent, and a request that never leaves marks nothing
    // to wait on. `ABSENCE_MARGIN_MS` is the window a POST made in the click's or the Enter's
    // own task would show in, taken in Node so the page's clock cannot skip it.
    await sleep(ABSENCE_MARGIN_MS);
    expect(posts).toEqual([]);
    expect(await getSentMessages()).toEqual([]);

    // The mode was the whole cause: switching to the one named brings Send back.
    await pickFromList(mode, "Send");
    const send = composer.getByRole("button", { name: "Send to 2" });
    await expect(send).toBeEnabled();
    await expect(send).not.toHaveAttribute("title");
    await expect(composer.getByText(/^Excluded:/)).toHaveCount(0);
  } finally {
    await alice.close();
  }
});

// INFRA-626. A selected session that leaves the listener's live list is still a recipient: Envoy
// may know it and it may simply be stopped, in which case the send is stored for it and reaches
// it when it runs again. Only the listener can tell that session from one it has never heard of,
// so the composer leaves the judgment to the server, which names on the broadcast whatever it
// excluded.
test("a selected agent gone from the registry stays in the send, with no reason on its chip", async ({
  browser,
}) => {
  // The page learns of a departure only on its 15 s agent poll, which the page clock fires: the
  // jump also trips the live socket's own 15 s silence check, so the tab reconnects mid-row,
  // which nothing here reads.
  const [alpha, bravo] = [builder("alpha", ["btw"]), builder("bravo", ["btw"])];
  await setLiveSessions([alpha, bravo]);

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.clock.install();
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    await agents.getByRole("checkbox", { name: "Select all matching agents" }).click();
    await composer.getByRole("textbox", { name: "Broadcast message" }).fill("Report status.");
    await expect(composer.getByRole("button", { name: "Send to 2" })).toBeEnabled();

    // Bravo leaves; the page learns of it on its next agent poll, and names it by its ID since
    // the registry no longer holds its title.
    await setSessionLive(bravo.session_id, false);
    await page.clock.fastForward(15_000);
    // TanStack's notifyManager batches its delivery on a zero-delay page timer.
    await page.clock.runFor(1);
    await expect(
      composer.getByRole("button", { exact: true, name: "session:bravo-se… ✕" })
    ).toBeVisible();
    const send = composer.getByRole("button", { name: "Send to 2" });
    await expect(send).toBeEnabled();
    await expect(send).not.toHaveAccessibleDescription(/Excluded/);
    await expect(composer.getByText(/^Excluded:/)).toHaveCount(0);
  } finally {
    await alice.close();
  }
});

test("a session that registers under the filter after select-all is not swept into the send", async ({
  browser,
}) => {
  const planner = (id: string): FakeSession => ({
    capabilities: ["aside", "btw"],
    dir: `/workspaces/${id}`,
    machine_id: "build-host",
    roles: ["planner"],
    session_id: `${id}-session`,
    title: `Planner ${id.toUpperCase()}`,
  });
  await setLiveSessions([planner("a"), planner("b")]);

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.clock.install();
    await page.goto("/agents");
    const agents = page.getByRole("region", { name: "Agents" });
    const header = agents.getByRole("checkbox", { name: "Select all matching agents" });
    const composer = page.getByRole("region", { name: "Broadcast" });
    await pickAgentFilter(page, "role", "planner");
    await header.click();
    await expect(header).toHaveAccessibleDescription("2 of 2 matching selected");

    // A third planner registers; the page learns of it on its next agent poll, which the clock
    // fires once the two already selected are selected - the select-all above must run against a
    // registry of two, or the row proves nothing. The jump also trips the live socket's own 15 s
    // silence check, so the tab reconnects mid-row, which nothing here reads.
    await setLiveSessions([planner("a"), planner("b"), planner("c")]);
    await page.clock.fastForward(15_000);
    // TanStack's notifyManager batches its delivery on a zero-delay page timer.
    await page.clock.runFor(1);
    await expect(header).toHaveAccessibleDescription("2 of 3 matching selected");
    await expect(header).toBeChecked({ indeterminate: true });
    await expect(
      composer.getByRole("heading", { name: "Broadcast to 2 of 2 selected" })
    ).toBeVisible();

    await composer.getByRole("textbox", { name: "Broadcast message" }).fill("Only the two.");
    await composer.getByRole("button", { name: "Send to 2" }).click();
    await page.waitForURL(/\/agents\/broadcasts\/[0-9a-f-]+$/);
    await expect
      .poll(async () => (await getSentMessages()).map((entry) => entry.target_session).sort())
      .toEqual(["a-session", "b-session"]);
  } finally {
    await alice.close();
  }
});

// A request for the agents that never reaches the server - a dropped connection, as a busy box
// drops one - is retried, so the page loads rather than saying it could not load agents until its
// next poll, 15 s later.
test("the Agents page loads through one dropped request for its agents", async ({ browser }) => {
  await setLiveSessions([planner]);
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const first = await holdFirstRequest(page, /\/api\/v1\/agents$/u);
    await page.goto("/agents");
    await (await first.held).abort("connectionreset");
    // Well inside the page's 15 s poll, which would bring the list back without a retry.
    await expect(page.getByRole("heading", { level: 1, name: "Agents" })).toBeVisible({
      timeout: 10_000,
    });
    // The session is listed, so the window drew its row: the page loaded rather than refusing.
    await expect(agentRow(page, planner.session_id)).toBeVisible();
    await expect(page.getByText(/^Could not (load|refresh) agents/)).toHaveCount(0);
  } finally {
    await alice.close();
  }
});

// The row's two shapes (INFRA-812, k12). From `md` it is one line, because with six hundred
// rows a second line is six hundred lines; below `md` the age and the directory take lines of
// their own under the name, because on one line a 390 px row squeezed the name button to a
// sliver the live link beside it took the press from, and left the directory unpainted. At
// neither width is the row taller than the one the page drew before this change.
test("an agent row is one line at 1440, and at 390 puts the age and the whole path under the name @phone", async ({
  browser,
}, testInfo) => {
  const isPhone = testInfo.project.name === "iphone";
  // The row the page drew before this change, measured with these same three sessions at the
  // commit this branch builds on (7567aeb6): 90 px at 1440 with the 64-character name wrapped
  // over two lines, 198 px at 390. k12 holds the new row to no more than that at either width.
  const tallestRowPx = isPhone ? 198 : 90;
  // The row is sized against what these fixtures put in it, so each one's length is asserted
  // here rather than trusted: a shorter name would prove nothing about the row's width.
  const name64 = "Legion implementer · INFRA-92 — the whole name shows on this row";
  expect(name64).toHaveLength(64);
  const dir70 = "/workspaces/sjawhar/legion/infra-92/packages/dispatch/web/src/features";
  expect(dir70).toHaveLength(70);
  // A name with nothing to break on: wrapping it would have to break mid-word.
  const unbroken64 = "legion-implementer-infra-92-agents-row-name-wraps-unbroken-names";
  expect(unbroken64).toHaveLength(64);
  expect(unbroken64).not.toContain(" ");

  const longName: FakeSession = {
    capabilities: ["aside", "btw"],
    dir: dir70,
    last_seen: Date.now(),
    machine_id: "build-host",
    roles: ["implementer"],
    session_id: "long-name-session",
    title: name64,
  };
  const unbrokenName: FakeSession = {
    capabilities: ["aside", "btw"],
    dir: "/w/legion",
    last_seen: Date.now(),
    machine_id: "build-host",
    roles: ["implementer"],
    session_id: "unbroken-name-session",
    title: unbroken64,
  };
  // The control the two long rows are measured against: the same row with little in it.
  const shortName: FakeSession = { ...unbrokenName, session_id: "short-name-session", title: "S" };
  await setLiveSessions([longName, unbrokenName, shortName]);

  // Each session comments once, so all three are Active and none is grouped by an activity the
  // others lack.
  await createProject({ key: "ROW", name: "Row" });
  const issue = await createIssue({ project: "ROW", title: "Agent row widths" });
  for (const session of [longName, unbrokenName, shortName]) {
    await createComment(
      issue.key,
      { body: `Working from ${session.dir}.` },
      { actor: { id: session.session_id, kind: "session" }, as: "agent" }
    );
  }

  const context = await asUser(browser, "alice");
  try {
    const page = await context.newPage();
    // The laptop width the row is designed against; the phone project is 390 px already.
    if (!isPhone) await page.setViewportSize({ height: 900, width: 1440 });
    await page.goto("/agents");

    // The names first: each is what its row is about, and checking them before the directory
    // fails on the name itself rather than waiting out a directory locator's timeout. The whole
    // name is in the row and in the toggle's `title`, shortened on screen with an ellipsis.
    for (const [session, name] of [
      [longName, name64],
      [unbrokenName, unbroken64],
    ] as const) {
      const row = agentRow(page, session.session_id);
      await expect(row).toBeVisible();
      await expect(row.getByRole("heading", { name })).toHaveText(name);
      await expect(row.getByRole("button", { exact: true, name })).toHaveAttribute("title", name);
    }
    // Neither long name pushes the page wider than the viewport.
    await assertPageFits(page);

    // Neither long row is taller than the row this page drew before the change, at this width.
    const control = await agentRow(page, shortName.session_id).boundingBox();
    expect(control?.height).toBeGreaterThan(0);
    for (const session of [longName, unbrokenName, shortName]) {
      const box = await agentRow(page, session.session_id).boundingBox();
      expect(
        box?.height,
        `the row of ${session.title} is ${box?.height}px tall, against the ${tallestRowPx}px row ` +
          `this page drew before the change at ${isPhone ? 390 : 1440}px`
      ).toBeLessThanOrEqual(tallestRowPx);
    }

    const row = agentRow(page, longName.session_id);
    const directory = row.locator("[data-agent-dir]");
    const name = row.locator("[data-agent-toggle]");
    // The age is the row's own last-activity time, the one `time` a collapsed row holds.
    const age = row.locator("time").first();
    // The whole path is the directory's `title` at every width, hover or no hover.
    await expect(directory).toHaveAttribute("title", `build-host · ${dir70}`);
    await expect(directory).toBeVisible();
    // It is painted: a span squeezed to no width can be hovered nowhere and read nowhere.
    expect((await directory.boundingBox())?.width ?? 0).toBeGreaterThan(0);

    if (isPhone) {
      // A phone has no hover to ask a `title` with, so the directory shows the path whole, on a
      // line of its own under the name, with the age on its own line above it.
      await expect(directory).toHaveText(`build-host · ${dir70}`);
      const nameBox = await name.boundingBox();
      const ageBox = await age.boundingBox();
      const directoryBox = await directory.boundingBox();
      expect(ageBox?.y ?? 0, "the age is on a line under the name").toBeGreaterThanOrEqual(
        (nameBox?.y ?? 0) + (nameBox?.height ?? 0)
      );
      expect(
        directoryBox?.y ?? 0,
        "the directory is on a line under the age"
      ).toBeGreaterThanOrEqual((ageBox?.y ?? 0) + (ageBox?.height ?? 0));
      // The defect this shape fixes: at 390 on one line the name was a sliver, and a tap on it
      // landed on the live link beside it. The name is a box wide enough to open the row with.
      await name.click();
      await expect(page).toHaveURL(/\/agents$/);
      await expect(name).toHaveAttribute("aria-expanded", "true");
    } else {
      // One line: the row with a 64-character name and a 70-character path is exactly as tall
      // as the row with a one-character name beside it.
      for (const session of [longName, unbrokenName]) {
        const box = await agentRow(page, session.session_id).boundingBox();
        expect(
          box?.height,
          `the row of ${session.title} is ${box?.height}px tall against the control's ${control?.height}px`
        ).toBe(control?.height);
      }
      // The directory keeps the segment that names the session's work, with the machine before
      // it, beside the name on the one line, and the whole path one hover away.
      await expect(directory).toHaveText("build-host · features");
      const nameBox = await name.boundingBox();
      const directoryBox = await directory.boundingBox();
      expect(directoryBox?.y ?? 0, "the directory is on the name's line").toBeLessThan(
        (nameBox?.y ?? 0) + (nameBox?.height ?? 0)
      );
      // The name is one hover away too: it is cut to its ceiling on screen, and the whole name
      // is the `title` asserted above.
      const clipped = await name
        .locator("span")
        .first()
        .evaluate((element) => ({
          client: element.clientWidth,
          scroll: element.scrollWidth,
        }));
      expect(clipped.scroll, "the 64-character name is shortened on screen").toBeGreaterThan(
        clipped.client
      );
    }
  } finally {
    await context.close();
    await setLiveSessions([]);
  }
});

test("an agent row's directory is still shown beside the longest name in use, so its path stays one hover away", async ({
  browser,
}) => {
  // The name the spec sizes the row against: the longest in use on the Agents page today.
  const name64 = "Legion implementer · INFRA-92 — the whole name shows on this row";
  expect(name64).toHaveLength(64);
  const dir70 = "/workspaces/sjawhar/legion/infra-92/packages/dispatch/web/src/features";
  expect(dir70).toHaveLength(70);

  const longName: FakeSession = {
    capabilities: ["aside", "btw"],
    dir: dir70,
    last_seen: Date.now(),
    machine_id: "build-host",
    roles: ["implementer"],
    session_id: "long-name-row",
    title: name64,
  };
  // The same row with a short name, as the control: whatever width this one's directory gets is
  // width the row has, so a directory of nothing beside the long name is the name taking it.
  const shortName: FakeSession = { ...longName, session_id: "short-name-row", title: "Short" };
  await setLiveSessions([longName, shortName]);

  // Dispatch activity of its own, so both rows sit under `Active`, at the top of the list where
  // the window draws them and their widths can be measured.
  await createProject({ key: "DIR", name: "Directory" });
  const issue = await createIssue({ project: "DIR", title: "Agent row directory" });
  for (const session of [longName, shortName]) {
    await createComment(
      issue.key,
      { body: `Working from ${session.dir}.` },
      { actor: { id: session.session_id, kind: "session" }, as: "agent" }
    );
  }

  const context = await asUser(browser, "alice");
  try {
    const page = await context.newPage();
    await page.goto("/agents");
    await expect(agentRow(page, longName.session_id)).toBeVisible();

    const shortRowDirectory = agentRow(page, shortName.session_id).locator("[data-agent-dir]");
    await expect(shortRowDirectory).toBeVisible();
    const control = await shortRowDirectory.boundingBox();

    const directory = agentRow(page, longName.session_id).locator("[data-agent-dir]");
    // Its text and its `title` are there at every width, and the row above pins both. What a
    // person needs is a directory with a width: at zero nothing is painted and nothing can be
    // hovered, so the path the shortened directory promises can be read nowhere.
    const box = await directory.boundingBox();
    expect(
      Math.round(box?.width ?? 0),
      `the directory beside the 64-character name is ${Math.round(box?.width ?? 0)}px wide, ` +
        `against ${Math.round(control?.width ?? 0)}px in the same row with a short name`
    ).toBeGreaterThan(0);
    await expect(directory).toBeVisible();
  } finally {
    await context.close();
    await setLiveSessions([]);
  }
});

test("the Agents filters fit a phone beside a 59-character machine name, and the Machine dropdown holds the whole name @phone", async ({
  browser,
}) => {
  // A 59-character machine id: a control sized to its text at this length is wider than a 390 px
  // phone, which zooms out to fit it. Counted here rather than trusted, since a shorter name would
  // prove nothing about the strip's width.
  const machine59 = "legion-pod-sjawhar-legion-infra-341-dispatch-web-builder-01";
  expect(machine59).toHaveLength(59);

  const onLongMachine: FakeSession = {
    capabilities: ["aside", "btw"],
    dir: "/workspaces/filters",
    last_seen: Date.now(),
    machine_id: machine59,
    roles: ["implementer"],
    session_id: "long-machine-session",
    title: "Filter bar",
  };
  // A second session on a short machine name, so the pick below has a row to take away.
  const onShortMachine: FakeSession = {
    ...onLongMachine,
    machine_id: "build-host",
    session_id: "short-machine-session",
    title: "Other machine",
  };
  await setLiveSessions([onLongMachine, onShortMachine]);

  // Dispatch activity of its own, so both rows sit under `Active`, at the top of the list where
  // the window draws them.
  await createProject({ key: "MACH", name: "Machines" });
  const issue = await createIssue({ project: "MACH", title: "Agent filter widths" });
  for (const session of [onLongMachine, onShortMachine]) {
    await createComment(
      issue.key,
      { body: `Working from ${session.dir}.` },
      { actor: { id: session.session_id, kind: "session" }, as: "agent" }
    );
  }

  const context = await asUser(browser, "alice");
  try {
    const page = await context.newPage();
    await page.goto("/agents");
    await expect(agentRow(page, onLongMachine.session_id)).toBeVisible();
    await expect(shownAgentRows(page)).toHaveCount(2);

    // Nothing on the page is wider than the screen, so the browser never zooms out, and each
    // filter fits inside that screen on its own. Each filter is a `MultiSelect` in the panel the
    // control row's one **Filter** trigger opens: a trigger reads `Machine · 1` and never an
    // option's own text, so what is measured here is the control and not what it holds.
    await assertPageFits(page);
    const viewport = page.viewportSize()?.width ?? 0;
    await openAgentFilters(page);
    for (const filter of ["machine", "role"] as const) {
      const trigger = agentFilter(page, filter);
      await expect(trigger).toBeVisible();
      const box = await trigger.boundingBox();
      expect(
        Math.round(box?.width ?? 0),
        `the ${filter} filter is ${Math.round(box?.width ?? 0)}px wide in a ${viewport}px viewport`
      ).toBeLessThanOrEqual(viewport);
    }

    // The name the control's width cuts short is one hover away, inside it: the machine filter's
    // own option carries the whole name, and the list it is drawn in is still inside the screen.
    const machine = agentFilter(page, "machine");
    await openAgentFilter(page, "machine");
    const option = page.getByRole("option", { exact: true, name: machine59 });
    await expect(option).toBeVisible();
    await expect(option.locator("[title]")).toHaveAttribute("title", machine59);
    const drawn = await option.boundingBox();
    const right = Math.round((drawn?.x ?? 0) + (drawn?.width ?? 0));
    expect(
      right,
      `the machine option ends at ${right}px in a ${viewport}px viewport`
    ).toBeLessThanOrEqual(viewport);
    await assertPageFits(page);

    // And picking it filters by that whole name while the trigger keeps its own width, and the
    // row's chip that names the pick leaves the page as wide as the screen.
    await option.click();
    await expect(machine).toHaveText("Machine · 1");
    await page.keyboard.press("Escape");
    await expect(page.getByRole("listbox")).toHaveCount(0);
    await closeControlPanel(page);
    await expect(shownAgentRows(page)).toHaveCount(1);
    await expect(agentRow(page, onLongMachine.session_id)).toBeVisible();
    await assertPageFits(page);
  } finally {
    await context.close();
    await setLiveSessions([]);
  }
});

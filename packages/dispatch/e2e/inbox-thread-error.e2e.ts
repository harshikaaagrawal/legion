/** @stack real the server lists the seeded asks and threads, answers the reader's thread read once
 *  the row's route lets it through, and writes the live event of a session's new reply that makes
 *  the page read the reader's threads again */
import { setLiveSessions } from "./agents";
import { createAsk, createComment, createIssue, createProject } from "./api";
import { inboxList, selectedRow, selectRow } from "./inbox-pane";
import { emptyState } from "./inbox-search";
import {
  agentRowId,
  asSession,
  holdReadMarks,
  replyRowId,
  seedAgentThread,
  seedCommentThread,
  THREAD_SESSION,
} from "./inbox-threads";
import { drawnIds } from "./inbox-view";
import { READING_PANE_WIDTH } from "./reading-pane";
import { answeredPost, refusePosts, WRITE_REFUSED } from "./sends";
import { expect, type Page, test } from "./test";

/**
 * In each Inbox view whose rows include threads, a thread read
 * (`GET /api/v1/me/replies?state=inbox`) that the server refuses after its retries makes the list
 * say that the replies could not be loaded, never draw the empty state, and keep the ask rows the
 * asks read gave. Once a later thread read answers, the thread rows draw and the line goes.
 *
 * Run it alone from `packages/dispatch`:
 *
 *     bun run e2e -- e2e/inbox-thread-error.e2e.ts --project=chromium
 *
 * Everything here is made up: this repository is public, so nothing names a real person, host or
 * project.
 */

/** What the list says where the thread read was refused (`THREADS_REFUSED_TEXT`, Inbox.tsx). */
const REFUSED_TEXT = "Could not load your replies.";

/** The views of the Inbox read (`state=inbox`) whose rows include threads: the whole list, each
 *  thread kind alone, and the old Replies address, which lands on the Reply rows (`/?type=reply`). */
const VIEWS = ["/", "/?type=reply", "/?type=agent", "/replies"] as const;
type View = (typeof VIEWS)[number];

/** What `seed` wrote, as the list's row ids (`data-inbox-row`). */
interface Seeded {
  /** The open asks' rows: a bare ask id each. */
  readonly asks: readonly string[];
  /** The Agent rows: `agent:` and the reader's message id. */
  readonly agents: readonly string[];
  /** The Reply rows: `reply:` and the root comment's id. */
  readonly replies: readonly string[];
  /** The first Reply thread, which the session answers again to make the page read anew. */
  readonly thread: { readonly issueKey: string; readonly rootId: string };
}

/**
 * Three open asks from the session, each on its own issue, and four of the reader's threads: two
 * comment threads the session answered (Reply rows) and two one-off messages to it with a reply
 * each (Agent rows). The issue titles share no word, since the server refuses a title too like
 * one it holds (409 `POSSIBLE_DUPLICATE`).
 */
async function seed(): Promise<Seeded> {
  await setLiveSessions([THREAD_SESSION]);
  await createProject({ key: "CORE", name: "Core" });
  const asks: string[] = [];
  for (const title of ["Lease handover", "Retry budget", "Quota ceiling"]) {
    const issue = await createIssue({ project: "CORE", title });
    const ask = await createAsk(
      issue.key,
      { question: `${title}: what is the rule?` },
      asSession()
    );
    asks.push(ask.id);
  }
  const audit = await createIssue({ project: "CORE", title: "Audit clock" });
  const auditRoot = await seedCommentThread(
    audit.key,
    "Please fix the flaky clock test.",
    "Done: the clock test is green."
  );
  const digest = await createIssue({ project: "CORE", title: "Weekly digest" });
  const digestRoot = await seedCommentThread(
    digest.key,
    "When does the digest go out?",
    "Mondays at nine."
  );
  const agents = [
    await seedAgentThread({ body: "What is the rollout status?", replies: ["Green."] }),
    await seedAgentThread({ body: "Is the mirror caught up?", replies: ["Caught up."] }),
  ];
  return {
    agents: agents.map(agentRowId),
    asks,
    replies: [auditRoot, digestRoot].map(replyRowId),
    thread: { issueKey: audit.key, rootId: auditRoot },
  };
}

/** The rows `view` lists of the seed, sorted: while the thread read is refused, and once a read
 *  answers. A Type narrowed to a thread kind lists no ask, so only `/` keeps rows through the
 *  refusal. */
function listedRows(view: View, seeded: Seeded): { refused: string[]; answered: string[] } {
  switch (view) {
    case "/":
      return {
        answered: [...seeded.asks, ...seeded.replies, ...seeded.agents].sort(),
        refused: [...seeded.asks].sort(),
      };
    case "/?type=agent":
      return { answered: [...seeded.agents].sort(), refused: [] };
    case "/?type=reply":
    case "/replies":
      return { answered: [...seeded.replies].sort(), refused: [] };
  }
}

/** What the Inbox shows, read for a poll that compares all three at once: whether its list holds
 *  the alert that the replies could not be loaded, the empty state's text anywhere on the page
 *  (none where it is not drawn), and the rows the list holds, sorted. No read waits for its
 *  element, so a poll sees the page as it stands. */
async function listState(page: Page) {
  const list = inboxList(page);
  const [empty, refused, rows] = await Promise.all([
    emptyState(page).allInnerTexts(),
    list.getByRole("alert").filter({ hasText: REFUSED_TEXT }).isVisible(),
    drawnIds(list),
  ]);
  return { empty, refused, rows: rows.sort() };
}

for (const view of VIEWS) {
  // SLOW(>=2s): seeds three asks and four threads, then waits out the refused read's two retries
  // and the read the live event of a new reply starts.
  test(`a refused thread read on ${view} says the replies could not load, and a later read draws them`, async ({
    page,
  }) => {
    const seeded = await seed();
    const rows = listedRows(view, seeded);
    // Every request for the reader's threads is answered 500, so each read of them fails after
    // its retries; the reads of the Inbox list itself are counted.
    let inboxReads = 0;
    try {
      await page.route(
        (url) => url.pathname === "/api/v1/me/replies",
        async (route) => {
          const url = new URL(route.request().url());
          if (url.searchParams.get("state") === "inbox") inboxReads += 1;
          await route.fulfill({
            body: '{"code":"TEST_REFUSED","error":"test refusal"}',
            contentType: "application/json",
            status: 500,
          });
        }
      );
      await page.goto(view);
      await expect
        .poll(() => listState(page), {
          message: `${view}: a refused thread read says so, draws no empty state, keeps the asks`,
        })
        .toEqual({ empty: [], refused: true, rows: rows.refused });
      // The first read and `queryRetry`'s two retries: the line came after the retries ran.
      expect(inboxReads, "the refused thread reads").toBeGreaterThanOrEqual(3);

      // The server answers again, and the session writes in the reader's first Reply thread:
      // the live event of that reply names the reader (`thread_logins`), so the page reads its
      // threads again (`movesInboxThreads`, web/src/api/event-refresh.ts).
      await page.unrouteAll({ behavior: "ignoreErrors" });
      await createComment(
        seeded.thread.issueKey,
        { body: "The clock test stayed green overnight.", reply_to: seeded.thread.rootId },
        asSession()
      );
      await expect
        .poll(() => listState(page), {
          message: `${view}: a thread read that answers draws the threads and takes the line away`,
        })
        .toEqual({ empty: [], refused: false, rows: rows.answered });
    } finally {
      await page.unrouteAll({ behavior: "ignoreErrors" });
    }
  });
}

// SLOW(>=2s): seeds three asks and four threads, waits out the refused read's two retries, and
// waits on two dismisses the route refuses.
test("a refused thread read keeps its line through a refused dismiss whose rollback lands while a read is out and a dismiss that cancels that read", async ({
  page,
}) => {
  const seeded = await seed();
  const [audit, digest] = seeded.replies;
  if (audit === undefined || digest === undefined) throw new Error("the seed wrote no Reply rows");
  const both = [audit, digest].sort();
  const held = Promise.withResolvers<void>();
  let holding = false;
  let inboxReads = 0;
  try {
    await page.setViewportSize({ height: 900, width: READING_PANE_WIDTH });
    await holdReadMarks(page);
    await page.goto("/?type=reply");
    await expect.poll(() => listState(page)).toEqual({ empty: [], refused: false, rows: both });
    // Each Inbox thread read is refused; while `holding` is set, it waits at the route first,
    // until `held` is resolved, so a read that reaches it stays out.
    await page.route(
      (url) => url.pathname === "/api/v1/me/replies",
      async (route) => {
        if (new URL(route.request().url()).searchParams.get("state") !== "inbox") {
          await route.fallback();
          return;
        }
        inboxReads += 1;
        if (holding) await held.promise;
        // A read the page gave up meanwhile has no request left to answer.
        await route
          .fulfill({
            body: '{"code":"TEST_REFUSED","error":"test refusal"}',
            contentType: "application/json",
            status: 500,
          })
          .catch(() => undefined);
      }
    );
    // Each dismiss waits at the route until `refuseDismisses` is called, and is refused; one sent
    // after that call is refused at once.
    const refuseDismisses = await refusePosts(page, "**/api/v1/me/inbox/dismiss");

    // A refetch refused after its retries draws the line over the rows the read answered before.
    await createComment(
      seeded.thread.issueKey,
      { body: "The clock test stayed green overnight.", reply_to: seeded.thread.rootId },
      asSession()
    );
    await expect.poll(() => listState(page)).toEqual({ empty: [], refused: true, rows: both });
    expect(inboxReads, "the refused thread reads").toBeGreaterThanOrEqual(3);

    // Dismiss the digest's row: its apply takes the row out by hand, and its request waits. The
    // column moves on to the audit thread.
    await selectRow(page, digest);
    const firstDismissSent = page.waitForRequest(
      (request) =>
        request.method() === "POST" &&
        new URL(request.url()).pathname === "/api/v1/me/inbox/dismiss"
    );
    await page.locator(`[data-inbox-dismiss="${digest}"]`).first().click();
    await page.mouse.move(0, 0);
    await firstDismissSent;
    await expect.poll(() => listState(page)).toEqual({ empty: [], refused: true, rows: [audit] });
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", audit);

    // The session answers in the audit thread. Its live event starts a thread read, which waits
    // while the dismiss is out, and the column draws the reply from the same event.
    holding = true;
    const readsBefore = inboxReads;
    await createComment(
      seeded.thread.issueKey,
      { body: "The clock test also passed on the slow runner.", reply_to: seeded.thread.rootId },
      asSession()
    );
    await expect(
      page.getByText("The clock test also passed on the slow runner.").first()
    ).toBeVisible();

    // Dispatch refuses the dismiss: its rollback writes the row back by hand while that read is
    // out, and the read goes on to the route, which holds it.
    const firstRefused = answeredPost(page, "/api/v1/me/inbox/dismiss", WRITE_REFUSED.status);
    refuseDismisses();
    await firstRefused;
    await expect(page.locator("[data-inbox-dismiss-refused]")).toContainText(WRITE_REFUSED.error);
    await expect.poll(() => inboxReads).toBeGreaterThan(readsBefore);
    await expect.poll(() => listState(page)).toEqual({ empty: [], refused: true, rows: both });

    // Dismiss the audit row: its apply gives up the read still out before it writes, and Dispatch
    // refuses this dismiss too. No thread read has answered since the refusal, so the line stands.
    await selectRow(page, audit);
    const secondRefused = answeredPost(page, "/api/v1/me/inbox/dismiss", WRITE_REFUSED.status);
    await page.locator(`[data-inbox-dismiss="${audit}"]`).first().click();
    await page.mouse.move(0, 0);
    await secondRefused;
    await expect(page.locator("[data-inbox-dismiss-refused]")).toContainText(WRITE_REFUSED.error);
    await expect
      .poll(() => listState(page), {
        message: "a read given up after a write by hand and a refused dismiss keep the line",
      })
      .toEqual({ empty: [], refused: true, rows: both });
  } finally {
    held.resolve();
    await page.unrouteAll({ behavior: "ignoreErrors" });
  }
});

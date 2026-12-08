import type { DispatchWriting, DispatchWritingBox } from "@legion/contracts";

import { CONTROL_LABELS } from "../web/src/features/issue-page/page-words";
import { REF_PICKER_WORDS } from "../web/src/features/refs/ref-picker";
import { agentRow, type FakeSession, issueOption } from "./agents";
import {
  answerAsk,
  createPriority,
  editArtifact,
  getArtifactText,
  listPriorities,
  publishAgentStreamFrame,
  requestApproval,
} from "./api";
import { pressMenuItem, startAskBack } from "./ask-card";
import {
  barAction,
  composer,
  documentEditor,
  marginCard,
  openSpec,
  selectEditorText,
} from "./editor";
import { listTrigger } from "./filters";
import { askCard, inboxPane, inboxRow, selectRow } from "./inbox-pane";
import { replyRowId } from "./inbox-threads";
import { expectIssuePageDrawn, focusRow } from "./issue-page-g";
import { withIssuePage } from "./issue-page-option";
import { openedRecord, recordBox, recordEntry, threadsPath } from "./issue-page-threads";
import {
  commentField,
  expectPickerArrowWalk,
  highlightedRow,
  pickerRows,
  pickReference,
  refPicker,
} from "./ref-picker";
import { expectIssueReference } from "./reference-surfaces";
import { sessionIds } from "./session-ids";
import { type Browser, expect, type Locator, type Page } from "./test";
import { asUser } from "./users";
import {
  ANCHOR,
  type BoxWorld,
  type BoxWorldOptions,
  type CommentRecipients,
  coveredBoxes,
  DOOR_ROWS,
  expectDeliveryClaim,
  expectDescription,
  expectOffIssuePerson,
  expectSend,
  heldRow,
  heldRows,
  keyboardOnly,
  NO_MATCH,
  OFF_ISSUE_PERSON,
  QUERY,
  rowsOfBox,
  SCROLL_QUERY,
  SCROLL_ROWS,
  SESSION,
  SESSION_MENTION,
  type SendBox,
  seedArchitecture,
  seedWritingBoxes,
  startHolding,
  walkBox,
} from "./writing-boxes";

/**
 * How each writing box is reached and driven, and the test one box is held to: the body of every
 * row of `e2e/writing-surfaces.e2e.ts` and of the box rows of `e2e/answer-parties.bus.e2e.ts`.
 *
 * A module of its own rather than a part of either spec, because both run the same test with the
 * same driver and Playwright refuses a spec that imports another ("test file ... should not
 * import test file ...", `loadFileSuites` of its runner): the boxes whose answer goes by the bus
 * (`BUS_BOXES`, e2e/writing-boxes.ts) run in `chromium-bus`, whose stack has a bus, and every
 * other box in the default projects, each over one copy of what driving it means.
 */

/** Check the description, off-issue person lookup and delivery of this writing box. */
async function expectRow(
  page: Page,
  field: Locator,
  box: DispatchWritingBox,
  write: DispatchWriting,
  send?: SendBox,
  recipients?: CommentRecipients
): Promise<void> {
  await expectDescription(page, field, box, write);
  await expectOffIssuePerson(field);
  await expectDeliveryClaim(field, box, write, send, recipients);
}

/** How one box is reached and driven. `seed` runs before the browser opens. */
interface Driver {
  readonly extraSessions?: readonly FakeSession[];
  readonly seed?: (world: BoxWorld) => Promise<void>;
  readonly drive: (page: Page, world: BoxWorld) => Promise<void>;
}

/** The dialog's other recipient, whose title does not match the shared picker query. */
const BROADCAST_RECIPIENT: FakeSession = {
  capabilities: ["aside", "btw", "steer"],
  dir: "/srv/checker",
  machine_id: "box-checker",
  roles: [],
  session_id: sessionIds.tester,
  title: "Checker",
};

/** Opens the margin's composer of `kind` over the spec's anchor paragraph. */
async function marginComposer(page: Page, kind: "Comment" | "Suggest" | "Ask"): Promise<Locator> {
  await selectEditorText(page, ANCHOR);
  await barAction(page, kind);
  return composer(page);
}

/** The margin's own thread, expanded beside the document. */
async function openMarginCard(page: Page, id: string): Promise<Locator> {
  const card = marginCard(page, id);
  await card.getByRole("button", { expanded: false }).first().click();
  await expect(card).toHaveAttribute("aria-expanded", "true");
  return card;
}

/** The Send of the comment composer in `scope` that draws the box named `box`. Every
 *  `MentionComposer` is a form named `Comment composer`, and a thread card expanded beside the
 *  box draws one of its own, whose box is its Reply, so the form is narrowed to the one holding
 *  this box. The form's submit is named for its write, which is Send for a comment and for a
 *  suggestion alike. */
function composerSend(
  page: Page,
  box: "Comment" | "Reason" | "Reply",
  scope: Page | Locator = page
): Locator {
  return scope
    .getByRole("form", { name: "Comment composer" })
    .filter({ has: page.getByRole("textbox", { exact: true, name: box }) })
    .getByRole("button", { exact: true, name: "Send" });
}

/** The decision the Decisions panel's box changes: the heading of an agent's `decision` block in
 *  the spec's `## Decisions` part, which the form the change is written in is named after
 *  (`ChangeComposer`). */
const DECISION = "Store notices in a table";

const DRIVERS: Partial<Record<DispatchWritingBox, Driver>> = {
  "agent-live-composer": {
    drive: async (page, world) => {
      const sent: string[] = [];
      page.on("request", (request) => {
        if (new URL(request.url()).pathname.endsWith("/messages") && request.method() === "POST") {
          sent.push(request.url());
        }
      });
      await page.goto(`/agents/${SESSION.session_id}/live`);
      const field = page.getByTestId("agent-composer").locator("textarea");
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "agent-live-composer", "agent-message");
      // Enter took the row; nothing was sent by it.
      expect(sent, "Enter on a picker row sent a message").toEqual([]);
      // The `/` door is still the session's own commands, beside the three reference doors.
      await field.fill("/");
      await expect(page.getByRole("listbox", { name: "Slash commands" })).toBeVisible();
      await field.fill("");
    },
    seed: async () => {
      await publishAgentStreamFrame(
        SESSION.session_id,
        {
          frames: [
            {
              commands: [
                { description: "Compact the context", name: "compact", source: "builtin" },
              ],
              kind: "commands",
              seq: 1,
              v: 1,
            },
          ],
          session_id: SESSION.session_id,
          v: 1,
        },
        "replay"
      );
    },
  },
  "agents-row-composer": {
    drive: async (page, world) => {
      await page.goto("/agents");
      const row = agentRow(page, SESSION.session_id);
      await row.getByRole("button", { exact: true, name: SESSION.title }).click();
      const field = row.getByRole("textbox", { name: "Comment" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      // With no issue picked the write is a message to the session, which names no issue and so
      // lists everyone who has signed in.
      await expectRow(page, field, "agents-row-composer", "agent-message");
      await row.getByRole("button", { name: "Choose issue" }).click();
      // The issue pick is the shared list (`components/MultiSelect.tsx`): its options read as the
      // issue's key and title, and a click on one picks it (`issueOption`).
      await issueOption(row, world.host).click();
      await expectRow(page, field, "agents-row-composer", "comment", () =>
        composerSend(page, "Comment", row).click()
      );
      // The send has landed once the box holds the issue's own mention of the session again: the
      // composer clears its draft to that seed as it calls `onSent`, which ends any reply. Reply
      // is pressed only then, so the landing cannot take back the reply it starts.
      await expect(field).toHaveValue(`${SESSION_MENTION} `);
      // The reply under the message the row shows goes to that thread's target.
      await row.getByRole("button", { exact: true, name: "Reply" }).first().click();
      await expectRow(page, field, "agents-row-composer", "message-reply");
    },
  },
  "approval-reason": {
    drive: async (page, world) => {
      await page.goto(`/issues/${world.host}`);
      await page.getByRole("button", { name: "Request changes" }).click();
      const dialog = page.getByRole("dialog", { name: "Request changes" });
      const field = dialog.getByRole("textbox", { name: "Reason" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "approval-reason", "approval-reason");
    },
    seed: async (world) => {
      await requestApproval(
        world.spec,
        {},
        { actor: { id: SESSION.session_id, kind: "session" }, as: "agent" }
      );
    },
  },
  "architecture-reason": {
    drive: async (page, world) => {
      await page.goto("/projects/CORE/architecture");
      await page
        .getByRole("button", { name: /unassigned$/ })
        .first()
        .click();
      const unassigned = page.getByTestId("unassigned-list");
      await unassigned.getByRole("button", { name: `Not architectural…` }).first().click();
      const field = page.getByRole("textbox", { name: `Why ${world.host} is not architectural` });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "architecture-reason", "architecture-reason");
    },
    seed: async () => {
      await seedArchitecture();
    },
  },
  // The ask card's one box, whose answer reaches the party it names by the outbox alone, so its
  // test runs on a stack with a bus (`BUS_BOXES`, e2e/writing-boxes.ts). A question back is a
  // comment on the ask and leaves it open, where an answer closes it, so the question back is
  // sent first and the answer last.
  "ask-answer": {
    drive: async (page, world) => {
      await page.goto("/");
      const card = await askCard(page, world.ask);
      const field = card.locator("[data-ask-answer]");
      await expect(field).toBeVisible();
      await walkBox(field, world);
      // A question back is a comment. Assert that the listener gets one copy.
      await keyboardOnly(field);
      await pickReference(field, `@${QUERY}`, new RegExp(`^${SESSION.title}`));
      await field.press("End");
      const back = " which window does it replay?";
      await field.pressSequentially(back);
      const body = `${SESSION_MENTION}${back}`;
      await expect(field).toHaveValue(body);
      // Ask back from the split button's menu keeps the text, and its action then sends it.
      await startAskBack(card);
      await expectSend("ask-answer", "ask-back", body, () =>
        card.locator("[data-ask-action]").click()
      );
      // The question back has landed once the box is empty again: the card clears the draft as
      // the comment is taken. The answer is written only then, so that landing cannot clear it.
      await expect(field).toHaveValue("");
      // One box, two writes: the reader chooses there whether it answers or asks back. The field
      // itself is handed the `ask-answer` row (`AskCard.tsx`, `writing={dispatchWritingBox(
      // "ask-answer", "ask-answer")}`), so that row's claim is the one its party list draws, and
      // Answer is the send its delivery is held to on the bus (`expectBusSend`). The words a
      // delivering row writes end in a question mark (`DELIVERED_WORDS`), so Answer first offers
      // the choice a question-shaped draft gets, and the answer is sent by its "Answer with it
      // anyway".
      await expectRow(page, field, "ask-answer", "ask-answer", async () => {
        await card.getByRole("button", { exact: true, name: "Answer" }).click();
        await card.getByRole("button", { exact: true, name: "Answer with it anyway" }).click();
      });
    },
  },
  "ask-decline-note": {
    drive: async (page, world) => {
      await page.goto("/");
      const card = await askCard(page, world.ask);
      await pressMenuItem(card, "decline");
      const dialog = page.getByRole("dialog", { name: "Decline to answer" });
      const field = dialog.getByRole("textbox", { name: "Note (optional)" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "ask-decline-note", "ask-decline");
    },
  },
  "ask-option-description": {
    drive: async (page, world) => {
      await openSpec(page, world.host, ANCHOR);
      const form = await marginComposer(page, "Ask");
      const field = form.getByRole("textbox", { name: "Option 1 description" });
      await walkBox(field, world);
      await expectRow(page, field, "ask-option-description", "ask");
    },
  },
  "ask-option-label": {
    drive: async (page, world) => {
      await openSpec(page, world.host, ANCHOR);
      const form = await marginComposer(page, "Ask");
      const field = form.getByRole("textbox", { name: "Option 1 label" });
      await walkBox(field, world);
      await expectRow(page, field, "ask-option-label", "ask");
      // Enter took the picker's row rather than adding the option Enter adds here.
      await expect(form.getByRole("textbox", { name: "Option 2 label" })).toHaveCount(0);
    },
  },
  "ask-thread-reply": {
    drive: async (page, world) => {
      // The answered ask's own thread, which the Conversation draws behind `Write a reply`:
      // the reply form belongs to an ask somebody has answered (`AskReplyComposer`).
      await page.goto(`/issues/${world.host}/conversation`);
      const turn = page.locator(`[data-turn="ask:${world.ask}"]`);
      await turn.getByRole("button", { exact: true, name: "Write a reply" }).click();
      const field = turn.getByRole("textbox", { name: "Reply" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "ask-thread-reply", "comment", () =>
        turn.getByRole("button", { exact: true, name: "Reply" }).click()
      );
    },
    seed: async (world) => {
      await answerAsk(world.ask, { expected_edited_at: null, selected: ["Ship"] });
    },
  },
  broadcast: {
    drive: async (page, world) => {
      await page.goto("/agents");
      await page.getByRole("checkbox", { name: `Select ${SESSION.title} for broadcast` }).check();
      const region = page.getByRole("region", { name: "Broadcast" });
      const field = region.getByRole("textbox", { name: "Broadcast message" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "broadcast", "broadcast");

      await page.goto("/");
      await page.getByRole("button", { exact: true, name: "New message" }).click();
      const dialog = page.getByRole("dialog", { name: "New message" });
      await listTrigger(dialog, "Recipients").click();
      const recipients = page.getByRole("listbox", { name: "Recipients options" });
      await recipients.getByRole("option", { exact: true, name: SESSION.title }).click();
      await recipients
        .getByRole("option", { exact: true, name: BROADCAST_RECIPIENT.title })
        .click();
      await page.keyboard.press("Escape");
      await expect(recipients).toHaveCount(0);
      await dialog.getByRole("button", { name: "Choose issue" }).click();
      await issueOption(dialog, world.host).click();
      const comment = dialog.getByRole("textbox", { name: "Broadcast message" });
      await walkBox(comment, world);
      // Both sessions take BTW, so `compositionDelivery` defaults to it and `sendIssueComment`
      // chooses it for every mention.
      await expect(listTrigger(dialog, "Delivery mode")).toHaveAccessibleName("Delivery mode BTW");
      await expectRow(
        page,
        comment,
        "broadcast",
        "comment",
        () => dialog.getByRole("button", { exact: true, name: "Send to 2" }).click(),
        { mode: "btw", sessionIds: [SESSION.session_id, BROADCAST_RECIPIENT.session_id] }
      );
    },
    extraSessions: [BROADCAST_RECIPIENT],
  },
  "conversation-composer": {
    drive: async (page, world) => {
      await page.goto(`/issues/${world.host}/conversation`);
      const field = commentField(page);
      await walkBox(field, world);
      await expectRow(page, field, "conversation-composer", "comment", () =>
        composerSend(page, "Comment").click()
      );
      // The docked box stays after a send, and clears its draft as it calls `onSent`, which ends
      // any reply. The Reply below is pressed once the box is empty, so the landing cannot take
      // back the reply it starts.
      await expect(field).toHaveValue("");
      // A Reply under a message makes the same box answer that thread's target.
      await page
        .locator(`[data-turn="message:${world.message}"]`)
        .getByRole("button", { name: "Reply" })
        .first()
        .click();
      await expectRow(page, field, "conversation-composer", "message-reply");
    },
  },
  "create-issue-spec": {
    drive: async (page, world) => {
      await page.goto("/projects/CORE");
      await page
        .getByRole("complementary", { name: "Navigation" })
        .getByRole("button", { name: "New issue" })
        .click();
      const dialog = page.getByRole("dialog", { name: "Create issue" });
      const field = dialog.getByRole("textbox", { name: "Spec (optional)" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "create-issue-spec", "issue-spec");
    },
  },
  "decisions-change": {
    drive: async (page, world) => {
      await page.goto(`/issues/${world.host}/decisions`);
      await page.getByRole("button", { exact: true, name: "Change" }).first().click();
      const field = page.getByRole("textbox", { name: "Your change" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "decisions-change", "comment", () =>
        page
          .getByRole("form", { name: `Change ${DECISION}` })
          .getByRole("button", { exact: true, name: "Send change" })
          .click()
      );
    },
    seed: async (world) => {
      // An agent's decision waits for a person's review, so the panel offers its Change: the
      // agent writes it into the host's spec as decisions are written.
      await editArtifact(
        world.spec,
        {
          ops: [
            {
              after: "end",
              markdown: `## Decisions\n\n:::decision{#d-store}\n### ${DECISION}\n\nChosen for the simplest storage.\n:::\n`,
              op: "insert",
            },
          ],
          summary: "decided",
        },
        { actor: { id: SESSION.session_id, kind: "session" }, as: "agent" }
      );
    },
  },
  "document-body": {
    drive: async (page, world) => {
      // The document's other reader, open before the pick: what the editor writes reaches them
      // through the collaboration socket, as it reaches the document's stored text.
      const other = await page.context().newPage();
      await openSpec(other, world.host, ANCHOR);

      await openSpec(page, world.host, ANCHOR);
      const editor = documentEditor(page);
      const list = refPicker(page);
      /** Clears the line the caret is on, picker and all. */
      const clearLine = async () => {
        await page.keyboard.press("Escape");
        await page.keyboard.press("Shift+Home");
        await page.keyboard.press("Backspace");
        await expect(list).toHaveCount(0);
      };
      await editor.click();
      await keyboardOnly(editor);
      await page.keyboard.press("Control+End");
      await page.keyboard.press("Enter");
      await page.keyboard.type(SCROLL_QUERY);
      await expectPickerArrowWalk(editor, SCROLL_ROWS);
      await clearLine();
      for (const door of ["[[", "@", "#"] as const) {
        await page.keyboard.type(`${door}${QUERY}`);
        if (door === "#") {
          // Autosave can make this document's own issue match. Keep the target first.
          await expect.poll(async () => (await pickerRows(list))[0]).toBe(DOOR_ROWS[door][0]);
          expect((await pickerRows(list)).every((row) => row.startsWith("Issues: "))).toBe(true);
        } else {
          await expect
            .poll(() => pickerRows(list), { message: `the ${door} door's rows` })
            .toEqual(DOOR_ROWS[door]);
        }
        await clearLine();
      }
      await page.keyboard.type(`@${OFF_ISSUE_PERSON}`);
      await expect(
        list.locator('[data-ref-kind="person"]').filter({ hasText: OFF_ISSUE_PERSON })
      ).toBeVisible();
      await clearLine();

      // The pick lands at the caret, written through the editor's own transaction.
      await page.keyboard.type(" then deploy");
      await page.keyboard.press("Home");
      await page.keyboard.type(`Ship after #${QUERY}`);
      await expect.poll(async () => (await pickerRows(list))[0]).toBe(DOOR_ROWS["#"][0]);
      await expect(highlightedRow(list)).toContainText(world.target);
      await page.keyboard.press("Enter");
      const written = `Ship after dispatch://${world.target} then deploy`;
      await expect
        .poll(async () => (await getArtifactText(world.spec)).markdown, { timeout: 30_000 })
        .toContain(written);
      // The other reader has it, drawn as the status mark and the key of the issue it names, the
      // issue's title in its accessible name.
      await expect(documentEditor(other)).toContainText("Ship after");
      await expectIssueReference(
        documentEditor(other).locator(
          `a.dispatch-reference[data-dispatch-href="dispatch://${world.target}"]`
        ),
        { key: world.target, status: "triage", title: "Zephyr rollout" }
      );

      // A party picked with `@` is stored as the link that names it, not as the characters of
      // one: a document is read far outside this dashboard - `dispatch read`, an export, the Go
      // renderer - and only the link carries the party's name there (R4). The earlier shape
      // wrote the markdown as text, so the stored document held `\[Zephyr bot]\(dispatch://…)`
      // and every reader saw the brackets.
      await page.keyboard.press("Control+End");
      await page.keyboard.press("Enter");
      await page.keyboard.type(`Ask @${QUERY}`);
      await expect.poll(() => pickerRows(list)).toEqual(DOOR_ROWS["@"]);
      await page.keyboard.press("Enter");
      const mention = `Ask [@${SESSION.title}](dispatch://agent/${SESSION.session_id})`;
      await expect
        .poll(async () => (await getArtifactText(world.spec)).markdown, { timeout: 30_000 })
        .toContain(mention);
      // And the other reader sees the party's name, with no bracket of the address it carries.
      await expect(documentEditor(other)).toContainText(`Ask @${SESSION.title}`);
      await expect(documentEditor(other)).not.toContainText("](dispatch://agent/");
      await other.close();
      // The editor draws no party list, so the stored text and the other reader are its claim.
      heldRow("document-body", "document-text");
    },
  },
  "inbox-thread-reply": {
    drive: async (page, world) => {
      await page.goto("/");
      await selectRow(page, replyRowId(world.comment));
      const field = inboxPane(page).getByRole("textbox", { name: "Reply" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "inbox-thread-reply", "comment", () =>
        composerSend(page, "Reply", inboxPane(page)).click()
      );
      // The reply removes the row. Open it in Dismissed, where its own reply box is empty.
      await expect(inboxRow(page, replyRowId(world.comment))).toHaveCount(0);
      await page.goto("/?show=dismissed");
      await selectRow(page, replyRowId(world.comment));
      await expect(inboxPane(page).getByRole("textbox", { name: "Reply" })).toHaveValue("");
      await page.goto("/");
      await selectRow(page, replyRowId(world.message));
      const onMessage = inboxPane(page).getByRole("textbox", { name: "Reply" });
      await expect(onMessage).toBeVisible();
      await expectRow(page, onMessage, "inbox-thread-reply", "message-reply");
    },
  },
  // The new issue page's one box, at the foot of its outline, which a
  // reader gets once their `issue.page` is `outline` (`withIssuePage`). The line's name follows
  // what it writes, so it is reached by the attribute its form carries. It answers no ask
  // (`OutlineWriter.answer`), so it draws no answer field. An edit of the reader's own comment is
  // opened only by an Edit of that comment, which the page does not draw yet, so the list leaves
  // `comment-edit` uncovered until such an Edit is under the box.
  "issue-page-composer": {
    drive: async (page, world) => {
      await withIssuePage(page.context(), "alice");
      await page.goto(`/issues/${world.host}/conversation`);
      await expectIssuePageDrawn(page);
      const box = page.getByTestId("issue-composer");
      const field = box.locator("[data-issue-composer] textarea");
      await expect(field).toBeVisible();
      // With no target the line writes on the issue: a comment while Comment is pressed, as it
      // is at first, sent with the line's own Send, and a question once Question is.
      await walkBox(field, world);
      await expectRow(page, field, "issue-page-composer", "comment", () =>
        box.getByRole("button", { exact: true, name: CONTROL_LABELS.send }).click()
      );
      // The box stays at the foot after a send, and clears its draft as the comment lands.
      await expect(field).toHaveValue("");
      const question = box.locator('[data-composer-kind="ask"]');
      await question.click();
      await expect(question).toHaveAttribute("aria-pressed", "true");
      await expectRow(page, field, "issue-page-composer", "ask");
      // `r` on the reader's own message aims the line at a reply in that thread, which goes to
      // the thread's target. A target takes no kind, so Question left pressed makes no ask of it.
      await focusRow(page, world.message);
      await page.keyboard.press("r");
      await expect(field).toBeFocused();
      await expectRow(page, field, "issue-page-composer", "message-reply");
    },
  },
  "margin-comment-edit": {
    drive: async (page, world) => {
      await openSpec(page, world.host, ANCHOR);
      const card = await openMarginCard(page, world.anchored);
      await card.getByRole("button", { exact: true, name: "Edit" }).click();
      const field = card.getByRole("textbox", { name: "Edit comment" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "margin-comment-edit", "comment-edit");
    },
  },
  "margin-composer": {
    drive: async (page, world) => {
      await openSpec(page, world.host, ANCHOR);
      const comment = await marginComposer(page, "Comment");
      const body = comment.getByRole("textbox", { exact: true, name: "Comment" });
      await walkBox(body, world);
      await expectRow(page, body, "margin-composer", "comment", () =>
        composerSend(page, "Comment").click()
      );
      // A send closes the margin's composer once it lands, and the selection bar refuses a new
      // compose while the document's compose is still out; so the next kind is opened over the
      // anchor afresh, once this box is gone.
      await expect(body).toBeHidden();

      const suggestion = await marginComposer(page, "Suggest");
      const reason = suggestion.getByRole("textbox", { name: "Reason" });
      // A suggestion goes with its replacement or not at all, so its send writes one first. The
      // Reason box is the one that delivers, and the frame carries the reason's words alone.
      await expectRow(page, reason, "margin-composer", "suggestion", async () => {
        await suggestion
          .getByRole("textbox", { name: "Replacement" })
          .fill("The anchor paragraph, reworded.");
        await composerSend(page, "Reason").click();
      });
      // The suggestion's send closes the composer as the comment's did.
      await expect(reason).toBeHidden();

      const ask = await marginComposer(page, "Ask");
      const question = ask.getByRole("textbox", { name: "Question" });
      await expectRow(page, question, "margin-composer", "ask");
    },
  },
  "margin-thread-reply": {
    drive: async (page, world) => {
      await openSpec(page, world.host, ANCHOR);
      const card = await openMarginCard(page, world.anchored);
      const field = card
        .getByRole("form", { name: "Comment composer" })
        .getByRole("textbox", { name: "Reply" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "margin-thread-reply", "comment", () =>
        composerSend(page, "Reply", card).click()
      );
    },
  },
  "phone-thread-composer": {
    drive: async (page, world) => {
      await page.setViewportSize({ height: 844, width: 390 });
      await page.goto(`/issues/${world.host}/conversation`);
      const card = page.locator(`[data-turn="comment:${world.comment}"]`);
      await card.getByRole("button", { name: "Expand thread" }).click();
      const thread = page.getByRole("dialog", { name: "Thread" });
      await expect(thread).toBeVisible();
      // The thread's own Reply, named exactly: the card's reply composer the thread opens with
      // has a `Cancel reply` control, which a substring match takes first, and which closes the
      // thread, leaving the conversation's composer at the foot of the page as the one `Comment`
      // box a page-wide read finds. Reply docks the thread's composer, this box, in the dialog.
      await thread.getByRole("button", { exact: true, name: "Reply" }).click();
      const field = thread.getByRole("textbox", { exact: true, name: "Comment" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "phone-thread-composer", "comment", () =>
        composerSend(page, "Comment", thread).click()
      );
    },
  },
  // A priority belongs to no issue, so its box is on the priority's own page rather than the
  // world's host, and lists everyone who has signed in. The description is drawn in the documents'
  // editor (`PriorityDescription`), which hosts the picker as a document's body does, so the box
  // is driven by the keyboard as that body is, and its pick is read in the priority's stored
  // description. An unwritten description reads as the prompt above the empty editor.
  "priority-description": {
    drive: async (page, world) => {
      const priority = await createPriority({ owner: "alice", title: "Keep one build" });
      await page.goto(`/priorities/${priority.id}`);
      await expect(page.getByText("No description is written. Write one below.")).toBeVisible();
      const editor = page.getByRole("textbox", { exact: true, name: "Description" });
      const list = refPicker(page);
      /** Clears the line the caret is on, picker and all. */
      const clearLine = async () => {
        await page.keyboard.press("Escape");
        await page.keyboard.press("Shift+Home");
        await page.keyboard.press("Backspace");
        await expect(list).toHaveCount(0);
      };
      await editor.click();
      await keyboardOnly(editor);
      await page.keyboard.type(SCROLL_QUERY);
      await expectPickerArrowWalk(editor, SCROLL_ROWS);
      await clearLine();
      for (const door of ["[[", "@", "#"] as const) {
        await page.keyboard.type(`${door}${QUERY}`);
        await expect
          .poll(() => pickerRows(list), { message: `the ${door} door's rows` })
          .toEqual(DOOR_ROWS[door]);
        await clearLine();
      }
      // A priority's description is indexed by nothing, so a query nothing answers stays one
      // while the typing in it is stored.
      await page.keyboard.type(`[[${NO_MATCH}`);
      await expect(list.getByTestId("ref-picker-empty")).toHaveText(REF_PICKER_WORDS.empty);
      await clearLine();
      await page.keyboard.type(`@${OFF_ISSUE_PERSON}`);
      await expect(
        list.locator('[data-ref-kind="person"]').filter({ hasText: OFF_ISSUE_PERSON })
      ).toBeVisible();
      await clearLine();

      // The pick lands at the caret, written through the editor's own transaction, and is
      // written as the priority's description.
      await page.keyboard.type(" then deploy");
      await page.keyboard.press("Home");
      await page.keyboard.type(`Ship after #${QUERY}`);
      await expect.poll(() => pickerRows(list)).toEqual(DOOR_ROWS["#"]);
      await expect(highlightedRow(list)).toContainText(world.target);
      await page.keyboard.press("Enter");
      const written = `Ship after dispatch://${world.target} then deploy`;
      await expect
        .poll(
          async () =>
            (await listPriorities()).priorities?.find((row) => row.id === priority.id)
              ?.description ?? "",
          { timeout: 30_000 }
        )
        .toContain(written);
      // The editor draws no party list and its write delivers nothing, so the stored text is
      // its claim.
      heldRow("priority-description", "priority-description");
    },
  },
  "suggestion-replacement": {
    drive: async (page, world) => {
      await openSpec(page, world.host, ANCHOR);
      const form = await marginComposer(page, "Suggest");
      const field = form.getByRole("textbox", { name: "Replacement" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "suggestion-replacement", "suggestion");
    },
  },
  // Threads on the new issue page (dispatch://INFRA-5704), which a reader gets once their
  // `issue.page` is `outline` (`withIssuePage`): the reader's own comment thread opened at its
  // address, where the box at its foot writes a reply to its root and Edit opens the comment's
  // words in the editor.
  "threads-comment-edit": {
    drive: async (page, world) => {
      await withIssuePage(page.context(), "alice");
      await page.goto(threadsPath(world.host, world.comment));
      await expect(openedRecord(page)).toHaveAttribute("data-thread-record", world.comment);
      const entry = recordEntry(page, world.comment);
      await entry.getByRole("button", { exact: true, name: CONTROL_LABELS.edit }).click();
      const field = entry.getByRole("textbox", { name: "Edit comment" });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "threads-comment-edit", "comment-edit");
    },
  },
  "threads-reply": {
    drive: async (page, world) => {
      await withIssuePage(page.context(), "alice");
      await page.goto(threadsPath(world.host, world.comment));
      await expect(openedRecord(page)).toHaveAttribute("data-thread-record", world.comment);
      const box = recordBox(page, "foot");
      const field = box.getByRole("textbox", { exact: true, name: CONTROL_LABELS.reply });
      await expect(field).toBeVisible();
      await walkBox(field, world);
      await expectRow(page, field, "threads-reply", "comment", () =>
        composerSend(page, "Reply", box).click()
      );
    },
  },
};

/** The test of one covered box: the world seeded, the box's own driver run in a page signed in
 *  as alice, and the rows of the list its driver held held to the box's covered rows. `options`
 *  names the asker of the world's ask where the caller needs another (`seedWritingBoxes`). */
export async function driveWritingBox(
  browser: Browser,
  box: DispatchWritingBox,
  options: BoxWorldOptions = {}
): Promise<void> {
  // Both directions at once: a covered box with no driver fails here, and a driver for a box
  // the list does not cover fails every row.
  expect(Object.keys(DRIVERS).sort(), "the suite's boxes and the list's covered boxes").toEqual(
    [...coveredBoxes()].sort()
  );
  const driver = DRIVERS[box];
  if (driver === undefined) throw new Error(`no driver for ${box}`);
  expect(rowsOfBox(box).length, `${box} has no covered row`).toBeGreaterThan(0);

  const seeded = await seedWritingBoxes(
    driver.extraSessions === undefined
      ? options
      : { ...options, extraSessions: driver.extraSessions }
  );
  await driver.seed?.(seeded);
  const alice = await asUser(browser, "alice");
  startHolding();
  try {
    const page = await alice.newPage();
    await driver.drive(page, seeded);
  } finally {
    await alice.close();
  }
  // Every covered row of the box, a delivering one included, is one its driver held.
  expect(heldRows(), `${box}: the rows its driver held`).toEqual(
    rowsOfBox(box)
      .map((row) => `${box}/${row.write}`)
      .sort()
  );
}

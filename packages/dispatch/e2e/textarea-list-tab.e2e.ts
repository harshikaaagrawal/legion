/** @stack real
 * Dispatch stores or sends the actual Markdown written in each box, while a real browser
 * preserves native insertText undo and focus. */
import { getSentMessages } from "./agents";
import { getAsk, listComments } from "./api";
import { pressMenuItem } from "./ask-card";
import { barAction, openSpec, selectEditorText } from "./editor";
import { askCard } from "./inbox-pane";
import { withIssuePage } from "./issue-page-option";
import { refPicker } from "./ref-picker";
import { holdPosts } from "./sends";
import { expect, type Locator, type Page, test } from "./test";
import { ANCHOR, type BoxWorld, SESSION, seedWritingBoxes } from "./writing-boxes";

const boxes = [
  "comment",
  "reply",
  "ask answer",
  "decline note",
  "reason",
  "broadcast",
  "message",
  "agent live composer",
] as const;
type Box = (typeof boxes)[number];
const lists = [
  { kind: "bullet", parent: "- ", child: "- ", target: "- ", width: 2 },
  { kind: "numbered", parent: "10. ", child: "1. ", target: "11. ", width: 4 },
  { kind: "task", parent: "- [ ] ", child: "- [x] ", target: "- [ ] ", width: 2 },
] as const;

async function openBox(page: Page, world: BoxWorld, box: Box) {
  let field: Locator;
  let scope: Locator;
  if (box === "agent live composer") {
    await page.goto(`/agents/${SESSION.session_id}/live`);
    scope = page.getByTestId("agent-composer");
    field = scope.locator("textarea");
  } else if (box === "ask answer" || box === "decline note") {
    await page.goto("/");
    scope = await askCard(page, world.ask);
    if (box === "decline note") {
      // The card offers Decline to answer in the menu its split button's chevron opens.
      await pressMenuItem(scope, "decline");
      scope = page.getByRole("dialog", { name: "Decline to answer" });
      field = scope.getByRole("textbox", { name: "Note (optional)" });
    } else field = scope.locator("[data-ask-answer]");
  } else if (box === "broadcast") {
    await page.goto("/agents");
    await page.getByRole("checkbox", { name: `Select ${SESSION.title} for broadcast` }).check();
    scope = page.getByRole("region", { name: "Broadcast" });
    field = scope.getByRole("textbox", { name: "Broadcast message" });
  } else if (box === "message") {
    await withIssuePage(page.context(), "alice");
    await page.goto(`/issues/${world.host}/threads`);
    await page.getByRole("button", { exact: true, name: "New thread" }).click();
    await page.locator(`[data-thread-party="session:${SESSION.session_id}"]`).click();
    scope = page.locator('[data-thread-box="new"]');
    field = scope.getByRole("textbox", { exact: true, name: "Message" });
  } else if (box === "reply") {
    await openSpec(page, world.host, ANCHOR);
    const card = page.locator(`[data-margin-item="${world.anchored}"]`);
    await card.getByRole("button", { expanded: false }).first().click();
    scope = card.getByRole("form", { name: "Comment composer" });
    field = scope.getByRole("textbox", { exact: true, name: "Reply" });
  } else if (box === "reason") {
    await openSpec(page, world.host, ANCHOR);
    await selectEditorText(page, ANCHOR);
    await barAction(page, "Suggest");
    scope = page.getByRole("form", { name: "Comment composer" });
    field = scope.getByRole("textbox", { exact: true, name: "Reason" });
    await scope.getByRole("textbox", { name: "Replacement" }).fill("A revised anchor paragraph.");
  } else {
    await page.goto(`/issues/${world.host}/conversation`);
    scope = page.getByRole("form", { name: "Comment composer" });
    field = scope.getByRole("textbox", { exact: true, name: "Comment" });
  }
  await expect(field).toBeVisible();
  return { field, scope };
}

async function caret(field: Locator, at: number) {
  await field.focus();
  await field.evaluate((element, offset) => {
    if (!(element instanceof HTMLTextAreaElement)) throw new Error("Not a textarea");
    element.setSelectionRange(offset, offset);
  }, at);
}

async function expectCaret(field: Locator, at: number) {
  await expect(field).toBeFocused();
  expect(
    await field.evaluate((element) => {
      if (!(element instanceof HTMLTextAreaElement)) throw new Error("Not a textarea");
      return [element.selectionStart, element.selectionEnd];
    })
  ).toEqual([at, at]);
}

function strings(value: unknown): string[] {
  if (typeof value === "string") return [value];
  if (value === null || typeof value !== "object") return [];
  return Object.values(value).flatMap(strings);
}

for (const box of boxes) {
  for (const list of lists) {
    // SLOW(>=2s): Opens the real writing surface, edits and undoes lists, then reads its stored or delivered write.
    test(`${box}: ${list.kind} list keys, native undo, exit and sent Markdown`, async ({
      page,
    }, info) => {
      const world = await seedWritingBoxes();
      const { field, scope } = await openBox(page, world, box);
      const indent = " ".repeat(list.width);
      const source = `${list.parent}Parent\n${indent}${list.child}Child\n${list.target}Target`;
      const nested = source.replace(`\n${list.target}Target`, `\n${indent}${list.target}Target`);
      const at = source.indexOf("Target") + 3;
      await field.fill(source);
      await caret(field, at);
      await field.press("Tab");
      await expect(field).toHaveValue(nested);
      await expectCaret(field, at + list.width);
      await field.press("ControlOrMeta+z");
      await expect(field).toHaveValue(source);
      // Native undo restores the replaced range's selection. Place the next caret explicitly.
      await caret(field, at);
      await field.press("Tab");
      await field.press("Shift+Tab");
      await expect(field).toHaveValue(source);
      await expectCaret(field, at);
      await field.press("ControlOrMeta+z");
      await expect(field).toHaveValue(nested);
      await field.press("Shift+Tab");
      await expect(field).toHaveValue(source);

      // Neither boundary no-op lets the next typed letter reach a page shortcut.
      for (const [key, offset] of [
        ["Tab", source.indexOf("Parent") + 3],
        ["Shift+Tab", at],
      ] as const) {
        await caret(field, offset);
        await field.press(key);
        await expect(field).toHaveValue(source);
        await expectCaret(field, offset);
      }
      const subtree = `${source}\n${indent}${list.child}Descendant\n${indent}continuation`;
      const moved = `${nested}\n${indent}${indent}${list.child}Descendant\n${indent}${indent}continuation`;
      await field.fill(subtree);
      await caret(field, at);
      await field.press("Tab");
      await expect(field).toHaveValue(moved);
      await expectCaret(field, at + list.width);
      await field.press("Shift+Tab");
      await expect(field).toHaveValue(subtree);
      await field.press("ControlOrMeta+z");
      await expect(field).toHaveValue(moved);

      // Enter is still Send in the live composer. Its existing newline is Shift+Enter.
      await field.fill(`${list.parent}Parent`);
      await field.press("End");
      await field.press(box === "agent live composer" ? "Shift+Enter" : "Enter");
      await field.pressSequentially(list.target);
      await field.press("Shift+Tab");
      await expect(field).toHaveValue(`${list.parent}Parent\n${list.target}`);
      await expect(field).toBeFocused();
      await field.press("Tab");
      const nestedEmptyMarker = list.target.replace(/^\d+/, "1");
      await expect(field).toHaveValue(`${list.parent}Parent\n${indent}${nestedEmptyMarker}`);
      await expect(field).toBeFocused();

      for (const key of ["Tab", "Shift+Tab"]) {
        await field.fill("Plain text");
        await field.focus();
        await field.press(key);
        await expect(field).not.toBeFocused();
        await expect(field).toHaveValue("Plain text");
      }
      for (const key of ["Tab", "Shift+Tab"]) {
        await field.fill(source);
        await caret(field, at);
        await field.press("Control+m");
        await field.press(key);
        await expect(field).not.toBeFocused();
        await expect(field).toHaveValue(source);
      }
      if (box !== "message") {
        await field.fill("- Parent\n- ");
        await field.pressSequentially("@zephyr");
        await expect(refPicker(page).getByRole("option", { name: /^Zephyr bot/ })).toBeVisible();
        await field.press("Tab");
        const mention = `- Parent\n- [@${SESSION.title}](dispatch://agent/${SESSION.session_id})`;
        await expect(field).toHaveValue(box === "agent live composer" ? `${mention} ` : mention);
        await expect(field).toBeFocused();
      }
      if (box === "ask answer") {
        await scope.getByRole("radio", { exact: true, name: "Ship" }).check();
      }
      await field.fill(source);
      await caret(field, at);
      await field.press("Tab");
      await expect(field).toHaveValue(nested);
      await field.press("Shift+Tab");
      await expect(field).toHaveValue(source);
      await field.press("ControlOrMeta+z");
      await expect(field).toHaveValue(nested);
      // A rerender after blur must keep the browser's undo in React/assistant-ui's draft.
      await field.blur();
      await field.focus();
      await expect(field).toHaveValue(nested);
      await caret(field, at + list.width);
      await field.press("Shift+Tab");
      await expect(field).toHaveValue(source);
      await expectCaret(field, at);
      await field.press("Tab");
      await expect(field).toHaveValue(nested);
      await expectCaret(field, at + list.width);
      const screenshot = info.outputPath(`${box.replaceAll(" ", "-")}-${list.kind}.png`);
      await page.screenshot({ path: screenshot });
      await expectCaret(field, at + list.width);
      await info.attach("List edit", { contentType: "image/png", path: screenshot });
      const endpoint =
        box === "ask answer"
          ? `/asks/${world.ask}/answer`
          : box === "decline note"
            ? `/asks/${world.ask}/decline`
            : box === "broadcast"
              ? "/broadcasts"
              : box === "message" || box === "agent live composer"
                ? "/messages"
                : "/comments";
      const response = page.waitForResponse(
        (answer) =>
          answer.request().method() === "POST" && new URL(answer.url()).pathname.endsWith(endpoint)
      );
      await field.press(box === "agent live composer" ? "Enter" : "ControlOrMeta+Enter");
      expect((await response).ok()).toBe(true);
      if (box === "ask answer" || box === "decline note") {
        await expect.poll(async () => strings(await getAsk(world.ask))).toContain(nested);
      } else if (box === "broadcast" || box === "message" || box === "agent live composer") {
        await expect
          .poll(async () => (await getSentMessages()).map((sent) => sent.message))
          .toContain(nested);
      } else {
        await expect.poll(async () => strings(await listComments(world.host))).toContain(nested);
      }
    });
  }
}

// SLOW(>=2s): Opens a real comment and checks native maxlength boundaries without truncating its text.
test("list indentation respects maxLength without truncating text", async ({ page }) => {
  const world = await seedWritingBoxes();
  const { field } = await openBox(page, world, "comment");
  const source = "- Parent\n- Target";
  const nested = "- Parent\n  - Target";
  const at = source.indexOf("Target") + 3;
  await field.fill(source);
  await field.evaluate(
    (element, maximum) => element.setAttribute("maxlength", maximum),
    String(nested.length)
  );
  await caret(field, at);
  await field.press("Tab");
  await expect(field).toHaveValue(nested);
  await expectCaret(field, at + 2);

  await field.evaluate(
    (element, maximum) => element.setAttribute("maxlength", maximum),
    String(source.length)
  );
  await field.press("Shift+Tab");
  await expect(field).toHaveValue(source);
  await expectCaret(field, at);
  await field.press("Tab");
  await expect(field).toHaveValue(source);
  await expectCaret(field, at);
});

// SLOW(>=2s): Holds a real comment request while both Tab keys leave its frozen draft unchanged.
test("a held comment keeps list text and permits native Tab", async ({ page }) => {
  const world = await seedWritingBoxes();
  const { field, scope } = await openBox(page, world, "comment");
  const body = "- Parent\n- Target";
  await field.fill(body);
  const held = await holdPosts(page, `**/api/v1/issues/${world.host}/comments`);
  try {
    await field.press("ControlOrMeta+Enter");
    await expect.poll(held.posts).toBe(1);
    await expect(scope.locator('fieldset[aria-disabled="true"]')).toBeVisible();
    for (const key of ["Tab", "Shift+Tab"]) {
      await caret(field, body.indexOf("Target") + 3);
      await field.press(key);
      await expect(field).toHaveValue(body);
      await expect(field).not.toBeFocused();
    }
  } finally {
    held.release();
    await held.settled();
  }
  await expect.poll(async () => strings(await listComments(world.host))).toContain(body);
});

for (const box of ["decline note", "reason"] as const) {
  // SLOW(>=2s): Opens a dialog or anchored suggestion and checks its existing draft-close contract.
  test(`Escape keeps its existing close action in a list: ${box}`, async ({ page }) => {
    const world = await seedWritingBoxes();
    const { field } = await openBox(page, world, box);
    await field.fill("- Parent\n- Target");
    await field.press("Tab");
    await field.press("Escape");
    if (box === "decline note") {
      await expect(page.getByRole("dialog", { name: "Decline to answer" })).toHaveCount(0);
    } else {
      const confirmation = page.getByRole("alert").filter({ hasText: "Discard draft?" });
      await expect(confirmation).toBeVisible();
      await confirmation.getByRole("button", { exact: true, name: "Keep" }).click();
      await expect(field).toHaveValue("- Parent\n  - Target");
      await expect(field).toBeFocused();
    }
  });
}

// SLOW(>=2s): Arms the keyboard exit in a real comment, then presses another key or leaves the box.
test("the keyboard exit arms only the next key", async ({ page }) => {
  const world = await seedWritingBoxes();
  const { field } = await openBox(page, world, "comment");
  const source = "- Parent\n- Target";
  const nested = "- Parent\n  - Target";
  for (const between of ["a key", "leaving the box"] as const) {
    await field.fill(source);
    await caret(field, source.length);
    await field.press("Control+m");
    if (between === "a key") await field.press("ArrowLeft");
    else {
      await field.blur();
      await caret(field, source.length);
    }
    await field.press("Tab");
    await expect(field, between).toHaveValue(nested);
    await expect(field, between).toBeFocused();
  }
});

// SLOW(>=2s): Opens a real comment and moves a bare marker, with no space after it, in and out.
// Nested on the line after its parent's words, `-` is no list item to CommonMark but a heading's
// underline. Shift+Tab still outdents it, rather than letting the browser move the focus out.
test("Tab and Shift+Tab move a bare marker and keep the focus", async ({ page }) => {
  const world = await seedWritingBoxes();
  const { field } = await openBox(page, world, "comment");
  const source = "- Parent\n-";
  const nested = "- Parent\n  -";
  await field.fill(source);
  await caret(field, source.length);
  await field.press("Tab");
  await expect(field).toHaveValue(nested);
  await expectCaret(field, nested.length);
  await field.press("Shift+Tab");
  await expect(field).toHaveValue(source);
  await expectCaret(field, source.length);
});

// SLOW(>=2s): Opens the real decline dialog and presses Tab in plain text, outside any list.
// Outside a list, Tab moves from the note to Cancel.
test("decline note: Tab from plain text reaches Cancel", async ({ page }) => {
  const world = await seedWritingBoxes();
  const { field, scope } = await openBox(page, world, "decline note");
  await field.fill("Plain text");
  await field.focus();
  await field.press("Tab");
  await expect(scope.getByRole("button", { exact: true, name: "Cancel" })).toBeFocused();
});

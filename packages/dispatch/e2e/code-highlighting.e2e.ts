/** These rows read real code colours and clipboard text, document-room updates, indexed
 * search hits and streamed agent turns. A stub cannot prove these browser/process effects.
 * @stack real the document room's updates, the search index's hits and the agent stream's
 * turns, each drawn with its code coloured */
import { setLiveSessions } from "./agents";
import {
  createAsk,
  createComment,
  createIssue,
  createMessage,
  createProject,
  getArtifactText,
  publishAgentStreamFrame,
} from "./api";
import { codeSamples as samples } from "./code-samples";
import { documentEditor, openSpec, placeCaret } from "./editor";
import { modKey } from "./keyboard-palette";
import { frontLiveView } from "./live-views";
import {
  conversationTurn,
  expandedComment,
  referenceSession,
  SESSION_ID,
} from "./reference-surfaces";
import { expect, type Locator, type Page, test } from "./test";
import { asUser } from "./users";

/** What `watchPlainWrites` counted on the page. */
interface CodeWatch {
  plain: number;
  writes: number;
}

declare global {
  interface Window {
    codeWatch?: CodeWatch;
  }
}

const plain = 'literal <tag> & "quoted"\n  indented 😀 é';
const markdown = [
  "First `inline-one` paragraph.",
  "Second `inline-two` paragraph.",
  ...samples.map(([language, text]) => `\`\`\`${language}\n${text}\n\`\`\``),
  `\`\`\`nosuchlanguage\n${plain}\n\`\`\``,
  `\`\`\`\n${plain}\n\`\`\``,
  "```mermaid\ngraph TD\n  Start --> Finish\n```",
].join("\n\n");

async function checkCode(page: Page, scope: Locator): Promise<void> {
  for (const scheme of ["light", "dark"] as const) {
    await page.emulateMedia({ colorScheme: scheme });
    for (const [language, text] of samples) {
      const code = scope.locator(`pre[data-language="${language}"] > code`);
      await expect
        .poll(
          () =>
            code
              .locator(".proof-code-token")
              .evaluateAll(
                (spans) => new Set(spans.map((span) => getComputedStyle(span).color)).size
              ),
          `${language} in ${scheme}`
        )
        .toBeGreaterThan(1);
      expect(await code.textContent()).toBe(text);
    }
  }
  for (const selector of [
    'pre[data-language="nosuchlanguage"] > code',
    'pre:not([data-language]) > code, pre[data-language=""] > code',
  ]) {
    const code = scope.locator(selector);
    expect(await code.textContent()).toBe(plain);
    await expect(code.locator("span")).toHaveCount(0);
  }
  await expect(scope.locator("p > code").filter({ hasText: "inline-one" })).toHaveCount(1);
  await expect(scope.locator("p > code").filter({ hasText: "inline-two" })).toHaveCount(1);
  await expect(
    scope.getByRole("img", { name: "Rendered Mermaid diagram", exact: true })
  ).toBeVisible();
  // The browser copies each actual rendered block, not a reconstructed token string.
  for (const [language, text] of [...samples, ["nosuchlanguage", plain], ["", plain]] as const) {
    const selector =
      language === ""
        ? 'pre:not([data-language]) > code, pre[data-language=""] > code'
        : `pre[data-language="${language}"] > code`;
    const code = scope.locator(selector);
    await code.evaluate((element) => {
      if (document.activeElement instanceof HTMLElement) document.activeElement.blur();
      const selection = window.getSelection();
      const range = document.createRange();
      range.selectNodeContents(element);
      selection?.removeAllRanges();
      selection?.addRange(range);
    });
    await page.keyboard.press("Control+c");
    expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(text);
  }
}

for (const surface of ["document", "version", "comment", "ask", "message", "agent"] as const) {
  // SLOW(>=2s): draws sixteen grammars in two themes and copies each rendered block.
  test(`code keeps its text and language colours in a ${surface}`, async ({ page, context }) => {
    await context.grantPermissions(["clipboard-read", "clipboard-write"]);
    await createProject({ key: "CORE", name: "Core" });
    await setLiveSessions([referenceSession]);
    const issue = await createIssue({ project: "CORE", title: "Code languages", spec: markdown });
    let scope: Locator;
    if (surface === "document") {
      await openSpec(page, issue.key, "inline-one");
      scope = documentEditor(page);
    } else if (surface === "version") {
      await page.goto(`/issues/${issue.key}/artifact/spec?v=1`);
      scope = page.getByRole("region", { name: "Document version 1" });
    } else if (surface === "comment") {
      const comment = await createComment(issue.key, { body: markdown });
      await page.goto(`/issues/${issue.key}/conversation`);
      scope = await expandedComment(page, comment.id);
    } else if (surface === "ask") {
      const ask = await createAsk(issue.key, { question: markdown });
      await page.goto(`/issues/${issue.key}/asks/${ask.id}`);
      scope = page.getByTestId("main-content").getByTestId(`ask-${ask.id}`);
    } else if (surface === "message") {
      const message = await createMessage(issue.key, { body: markdown });
      await page.goto(`/issues/${issue.key}/conversation`);
      scope = conversationTurn(page, "message", message.id);
    } else {
      await publishAgentStreamFrame(
        SESSION_ID,
        {
          frames: [
            {
              kind: "message",
              message: {
                at: 1000,
                id: "code-turn",
                parts: [{ type: "text", text: markdown }],
                role: "assistant",
                streaming: false,
              },
              seq: 1,
              v: 1,
            },
          ],
          session_id: SESSION_ID,
          v: 1,
        },
        "replay"
      );
      await page.goto(`/agents/${SESSION_ID}/live`);
      scope = frontLiveView(page);
    }
    await checkCode(page, scope);
    expect((await getArtifactText(issue.primary_artifact_id)).markdown).toContain(samples[0][1]);
  });
}

// SLOW(>=2s): two document readers synchronize a typed edit and its saved version.
test("typing highlighted code saves only the edit and sends it to another reader", async ({
  browser,
  page,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    title: "Shared highlighted code",
    spec: markdown,
  });
  const bob = await asUser(browser, "bob");
  try {
    const reader = await bob.newPage();
    await openSpec(page, issue.key, "inline-one");
    await openSpec(reader, issue.key, "inline-one");
    const before = (await getArtifactText(issue.primary_artifact_id)).markdown;
    await placeCaret(page, "after", "#check answer");
    await page.keyboard.type(" + 1");
    await expect(documentEditor(reader).locator('pre[data-language="lean"]')).toContainText(
      "#check answer + 1"
    );
    await expect(
      documentEditor(page).locator('pre[data-language="lean"] .proof-code-token').last()
    ).toContainText("1");
    await expect
      .poll(async () => (await getArtifactText(issue.primary_artifact_id)).markdown)
      .toBe(before.replace("#check answer", "#check answer + 1"));
  } finally {
    await bob.close();
  }
});

/** Counts the writes to `root`'s subtree, and those after which the block `selector` names is on
 *  the page with no token span: a block drawn plain between two of its highlighted draws. */
async function watchPlainWrites(root: Locator, selector: string): Promise<void> {
  await root.evaluate((element, target) => {
    const watch = { plain: 0, writes: 0 };
    window.codeWatch = watch;
    new MutationObserver(() => {
      const block = element.querySelector(target);
      if (block === null) return;
      watch.writes += 1;
      if (block.querySelector(".proof-code-token") === null) watch.plain += 1;
    }).observe(element, { characterData: true, childList: true, subtree: true });
  }, selector);
}

async function plainWrites(page: Page): Promise<CodeWatch> {
  // The watch is installed before edits; absence means missing instrumentation, not unsettled UI.
  const watched = await page.evaluate(() => window.codeWatch);
  if (watched === undefined) throw new Error("no write watch was started on this page");
  return watched;
}

// SLOW(>=2s): a document opened in the editor, its Lean block highlighted, then typed in key by key.
test("typing in a highlighted block keeps its colours at every write to the page", async ({
  page,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    title: "Typing keeps colours",
    spec: markdown,
  });
  await openSpec(page, issue.key, "inline-one");
  const editor = documentEditor(page);
  const block = editor.locator('pre[data-language="lean"]');
  await expect(block.locator(".proof-code-token").first()).toBeAttached();
  await placeCaret(page, "after", "#check answer");
  await watchPlainWrites(editor, 'pre[data-language="lean"]');
  await page.keyboard.type(" + 1", { delay: 50 });
  await expect(block).toContainText("#check answer + 1");
  await expect(block.locator(".proof-code-token").last()).toContainText("1");
  const watched = await plainWrites(page);
  expect(watched.writes, "the observer saw the typed edits").toBeGreaterThan(0);
  expect(watched.plain, `${watched.plain} of ${watched.writes} writes left the block plain`).toBe(
    0
  );
});

// SLOW(>=2s): a comment found through the search palette, and its hit's code highlighted.
test("a search hit keeps the matched word marked inside highlighted code", async ({ page }) => {
  await page.emulateMedia({ colorScheme: "light" });
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Search in code", spec: "Spec." });
  const comment = await createComment(issue.key, {
    body: "Look here:\n\n```python\nzebrawombat = 42  # value\n```",
  });
  await page.goto("/");
  await expect(page.getByRole("button", { name: /^search/i })).toBeVisible();
  await page.locator("body").focus();
  await page.keyboard.press(`${await modKey(page)}+k`);
  const dialog = page.getByRole("dialog", { name: "Search" });
  await expect(dialog).toBeVisible();
  await page.getByRole("combobox", { name: "Search" }).fill("zebrawombat");
  const code = dialog
    .locator(`#search-option-comment-${comment.id}`)
    .locator('[data-markdown-preview] code[data-language="python"]');
  await expect(code.locator(".proof-code-token").first()).toBeAttached();
  await expect(code).toHaveText("zebrawombat = 42  # value");
  await expect(code.locator("mark[data-search-highlight]")).toHaveText("zebrawombat");
  const markedToken = code.locator("mark[data-search-highlight] .proof-code-token").first();
  await expect(markedToken).toBeAttached();
  const foregrounds = await markedToken.evaluate((token) => {
    const mark = token.closest("mark[data-search-highlight]");
    if (mark === null) throw new Error("the coloured token has no containing search mark");
    return {
      token: getComputedStyle(token).color,
      mark: getComputedStyle(mark).color,
    };
  });
  expect(foregrounds.token).toBe(foregrounds.mark);
});

// SLOW(>=2s): a live view opened on a streaming turn, then four more snapshots of that turn.
test("a streaming turn keeps an unchanged code block's colours as later words arrive", async ({
  page,
}) => {
  await setLiveSessions([referenceSession]);
  const snapshot = (seq: number, tail: string) => ({
    kind: "message",
    message: {
      at: 1000,
      id: "streamed-turn",
      parts: [
        {
          type: "text",
          text: `Opening words.\n\n\`\`\`python\n${samples[5][1]}\n\`\`\`\n\n${tail}`,
        },
      ],
      role: "assistant",
      streaming: true,
    },
    seq,
    v: 1,
  });
  await publishAgentStreamFrame(
    SESSION_ID,
    { frames: [snapshot(1, "Part 1.")], session_id: SESSION_ID, v: 1 },
    "replay"
  );
  await page.goto(`/agents/${SESSION_ID}/live`);
  const view = frontLiveView(page);
  const code = view.locator('pre[data-language="python"] > code');
  await expect(code.locator(".proof-code-token").first()).toBeAttached();
  await watchPlainWrites(view, 'pre[data-language="python"] > code');
  let tail = "Part 1.";
  for (let seq = 2; seq <= 5; seq += 1) {
    tail += ` Part ${seq}.`;
    await publishAgentStreamFrame(SESSION_ID, snapshot(seq, tail));
    await expect(view).toContainText(`Part ${seq}.`);
  }
  await expect(code.locator(".proof-code-token").first()).toBeAttached();
  const watched = await plainWrites(page);
  expect(watched.writes, "the observer saw the streamed snapshots").toBeGreaterThan(0);
  expect(watched.plain, `${watched.plain} of ${watched.writes} writes left the block plain`).toBe(
    0
  );
});

/** The text of each range the document's search marks (`CSS.highlights` "dispatch-search"). */
function documentSearchMarks(page: Page): Promise<string[]> {
  return page.evaluate(() => {
    // Playwright's TypeScript context lacks CSS Highlight API declarations.
    const css = CSS as unknown as { highlights?: Map<string, Highlight> };
    const marks = css.highlights?.get("dispatch-search");
    return marks === undefined ? [] : [...marks].map((range) => range.toString());
  });
}

// SLOW(>=2s): a document opened from a search, its colours held back until the term is marked.
test("a document opened from search keeps the term marked inside code once its colours arrive", async ({
  page,
  context,
}) => {
  const { promise: workerHeld, resolve: releaseWorker } = Promise.withResolvers<void>();
  await context.route("**/assets/code-highlighting.worker-*.js", async (route) => {
    await workerHeld;
    await route.continue();
  });
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    title: "Search term in code",
    spec: "Intro words.\n\n```python\ndef zebrawombat():\n    return 42  # value\n```",
  });
  await page.goto(`/issues/${issue.key}/spec?q=zebrawombat`);
  const block = documentEditor(page).locator('pre[data-language="python"]');
  await expect(block).toContainText("def zebrawombat");
  await expect.poll(() => documentSearchMarks(page)).toEqual(["zebrawombat"]);
  releaseWorker();
  await expect(block.locator(".proof-code-token").first()).toBeAttached();
  await expect.poll(() => documentSearchMarks(page)).toEqual(["zebrawombat"]);
});

/** The highlighter's lazily loaded chunks: its engine, its themes and the two grammars below. */
const HIGHLIGHTER_CHUNK = /\/assets\/(wasm|github-[a-z-]+|python|c)-[A-Za-z0-9_-]{8}\.js$/;

// SLOW(>=2s): opens an ask, holds a highlighter chunk until both blocks are plain, then checks their colours.
test("every known block is coloured when the highlighter's first load is slow", async ({
  page,
  context,
}) => {
  const { promise: chunkHeld, resolve: releaseChunk } = Promise.withResolvers<void>();
  let held = false;
  await context.route(HIGHLIGHTER_CHUNK, async (route) => {
    if (!held) {
      held = true;
      await chunkHeld;
    }
    await route.continue();
  });
  try {
    await createProject({ key: "CORE", name: "Core" });
    const issue = await createIssue({ project: "CORE", title: "Slow first load", spec: "Spec." });
    const ask = await createAsk(issue.key, {
      question: `Which?\n\n\`\`\`python\n${samples[5][1]}\n\`\`\`\n\n\`\`\`c\n${samples[1][1]}\n\`\`\``,
    });
    await page.goto(`/issues/${issue.key}/asks/${ask.id}`);
    const scope = page.getByTestId("main-content").getByTestId(`ask-${ask.id}`);
    await expect(scope).toContainText("def answer");
    await expect.poll(() => held).toBe(true);
    for (const [language, text] of [samples[5], samples[1]]) {
      const code = scope.locator(`pre[data-language="${language}"] > code`);
      await expect(code).toBeVisible();
      await expect(code).toHaveText(text);
      await expect(code.locator(".proof-code-token")).toHaveCount(0);
    }
    releaseChunk();
    for (const language of ["python", "c"]) {
      await expect(
        scope.locator(`pre[data-language="${language}"] .proof-code-token`).first(),
        `${language} coloured`
      ).toBeAttached({ timeout: 20_000 });
    }
  } finally {
    releaseChunk();
  }
});

/** The ask card's browser checks: the question they
 *  are read against, its surfaces, and the stand-in model's answers for Rewrite and Define.
 *  Shared by `ask-card-rewrite.e2e.ts`, `ask-card-define.e2e.ts`, `ask-card-menu.e2e.ts` and
 *  `ask-card-quote.e2e.ts`.
 *
 *  Everything here is made up: this repository is public, so nothing names a real person, host or
 *  project. The question is the shape of a Legion finding: a short first line
 *  the controller finds the finding by, the question, a link, a `Ref:` line and a picture line,
 *  each of which a rewrite keeps.
 */
import { expect, type Locator, type Page } from "@playwright/test";

import type { Actor, Ask, AskOption } from "../web/src/api/types";
import { type FakeSession, getSentMessages } from "./agents";
import {
  createAsk,
  createComment,
  createIssue,
  createProject,
  getArtifactText,
  getAsk,
} from "./api";
import { itemOf, waitingOf } from "./dashboard-support";
import { blockId, indexedBlockAsk } from "./editor";
import type { FakeModelRule } from "./fake-model";
import { modelRequests } from "./fake-model-helpers";
import { drawer, peekTrigger } from "./inbox-drawer";
import { inboxPane, inboxRow } from "./inbox-pane";
import { withIssuePage } from "./issue-page-option";

/** The deployment Rewrite and Define's model group names in the harness (`e2e/run-server.sh`),
 *  which every one of their calls to the stand-in carries as its model. */
export const REWRITE_DEFINE_MODEL = "stand-in-rewrite-define";

/** The first sentence of each of the component's system prompts
 *  (`packages/envoy/internal/dispatch/reviewer/prompts`), which tells its calls apart. */
export const REWRITE_PROMPT = "You write a text again for its reader.";
export const DEFINE_PROMPT = "You define words for a reader.";

export const PROJECT = "DEMO";

/** The session that asks: a Legion tester. Seeded into the fake Envoy only where a row reads a
 *  side question; unseeded, the listener knows no such session, so Rewrite and Define read the
 *  record alone and send it nothing. */
export const TESTER: FakeSession = {
  capabilities: ["btw", "aside", "steer"],
  roles: [],
  session_id: "legion-demo-demo-1-tester",
  title: "DEMO-1 tester",
};
export const tester: Actor = { id: TESTER.session_id, kind: "session" };
export const asTester = { actor: tester, as: "agent" as const };

export const FIRST_LINE = "Finding from legion-demo-demo-1-tester";
export const QUESTION = "Should the flip audit run before the ledger moves?";
export const REWRITTEN = "Run the flip audit first, or move the ledger first and audit after?";
export const RUN_LINK = "https://ci.example.test/runs/7";
export const REF_LINE = `Ref: dispatch://${PROJECT}-1`;
export const PICTURE_LINE = "![Flip rate](https://ci.example.test/flip-rate.png)";

/** The finding's question around `question`: every line a rewrite keeps, and the question. */
export function fixtureQuestion(question = QUESTION): string {
  return [FIRST_LINE, question, `The run that found it: ${RUN_LINK}`, REF_LINE, PICTURE_LINE].join(
    "\n"
  );
}

export const OPTIONS: readonly AskOption[] = [
  { description: "Audit before the move.", label: "Run it first" },
  { description: "Audit after the move.", label: "Move first" },
];

/** The paragraph of each issue's spec that says what a flip audit is: the block a definition's
 *  link cites. */
export const DEFINING_PARAGRAPH =
  "The flip audit compares each ledger row with its mirror before a move.";
const SPEC = `# Flip audit\n\n${DEFINING_PARAGRAPH}\n`;

/** The decision block of the decision-block surface: the same finding, and an option line whose
 *  description holds markup, which the document's own edit path keeps whole. */
export const BLOCK = "flip-order";
export const MARKUP_OPTION_LINE = "- Move first: Audit **after** the move.";
function blockSpec(question: string): string {
  return `${SPEC}\n:::ask{#${BLOCK} urgency="high" multiple="false"}\n${fixtureQuestion(question)}\n\n- Run it first: Audit before the move.\n${MARKUP_OPTION_LINE}\n:::\n`;
}

/** The surfaces an open question is answered on: the six card surfaces, and the two views
 *  main added to an issue's page since, which draw the ask by its body with no card around it -
 *  the Dashboard tab's waiting list, and the new issue page's opened thread record. */
export type Surface =
  | "inbox row"
  | "reading pane"
  | "reply thread"
  | "conversation"
  | "margin"
  | "decision block"
  | "dashboard tab"
  | "thread record";

/** The six card surfaces, which every check of the card runs on. */
export const SURFACES: readonly Surface[] = [
  "inbox row",
  "reading pane",
  "reply thread",
  "conversation",
  "margin",
  "decision block",
];

/** The two views of an issue's page whose ask body draws the same split button and keys
 *  (`dashboard/DashboardAskBody.tsx`), and keeps the urgency word beside the kind. */
export const ISSUE_PAGE_SURFACES: readonly Surface[] = ["dashboard tab", "thread record"];

/** One question, seeded for one surface. */
export interface Seeded {
  readonly askId: string;
  readonly issueKey: string;
  /** The issue's spec, the document a margin ask and a decision block are on. */
  readonly artifactId: string;
}

/** The project every seed is in, which each row makes before its seeds; alice is its default
 *  assignee. */
export async function seedProject(): Promise<void> {
  await createProject({ default_assignee: "alice", key: PROJECT, name: "Demo" });
}

/**
 * A question of the tester's on `surface`, on an issue of its own:
 *
 * - an Inbox row, the reading pane, an issue's Conversation, its Dashboard tab and its thread
 *   record: a question on an issue alice holds, so it waits on her;
 * - a reply thread: a question on an issue bob holds, in whose thread alice asked something back
 *   and the tester answered, so alice's Inbox lists it as her Reply row and as no question of
 *   hers;
 * - the margin: a question on the issue's spec;
 * - a decision block: the tester writes it into the issue's spec.
 */
export async function seedSurface(
  surface: Surface,
  {
    multiple = false,
    options = OPTIONS,
    question = QUESTION,
    title = "Flip audit",
    urgency = "high",
  }: {
    multiple?: boolean;
    options?: readonly AskOption[];
    question?: string;
    title?: string;
    urgency?: string;
  } = {}
): Promise<Seeded> {
  // Every seed's spec is the one fixture, so a row's second issue is a near copy of its first,
  // which the create's near-copy gate would refuse without `force`.
  if (surface === "decision block") {
    const issue = await createIssue(
      { assignee: "alice", force: true, project: PROJECT, spec: blockSpec(question), title },
      asTester
    );
    const ask = await indexedBlockAsk(issue.key, BLOCK);
    return { artifactId: issue.primary_artifact_id, askId: ask.id, issueKey: issue.key };
  }
  const issue = await createIssue({
    assignee: surface === "reply thread" ? "bob" : "alice",
    force: true,
    project: PROJECT,
    spec: SPEC,
    title,
  });
  const ask = await createAsk(
    issue.key,
    {
      // The margin's question is anchored to a word of the spec, which puts it in the margin.
      ...(surface === "margin" ? { anchor: { artifact: "spec", quote: "mirror" } } : {}),
      multiple,
      options: [...options],
      question: fixtureQuestion(question),
      urgency,
    },
    asTester
  );
  if (surface === "reply thread") {
    await createComment(issue.key, { ask_id: ask.id, body: "Which ledger do you mean?" });
    await createComment(issue.key, { ask_id: ask.id, body: "The main ledger." }, asTester);
  }
  return { artifactId: issue.primary_artifact_id, askId: ask.id, issueKey: issue.key };
}

/** The card of one question where a surface draws it, and how a reader takes it in hand. */
export interface Hand {
  /** The card: its `data-ask-card` article, or on the issue page's two views the ask body
   *  (`data-ask-body`), which no card stands around. */
  readonly card: Locator;
  /** What draws the card and its badge: the card itself, or on a decision block the block's
   *  frame, whose header carries the badge. */
  readonly frame: Locator;
  /** The question's text as the reader reads it: the card's own, or the block's text in the
   *  document. */
  readonly question: Locator;
  /** Puts the card in hand: its row in focus in the Inbox's reading column, else a control of
   *  its own. */
  readonly grab: () => Promise<void>;
}

/** Opens `surface` on `seeded`'s question at 1440 px and waits for its card. An Inbox row is a
 *  row of the Inbox's drawer, the one Inbox that draws each row as its own card: below 1280 px
 *  the Inbox page's row names the ask alone, and the reading view it opens draws the card as the
 *  reading pane does. The thread record is the new issue page's, which this turns on
 *  for alice in the page's context before it loads. */
export async function openSurface(page: Page, surface: Surface, seeded: Seeded): Promise<Hand> {
  const { askId, issueKey } = seeded;
  await page.setViewportSize({ height: 900, width: 1440 });
  const cardSelector = `[data-ask-card="${askId}"]`;
  const focusOption = (card: Locator) => async () => {
    const option = card.locator("[data-ask-option]").first();
    await option.focus();
    await expect(option).toBeFocused();
  };
  const ownHand = (card: Locator): Hand => ({
    card,
    frame: card,
    grab: focusOption(card),
    question: card.locator("[data-ask-question]"),
  });
  switch (surface) {
    case "inbox row": {
      await page.goto("/agents");
      await peekTrigger(page).click();
      const card = drawer(page).locator(`[data-inbox-row="${askId}"] ${cardSelector}`);
      await expect(card).toBeVisible();
      return ownHand(card);
    }
    case "reading pane": {
      await page.goto(`/?item=${askId}`);
      const row = inboxRow(page, askId);
      const card = inboxPane(page).locator(cardSelector);
      await expect(card).toBeVisible();
      await expect(row).toHaveAttribute("data-inbox-selected", "true");
      const grab = async () => {
        await row.focus();
        await expect(row).toBeFocused();
      };
      return { card, frame: card, grab, question: card.locator("[data-ask-question]") };
    }
    case "reply thread": {
      await page.goto(`/?item=reply:${askId}`);
      const card = inboxPane(page).locator(cardSelector);
      await expect(card).toBeVisible();
      return ownHand(card);
    }
    case "conversation": {
      await page.goto(`/issues/${issueKey}/conversation`);
      const card = page.locator(`[data-turn] ${cardSelector}`);
      await expect(card).toBeVisible();
      return ownHand(card);
    }
    case "margin": {
      await page.goto(`/issues/${issueKey}/spec`);
      const card = page.locator(`[data-margin-item="${askId}"] ${cardSelector}`);
      await expect(card).toBeVisible();
      return ownHand(card);
    }
    case "decision block": {
      await page.goto(`/issues/${issueKey}/spec`);
      const frame = page
        .locator('[data-proof-block-type="ask"]')
        .filter({ has: page.locator(cardSelector) });
      const card = frame.locator(cardSelector);
      await expect(card).toBeVisible();
      return {
        card,
        frame,
        grab: focusOption(card),
        question: frame.locator("[data-proof-block-content]"),
      };
    }
    case "dashboard tab": {
      await page.goto(`/issues/${issueKey}/dashboard`);
      const item = itemOf(waitingOf(page.locator("#issue-dashboard-panel")), {
        id: askId,
        kind: "question",
      });
      const card = item.locator("[data-ask-body]");
      await expect(card).toBeVisible();
      return ownHand(card);
    }
    case "thread record": {
      await withIssuePage(page.context(), "alice");
      await page.goto(`/issues/${issueKey}/threads/${askId}`);
      const card = page.locator(
        `[data-thread-record="${askId}"] [data-thread-entry="${askId}"] [data-ask-body]`
      );
      await expect(card).toBeVisible();
      return ownHand(card);
    }
  }
}

/** The badge a rewrite leaves on what `frame` draws, in whichever state it is. */
export function badgeOf(frame: Locator): Locator {
  return frame.locator("[data-ask-rewrite]");
}

/** Selects `words` inside `scope` as a reader's drag would, the first text that holds them, and
 *  tells the page the selection changed. Nothing here moves the focus. */
export async function selectWords(scope: Locator, words: string): Promise<void> {
  await scope.evaluate((root, wanted) => {
    const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
    for (let node = walker.nextNode(); node !== null; node = walker.nextNode()) {
      const at = node.textContent?.indexOf(wanted) ?? -1;
      if (at < 0) continue;
      const range = document.createRange();
      range.setStart(node, at);
      range.setEnd(node, at + wanted.length);
      const selection = window.getSelection();
      selection?.removeAllRanges();
      selection?.addRange(range);
      document.dispatchEvent(new Event("selectionchange"));
      return;
    }
    throw new Error(`no text under the scope holds ${JSON.stringify(wanted)}`);
  }, words);
}

/** Selects `words` inside `scope` as a reader's drag across its elements would: the first
 *  reading of them in the scope's text nodes joined in order, each run of white space in `words`
 *  matching one run of white space there, so they may start in one node and end in another past
 *  an element that draws no text, such as an issue reference's status mark. Tells the page the
 *  selection changed; nothing here moves the focus. */
export async function selectJoinedWords(scope: Locator, words: string): Promise<void> {
  await scope.evaluate((root, wanted) => {
    const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
    const runs: { node: Node; start: number; end: number }[] = [];
    let text = "";
    for (let node = walker.nextNode(); node !== null; node = walker.nextNode()) {
      const start = text.length;
      text += node.textContent ?? "";
      runs.push({ end: text.length, node, start });
    }
    const pattern = wanted
      .trim()
      .split(/\s+/u)
      .map((word) => word.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&"))
      .join("\\s+");
    const found = new RegExp(pattern, "u").exec(text);
    const index = found?.index ?? -1;
    const end = index + (found?.[0].length ?? 0);
    const first = runs.find((run) => run.start <= index && index < run.end);
    const last = runs.find((run) => run.start < end && end <= run.end);
    if (found === null || first === undefined || last === undefined) {
      throw new Error(`no text under the scope holds ${JSON.stringify(wanted)}`);
    }
    const range = document.createRange();
    range.setStart(first.node, index - first.start);
    range.setEnd(last.node, end - last.start);
    const selection = window.getSelection();
    selection?.removeAllRanges();
    selection?.addRange(range);
    document.dispatchEvent(new Event("selectionchange"));
  }, words);
}

/** A rewrite's answer as the component's schema reads it: the wording, the options and the
 *  choice. An option is its label and description alone: the server keeps each option's own id,
 *  and compares a rewrite's options with the record's by their number, order and labels. */
export function rewriteText(body: string, options: readonly AskOption[], multiple = false): string {
  return JSON.stringify({
    body,
    multiple,
    options: options.map((option) => ({
      description: option.description ?? "",
      label: option.label,
    })),
  });
}

/** The ask as Dispatch holds it now. */
export async function askNow(askId: string) {
  return (await getAsk(askId)).ask;
}

/** A rewrite of the ask that keeps everything a rewrite keeps: its options as the record holds
 *  them, each description `describe` gives it where it gives one, and every line of its question
 *  but the question's own, which `change` rewrites. */
export async function keptRewrite(
  askId: string,
  change: (question: string) => string = (question) => question.replace(QUESTION, REWRITTEN),
  describe: (option: AskOption) => string | undefined = () => undefined
): Promise<string> {
  const ask = await askNow(askId);
  const options = (ask.options ?? []).map((option) => ({
    ...option,
    description: describe(option) ?? option.description,
  }));
  return rewriteText(change(await recordedQuestion(ask)), options, ask.multiple);
}

/** The question as the record of a Rewrite holds it: the ask's own, or a decision block's as the
 *  document holds it, in markdown with its picture and links, which the ask's row leaves out
 *  (the server's `docs.AskBlockQuestionMarkdown`): the paragraphs between the block's opening
 *  line and its options. */
async function recordedQuestion(
  ask: Pick<Ask, "block_artifact" | "block_id" | "question">
): Promise<string> {
  if (ask.block_id === null || ask.block_artifact === undefined) return ask.question;
  const lines = (await getArtifactText(ask.block_artifact.id)).markdown.split("\n");
  const opener = lines.findIndex((line) => line.startsWith(`:::ask{#${ask.block_id}`));
  if (opener < 0) throw new Error(`the document holds no decision block ${ask.block_id}`);
  const end = lines.findIndex(
    (line, index) => index > opener && (line.startsWith("- ") || line.startsWith(":::"))
  );
  return lines
    .slice(opener + 1, end)
    .join("\n")
    .trim();
}

/** The stand-in's answer to a Rewrite whose request holds `contains` (any rewrite where it is
 *  the prompt's own sentence). */
export function rewriteRule(
  text: string,
  { contains = REWRITE_PROMPT, delayMs }: { contains?: string; delayMs?: number } = {}
): FakeModelRule {
  return { contains, model: REWRITE_DEFINE_MODEL, reply: { delayMs, text } };
}

/** The stand-in's definition of `words` for any Define, citing `links`. */
export function defineRule(
  words: string,
  meaning: string,
  links: readonly string[]
): FakeModelRule {
  return {
    contains: DEFINE_PROMPT,
    model: REWRITE_DEFINE_MODEL,
    reply: { text: JSON.stringify({ definitions: [{ links, meaning, words }] }) },
  };
}

/** The address of the spec block that says what a flip audit is, which a definition cites. */
export async function definingBlockLink(seeded: Seeded): Promise<{ block: string; link: string }> {
  const block = await blockId(seeded.artifactId, DEFINING_PARAGRAPH);
  return { block, link: `dispatch://${seeded.issueKey}/spec#b-${block}` };
}

/** How many calls of one purpose the stand-in got since the last reset: Rewrite's or Define's. */
export async function callsOf(prompt: string): Promise<number> {
  return (await modelRequests()).filter(
    (request) => request.model === REWRITE_DEFINE_MODEL && request.text.includes(prompt)
  ).length;
}

/** One frame the fake Envoy was asked to deliver to a session: the message or definition id it
 *  carries, its words, who sent it and how. */
export interface SentFrame {
  readonly id: string;
  readonly body: string;
  readonly actor: Actor;
  readonly mode: string;
}

/** Every frame the fake Envoy was sent for `session`, oldest first. */
export async function framesTo(session: string): Promise<SentFrame[]> {
  const frames: SentFrame[] = [];
  for (const send of await getSentMessages()) {
    if (send.target_session !== session || typeof send.payload !== "string") continue;
    try {
      const parsed = JSON.parse(send.payload) as {
        delivery?: { mode?: string };
        event?: { actor?: Actor; payload?: { body?: string; id?: string } };
      };
      frames.push({
        actor: parsed.event?.actor ?? { id: "", kind: "user" },
        body: parsed.event?.payload?.body ?? "",
        id: parsed.event?.payload?.id ?? "",
        mode: parsed.delivery?.mode ?? "",
      });
    } catch {
      // A send whose payload is no frame is no side question.
    }
  }
  return frames;
}

/** The ask.edited event a rewrite appended, as `GET /api/v1/issues/{key}/events` returns it. */
export interface RewriteEdit {
  readonly actor: Actor;
  readonly notify: boolean;
  readonly payload: {
    readonly id: string;
    readonly quiet?: boolean;
    readonly previous?: { readonly question?: string };
    readonly rewrite?: {
      readonly by: string;
      readonly asked_by: Actor;
      readonly agent_answer: boolean;
      readonly reason?: string;
    };
  };
  readonly type: string;
}

function isRewriteEdit(value: unknown): value is RewriteEdit {
  if (typeof value !== "object" || value === null) return false;
  if (!("type" in value) || value.type !== "ask.edited") return false;
  if (!("payload" in value) || typeof value.payload !== "object" || value.payload === null) {
    return false;
  }
  return "id" in value.payload && typeof value.payload.id === "string";
}

/** The newest ask.edited of the ask `askId` among `events` (`getIssueEvents`'s answer). */
export function rewriteEditOf(events: readonly unknown[], askId: string): RewriteEdit | undefined {
  return events
    .filter(isRewriteEdit)
    .filter((event) => event.payload.id === askId)
    .at(-1);
}

/** Every ask.edited of the ask `askId` among `events`, oldest first. */
export function editsOf(events: readonly unknown[], askId: string): RewriteEdit[] {
  return events.filter(isRewriteEdit).filter((event) => event.payload.id === askId);
}

/** The items of the menu the card's split button opens by its chevron (`AskBody`'s
 *  `menuGroups`), by their `data-ask-menu-item`. */
export type MenuItemId = "ask-back" | "decline" | "define" | "hand-on" | "rewrite";

/** Presses the item `item` of the menu the split button on `card` opens by its chevron, as a
 *  reader does with the pointer. */
export async function pressMenuItem(card: Locator, item: MenuItemId): Promise<void> {
  await card.locator("[data-ask-menu-button]").click();
  await card.page().locator(`[data-ask-menu] [data-ask-menu-item="${item}"]`).click();
}

/** Starts Ask back on the question `card` draws: the item of the menu its split button's chevron
 *  opens. The box keeps any text it holds, and the split button's action then reads Ask back. */
export async function startAskBack(card: Locator): Promise<void> {
  await pressMenuItem(card, "ask-back");
  await expect(card.locator("[data-ask-answer]")).toHaveAttribute("data-asking-back", "true");
  await expect(card.locator("[data-ask-action]")).toHaveText("Ask back");
}

/** Asks the question `card` draws back with `text`: Ask back from the menu, the text in the box,
 *  and the split button's action, which sends it as a comment in the ask's thread. */
export async function askBack(card: Locator, text: string): Promise<void> {
  await startAskBack(card);
  await card.locator("[data-ask-answer]").fill(text);
  await card.locator("[data-ask-action]").click();
}

/** Opens the popover the asker's name opens on `card` (`PanelTrigger`, its chevron beside the
 *  name), which holds the session's copy handles and the Reaches list, and answers that list: the
 *  card itself carries no line of it. */
export async function openAskRecipients(card: Locator): Promise<Locator> {
  await card.locator('[data-control="panel-trigger"]').click();
  return card.page().getByRole("dialog").getByRole("region", { name: "Recipients" });
}

import { beforeAll, expect, mock, spyOn, test } from "bun:test";
import { QueryClient } from "@tanstack/react-query";
import { waitFor, within } from "@testing-library/react";
import userEvent, { type UserEvent } from "@testing-library/user-event";
import type { ReactNode } from "react";

import { precedes } from "../../__tests__/document-order";
import { pickNamed } from "../../__tests__/list-picks";
import { api } from "../../api/client";
import { whoAmIQuery } from "../../api/queries";
import type { Ask, AskWithTrees } from "../../api/types";
import { type PageWords, PageWordsProvider } from "../../components/tooltips";
import type { AgentNames } from "../conversation/CachedAuthor";
import { DashboardAskBody } from "../dashboard/DashboardAskBody";
import { AskCard } from "../inbox/AskCard";
import { answeredAsk, renderCard, thread } from "../inbox/ask-card-fixture";
import { useAskAnswerForm } from "../inbox/useAskAnswerForm";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { AskBody } from "./AskBody";
import { AskHandOn } from "./AskHandOn";
import { type AskTextRenderer, markdownText } from "./ask-text";

// The ask body (dispatch://INFRA-5702/spec#b-r-ask-body, #b-r-ask-reads) drawn on its own, as a
// caller with no card around it draws it: with the form `useAskAnswerForm` answers, which reads no
// thread here (`readThread: false`), and every write of the form refused, so a case that sends one
// fails by it.

// Every row mounts the form's label of the question (`useQuestionLabel`), which reads the question
// through the Markdown engine, a module loaded on first use (`markdown-engine.ts`), and the rows
// run in random order. A row that mounts before the engine has loaded gets the label when the load
// ends. Where that is between two of the row's waits, React reports the update outside `act`, as
// "the ask body sends no request" did in its last tick. So the engine is loaded before the rows
// begin, and each row draws the label in the commit that mounts it.
beforeAll(warmMarkdownRenderer);

/** A write or a read the body has no business making: it fails, so a case that makes one fails. */
const refuse = (): Promise<never> => Promise.reject(new Error("the ask body sent a request"));

/** The asker: a person, whose name every surface draws as it is, from no read. */
const ASKER = { id: "carol", kind: "user" } as const;

/** An open question asked by `ASKER`, which waits on the reader. */
function openAsk(overrides: Partial<Ask> = {}): Ask {
  return answeredAsk({ answer: null, author: ASKER, state: "open", ...overrides });
}

/** An open approval request for version 12 of `spec.md`, after an approval of version 11. */
function approvalAsk(): Ask {
  return openAsk({
    approval: {
      approved: { at: "2026-10-05T14:30:00Z", by: { id: "alice", kind: "user" }, version: 11 },
      artifact_id: "artifact-1",
      documents: null,
      name: "spec.md",
      requested_version: 12,
      version: 12,
    },
    approval_artifact: { name: "spec.md", primary: true, project: "CORE", slug: "spec-md" },
    kind: "approval",
    options: [{ label: "Approve" }, { label: "Request changes" }],
    question: "Approve spec.md (version 12)?",
  });
}

/** A renderer that draws each text as it is, as a caller that hands its own renderer does. */
const plainText: AskTextRenderer = (text) => <p>{text.markdown}</p>;

function Body({
  agentNames = "live",
  ask,
  frame = "card",
  kindWords = false,
  renderText = markdownText,
  rewrite = refuse,
}: {
  agentNames?: AgentNames;
  ask: Ask;
  frame?: "block" | "card";
  kindWords?: boolean;
  renderText?: AskTextRenderer;
  rewrite?: Parameters<typeof AskBody>[0]["rewrite"];
}): ReactNode {
  const form = useAskAnswerForm({
    answer: refuse,
    ask,
    createReply: refuse,
    getAskThread: refuse,
    readThread: false,
  });
  return (
    <AskBody
      agentNames={agentNames}
      ask={ask}
      decline={refuse}
      documentLink
      form={form}
      frame={frame}
      kindWords={kindWords}
      renderText={renderText}
      rewrite={rewrite}
    />
  );
}

/** Draws `node` with the reader signed in as `alice`, a fact the shell's cache already holds, so
 *  nothing is read for it. */
function draw(node: ReactNode) {
  const queryClient = new QueryClient({
    defaultOptions: {
      mutations: { retry: false },
      queries: { retry: false, staleTime: Number.POSITIVE_INFINITY },
    },
  });
  queryClient.setQueryData(whoAmIQuery().queryKey, {
    event_head: "0",
    kind: "user",
    login: "alice",
  });
  const { view } = renderCard(node, queryClient);
  return view;
}

/** The ask body's root, the one element its mark names. */
function bodyOf(container: HTMLElement): HTMLElement {
  const bodies = container.querySelectorAll<HTMLElement>("[data-ask-body]");
  expect(bodies).toHaveLength(1);
  const body = bodies[0];
  if (body === undefined) throw new Error("no ask body was drawn");
  return body;
}

/** Each table of the issue page's list, its words being their keys: a surface with no tooltips,
 *  for the body to be drawn on, which the body reads no word of. */
function wordsByKey<Table>(): Table {
  return new Proxy({}, { get: (_table, key) => String(key) }) as Table;
}

const NO_TOOLTIPS: PageWords = {
  ANSWER_LINES: wordsByKey(),
  AUTHOR_KIND_WORDS: wordsByKey(),
  CONTROL_LABELS: wordsByKey(),
  PROPERTY_LABELS: wordsByKey(),
  STATE_LINES: wordsByKey(),
  authorText: { "data-author-text": "" },
  pageChrome: { "data-page-chrome": "" },
};

test("the question is drawn whole, with its picture", async () => {
  const view = draw(
    <Body
      ask={openAsk({
        question:
          "Which release path?\n\nThe map shows both.\n\n![Rollout map](dispatch://CORE-1/artifact/rollout-png@v1)",
      })}
    />
  );
  try {
    const body = within(bodyOf(view.container));
    expect(await body.findByText("Which release path?")).toBeTruthy();
    expect(body.getByText("The map shows both.")).toBeTruthy();
    expect(await body.findByRole("img", { name: "Rollout map" })).toBeTruthy();
  } finally {
    view.unmount();
  }
});

test("each option keeps its description, its role and the option mark", async () => {
  const single = draw(
    <Body
      ask={openAsk({ options: [{ description: "Release it", label: "Ship" }, { label: "Hold" }] })}
    />
  );
  try {
    const body = within(bodyOf(single.container));
    const ship = await body.findByRole("radio", { name: "Ship Release it" });
    expect(ship).toHaveAttribute("data-ask-option", "");
    expect(await body.findByRole("radio", { name: "Hold" })).toHaveAttribute("data-ask-option", "");
  } finally {
    single.unmount();
  }
  const multiple = draw(<Body ask={openAsk({ multiple: true })} />);
  try {
    const body = within(bodyOf(multiple.container));
    expect(await body.findByRole("checkbox", { name: "Ship" })).toHaveAttribute(
      "data-ask-option",
      ""
    );
  } finally {
    multiple.unmount();
  }
});

test("Other keeps its role, and carries no option mark and no description", async () => {
  const view = draw(<Body ask={openAsk()} />);
  try {
    const root = bodyOf(view.container);
    const other = await within(root).findByRole("radio", { name: "Other" });
    expect(other).not.toHaveAttribute("data-ask-option");
    expect(root.querySelectorAll("[data-ask-option]")).toHaveLength(2);
  } finally {
    view.unmount();
  }
});

test("the answer box stands in place under the options with Answer, and Save answer beside Cancel while an answer changes", async () => {
  const user = userEvent.setup();
  const open = draw(<Body ask={openAsk()} />);
  try {
    const body = within(bodyOf(open.container));
    const hold = await body.findByRole("radio", { name: "Hold" });
    const box = body.getByRole("textbox", { name: "Your answer" });
    expect(box).toHaveAttribute("data-ask-answer", "");
    const answer = body.getByRole("button", { name: "Answer" });
    expect(precedes(hold, box)).toBe(true);
    expect(precedes(box, answer)).toBe(true);
    expect(body.queryByRole("button", { name: "Add a note or answer in your own words" })).toBe(
      null
    );
  } finally {
    open.unmount();
  }

  const mine = draw(<Body ask={answeredAsk({ author: ASKER })} />);
  try {
    const body = within(bodyOf(mine.container));
    await user.click(await body.findByRole("button", { name: "Change answer" }));
    const box = within(bodyOf(mine.container)).getByRole("textbox", { name: "Your answer" });
    expect((box as HTMLTextAreaElement).value).toBe("First note");
    const save = within(bodyOf(mine.container)).getByRole("button", { name: "Save answer" });
    const cancel = within(bodyOf(mine.container)).getByRole("button", { name: "Cancel" });
    expect(save.parentElement).toBe(cancel.parentElement);
    expect(precedes(save, cancel)).toBe(true);
  } finally {
    mine.unmount();
  }
});

test("Ask back is the split button's menu item, and a question-shaped answer offers Ask back instead and Answer with it anyway", async () => {
  const user = userEvent.setup();
  const view = draw(<Body ask={openAsk()} />);
  try {
    const body = within(bodyOf(view.container));
    // With nothing to send, Answer refuses with its reason and is not disabled: a press keeps
    // the focus and sends nothing.
    const answer = await body.findByRole("button", { name: "Answer" });
    expect(answer).toBeEnabled();
    expect(answer).toHaveAttribute("aria-disabled", "true");
    expect(answer).toHaveAccessibleDescription("Pick an option or write an answer.");
    await user.click(answer);
    expect(answer).toHaveFocus();
    await user.click(body.getByRole("button", { name: "More actions" }));
    await user.click(await within(document.body).findByRole("menuitem", { name: "Ask back" }));
    // The action reads Ask back, refusing with its reason while the box is empty, and the box
    // takes the focus.
    const box = body.getByRole("textbox", { name: "Your answer" });
    expect(box).toHaveFocus();
    expect(box).toHaveAttribute("data-asking-back", "true");
    const askBack = body.getByRole("button", { name: "Ask back" });
    expect(askBack).toBeEnabled();
    expect(askBack).toHaveAttribute("aria-disabled", "true");
    expect(askBack).toHaveAccessibleDescription("Write something first.");
    await user.click(askBack);
    expect(askBack).toHaveFocus();
    expect(body.queryByText(/^(Sending…|Answering…|Could not send)/)).toBe(null);
    await user.click(box);
    await user.paste("Can we wait for the freeze?");
    expect(body.getByRole("button", { name: "Ask back" })).toBeEnabled();
    expect(body.getByRole("button", { name: "Ask back" })).not.toHaveAttribute("aria-disabled");
    // Escape in the box takes it back to answering, and the action reads Answer.
    await user.keyboard("{Escape}");
    expect(box).toHaveAttribute("data-asking-back", "false");
    await user.click(body.getByRole("button", { name: "Answer" }));
    const choice = await body.findByRole("group", { name: "Your answer reads as a question" });
    expect(within(choice).getByRole("button", { name: "Ask back instead" })).toBeTruthy();
    expect(within(choice).getByRole("button", { name: "Answer with it anyway" })).toBeTruthy();
  } finally {
    view.unmount();
  }
});

test("an approval request draws its mark, its document, Approve and Request changes, and the approval it follows with Show diff", async () => {
  const view = draw(<Body ask={approvalAsk()} kindWords />);
  try {
    const body = within(bodyOf(view.container));
    expect(body.getByText("Approval requested")).toBeTruthy();
    expect(body.getByRole("link", { name: /spec\.md/ })).toBeTruthy();
    expect(await body.findByRole("radio", { name: "Approve" })).toBeTruthy();
    expect(await body.findByRole("radio", { name: "Request changes" })).toBeTruthy();
    expect(body.queryByRole("radio", { name: "Other" })).toBe(null);
    const line = body.getByText(/^Approved at version 11 on/);
    expect(line.textContent).toBe("Approved at version 11 on 2026-10-05 by alice");
    expect(body.getByRole("button", { name: "Show diff" })).toBeTruthy();
    // An approval request is answered with Approve or Request changes, and has no Decline.
    expect(body.queryByRole("button", { name: "Decline to answer" })).toBe(null);
  } finally {
    view.unmount();
  }
});

test("an anchored ask draws its quote and its document, and a block ask its Open in document link", async () => {
  const anchored = draw(
    <Body
      ask={{
        ...openAsk({
          anchor: {
            artifact_id: "artifact-design",
            block_id: "section-1",
            mark_id: "mark-1",
            orphaned: false,
            quote: "The chosen passage.",
            version: 1,
          },
        }),
        anchor_artifact: {
          name: "Design notes",
          primary: false,
          project: "CORE",
          slug: "design-notes",
        },
      }}
    />
  );
  try {
    const body = within(bodyOf(anchored.container));
    expect(body.getByRole("link", { name: "Design notes" })).toHaveAttribute(
      "href",
      "/issues/CORE-1/artifacts/design-notes#b-section-1"
    );
    expect(body.getByText("The chosen passage.")).toBeTruthy();
  } finally {
    anchored.unmount();
  }
  // Drawn outside its block, a block ask's question is read from its document with the marks the
  // ask's plain question leaves out (`useBlockQuestion`); this document holds no such block, so
  // the body draws the ask's own question.
  const documentRead = spyOn(api, "getArtifactTextWithBlocks").mockResolvedValue({
    blocks: [],
    markdown: "",
  } as never);
  const block = draw(
    <Body
      ask={openAsk({
        block_artifact: { id: "artifact-design", primary: false, slug: "design-notes" },
        block_id: "decision-1",
      })}
    />
  );
  try {
    expect(
      within(bodyOf(block.container)).getByRole("link", { name: "Open in document" })
    ).toHaveAttribute("href", "/issues/CORE-1/artifacts/design-notes#b-decision-1");
    await waitFor(() => expect(documentRead).toHaveBeenCalledWith("artifact-design"));
  } finally {
    block.unmount();
    documentRead.mockRestore();
  }
});

test("an open question names whose turn it is only where it is not the reader's, and its menu holds Hand this question to… and Decline to answer", async () => {
  const user = userEvent.setup();
  const mine = draw(<Body ask={openAsk({ waiting_on_person: "alice" })} />);
  try {
    const body = within(bodyOf(mine.container));
    await body.findByRole("radio", { name: "Hold" });
    // The reader's own question waits on them wherever it is drawn.
    expect(body.queryByTestId("turn-ask-1")).toBe(null);
    expect(body.queryByText(/Asked of/)).toBe(null);
    expect(body.queryByRole("combobox", { name: "Hand this question to" })).toBe(null);
    expect(body.queryByRole("button", { name: "Decline to answer" })).toBe(null);
    await user.click(body.getByRole("button", { name: "More actions" }));
    const page = within(document.body);
    expect(await page.findByRole("menuitem", { name: "Hand this question to…" })).toBeTruthy();
    expect(page.getByRole("menuitem", { name: "Decline to answer" })).toBeTruthy();
  } finally {
    mine.unmount();
  }
  const theirs = draw(<Body ask={openAsk({ waiting_on: "agent" })} />);
  try {
    const body = within(bodyOf(theirs.container));
    expect((await body.findByTestId("turn-ask-1")).textContent).toBe("Waiting on carol");
  } finally {
    theirs.unmount();
  }
  const handedOn = draw(
    <Body
      ask={openAsk({
        asked_of: "bob",
        asked_of_at: "2026-10-08T00:10:00Z",
        asked_of_by: "dana",
        waiting_on_person: "bob",
      })}
    />
  );
  try {
    const body = bodyOf(handedOn.container);
    expect((await within(body).findByTestId("turn-ask-1")).textContent).toBe("Waiting on bob,");
    expect(body.querySelector("[data-ask-handed-on]")?.textContent).toMatch(/^handed on by dana /);
  } finally {
    handedOn.unmount();
  }
});

// R6 of INFRA-3135, a reader keeps what they can do on main (the red team's check (a) of
// 2026-11-27 19:0xZ): main's hand-on was a native select, whose open list headed the people with
// `<option disabled value="">Nobody</option>`, the option it held where the server names nobody.
// The shared list keeps that row: first, held, marked picked where the ask names nobody, and taken
// by no press. The card's own hand-on is its menu's Hand this question to… (`useAskCardMenu`);
// this list is `AskHandOn`'s, which a host draws beside the card: an issue's focused node, and an
// Inbox row whose hand-on is out or refused.
test("the hand-on list heads its people with Nobody, picked where the ask names nobody and taken by no press", async () => {
  const user = userEvent.setup();
  const listUsers = spyOn(api, "listUsers").mockResolvedValue([
    { login: "alice" },
    { login: "bob" },
  ]);
  const handAskTo = spyOn(api, "handAskTo").mockImplementation(refuse);
  const view = draw(<AskHandOn ask={openAsk()} assignee={null} />);
  // The list is portalled to the body, outside the card's own container.
  const page = within(document.body);
  try {
    await user.click(
      within(view.container).getByRole("button", { name: pickNamed("Hand this question to") })
    );
    const list = await page.findByRole("listbox", { name: "Hand this question to options" });
    await within(list).findByRole("option", { name: "bob" });
    const nobody = within(list).getByRole("option", { name: "Nobody" });
    expect(within(list).getAllByRole("option")[0]).toBe(nobody);
    expect(nobody).toHaveAttribute("aria-disabled", "true");
    expect(nobody).toHaveAttribute("aria-selected", "true");
    await user.click(nobody);
    expect(page.getByRole("listbox", { name: "Hand this question to options" })).toBe(list);
    expect(handAskTo).not.toHaveBeenCalled();
  } finally {
    view.unmount();
    handAskTo.mockRestore();
    listUsers.mockRestore();
  }
});

test("a settled ask draws its record, with its badge, inside the element its test id names", async () => {
  const declined = draw(
    <Body
      ask={openAsk({
        resolution: {
          actor: { id: "alice", kind: "user" },
          at: "2026-10-08T03:00:00Z",
          kind: "declined",
          reason: "Not mine to answer.",
        },
        state: "resolved",
      })}
    />
  );
  try {
    const record = within(declined.container).getByTestId("ask-ask-1");
    expect(record.querySelector("[data-ask-body]")).not.toBe(null);
    expect(within(record).getByTestId("ask-resolution-badge").textContent).toBe("Declined");
    expect(within(record).queryByRole("textbox")).toBe(null);
  } finally {
    declined.unmount();
  }
  const answered = draw(<Body ask={answeredAsk({ author: ASKER })} />);
  try {
    const record = within(answered.container).getByTestId("ask-ask-1");
    expect(record.querySelector("[data-ask-body]")).not.toBe(null);
    expect(record.textContent).toContain("Answered by");
    expect(within(record).getByRole("button", { name: "Change answer" })).toBeTruthy();
  } finally {
    answered.unmount();
  }
});

test("the first line draws the kind, the author and the time on a line of its own above the question", async () => {
  const card = draw(<Body ask={approvalAsk()} kindWords />);
  try {
    const body = bodyOf(card.container);
    const words = await within(body).findByText("Approve spec.md (version 12)?");
    const kind = within(body).getByText("question", { exact: true });
    // The line's end holds what leads it and who asked in a part of their own, beside the label
    // and the copy control (`CardAskHeader`), so it is found by its own mark.
    const end = kind.closest<HTMLElement>("[data-ask-card-end]");
    if (end === null) throw new Error("the kind stands in no line");
    // The line's end and the words share one row, the end first, and the end holds none of the
    // words: they have a line of their own under it.
    expect(end.parentElement?.contains(words)).toBe(true);
    expect(end.contains(words)).toBe(false);
    expect(precedes(end, words)).toBe(true);
    // On the line: the approval's mark beside the kind, then who asked, then when.
    const mark = within(end).getByText("Approval requested");
    const author = within(end).getByText("carol");
    const time = end.querySelector("time");
    if (time === null) throw new Error("the first line draws no time");
    expect(precedes(mark, kind)).toBe(true);
    expect(precedes(kind, author)).toBe(true);
    expect(precedes(author, time)).toBe(true);
    // The first time the body draws is the first line's.
    expect(body.querySelector("time")).toBe(time);
    expect(body.querySelector("[data-ask-bullet]")).not.toBe(null);
  } finally {
    card.unmount();
  }

  // In a document's ask block the block draws the question and the kind; the line keeps who
  // asked and when.
  const block = draw(<Body ask={openAsk()} frame="block" />);
  try {
    const body = within(bodyOf(block.container));
    await body.findByRole("radio", { name: "Ship" });
    expect(body.queryByText("Which release path?")).toBe(null);
    expect(body.queryByText("question", { exact: true })).toBe(null);
    expect(body.getByText("carol")).toBeTruthy();
    expect(bodyOf(block.container).querySelector("time")).not.toBe(null);
    expect(bodyOf(block.container).querySelector("[data-ask-bullet]")).toBe(null);
  } finally {
    block.unmount();
  }
});

test("a rewrite's badge stands under the first line's end, outside it, so it takes no width from the words", async () => {
  const rewritten = openAsk({
    rewrite: {
      at: "2026-10-08T00:05:00Z",
      by: "person",
      original: { body: "Ship or hold?", options: [{ label: "Ship" }, { label: "Hold" }] },
      state: "rewritten",
    },
  });
  const card = draw(<Body ask={rewritten} />);
  try {
    const body = bodyOf(card.container);
    const badge = await within(body).findByRole("button", { name: "Rewritten" });
    const end = within(body)
      .getByText("question", { exact: true })
      .closest<HTMLElement>("[data-ask-card-end]");
    if (end === null) throw new Error("the kind stands in no line");
    // Not inside the header line, whose width it would take, but on its own row under it.
    expect(end.contains(badge)).toBe(false);
    expect(end.parentElement?.contains(badge)).toBe(true);
    expect(precedes(end, badge)).toBe(true);
  } finally {
    card.unmount();
  }
});

test("inside NoTooltips no time carries a title", async () => {
  const outside = draw(<Body ask={approvalAsk()} />);
  try {
    const body = bodyOf(outside.container);
    await within(body).findByRole("radio", { name: "Approve" });
    const times = [...body.querySelectorAll("time")];
    // The first line's time, and the earlier approval's.
    expect(times).toHaveLength(2);
    for (const time of times) expect(time.hasAttribute("title")).toBe(true);
  } finally {
    outside.unmount();
  }
  const inside = draw(
    <PageWordsProvider words={NO_TOOLTIPS}>
      <Body ask={approvalAsk()} />
    </PageWordsProvider>
  );
  try {
    const body = bodyOf(inside.container);
    await within(body).findByRole("radio", { name: "Approve" });
    const times = [...body.querySelectorAll("time")];
    expect(times).toHaveLength(2);
    for (const time of times) expect(time.hasAttribute("title")).toBe(false);
  } finally {
    inside.unmount();
  }
});

test("the ask body sends no request", async () => {
  // A client that fails any call: every request the page makes goes through `fetch`.
  const request = spyOn(globalThis, "fetch").mockRejectedValue(
    new Error("the ask body sent a request")
  );
  const view = draw(
    <Body agentNames="cache" ask={approvalAsk()} kindWords renderText={plainText} />
  );
  try {
    const body = within(bodyOf(view.container));
    expect(await body.findByRole("radio", { name: "Approve" })).toBeTruthy();
    expect(body.getByRole("textbox", { name: "Reason" })).toBeTruthy();
    expect(body.getByRole("button", { name: "More actions" })).toBeTruthy();
    // Every read the body could start has had its chance to.
    await waitFor(() => expect(body.getByText(/^Approved at version 11/)).toBeTruthy());
    const tick = Promise.withResolvers<void>();
    setTimeout(tick.resolve, 0);
    await tick.promise;
    expect(request).not.toHaveBeenCalled();
  } finally {
    view.unmount();
    request.mockRestore();
  }
});

test("the urgency word stands beside the kind where the caller sets it, and nowhere else", async () => {
  const set = draw(<Body ask={openAsk({ urgency: "high" })} kindWords />);
  try {
    const body = bodyOf(set.container);
    const kind = await within(body).findByText("question", { exact: true });
    const high = within(body).getByText("High", { exact: true });
    // The urgency word, then the mark between them, then the kind: side by side on one line.
    expect(high.parentElement).toBe(kind.parentElement);
    expect(high.nextElementSibling?.nextElementSibling).toBe(kind);
  } finally {
    set.unmount();
  }
  const unset = draw(<Body ask={openAsk({ urgency: "high" })} />);
  try {
    const body = bodyOf(unset.container);
    await within(body).findByText("question", { exact: true });
    expect(within(body).queryByText("High", { exact: true })).toBe(null);
  } finally {
    unset.unmount();
  }
  // An ask of urgency med or low carries no word, wherever it is set.
  const med = draw(<Body ask={openAsk({ urgency: "med" })} kindWords />);
  try {
    const body = bodyOf(med.container);
    await within(body).findByText("question", { exact: true });
    expect(within(body).queryByText("Medium", { exact: true })).toBe(null);
  } finally {
    med.unmount();
  }
});

/** The menu the split button of `body` opens: each group's items, by name. It closes the menu
 *  again. */
async function menuOf(user: UserEvent, body: HTMLElement): Promise<string[][]> {
  await user.click(within(body).getByRole("button", { name: "More actions" }));
  const menu = await within(document.body).findByRole("menu", { name: "More actions" });
  const groups = Array.from(menu.querySelectorAll("[data-ask-menu] > div"), (group) =>
    Array.from(
      group.querySelectorAll<HTMLElement>("[role=menuitem]"),
      (item) => item.getAttribute("aria-label") ?? ""
    )
  );
  await user.keyboard("{Escape}");
  return groups;
}

/** Each host of the ask body, drawing an ask as that host draws it: the six that draw it inside
 *  `AskCard` (`Inbox.tsx`, `ReadingPane.tsx`, `ThreadBody.tsx`, `ConversationTab.tsx`,
 *  `CommentsTab.tsx`, `AskBlockCard.tsx`) and the three that draw `DashboardAskBody`
 *  (`WaitingList.tsx`, `ThreadItem.tsx`, `ThreadRecord.tsx`, the last two inside the new page's
 *  `NoTooltips`). */
const HOSTS: readonly { readonly name: string; readonly draw: (ask: Ask) => ReactNode }[] = [
  {
    draw: (ask) => <AskCard ask={ask} initialThread={thread(ask)} />,
    name: "the Inbox row",
  },
  {
    draw: (ask) => <AskCard ask={ask} initialThread={thread(ask)} variant="full" />,
    name: "the reading pane",
  },
  {
    draw: (ask) => <AskCard ask={ask} initialThread={thread(ask)} thread="inline" variant="full" />,
    name: "a reply thread's question card",
  },
  {
    draw: (ask) => (
      <AskCard
        ask={ask}
        initialThread={thread(ask)}
        markRead
        thread="collapsed"
        variant="compact"
      />
    ),
    name: "the Conversation tab",
  },
  {
    draw: (ask) => <AskCard ask={ask} documentLink={false} markRead variant="compact" />,
    name: "the margin",
  },
  {
    draw: (ask) => (
      <AskCard ask={ask} frame="block" markRead thread="collapsed" variant="compact" />
    ),
    name: "a decision block",
  },
  {
    draw: (ask) => <DashboardAskBody ask={ask as AskWithTrees} palette="main" />,
    name: "Dashboard's waiting list",
  },
  {
    draw: (ask) => (
      <PageWordsProvider words={NO_TOOLTIPS}>
        <DashboardAskBody ask={ask as AskWithTrees} palette="page" />
      </PageWordsProvider>
    ),
    name: "a Dashboard thread item",
  },
  {
    draw: (ask) => (
      <PageWordsProvider words={NO_TOOLTIPS}>
        <DashboardAskBody ask={ask as AskWithTrees} palette="page" />
      </PageWordsProvider>
    ),
    name: "the outline page's thread record",
  },
];

// On every surface that draws an open ask: one split button, whose menu holds the card's other
// actions in three groups, a shorter menu on an approval request, and no split button on the
// Answers page's change card, which keeps Save answer.
test("AskBody draws the split button on every host", async () => {
  const user = userEvent.setup();
  const asks = [
    {
      ask: openAsk(),
      menu: [
        ["Rewrite", "Ask back", "Hand this question to…"],
        ["Decline to answer"],
        ["Define selected words"],
      ],
    },
    {
      ask: approvalAsk(),
      menu: [["Ask back", "Hand this question to…"], ["Define selected words"]],
    },
  ];
  // A host that hands the card no thread reads it (the margin, a decision block).
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id) => {
    const drawn = asks.find((one) => one.ask.id === id)?.ask ?? openAsk();
    return thread(drawn);
  });
  try {
    for (const host of HOSTS) {
      for (const { ask, menu } of asks) {
        const view = draw(host.draw(ask));
        try {
          const body = bodyOf(view.container);
          await within(body).findByRole("radio", { name: /^Hold|^Approve/ });
          expect(
            within(body).getAllByRole("button", { name: "More actions" }),
            host.name
          ).toHaveLength(1);
          expect(await menuOf(user, body), `${host.name}, ${ask.kind}`).toEqual(menu);
        } finally {
          view.unmount();
        }
      }
    }

    // The Answers page's card changes a recorded answer: Save answer, and no split button.
    const answered = answeredAsk({ author: ASKER });
    const change = draw(<AskCard ask={answered} initialThread={thread(answered)} mode="change" />);
    try {
      const body = within(change.container);
      expect(await body.findByRole("button", { name: "Save answer" })).toBeTruthy();
      expect(body.queryByRole("button", { name: "More actions" })).toBe(null);
    } finally {
      change.unmount();
    }
  } finally {
    getAsk.mockRestore();
  }
});

test("a Rewrite failed badge on an answered ask offers no retry and no Try again (r)", async () => {
  const user = userEvent.setup();
  const rewriteAsk = spyOn(api, "rewriteAsk").mockImplementation(refuse);
  const answered = answeredAsk({
    author: ASKER,
    rewrite: {
      at: "2026-10-05T14:30:00Z",
      by: "person",
      original: { body: "Which service moves first?" },
      reason: "Model timed out.",
      state: "failed",
    },
  });
  const view = draw(<AskCard ask={answered} initialThread={thread(answered)} mode="change" />);
  try {
    const badge = await within(view.container).findByRole("button", { name: "Rewrite failed" });
    expect(badge).toHaveAttribute("title", "Model timed out.");
    expect(badge.getAttribute("title")).not.toContain("Try again (r)");
    await user.click(badge);
    expect(rewriteAsk).not.toHaveBeenCalled();
  } finally {
    view.unmount();
    rewriteAsk.mockRestore();
  }
});

test("after a failed rewrite press, an ask read with a later rewrite shows that rewrite", async () => {
  const user = userEvent.setup();
  const rewrite = mock(() => Promise.reject(new Error("Quota exceeded")));
  const initial = openAsk();
  const queryClient = new QueryClient({
    defaultOptions: {
      mutations: { retry: false },
      queries: { retry: false, staleTime: Number.POSITIVE_INFINITY },
    },
  });
  queryClient.setQueryData(whoAmIQuery().queryKey, {
    event_head: "0",
    kind: "user",
    login: "alice",
  });
  const { rerender, view } = renderCard(<Body ask={initial} rewrite={rewrite} />, queryClient);
  try {
    const body = bodyOf(view.container);
    await user.click(within(body).getByRole("button", { name: "More actions" }));
    await user.click(within(document.body).getByRole("menuitem", { name: "Rewrite" }));

    const failed = await within(body).findByRole("button", { name: "Rewrite failed" });
    expect(failed.getAttribute("title")).toContain("Quota exceeded");
    expect(rewrite).toHaveBeenCalledTimes(1);

    const updated = openAsk({
      question: "Clearer wording of the question.",
      rewrite: {
        at: new Date(Date.now() + 60_000).toISOString(),
        by: "person",
        original: { body: initial.question },
        state: "rewritten",
      },
    });
    rerender(<Body ask={updated} rewrite={rewrite} />);
    expect(await within(body).findByRole("button", { name: "Rewritten" })).toBeTruthy();
    expect(within(body).queryByRole("button", { name: "Rewrite failed" })).toBeNull();
  } finally {
    view.unmount();
  }
});

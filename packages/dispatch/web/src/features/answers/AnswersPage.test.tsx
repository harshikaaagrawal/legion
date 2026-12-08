import { afterEach, beforeAll, beforeEach, expect, type Mock, spyOn, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, render, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";

import { displayTree } from "../../__tests__/display-trees";
import { graphNode } from "../../__tests__/graph-fixture";
import { api } from "../../api/client";
import type {
  AnswerAskInput,
  Ask,
  AskAnswer,
  AskRead,
  DisplayTree,
  MyAnswerRow,
  MyAnswersResponse,
} from "../../api/types";
import { selectWords } from "../inbox/inbox-fixture";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { KeymapProvider } from "../shell/KeymapProvider";
import { appKeymap } from "../shell/keymap";
import { AnswersPage } from "./AnswersPage";

// A row builds the trees it hands the page with `displayTree`, which parses with the page's own
// engine and answers nothing until that engine has loaded. The rows run in random order, and one
// that ran before any other had loaded the engine handed the page no tree, so the file loads it
// before its first row.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

let whoAmI: Mock<typeof api.whoAmI>;
let getReferences: Mock<typeof api.getReferences>;
let getIssueSubscribers: Mock<typeof api.getIssueSubscribers>;

beforeEach(() => {
  whoAmI = spyOn(api, "whoAmI").mockResolvedValue({
    event_head: "0",
    kind: "user",
    login: "alice",
  });
  getReferences = spyOn(api, "getReferences").mockResolvedValue({
    edges: [],
    node: graphNode({ id: "ask-1", kind: "ask" }),
  });
  // A change card with an issue names who the ask reaches, which reads the issue's subscribers;
  // nobody is subscribed here, so the card lists its followers alone.
  getIssueSubscribers = spyOn(api, "getIssueSubscribers").mockResolvedValue([]);
});

afterEach(() => {
  whoAmI.mockRestore();
  getReferences.mockRestore();
  getIssueSubscribers.mockRestore();
});

const shipAnswer: AskAnswer = {
  at: "2026-10-08T03:00:00Z",
  selected: ["Ship"],
  text: "Go now.",
  user: "alice",
};

function answerRow(overrides: Partial<MyAnswerRow> = {}): MyAnswerRow {
  return {
    answer: shipAnswer,
    ask_id: "ask-1",
    ask_kind: "question",
    ask_state: "answered",
    at: shipAnswer.at,
    current: true,
    edited_at: null,
    kind: "answer",
    owner: { issue: { key: "CORE-1", title: "Release train" } },
    question: "Which release path?",
    ref: "/issues/CORE-1/asks/ask-1",
    ...overrides,
  };
}

function page(rows: MyAnswerRow[], total = rows.length, offset = 0): MyAnswersResponse {
  return { limit: 50, offset, rows, total };
}

function answeredAsk(answer: AskAnswer, overrides: Partial<Ask> = {}): Ask {
  return {
    anchor: null,
    answer,
    artifact_id: null,
    asked_of: null,
    asked_of_at: null,
    asked_of_by: null,
    author: { id: "session-1", kind: "session" },
    block_id: null,
    created_at: "2026-10-08T00:00:00Z",
    edited_at: null,
    id: "ask-1",
    issue_key: "CORE-1",
    kind: "question",
    multiple: false,
    opened_event_id: 1,
    options: [{ label: "Ship" }, { label: "Hold" }],
    question: "Which release path?",
    state: "answered",
    urgency: "med",
    ...overrides,
  };
}

function renderPage() {
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter initialEntries={["/answers"]}>
      <QueryClientProvider client={queryClient}>
        <AnswersPage />
      </QueryClientProvider>
    </MemoryRouter>
  );
  return { queryClient, view };
}

test("lists the person's answers and replies newest first with time, owner, question and answer", async () => {
  const listMyAnswers = spyOn(api, "listMyAnswers").mockResolvedValue(
    page([
      answerRow(),
      {
        ask_id: "ask-2",
        ask_kind: "question",
        ask_state: "open",
        at: "2026-10-08T02:00:00Z",
        current: false,
        edited_at: null,
        kind: "reply",
        owner: { document: { name: "Design notes", project: "CORE", slug: "design-notes" } },
        question: "Which colour?",
        ref: "/projects/CORE/documents/design-notes?ask=ask-2",
        reply: { body: "Does blue count?", id: "comment-1" },
      },
      answerRow({
        answer: { ...shipAnswer, at: "2026-10-08T01:00:00Z", selected: ["Hold"], text: null },
        ask_id: "ask-3",
        at: "2026-10-08T01:00:00Z",
        current: false,
        owner: { issue: { key: "CORE-3", title: "Billing" } },
        question: "Freeze billing?",
        ref: "/issues/CORE-3/asks/ask-3",
      }),
    ])
  );
  const { view } = renderPage();
  try {
    expect(await view.findByRole("heading", { name: "Answered by you" })).toBeTruthy();
    expect(view.getByRole("link", { name: "← Inbox" })).toHaveAttribute("href", "/");
    expect(listMyAnswers).toHaveBeenCalledWith({ limit: 50, offset: 0 });

    const rows = view.getAllByRole("listitem").filter((row) => row.dataset.answerRow !== undefined);
    expect(rows.map((row) => row.dataset.answerRow)).toEqual(["ask-1", "ask-2", "ask-3"]);

    const [first, second, third] = rows as [HTMLElement, HTMLElement, HTMLElement];
    expect(first.querySelector("time")?.getAttribute("datetime")).toBe(shipAnswer.at);
    expect(within(first).getByRole("link", { name: /CORE-1/ })).toHaveAttribute(
      "href",
      "/issues/CORE-1"
    );
    await waitFor(() => expect(within(first).getByText("Which release path?")).toBeTruthy());
    expect(within(first).getByText("Ship")).toBeTruthy();
    await waitFor(() => expect(within(first).getByText("Go now.")).toBeTruthy());
    // Open follows the server's ref, an issue ask's item route, as the Inbox row's owner link
    // does: anchored, it lands on its document with the card selected; unanchored, on its turn.
    expect(within(first).getByRole("link", { name: "Open" })).toHaveAttribute(
      "href",
      "/issues/CORE-1/asks/ask-1"
    );
    expect(within(first).queryByText("Changed since")).not.toBeInTheDocument();
    expect(within(first).getByRole("button", { name: "Change answer" })).toBeTruthy();

    expect(within(second).getByRole("link", { name: "CORE · Design notes" })).toHaveAttribute(
      "href",
      "/projects/CORE/documents/design-notes"
    );
    expect(within(second).getByRole("link", { name: "Open" })).toHaveAttribute(
      "href",
      "/projects/CORE/documents/design-notes?ask=ask-2"
    );
    await waitFor(() => expect(within(second).getByText(/Does blue count\?/)).toBeTruthy());
    expect(within(second).getByText("Replied:")).toBeTruthy();
    expect(within(second).queryByRole("button", { name: "Change answer" })).not.toBeInTheDocument();

    // An answer the person later replaced (or someone else's later answer) is history.
    expect(within(third).getByText("Changed since")).toBeTruthy();
    expect(within(third).queryByRole("button", { name: "Change answer" })).not.toBeInTheDocument();
  } finally {
    view.unmount();
    listMyAnswers.mockRestore();
  }
});

// A URL or a `dispatch://` reference in a reply is one of the things the reader came to this
// page to follow. An Answers row is not drawn inside a link or a button (`ReferenceHostIs`), so
// the links inside its reply preview stay live.
test("a link in a reply is a link the reader can follow", async () => {
  const listMyAnswers = spyOn(api, "listMyAnswers").mockResolvedValue(
    page([
      {
        ask_id: "ask-2",
        ask_kind: "question",
        ask_state: "open",
        at: "2026-10-08T02:00:00Z",
        current: false,
        edited_at: null,
        kind: "reply",
        owner: { document: { name: "Design notes", project: "CORE", slug: "design-notes" } },
        question: "Which colour?",
        ref: "/projects/CORE/documents/design-notes?ask=ask-2",
        reply: { body: "See [the palette](https://example.com/palette).", id: "comment-1" },
      },
    ])
  );
  const { view } = renderPage();
  try {
    await view.findByText("Replied:");
    const row = view.container.querySelector<HTMLElement>('[data-answer-row="ask-2"]');
    expect(row).not.toBeNull();
    const link = await waitFor(() =>
      within(row as HTMLElement).getByRole("link", { name: "the palette" })
    );
    expect(link).toHaveAttribute("href", "https://example.com/palette");
  } finally {
    view.unmount();
    listMyAnswers.mockRestore();
  }
});

// Each pill draws its label from the tree the row carries beside it, at the label's own index,
// and parses nothing (`answers-chosen-options`): the trees here read `Sail` and `wait` where the
// labels' markdown says `Ship` and `hold`, so a pill that parsed its label, or took another
// label's tree, would show other words.
test("a row's chosen options are drawn from the trees of their labels", async () => {
  const listMyAnswers = spyOn(api, "listMyAnswers").mockResolvedValue(
    page([
      answerRow({
        answer: {
          ...shipAnswer,
          selected: ["**Ship** it", "*hold* it"],
          selected_trees: [
            displayTree("**Sail** it") as DisplayTree,
            displayTree("*wait* it") as DisplayTree,
          ],
          text: null,
        },
      }),
    ])
  );
  const { view } = renderPage();
  try {
    const [row] = (await view.findAllByRole("listitem")).filter(
      (item) => item.dataset.answerRow !== undefined
    ) as [HTMLElement];
    await waitFor(() => expect(row.querySelector("strong")?.textContent).toBe("Sail"));
    expect(row.querySelector("em")?.textContent).toBe("wait");
    expect(within(row).queryByText(/Ship|hold/)).toBeNull();
  } finally {
    view.unmount();
    listMyAnswers.mockRestore();
  }
});

test("a current answer that cannot be changed says why in place of Change answer", async () => {
  const listMyAnswers = spyOn(api, "listMyAnswers").mockResolvedValue(
    page([
      answerRow({
        answer: { ...shipAnswer, selected: ["Approve"], text: null },
        ask_id: "ask-approval",
        ask_kind: "approval",
        question: "Approve spec (version 2)?",
      }),
      answerRow({ ask_id: "ask-closed", ask_state: "resolved", question: "Closed question?" }),
      answerRow({ ask_id: "ask-open", ask_state: "open", question: "Asked again?" }),
      answerRow({ ask_id: "ask-answered", question: "Still answered?" }),
    ])
  );
  const { view } = renderPage();
  try {
    await view.findAllByRole("link", { name: "Open" });
    const row = (id: string) =>
      view.container.querySelector<HTMLElement>(`[data-answer-row="${id}"]`) as HTMLElement;
    const reasons: Record<string, string> = {
      "ask-approval": "An approval can't be changed",
      "ask-closed": "Closed, so it can't be changed",
      "ask-open": "Open again: answer it from the Inbox",
    };
    for (const [id, reason] of Object.entries(reasons)) {
      expect(within(row(id)).queryByRole("button", { name: "Change answer" })).toBeNull();
      expect(within(row(id)).getByText(reason)).toBeTruthy();
    }
    // An answer that can be changed offers the control and gives no reason.
    const answered = row("ask-answered");
    expect(within(answered).getByRole("button", { name: "Change answer" })).toBeTruthy();
    expect(answered.querySelector("[data-answer-unchangeable]")).toBeNull();
  } finally {
    view.unmount();
    listMyAnswers.mockRestore();
  }
});

test("says so when the person has answered nothing", async () => {
  const listMyAnswers = spyOn(api, "listMyAnswers").mockResolvedValue(page([]));
  const { view } = renderPage();
  try {
    expect(await view.findByText("You have not answered or replied on an ask yet.")).toBeTruthy();
  } finally {
    view.unmount();
    listMyAnswers.mockRestore();
  }
});

test("Show more appends the next page", async () => {
  const user = userEvent.setup();
  const firstPage = Array.from({ length: 50 }, (_, index) =>
    answerRow({
      ask_id: `ask-${index}`,
      at: `2026-10-08T03:${String(59 - index).padStart(2, "0")}:00Z`,
    })
  );
  const listMyAnswers = spyOn(api, "listMyAnswers").mockImplementation(async ({ offset }) =>
    offset === 0
      ? page(firstPage, 51, 0)
      : page([answerRow({ ask_id: "ask-last", at: "2026-10-07T00:00:00Z" })], 51, 50)
  );
  const { view } = renderPage();
  try {
    await user.click(await view.findByRole("button", { name: "Show more" }));
    await waitFor(() =>
      expect(view.container.querySelector('[data-answer-row="ask-last"]')).not.toBeNull()
    );
    expect(listMyAnswers).toHaveBeenLastCalledWith({ limit: 50, offset: 50 });
    expect(view.container.querySelectorAll("[data-answer-row]")).toHaveLength(51);
    expect(view.queryByRole("button", { name: "Show more" })).not.toBeInTheDocument();
  } finally {
    view.unmount();
    listMyAnswers.mockRestore();
  }
});

test("Change answer opens its card under the answer row, not a newer reply on the same ask", async () => {
  const user = userEvent.setup();
  // The viewer answered, then replied on the same ask: the reply sorts above the answer, and
  // the card belongs under the answer whose Change answer opened it.
  const listMyAnswers = spyOn(api, "listMyAnswers").mockResolvedValue(
    page([
      {
        ask_id: "ask-1",
        ask_kind: "question",
        ask_state: "answered",
        at: "2026-10-08T05:00:00Z",
        current: false,
        edited_at: null,
        kind: "reply",
        owner: { issue: { key: "CORE-1", title: "Release train" } },
        question: "Which release path?",
        ref: "/issues/CORE-1/asks/ask-1",
        reply: { body: "Is Hold safer?", id: "comment-9" },
      },
      answerRow(),
    ])
  );
  const ask = answeredAsk(shipAnswer);
  const getAsk = spyOn(api, "getAsk").mockResolvedValue({
    answers: [shipAnswer],
    ask,
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  });
  const { view } = renderPage();
  try {
    await user.click(await view.findByRole("button", { name: "Change answer" }));
    expect(await view.findByRole("button", { name: "Save answer" })).toBeTruthy();
    const card = view.container.querySelector<HTMLElement>('[data-answer-card="ask-1"]');
    if (card === null) throw new Error("Change answer opened no card");
    const above = card.previousElementSibling as HTMLElement | null;
    if (above === null) throw new Error("the card has no row above it");
    expect(above.dataset.answerRow).toBe("ask-1");
    expect(within(above).queryByText("Replied:")).not.toBeInTheDocument();
    expect(within(above).getByText("Ship")).toBeTruthy();
    // The answer row whose card is open offers no second Change answer.
    expect(view.queryByRole("button", { name: "Change answer" })).not.toBeInTheDocument();
  } finally {
    view.unmount();
    listMyAnswers.mockRestore();
    getAsk.mockRestore();
  }
});

test("a row's Change answer opens the seeded form; after Save the row and the card show the change", async () => {
  const user = userEvent.setup();
  const holdAnswer: AskAnswer = {
    at: "2026-10-08T04:00:00Z",
    selected: ["Hold"],
    text: null,
    user: "alice",
  };
  const before = answeredAsk(shipAnswer);
  const after = answeredAsk(holdAnswer);
  let changed = false;
  const listMyAnswers = spyOn(api, "listMyAnswers").mockImplementation(async () =>
    changed
      ? page([answerRow({ answer: holdAnswer, at: holdAnswer.at }), answerRow({ current: false })])
      : page([answerRow()])
  );
  const getAsk = spyOn(api, "getAsk").mockImplementation(
    async (): Promise<AskRead> =>
      changed
        ? {
            answers: [shipAnswer, holdAnswer],
            ask: after,
            claimant: null,
            edits: [],
            followers: [],
            replies: [],
            route: null,
            route_status: null,
            route_holder: null,
            route_status_reason: null,
          }
        : {
            answers: [shipAnswer],
            ask: before,
            claimant: null,
            edits: [],
            followers: [],
            replies: [],
            route: null,
            route_status: null,
            route_holder: null,
            route_status_reason: null,
          }
  );
  const sent: AnswerAskInput[] = [];
  const answerAsk = spyOn(api, "answerAsk").mockImplementation(async (_id, input) => {
    sent.push(input);
    changed = true;
    return after;
  });
  const { view } = renderPage();
  try {
    await user.click(await view.findByRole("button", { name: "Change answer" }));
    const ship = (await view.findByRole("radio", { name: "Ship" })) as HTMLInputElement;
    expect(ship.checked).toBe(true);
    // The form opened, not a second completion card.
    const opened = view.container.querySelector<HTMLElement>('[data-answer-card="ask-1"]');
    if (opened === null) throw new Error("Change answer opened no card");
    expect(within(opened).queryByText(/Answered by/)).not.toBeInTheDocument();
    expect(within(opened).getByRole("button", { name: "Save answer" })).toBeTruthy();
    await user.click(view.getByRole("radio", { name: "Hold" }));
    await user.clear(view.getByLabelText("Your answer"));
    await user.click(view.getByRole("button", { name: "Save answer" }));

    await waitFor(() =>
      expect(sent).toEqual([
        { expected_answer_at: shipAnswer.at, expected_edited_at: null, selected: ["Hold"] },
      ])
    );
    // The row now carries the new answer, the old answer's row reads as history, and the card
    // that stays open below shows both answers in order.
    await waitFor(() =>
      expect(view.container.querySelectorAll('[data-answer-row="ask-1"]')).toHaveLength(2)
    );
    const rows = [...view.container.querySelectorAll<HTMLElement>('[data-answer-row="ask-1"]')];
    const [top, older] = rows as [HTMLElement, HTMLElement];
    expect(within(top).getByText("Hold")).toBeTruthy();
    expect(within(older).getByText("Changed since")).toBeTruthy();
    const card = view.container.querySelector<HTMLElement>('[data-answer-card="ask-1"]');
    if (card === null) throw new Error("the change card closed after Save");
    await waitFor(() => expect(within(card).getByText("Show 1 earlier answer")).toBeTruthy());
    expect(within(card).getByText(/Answered by/)).toBeTruthy();
    await user.click(within(card).getByText("Show 1 earlier answer"));
    expect(within(card).getByText("Go now.")).toBeTruthy();
  } finally {
    view.unmount();
    listMyAnswers.mockRestore();
    getAsk.mockRestore();
    answerAsk.mockRestore();
  }
});

test("a reply row whose comment was deleted reads as deleted and gives no part of its body", async () => {
  // With the engine loaded a body paints in the same pass as the deleted line, so a body the row
  // drew would be on the page when the check below first passes.
  await warmMarkdownRenderer();
  const listMyAnswers = spyOn(api, "listMyAnswers").mockResolvedValue(
    page([
      {
        ask_id: "ask-2",
        ask_kind: "question",
        ask_state: "open",
        at: "2026-10-08T02:00:00Z",
        current: false,
        edited_at: null,
        kind: "reply",
        owner: { issue: { key: "CORE-1", title: "Release train" } },
        question: "Which colour?",
        ref: "/issues/CORE-1/asks/ask-2",
        // The body stays beside the marks, so only the row's own reading of the marks keeps
        // it off the page.
        reply: {
          body: "Does blue count?",
          deleted_at: "2026-10-08T02:30:00Z",
          deleted_by: { id: "alice", kind: "user" },
          id: "comment-1",
        },
      },
    ])
  );
  const { view } = renderPage();

  try {
    await waitFor(() => {
      const row = view.container.querySelector('[data-answer-row="ask-2"]');
      expect(row?.textContent).toContain("Deleted by alice");
      expect(row?.textContent).not.toContain("Does blue count?");
    });
  } finally {
    view.unmount();
    listMyAnswers.mockRestore();
  }
});

test("a reply row whose comment was edited says so on its label, and one nobody edited does not", async () => {
  const reply = (id: string, editedAt: string | undefined): MyAnswerRow => ({
    ask_id: id,
    ask_kind: "question",
    ask_state: "open",
    at: "2026-10-08T02:00:00Z",
    current: false,
    edited_at: null,
    kind: "reply",
    owner: { issue: { key: "CORE-1", title: "Release train" } },
    question: "Which colour?",
    ref: `/issues/CORE-1/asks/${id}`,
    reply: { body: "Blue.", edited_at: editedAt, id: `comment-${id}` },
  });
  const listMyAnswers = spyOn(api, "listMyAnswers").mockResolvedValue(
    page([reply("ask-2", "2026-10-08T02:30:00Z"), reply("ask-3", undefined)])
  );
  const { view } = renderPage();

  try {
    await waitFor(() => {
      const edited = view.container.querySelector('[data-answer-row="ask-2"]');
      expect(edited?.textContent).toContain("Replied · edited: Blue.");
    });
    const standing = view.container.querySelector('[data-answer-row="ask-3"]');
    expect(standing?.textContent).toContain("Replied: Blue.");
    expect(standing?.textContent).not.toContain("edited");
  } finally {
    view.unmount();
    listMyAnswers.mockRestore();
  }
});

// The card a Change answer opens offers Quote reply and Define over its question, and the
// selection bar names their keys. A selection made with the mouse leaves the focus where the
// press put it, outside the card, whose own keys then do not act: the page's `q` and `d` do. The
// row reads `d` from the keymap, which says it applies over the words: the popover Define opens
// places itself from measures happy-dom does not take.
test("q and d act on the selected words of the card a Change answer opens, the focus outside it", async () => {
  const user = userEvent.setup();
  const listMyAnswers = spyOn(api, "listMyAnswers").mockResolvedValue(page([answerRow()]));
  const getAsk = spyOn(api, "getAsk").mockResolvedValue({
    answers: [shipAnswer],
    ask: answeredAsk(shipAnswer),
    claimant: null,
    edits: [],
    followers: [],
    replies: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
  });
  const view = render(
    <MemoryRouter initialEntries={["/answers"]}>
      <QueryClientProvider
        client={
          new QueryClient({
            defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
          })
        }
      >
        <KeymapProvider>
          <AnswersPage />
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );
  try {
    await user.click(await view.findByRole("button", { name: "Change answer" }));
    const box = (await view.findByLabelText("Your answer")) as HTMLTextAreaElement;
    const card = view.container.querySelector<HTMLElement>('[data-answer-card="ask-1"]');
    if (card === null) throw new Error("Change answer opened no card");
    // The question's words are drawn by the Markdown engine, a module loaded on first use, into an
    // element that is mounted before they are: the row waits for the words, since a selection of
    // the element alone selects nothing to quote or define.
    await waitFor(() => {
      const question = card.querySelector("[data-ask-question] .dispatch-markdown");
      if (question?.textContent !== "Which release path?") {
        throw new Error("the question's words have not rendered");
      }
    });
    const outside = view.getByRole("link", { name: "← Inbox" });

    act(() => outside.focus());
    selectWords(card, "[data-ask-question] .dispatch-markdown");
    const define = appKeymap
      .describe()
      .find((key) => key.scope === "answers" && key.id === "define-selected-ask-words");
    expect(define).toEqual(expect.objectContaining({ enabled: true, keys: ["d"] }));
    await user.keyboard("q");
    // The box holds the answer's note, which the change seeds it with, and then the quote.
    await waitFor(() => expect(box.value).toBe("Go now.\n\n> Which release path?\n\n"));
  } finally {
    window.getSelection()?.removeAllRanges();
    view.unmount();
    listMyAnswers.mockRestore();
    getAsk.mockRestore();
  }
});

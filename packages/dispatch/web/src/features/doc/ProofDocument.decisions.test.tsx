import { beforeAll, beforeEach, expect, spyOn, test } from "bun:test";
import { type ProseMirrorNode, Schema } from "@legion/proof-editor/display";
import { act, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import { commentDeliveryFields } from "../../__tests__/comment-fixture";
import { keyedAttempt } from "../../__tests__/keyed-attempt";
import { answerRequests } from "../../__tests__/network";
import {
  answerTextReadsWithTheSeededText,
  artifact,
  createQueryClient,
  documentSurfaceHandlers,
  renderProofDocument,
} from "../../__tests__/proof-document";
import { answerQuestionOf, NAMED_QUESTION } from "../../__tests__/question-answers";
import { api } from "../../api/client";
import type { Artifact, Ask, IssueAskRow } from "../../api/types";
import { warmMarkdownRenderer } from "../refs/markdown-engine";

// The rows draw through the shared renderer, whose Markdown engine loads lazily, and they run in
// random order, so the file loads the engine before its first row, whichever row that is.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

answerTextReadsWithTheSeededText();

/**
 * What `GET /api/v1/issues/CORE-1/asks` answers for the rest of the test: the rows the test
 * seeded into the asks cache, so the refetch a write sets off hands the block back the same ask
 * rather than dropping it. A test that spies `api.listIssueAsks` never reaches the handler.
 */
let issueAskRows: IssueAskRow[] = [];

beforeEach(() => {
  issueAskRows = [];
  answerRequests(...documentSurfaceHandlers({ asks: () => issueAskRows }));
});

// ---------------------------------------------------------------------------------------------
// Decision (`:::ask`) blocks: the wiring from editor node views to the React card and back to
// the answer route. The card itself is covered in AskBlockCard.test.tsx.
// ---------------------------------------------------------------------------------------------

const askSchema = new Schema({
  nodes: {
    doc: { content: "block+" },
    paragraph: { content: "inline*", group: "block" },
    text: { group: "inline" },
    bullet_list: { content: "list_item+", group: "block" },
    list_item: { content: "paragraph+" },
    ask: {
      attrs: {
        answer: { default: undefined },
        answered_at: { default: undefined },
        answered_by: { default: undefined },
        blockId: { default: null },
        invalid: { default: undefined },
        multiple: { default: false },
        selected: { default: undefined },
        // A server attribute has no default in the editor's schema: a block the server wrote no
        // state into holds none.
        state: { default: undefined },
        urgency: { default: "med" },
      },
      content: "paragraph+ bullet_list?",
      group: "block",
    },
  },
});

function askNode(attrs: Record<string, unknown>): ProseMirrorNode {
  return askSchema.node("ask", { blockId: "b-1", ...attrs }, [
    askSchema.node("paragraph", undefined, [askSchema.text("Should we ship?")]),
    askSchema.node("bullet_list", undefined, [
      askSchema.node("list_item", undefined, [
        askSchema.node("paragraph", undefined, [askSchema.text("Ship: Release it")]),
      ]),
      askSchema.node("list_item", undefined, [
        askSchema.node("paragraph", undefined, [askSchema.text("Hold")]),
      ]),
    ]),
  ]);
}

const blockAsk: Ask = {
  anchor: null,
  answer: null,
  author: { id: "01a086ad", kind: "session", origin: { session_title: "Architect for CORE-1" } },
  artifact_id: null,
  asked_of: null,
  asked_of_at: null,
  asked_of_by: null,
  block_artifact: { id: "artifact-1", primary: true, slug: "spec" },
  block_id: "b-1",
  created_at: new Date(Date.now() - 3 * 60_000).toISOString(),
  edited_at: null,
  id: "ask-1",
  issue_key: "CORE-1",
  kind: "question",
  multiple: false,
  opened_event_id: 1,
  options: [{ description: "Release it", label: "Ship" }, { label: "Hold" }],
  question: "Should we ship?",
  state: "open",
  urgency: "high",
};

test("ProofDocument hands its decision blocks the indexed ask; the hosted card answers through the ask route and the document's reads refresh", async () => {
  const user = userEvent.setup();
  const queryClient = createQueryClient();
  queryClient.setQueryData(["asks", "CORE-1"], [blockAsk]);
  issueAskRows = [{ ...blockAsk, last_reply: null }];
  queryClient.setQueryData(["artifact", "artifact-1", "text"], {
    markdown: "stale",
    unsettled: true,
  });
  const getAsk = spyOn(api, "getAsk").mockResolvedValue({
    ask: blockAsk,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  });
  const answerAsk = spyOn(api, "answerAsk").mockResolvedValue({
    ...blockAsk,
    answer: { at: new Date().toISOString(), selected: ["Ship"], text: "Go.", user: "alice" },
    state: "answered",
  });
  const { editors, sync, view } = renderProofDocument({ queryClient });

  try {
    await sync();
    await waitFor(() => expect(editors).toHaveLength(1));
    const editor = editors[0];
    if (editor === undefined) throw new Error("editor missing");
    // The fake editor records the node views the host installs; constructing the `ask` one is
    // what the real editor does for every ask node in the document.
    const nodeViews = editor.viewProps.nodeViews as Record<
      string,
      (node: ProseMirrorNode) => { dom: HTMLElement; destroy(): void }
    >;
    const construct = nodeViews.ask;
    if (construct === undefined) throw new Error("the ask node view was not installed");
    let askView: { dom: HTMLElement; destroy(): void } | undefined;
    act(() => {
      askView = construct(askNode({ urgency: "high" }));
      if (askView !== undefined) editor.root.append(askView.dom);
    });
    const section = editor.root.querySelector("section[data-dispatch-ask-block]");
    if (section === null) throw new Error("the ask block shell was not mounted");
    const block = within(section as HTMLElement);
    // The block hosts the shared ask card for its indexed row: it names the asker, in the
    // block's own header, and reads the thread the Inbox card would.
    await block.findByRole("article", { name: "Urgency: High" });
    expect(await block.findByText("Architect for CORE-1")).toBeDefined();
    await waitFor(() => expect(getAsk).toHaveBeenCalledWith("ask-1"));
    await user.click(await block.findByRole("radio", { name: "Ship Release it" }));
    await user.click(block.getByLabelText("Your answer"));
    await user.paste("Go.");
    const getArtifactText = spyOn(api, "getArtifactText");
    const textReadsBeforeAnswer = getArtifactText.mock.calls.length;
    await user.click(block.getByRole("button", { name: "Answer" }));
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
    expect(answerAsk.mock.calls[0]).toEqual([
      "ask-1",
      { expected_edited_at: null, selected: ["Ship"], text: "Go." },
      keyedAttempt,
    ]);
    // The server writes the outcome into the block, so the document's own reads go stale and the
    // text is read again.
    await waitFor(() =>
      expect(getArtifactText.mock.calls.length).toBeGreaterThan(textReadsBeforeAnswer)
    );
    act(() => askView?.destroy());
    await waitFor(() => expect(section.querySelector("[data-dispatch-ask-pill]")).toBeNull());
  } finally {
    answerAsk.mockRestore();
    getAsk.mockRestore();
    view.unmount();
  }
});

test("after Ask back on a decision block, the hosted card's turn label follows the refetched issue asks to the agent's turn", async () => {
  const user = userEvent.setup();
  const openAsk: Ask = { ...blockAsk, waiting_on: "human" };
  // The list route answers rows: the ask plus its newest reply, and no thread unasked.
  const handedOver: IssueAskRow = {
    ...blockAsk,
    last_reply: null,
    waiting_on: "agent",
  };
  const queryClient = createQueryClient();
  queryClient.setQueryData(["asks", "CORE-1"], [openAsk]);
  // The owner's list is what the block reads; after the clarification the server says the
  // asker holds the turn.
  const listIssueAsks = spyOn(api, "listIssueAsks").mockResolvedValue([handedOver]);
  const getAsk = spyOn(api, "getAsk").mockResolvedValue({
    ask: openAsk,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  });
  const createComment = spyOn(api, "createComment").mockResolvedValue({
    anchor: null,
    ask_id: "ask-1",
    author: { id: "alice", kind: "user" },
    body: "Ship where?",
    created_at: new Date().toISOString(),
    ...commentDeliveryFields(),
    edited_at: null,
    id: "comment-1",
    issue_key: "CORE-1",
    reply_to: null,
    resolved: false,
    resolved_at: null,
    resolved_by: null,
    suggestion: null,
    turn: "agent",
  });
  const { editors, sync, view } = renderProofDocument({ queryClient });

  try {
    await sync();
    await waitFor(() => expect(editors).toHaveLength(1));
    const editor = editors[0];
    if (editor === undefined) throw new Error("editor missing");
    const nodeViews = editor.viewProps.nodeViews as Record<
      string,
      (node: ProseMirrorNode) => { dom: HTMLElement; destroy(): void }
    >;
    const construct = nodeViews.ask;
    if (construct === undefined) throw new Error("the ask node view was not installed");
    act(() => {
      const askView = construct(askNode({ urgency: "high" }));
      editor.root.append(askView.dom);
    });
    const section = editor.root.querySelector("section[data-dispatch-ask-block]");
    if (section === null) throw new Error("the ask block shell was not mounted");
    const block = within(section as HTMLElement);
    // The reader's own question names no turn: it is waiting on them wherever it is drawn.
    await block.findByRole("radio", { name: "Ship Release it" });
    expect(block.queryByTestId("turn-ask-1")).toBeNull();
    // Ask back is the card's menu's; it puts the answer box to asking back, which the action
    // then sends.
    await user.click(block.getByRole("button", { name: "More actions" }));
    await user.click(await within(document.body).findByRole("menuitem", { name: "Ask back" }));
    await user.click(block.getByLabelText("Your answer"));
    await user.paste("Ship where?");
    await user.click(block.getByRole("button", { name: "Ask back" }));
    await waitFor(() => expect(createComment).toHaveBeenCalledTimes(1));
    // The clarification invalidates the owner's asks; the refetch hands the block the new turn.
    await waitFor(() => expect(listIssueAsks).toHaveBeenCalled());
    await waitFor(() =>
      expect(block.getByTestId("turn-ask-1").textContent).toBe("Waiting on Architect for CORE-1")
    );
  } finally {
    createComment.mockRestore();
    getAsk.mockRestore();
    listIssueAsks.mockRestore();
    view.unmount();
  }
});

test("a closed issue's current document shows a withdrawn block's record from its ask row; a saved version reads only its own attributes", async () => {
  const withdrawn: Ask = {
    ...blockAsk,
    resolution: {
      actor: { id: "alice", kind: "user" },
      at: new Date().toISOString(),
      kind: "withdrawn",
      reason: "Withdrawn by the close of CORE-1.",
    },
    state: "resolved",
  };
  const queryClient = createQueryClient();
  queryClient.setQueryData(["asks", "CORE-1"], [withdrawn]);
  issueAskRows = [{ ...withdrawn, last_reply: null }];
  queryClient.setQueryData(["whoami"], { kind: "user", login: "alice" });
  queryClient.setQueryData(["artifact", "artifact-1", "version", 1], {
    authors: [{ id: "alice", kind: "user" }],
    created_at: "2026-09-09T00:00:00Z",
    markdown: "The saved version",
    // The reading the server sends of that text: what the version view draws (`VersionView`).
    markdown_tree: {
      content: [{ content: [{ text: "The saved version", type: "text" }], type: "paragraph" }],
      type: "doc",
    },
    named: false,
    number: 1,
    summary: null,
  });
  const { editors, rerender, sync, view } = renderProofDocument({ queryClient });
  const mountBlock = (index: number) => {
    const editor = editors[index];
    if (editor === undefined) throw new Error(`editor ${index} missing`);
    const nodeViews = editor.viewProps.nodeViews as Record<
      string,
      (node: ProseMirrorNode) => { dom: HTMLElement; destroy(): void }
    >;
    const construct = nodeViews.ask;
    if (construct === undefined) throw new Error("the ask node view was not installed");
    act(() => {
      editor.root.append(construct(askNode({ state: "resolved", urgency: "high" })).dom);
    });
    const section = editor.root.querySelector("section[data-dispatch-ask-block]");
    if (section === null) throw new Error("the ask block shell was not mounted");
    return section as HTMLElement;
  };

  try {
    await sync();
    await waitFor(() => expect(editors).toHaveLength(1));
    rerender({ isClosed: true });
    const current = within(mountBlock(0));
    expect((await current.findByTestId("ask-resolution-badge")).textContent).toBe("Withdrawn");
    expect(current.getByText(/Withdrawn when alice closed the issue$/)).toBeDefined();
    expect(current.queryByText(/Withdrawn by the close of CORE-1/)).not.toBeInTheDocument();
    expect(current.queryByRole("radio")).not.toBeInTheDocument();
    expect(current.queryByRole("button", { name: "Answer" })).not.toBeInTheDocument();

    // The same block and row on a saved version: the version reads its own attributes, so a
    // withdrawal made after it never shows there.
    rerender({ isClosed: true, version: 1 });
    await waitFor(() => expect(editors).toHaveLength(2));
    const saved = within(mountBlock(1));
    expect(await saved.findByText("Resolved")).toBeDefined();
    expect(saved.queryByTestId("ask-resolution-badge")).not.toBeInTheDocument();
    expect(saved.queryByText(/Withdrawn/)).not.toBeInTheDocument();
  } finally {
    view.unmount();
  }
});

test("a copy on a saved version that records no answer state finds its source as the live card does", async () => {
  // The live text identifies the source. An ask with the same block id is not enough.
  const source: Ask = {
    ...blockAsk,
    answer: {
      at: new Date().toISOString(),
      selected: ["Ship"],
      text: "Ship on Friday.",
      user: "bob",
    },
    block_artifact: { id: "artifact-plan", primary: false, slug: "plan" },
    id: "ask-source",
    state: "answered",
  };
  const queryClient = createQueryClient();
  const decoy: Ask = {
    ...blockAsk,
    block_artifact: { id: "artifact-notes", primary: false, slug: "notes-md" },
    id: "ask-decoy",
  };
  queryClient.setQueryData(["asks", "CORE-1"], [decoy, source]);
  issueAskRows = [decoy, source].map((ask) => ({ ...ask, last_reply: null }));
  queryClient.setQueryData(["artifact", "artifact-1", "text"], {
    asks: [
      {
        block_id: "b-1",
        copied_from: source.id,
        copied_from_document: "dispatch://CORE-1/artifact/plan",
        state: "answered",
      },
    ],
    markdown: ':::ask{#b-1 urgency="high" multiple="false"}\nShould we ship?\n:::\n',
  });
  queryClient.setQueryData(["whoami"], { kind: "user", login: "alice" });
  // An older saved version carries no state or source on its opening line.
  queryClient.setQueryData(["artifact", "artifact-1", "version", 1], {
    authors: [{ id: "alice", kind: "user" }],
    created_at: "2026-09-09T00:00:00Z",
    markdown: ':::ask{#b-1 urgency="high" multiple="false"}\nShould we ship?\n:::\n',
    markdown_tree: {
      content: [{ content: [{ text: "The saved version", type: "text" }], type: "paragraph" }],
      type: "doc",
    },
    named: false,
    number: 1,
    summary: null,
  });
  const { editors, rerender, sync, view } = renderProofDocument({ queryClient });

  try {
    await sync();
    await waitFor(() => expect(editors).toHaveLength(1));
    // The saved version opens in an editor of its own, after the live document's.
    rerender({ version: 1 });
    await waitFor(() => expect(editors).toHaveLength(2));
    const editor = editors[1];
    if (editor === undefined) throw new Error("the version's editor is missing");
    const nodeViews = editor.viewProps.nodeViews as Record<
      string,
      (node: ProseMirrorNode) => { dom: HTMLElement; destroy(): void }
    >;
    const construct = nodeViews.ask;
    if (construct === undefined) throw new Error("the ask node view was not installed");
    act(() => {
      editor.root.append(construct(askNode({ urgency: "high" })).dom);
    });
    const section = editor.root.querySelector("section[data-dispatch-ask-block]");
    if (section === null) throw new Error("the ask block shell was not mounted");
    expect(section.closest('[data-testid="version-view"]')).not.toBeNull();
    const block = within(section as HTMLElement);
    expect((await block.findByText(/Copied from/)).textContent).toBe(
      "Copied from CORE-1 plan, answered there"
    );
    expect(section.querySelector("[data-dispatch-ask-answer]")?.textContent).toBe(
      "Ship on Friday."
    );
  } finally {
    view.unmount();
  }
});

// A saved version of an answered ask. One this build writes keeps on the block's opening line its
// state and who answered it when, and never the words or the options chosen (the server's
// `keptAskState`), so the block reads its answer from the server's read of the ask, as the live
// card does. One the release before wrote records the answer too, and is read as it was written.
test.each([
  {
    answer: "Ship on Friday.",
    attrs: { answered_at: "2026-11-16T09:00:00Z", answered_by: "bob", state: "answered" },
    // The options are Ship and Hold, in that order: the row of the option chosen is the one marked.
    chosen: ["true", "false"],
    name: "one this build writes, from the ask",
    opener:
      ':::ask{#b-1 urgency="high" multiple="false" state="answered" answered_by="bob" answered_at="2026-11-16T09:00:00Z"}',
  },
  {
    answer: "Hold for the review.",
    attrs: {
      answer: "Hold for the review.",
      answered_at: "2026-11-16T09:00:00Z",
      answered_by: "bob",
      selected: ["Hold"],
      state: "answered",
    },
    chosen: ["false", "true"],
    name: "one the release before wrote, as it records it",
    opener:
      ':::ask{#b-1 urgency="high" multiple="false" state="answered" answered_by="bob" answered_at="2026-11-16T09:00:00Z" selected="[&#x22;Hold&#x22;]" answer="Hold for the review."}',
  },
])(
  "a saved version of an answered ask draws who answered and the answer: $name",
  async ({ answer, attrs, chosen, opener }) => {
    const answered: Ask = {
      ...blockAsk,
      answer: {
        at: "2026-11-16T09:00:00Z",
        selected: ["Ship"],
        text: "Ship on Friday.",
        user: "bob",
      },
      state: "answered",
    };
    const queryClient = createQueryClient();
    queryClient.setQueryData(["asks", "CORE-1"], [answered]);
    issueAskRows = [{ ...answered, last_reply: null }];
    queryClient.setQueryData(["whoami"], { kind: "user", login: "alice" });
    queryClient.setQueryData(["artifact", "artifact-1", "version", 1], {
      authors: [{ id: "alice", kind: "user" }],
      created_at: "2026-11-16T09:01:00Z",
      markdown: `${opener}\nShould we ship?\n\n- Ship: Release it\n- Hold\n:::\n`,
      markdown_tree: {
        content: [{ content: [{ text: "The saved version", type: "text" }], type: "paragraph" }],
        type: "doc",
      },
      named: false,
      number: 1,
      summary: null,
    });
    const { editors, rerender, sync, view } = renderProofDocument({ queryClient });

    try {
      await sync();
      await waitFor(() => expect(editors).toHaveLength(1));
      rerender({ version: 1 });
      await waitFor(() => expect(editors).toHaveLength(2));
      const editor = editors[1];
      if (editor === undefined) throw new Error("the version's editor is missing");
      const nodeViews = editor.viewProps.nodeViews as Record<
        string,
        (node: ProseMirrorNode) => { dom: HTMLElement; destroy(): void }
      >;
      const construct = nodeViews.ask;
      if (construct === undefined) throw new Error("the ask node view was not installed");
      act(() => {
        editor.root.append(construct(askNode({ ...attrs, urgency: "high" })).dom);
      });
      const section = editor.root.querySelector("section[data-dispatch-ask-block]");
      if (section === null) throw new Error("the ask block shell was not mounted");
      expect(section.closest('[data-testid="version-view"]')).not.toBeNull();
      const block = within(section as HTMLElement);
      expect(await block.findByText("Answered by bob")).toBeDefined();
      expect(section.querySelector("[data-dispatch-ask-answer]")?.textContent).toBe(answer);
      // A row's label draws later, through `MarkdownBody`; which row is marked is drawn at once.
      expect(
        [...section.querySelectorAll("[data-selected]")].map((row) =>
          row.getAttribute("data-selected")
        )
      ).toEqual([...chosen]);
    } finally {
      view.unmount();
    }
  }
);

test("the open-decision link names its block as encodeBlockId writes it, in its href and in the hash it sets", async () => {
  const user = userEvent.setup();
  const decision: Ask = { ...blockAsk, block_id: "ship_it" };
  const queryClient = createQueryClient();
  queryClient.setQueryData(["asks", "CORE-1"], [decision]);
  const listIssueAsks = spyOn(api, "listIssueAsks").mockResolvedValue([
    { ...decision, last_reply: null },
  ]);
  const originalHash = window.location.hash;
  const { editors, sync, view } = renderProofDocument({ queryClient });

  try {
    await sync();
    await waitFor(() => expect(editors).toHaveLength(1));
    const nav = await within(view.container).findByRole("navigation", { name: "Open decisions" });
    const link = within(nav).getByRole("link", { name: "Should we ship?" });
    expect(link).toHaveAttribute("href", "#b-ship%5Fit");
    await user.click(link);
    expect(window.location.hash).toBe("#b-ship%5Fit");
    expect(editors[0]?.focusedBlocks).toContain("ship_it");
  } finally {
    window.history.replaceState(null, "", originalHash || "/");
    listIssueAsks.mockRestore();
    view.unmount();
  }
});

// A link's words and its `title` hold no markup, so the open-decision link reads its question's
// plain-text projection: the bold goes and the issue's address reads as its key alone, as plain
// text writes an issue reference - the reading list's `document-open-decision`. CORE-2's summary is
// in the cache before the document draws, so the key is there at once. Drawn as the characters it
// is, the link would read `**Ship** dispatch://CORE-2 now?`.
test("the open-decision link reads its question's plain-text projection", async () => {
  const question = "**Ship** dispatch://CORE-2 now?";
  const decision: Ask = { ...blockAsk, question };
  const queryClient = createQueryClient();
  queryClient.setQueryData(["asks", "CORE-1"], [decision]);
  queryClient.setQueryData(["issue-summary", "CORE-2"], {
    documents: [],
    key: "CORE-2",
    project: "CORE",
    status: "in_progress",
    title: "Cut the release",
  });
  issueAskRows = [{ ...decision, last_reply: null }];
  const { editors, sync, view } = renderProofDocument({ queryClient });

  try {
    await sync();
    await waitFor(() => expect(editors).toHaveLength(1));
    const nav = await within(view.container).findByRole("navigation", { name: "Open decisions" });
    const link = await within(nav).findByRole("link", { name: "Ship CORE-2 now?" });
    expect(link).toHaveAttribute("title", "Ship CORE-2 now?");
  } finally {
    view.unmount();
  }
});

// The open decision is an ask block of this document, so a `#id` in its question names a
// question of this document, and the link's words read it as that question. Handed no record,
// the link keeps `#q2`.
test("a #id in the open decision's question names the question of its document", async () => {
  const answers = answerQuestionOf("artifact", "artifact-1");
  const decision: Ask = { ...blockAsk, question: "Decide #q2 now?" };
  const queryClient = createQueryClient();
  queryClient.setQueryData(["asks", "CORE-1"], [decision]);
  issueAskRows = [{ ...decision, last_reply: null }];
  const { editors, sync, view } = renderProofDocument({ queryClient });

  try {
    await sync();
    await waitFor(() => expect(editors).toHaveLength(1));
    const nav = await within(view.container).findByRole("navigation", { name: "Open decisions" });
    const link = await within(nav).findByRole("link", { name: `Decide ${NAMED_QUESTION} now?` });
    expect(link).toHaveAttribute("title", `Decide ${NAMED_QUESTION} now?`);
  } finally {
    view.unmount();
    answers.restore();
  }
});

// A pane's editor is read-only, but `blocksReadOnly` is `isClosed || schemaReadOnly` still: the
// whole point of the Inbox's reading pane is that the reader answers the decision there.
test("a pane's decision block hosts its answer form and tells its host which question was answered", async () => {
  const user = userEvent.setup();
  const queryClient = createQueryClient();
  queryClient.setQueryData(["asks", "CORE-1"], [blockAsk]);
  issueAskRows = [{ ...blockAsk, last_reply: null }];
  const getAsk = spyOn(api, "getAsk").mockResolvedValue({
    ask: blockAsk,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  });
  const answerAsk = spyOn(api, "answerAsk").mockResolvedValue({
    ...blockAsk,
    answer: { at: new Date().toISOString(), selected: ["Ship"], text: null, user: "alice" },
    state: "answered",
  });
  const answered: string[] = [];
  const { editors, sync, view } = renderProofDocument({
    onAskAnswered: (askId) => answered.push(askId),
    queryClient,
    surface: "pane",
  });

  try {
    await sync();
    await waitFor(() => expect(editors).toHaveLength(1));
    const editor = editors[0];
    if (editor === undefined) throw new Error("editor missing");
    expect(editor.access).toBe("read");
    const nodeViews = editor.viewProps.nodeViews as Record<
      string,
      (node: ProseMirrorNode) => { dom: HTMLElement; destroy(): void }
    >;
    const construct = nodeViews.ask;
    if (construct === undefined) throw new Error("the ask node view was not installed");
    act(() => {
      editor.root.append(construct(askNode({ urgency: "high" })).dom);
    });
    const section = editor.root.querySelector("section[data-dispatch-ask-block]");
    if (section === null) throw new Error("the ask block shell was not mounted");
    const block = within(section as HTMLElement);
    // The hosted card, not the block's own read-only record of its attributes.
    expect(await block.findByRole("article", { name: "Urgency: High" })).toBeDefined();
    await user.click(await block.findByRole("radio", { name: "Ship Release it" }));
    await user.click(block.getByRole("button", { name: "Answer" }));
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
    await waitFor(() => expect(answered).toEqual(["ask-1"]));
  } finally {
    answerAsk.mockRestore();
    getAsk.mockRestore();
    view.unmount();
  }
});

// The live text's asks answer a copy's source, its state and its answer, and its markdown holds
// none of them; a Dispatch of the release before sends no asks and renders them on the copy's
// opening line instead, which the page reads where the member is absent.
test.each([
  {
    name: "the live text's asks",
    text: {
      markdown:
        ':::ask{#b-1 urgency="high" multiple="false"}\nShould we ship?\n\n- Ship: Release it\n- Hold\n:::\n',
      token: "sha256:notes",
      version: 2,
      asks: [
        {
          block_id: "b-1",
          state: "answered",
          answered_by: "bob",
          answered_at: "2026-11-16T09:00:00Z",
          selected: ["Ship"],
          answer: "After the fix & the review.",
          copied_from: "ask-source",
          copied_from_document: "dispatch://CORE/artifact/plan",
        },
      ],
    },
  },
  {
    name: "the opening line the release before renders",
    text: {
      markdown:
        ':::ask{#b-1 urgency="high" multiple="false" state="answered" answered_by="bob" answered_at="2026-11-16T09:00:00Z" selected="[&#x22;Ship&#x22;]" answer="After the fix &amp; the review." copied_from="ask-source" copied_from_document="dispatch://CORE/artifact/plan"}\nShould we ship?\n\n- Ship: Release it\n- Hold\n:::\n',
      token: "sha256:notes",
      version: 2,
    },
  },
])(
  "a project document's copy of an ask on another of its project's documents shows its source's state and answer from $name",
  async ({ text }) => {
    const notes: Artifact = {
      ...artifact,
      id: "artifact-notes",
      issue_key: null,
      name: "notes.md",
      primary: false,
      ref_key: "CORE/notes",
      slug: "notes",
    };
    const queryClient = createQueryClient();
    queryClient.setQueryData(["artifact", notes.id], notes);
    // The document's own asks hold no row for the copy: its source is on the project's plan, and no
    // route lists a project's asks.
    queryClient.setQueryData(["artifact", notes.id, "asks"], []);
    queryClient.setQueryData(["artifact", notes.id, "text"], text);
    const { editors, sync, view } = renderProofDocument({
      document: notes,
      owner: { artifactId: notes.id, kind: "document", project: "CORE", slug: "notes" },
      queryClient,
    });

    try {
      await sync();
      await waitFor(() => expect(editors).toHaveLength(1));
      const editor = editors[0];
      if (editor === undefined) throw new Error("editor missing");
      const nodeViews = editor.viewProps.nodeViews as Record<
        string,
        (node: ProseMirrorNode) => { dom: HTMLElement; destroy(): void }
      >;
      const construct = nodeViews.ask;
      if (construct === undefined) throw new Error("the ask node view was not installed");
      // The copy as the live tree holds it once the fleet is one build: no state, no source.
      act(() => {
        editor.root.append(construct(askNode({ urgency: "high" })).dom);
      });
      const section = editor.root.querySelector("section[data-dispatch-ask-block]");
      if (section === null) throw new Error("the ask block shell was not mounted");
      const block = within(section as HTMLElement);
      expect((await block.findByText(/Copied from/)).textContent).toBe(
        "Copied from CORE/plan, answered there"
      );
      expect(block.getByRole("link", { name: "CORE/plan" })).toHaveAttribute(
        "href",
        "/projects/CORE/documents/plan#b-b-1"
      );
      expect(block.getByText("Answered by bob")).toBeDefined();
      expect(section.querySelector("[data-dispatch-ask-answer]")?.textContent).toBe(
        "After the fix & the review."
      );
      expect(section.getAttribute("data-dispatch-ask-state")).toBe("answered");
      // The copy has no ask of its own to answer.
      expect(block.queryByRole("button", { name: "Answer" })).not.toBeInTheDocument();
    } finally {
      view.unmount();
    }
  }
);

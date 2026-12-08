import { afterEach, beforeAll, expect, spyOn, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { type ReactNode, useCallback } from "react";
import { MemoryRouter, useLocation } from "react-router-dom";

import { commentDeliveryFields } from "../../__tests__/comment-fixture";
import { newQueryClient, signedInAsReader } from "../../__tests__/draft-matrix-fixture";
import { api } from "../../api/client";
import type { Artifact, Comment } from "../../api/types";
import { KEY } from "../decision-card/decision-fixture";
import { issueAsk, mockAskReads, selectWords, stateCardBox } from "../inbox/inbox-fixture";
import { MarginSheet, type MarginSheetModel } from "../margin/MarginSheet";
import { MarginProvider } from "../margin/margin-context";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { parseIssuePath } from "../refs/page-routes";
import { KeymapProvider } from "../shell/KeymapProvider";
import { appKeymap } from "../shell/keymap";
import { node } from "./decisions-filter/decisions-fixtures";
import { DocumentAdmissionProvider } from "./document-admission";
import { DocumentStages } from "./document-stage";
import { FocusedNodeProvider } from "./focused-node";
import { IssueMarginCards } from "./IssueMargin";
import { IssueTree } from "./IssueTree";
import { DETAILS_ATTRIBUTE, MarginSlotProvider, useFillMarginSlot } from "./margin-slot";
import { NoTooltips } from "./NoTooltips";
import { publishedTree } from "./projection-fixture";
import { AppProviders } from "./slots/stage-fixtures";
import asksThreadBody from "./threads/fixtures/asks-thread.json";
import commentsInBody from "./threads/fixtures/comments-in.json";
import { ThreadsView } from "./threads/ThreadsView";
import {
  answerThreads,
  ISSUE as THREADS_ISSUE,
  KEY as THREADS_KEY,
  threadsAt,
} from "./threads/threads-view-fixture";
import { useIssueKeymap } from "./useIssueKeymap";

/**
 * The selection bar's `q` and `d` on the new issue page: the page's scope is
 * `issue` (`useIssueKeymap.ts`), so the words a reader selects in a thread's opened record
 * (`threads/ThreadRecord.tsx`) are quoted and defined by the keys of that scope, whether the
 * focus is on the page or on the record's row in the list beside it. Details, drawn beside the
 * outline from the phone's width up, is no dialog, and while a document's editor is on the page
 * it draws the margin's cards, whose words the same keys quote. The outline's own `q`, which
 * moves to the next open question, stands down while such words are selected, and acts as
 * before while none are.
 */

beforeAll(async () => {
  await warmMarkdownRenderer();
});

const originalMatchMedia = window.matchMedia;
afterEach(() => {
  window.matchMedia = originalMatchMedia;
  window.getSelection()?.removeAllRanges();
});

/** Answers every media query as a 1440 px window does: a `max-width` in px, a `min-width` in
 *  rem, and `not all and` either (`IssueTree.test.tsx`'s `setViewport`). */
function desktopWidth(): void {
  const width = 1440;
  window.matchMedia = ((query: string) => {
    const max = /max-width:\s*([\d.]+)px/.exec(query)?.[1];
    const min = /min-width:\s*([\d.]+)(px|rem)/.exec(query);
    const minPx = min === null ? undefined : Number(min[1]) * (min[2] === "rem" ? 16 : 1);
    const matched =
      max !== undefined ? width <= Number(max) : minPx !== undefined && width >= minPx;
    return {
      addEventListener: () => {},
      addListener: () => {},
      dispatchEvent: () => true,
      matches: query.startsWith("not all and ") ? !matched : matched,
      media: query,
      onchange: null,
      removeEventListener: () => {},
      removeListener: () => {},
    } as MediaQueryList;
  }) as typeof window.matchMedia;
}

/** The page's own keys: its scope, its view row's chords and the selection bar's two keys. */
function PageKeys({ issueKey }: { readonly issueKey: string }): ReactNode {
  useIssueKeymap(issueKey);
  return null;
}

// ---------------------------------------------------------------------------------------------
// A thread's opened record, in Threads
// ---------------------------------------------------------------------------------------------

/** The reader's comment the record of the first two cases opens, with no reply. */
const COMMENT = (() => {
  const found = commentsInBody.threads.find(
    (row) => row.comment.body === "The list should name the daemon by its project."
  );
  if (found === undefined) throw new Error("No comment page of the fixtures holds the remark.");
  return found.comment;
})();

/** The question still open whose record the next two cases open, which the reader may answer. */
const OPEN_QUESTION = (() => {
  const found = asksThreadBody.threads.find((row) => row.state === "open");
  if (found === undefined) throw new Error("No ask page of the fixtures holds an open question.");
  return found;
})();

/** Threads at the address the router holds, with the page's keys, as the outline page's stage and
 *  view row draw them (`slots/view-threads.tsx`, `slots/view-row.tsx`). */
function ThreadsPage(): ReactNode {
  const { pathname, search } = useLocation();
  const route = parseIssuePath(pathname, search);
  return (
    <>
      <PageKeys issueKey={THREADS_KEY} />
      {route === undefined ? null : <ThreadsView issue={THREADS_ISSUE} route={route} />}
    </>
  );
}

/** Threads with the record `id` open, signed in as the reader the fixtures were read for. */
function renderRecord(id: string) {
  answerThreads();
  const spies = [
    spyOn(api, "whoAmI").mockResolvedValue({ event_head: "0", kind: "user", login: "alice" }),
    spyOn(api, "listAgents").mockResolvedValue([]),
  ];
  const view = render(
    <MemoryRouter initialEntries={[threadsAt(id)]}>
      <AppProviders client={signedInAsReader(newQueryClient())}>
        <NoTooltips>
          <ThreadsPage />
        </NoTooltips>
      </AppProviders>
    </MemoryRouter>
  );
  return {
    done(): void {
      view.unmount();
      for (const spy of spies) spy.mockRestore();
    },
  };
}

/** The opened record of `id`, once the entry `entryId` of it has drawn `words`. */
async function openedRecord(id: string, entryId: string, words: string): Promise<HTMLElement> {
  return waitFor(() => {
    const record = document.querySelector<HTMLElement>(`[data-thread-record="${id}"]`);
    if (record === null) throw new Error(`the record of ${id} is not open`);
    const entry = record.querySelector(`[data-thread-entry="${entryId}"]`);
    if (!entry?.textContent?.includes(words)) {
      throw new Error(`the record's entry has not drawn "${words}"`);
    }
    return record;
  });
}

/** Where the reader's focus stands as they select words of a record with the mouse: on the page
 *  itself, where a press on words that hold no control leaves it, or on the record's row in the
 *  list, where the press that opened the record left it. */
const RECORD_PLACES = {
  "on its row in the list": (id: string) => {
    const row = document.querySelector(`[data-thread-row="${id}"] a`);
    if (!(row instanceof HTMLElement)) throw new Error(`the list draws no row of ${id}`);
    act(() => row.focus());
    expect(document.activeElement).toBe(row);
  },
  "on the page": () => {
    act(() => (document.activeElement as HTMLElement | null)?.blur());
    expect(document.activeElement).toBe(document.body);
  },
} as const;

for (const [place, focus] of Object.entries(RECORD_PLACES)) {
  test(`with the focus ${place}, q quotes the words selected in a thread's record into its box`, async () => {
    desktopWidth();
    const user = userEvent.setup();
    const drawn = renderRecord(COMMENT.id);
    try {
      const record = await openedRecord(COMMENT.id, COMMENT.id, COMMENT.body);
      const foot = record.querySelector<HTMLElement>('[data-thread-box="foot"]');
      if (foot === null) throw new Error("the record draws no box at its foot");
      const reply = within(foot).getByRole<HTMLTextAreaElement>("textbox");
      expect(reply.value).toBe("");
      focus(COMMENT.id);
      selectWords(record, `[data-thread-entry="${COMMENT.id}"] .dispatch-markdown`);
      expect(appKeymap.conflicts()).toEqual([]);
      await user.keyboard("q");
      await waitFor(() => expect(reply.value).toBe(`> ${COMMENT.body}\n\n`));
      expect(document.activeElement).toBe(reply);
    } finally {
      drawn.done();
    }
  });

  test(`with the focus ${place}, d defines the words selected in an open question's record`, async () => {
    desktopWidth();
    const user = userEvent.setup();
    const defineWords = spyOn(api, "defineWords").mockImplementation(() => new Promise(() => {}));
    const drawn = renderRecord(OPEN_QUESTION.id);
    try {
      const record = await openedRecord(OPEN_QUESTION.id, OPEN_QUESTION.id, OPEN_QUESTION.question);
      // The record draws the question by the ask body alone (`DashboardAskBody`), no card around
      // it: its root, while the question takes an answer, carries `data-ask-answering`.
      const body = record.querySelector<HTMLElement>("[data-ask-answering]");
      if (body === null) throw new Error("the record draws no ask body for the question");
      stateCardBox(body);
      focus(OPEN_QUESTION.id);
      selectWords(body, "[data-ask-question] .dispatch-markdown");
      expect(appKeymap.conflicts()).toEqual([]);
      await user.keyboard("d");
      await waitFor(() =>
        expect(defineWords).toHaveBeenCalledWith(
          { ask_id: OPEN_QUESTION.id, words: [OPEN_QUESTION.question] },
          expect.anything()
        )
      );
    } finally {
      drawn.done();
      defineWords.mockRestore();
    }
  });
}

// ---------------------------------------------------------------------------------------------
// The outline, with Details beside it
// ---------------------------------------------------------------------------------------------

/** The outline: an issue holding a comment, then an open question, which `q` moves to. */
const OUTLINE = node({
  children: [
    node({ id: "comment-1", text: "A comment first.", type: "comment" }),
    node({ id: "question-1", question: true, state: "open", text: "Ship it?", type: "ask" }),
  ],
  held: 2,
  id: KEY,
  type: "issue",
});

const spec: Artifact = {
  created_at: "2026-09-10T00:00:00Z",
  created_by: { id: "alice", kind: "user" },
  id: "artifact-1",
  issue_key: KEY,
  kind: "doc",
  name: "Spec",
  primary: true,
  project: "CORE",
  ref_key: `${KEY}/spec`,
  session_id: null,
  slug: "spec",
  versions: [],
};

/** The thread Details draws open beside the outline, whose reply box a quote lands in. */
const root: Comment = {
  anchor: null,
  ask_id: null,
  author: { id: "bob", kind: "user" },
  body: "Review this paragraph.",
  created_at: "2026-09-10T00:00:00Z",
  edited_at: null,
  id: "comment-details",
  issue_key: KEY,
  reply_to: null,
  resolved: false,
  resolved_at: null,
  resolved_by: null,
  suggestion: null,
  turn: null,
  ...commentDeliveryFields(),
};

/** The open question Details draws as a card. */
const ask = issueAsk({ id: "ask-details", question: "Which release path?" });

/** Details' model: the open thread and the question's card, as the drawer draws them. */
function detailsModel(): MarginSheetModel {
  return {
    actions: {
      closeComposer: () => {},
      discardKeptDraft: () => {},
      onAction: () => {},
      onComposerKindChange: () => undefined,
      onEdit: async () => undefined,
      onEditingChange: () => {},
      onRetryAction: () => {},
      onRetryAnsweredAsk: undefined,
      onRetryComments: () => {},
      onRetryIssue: () => {},
      onToggleResolved: () => {},
      onToggleThread: () => {},
      onUnpin: () => {},
      onUnpinConversation: () => {},
    },
    composer: undefined,
    filter: { blockId: undefined, clear: () => {} },
    items: {
      actionFailure: undefined,
      answeredAsksPending: false,
      arriving: false,
      asksPending: false,
      commentsError: false,
      commentsPending: false,
      decisions: [],
      foldedAskCount: 0,
      historicalAsks: [],
      isClosed: false,
      issueError: false,
      issuePending: false,
      keptDrafts: [],
      marginRef: { current: null },
      needsYou: [ask],
      onSelectCard: () => {},
      openAskCount: 1,
      owner: { key: KEY, kind: "issue" },
      pendingActionIds: new Set<string>(),
      pinned: [],
      pinnedConversations: [],
      pinnedIds: [],
      resolvedThreads: [],
      threads: [
        {
          anchor: root.anchor,
          key: root.id,
          lastReplyAt: undefined,
          replies: [],
          resolved: false,
          root: { comment: root, kind: "comment" },
        },
      ],
      viewerLogin: "alice",
      visibleArtifact: spec,
    },
    placement: { blockPlacements: new Map(), markPlacements: new Map() },
    selection: {
      editingCommentId: undefined,
      expandedThreadKey: root.id,
      hoveredItemId: undefined,
      hoveredMarkId: undefined,
      landedCard: undefined,
      routeMarkedItemId: undefined,
      savingCommentEditId: undefined,
      selectedItemId: undefined,
      showResolved: false,
    },
    sheet: {
      closeThread: () => {},
      expanded: true,
      replySending: false,
      thread: undefined,
      toggle: () => {},
    },
    tab: { set: () => {}, value: "comments" },
  };
}

/** The host of Details' panel, which these cases draw none of. */
const HOLDS_NO_PANEL = () => {};

/** Details' fill of the margin's slot while a document's editor is on the page, as
 *  `slots/details.tsx`'s `DetailsFill` fills it then: the margin's own cards, the threads and
 *  questions of the open document, above the panel, which these keys do not read. */
function DetailsFill(): null {
  const fill = useCallback(
    (conversation: ReactNode) => (
      <IssueMarginCards conversation={conversation} panelHost={HOLDS_NO_PANEL} />
    ),
    []
  );
  useFillMarginSlot(fill);
  return null;
}

/** The outline page as far as these keys go: its keys, the outline with its keys, and Details
 *  open beside it. */
function renderOutline() {
  const client = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  client.setQueryData(["whoami"], { kind: "user", login: "alice" });
  return render(
    <MemoryRouter initialEntries={[`/issues/${KEY}`]}>
      <QueryClientProvider client={client}>
        <KeymapProvider>
          <MarginSlotProvider>
            <MarginProvider>
              <FocusedNodeProvider>
                <DocumentAdmissionProvider>
                  <DocumentStages>
                    <PageKeys issueKey={KEY} />
                    <IssueTree
                      artifacts={new Map()}
                      context={new Set()}
                      filtering={false}
                      focusReveal={false}
                      holdsEscape={false}
                      isClosed={false}
                      onEditing={() => {}}
                      published={publishedTree(OUTLINE)}
                      readsHeld
                      readsSettled
                      reveal={undefined}
                      root={OUTLINE}
                      rootRow
                    />
                  </DocumentStages>
                </DocumentAdmissionProvider>
              </FocusedNodeProvider>
              <aside aria-label="Details" {...{ [DETAILS_ATTRIBUTE]: "" }}>
                <DetailsFill />
                <MarginSheet drawer model={detailsModel()} />
              </aside>
            </MarginProvider>
          </MarginSlotProvider>
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );
}

/** The Details card of the open thread, once its words are drawn. */
async function threadCard(): Promise<HTMLElement> {
  const card = await screen.findByTestId(`margin-comment-${root.id}`);
  await waitFor(() => {
    if (card.querySelector(".dispatch-markdown")?.textContent !== root.body) {
      throw new Error("the comment's words have not rendered");
    }
  });
  return card;
}

/** The outline's row that holds the focus, if one does. */
function focusedRowId(): string | undefined {
  return (
    document.activeElement?.closest("[data-node-row]")?.getAttribute("data-node-id") ?? undefined
  );
}

// Words selected in a card of Details make `q` the selection bar's: the outline's own `q` stands
// down, so one press quotes them and moves no row's focus.
test("with words selected in a Details thread beside the outline, q quotes them and the outline's q stands down", async () => {
  desktopWidth();
  const user = userEvent.setup();
  const whoAmI = spyOn(api, "whoAmI").mockResolvedValue({
    event_head: "0",
    kind: "user",
    login: "alice",
  });
  const getAsk = mockAskReads([ask]);
  const view = renderOutline();
  try {
    const card = await threadCard();
    act(() => (document.activeElement as HTMLElement | null)?.blur());
    selectWords(card, ".dispatch-markdown");
    expect(appKeymap.conflicts()).toEqual([]);
    await user.keyboard("q");
    const reply = within(card).getByRole<HTMLTextAreaElement>("textbox", { name: "Reply" });
    await waitFor(() => expect(reply.value).toBe(`> ${root.body}\n\n`));
    expect(focusedRowId(), "q moved to the next open question").not.toBe("question-1");
  } finally {
    view.unmount();
    getAsk.mockRestore();
    whoAmI.mockRestore();
  }
});

// With no words selected the two keys are what the page had: `q` moves to the next open question,
// and `d` does nothing here.
test("with no words selected, q moves to the next open question and d defines nothing", async () => {
  desktopWidth();
  const user = userEvent.setup();
  const whoAmI = spyOn(api, "whoAmI").mockResolvedValue({
    event_head: "0",
    kind: "user",
    login: "alice",
  });
  const getAsk = mockAskReads([ask]);
  const defineWords = spyOn(api, "defineWords").mockImplementation(() => new Promise(() => {}));
  const view = renderOutline();
  try {
    await threadCard();
    act(() => (document.activeElement as HTMLElement | null)?.blur());
    expect(document.activeElement).toBe(document.body);
    expect(appKeymap.conflicts()).toEqual([]);
    await user.keyboard("d");
    expect(defineWords).not.toHaveBeenCalled();
    await user.keyboard("q");
    await waitFor(() => expect(focusedRowId()).toBe("question-1"));
  } finally {
    view.unmount();
    defineWords.mockRestore();
    getAsk.mockRestore();
    whoAmI.mockRestore();
  }
});

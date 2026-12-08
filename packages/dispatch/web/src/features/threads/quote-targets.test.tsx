import { afterEach, beforeAll, expect, spyOn, test } from "bun:test";
import type { AgentStreamFrame } from "@legion/contracts";
import { hashKey, QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { type ReactNode, useEffect, useRef, useState } from "react";
import { MemoryRouter } from "react-router-dom";

import { installFakeLiveSockets } from "../../__tests__/live-socket-harness";
import { answerAgentStates } from "../../__tests__/send-answers";
import { api } from "../../api/client";
import { liveSocketFor } from "../../api/live-socket";
import type { Agent } from "../../api/types";
import { useAgentWorkspace } from "../agent-view/agent-workspace";
import { MountedLiveViews } from "../agent-view/MountedLiveViews";
// The host loads the view's own module lazily; loading it with this file keeps that module graph
// out of the live view row's `findBy` wait (`MountedLiveViews.test.tsx` says the same).
import "../agent-view/AgentConversationPage";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { KeymapProvider } from "../shell/KeymapProvider";
import { useKeymapScope } from "../shell/keymap";
import {
  type QuoteTarget,
  quotableSelection,
  quoteInto,
  quoteSelection,
  quoteWaiting,
  useQuoteIntake,
  useQuoteTarget,
  useSelectionBarKeys,
} from "./quote-reply";

// The live view's turns draw through the shared renderer, whose Markdown engine loads lazily.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

afterEach(() => {
  window.getSelection()?.removeAllRanges();
  cleanup();
});

/** A text a reader may quote, or, with `quote` null, one whose thread takes no reply now. */
function Text({
  children,
  define,
  id,
  quote,
}: {
  children: ReactNode;
  /** Where the text offers Define, as an ask's words do. */
  define?: () => (() => void) | undefined;
  id: string;
  quote: ((blocks: readonly string[]) => void) | null;
}): ReactNode {
  const ref = useRef<HTMLDivElement>(null);
  const target: QuoteTarget | null =
    quote === null ? null : define === undefined ? { quote } : { define, quote };
  useQuoteTarget(ref, target);
  return (
    <div className="dispatch-markdown" data-testid={id} ref={ref}>
      {children}
    </div>
  );
}

/** Selects every word under the element `id` names. */
function selectIn(container: HTMLElement, id: string): void {
  const element = container.querySelector(`[data-testid="${id}"]`);
  if (element === null) throw new Error(`no ${id}`);
  const range = document.createRange();
  range.selectNodeContents(element);
  const selection = window.getSelection();
  selection?.removeAllRanges();
  selection?.addRange(range);
}

test("a selection inside a text a reader may quote hands that text its Markdown blocks", () => {
  const quoted: (readonly string[])[] = [];
  const { container } = render(
    <Text id="comment" quote={(blocks) => quoted.push(blocks)}>
      <p>
        Ship <strong>now</strong>.
      </p>
      <p>
        Run <code>__tests__</code> first.
      </p>
    </Text>
  );
  selectIn(container, "comment");
  expect(quotableSelection()?.blocks).toEqual(["Ship **now**.", "Run `__tests__` first."]);
  expect(quoteSelection()).toBe(true);
  expect(quoted).toEqual([["Ship **now**.", "Run `__tests__` first."]]);
});

test("no selection, and a selection outside every such text, quotes nothing", () => {
  const { container } = render(
    <div>
      <p data-testid="outside">Not a thread.</p>
      <Text id="comment" quote={() => {}}>
        <p>A comment.</p>
      </Text>
    </div>
  );
  expect(quotableSelection()).toBeNull();
  selectIn(container, "outside");
  expect(quotableSelection()).toBeNull();
  expect(quoteSelection()).toBe(false);
});

test("a thread that takes no reply now offers none, whatever text stands around it", () => {
  // A decided suggestion's thread, or one whose send is out, inside a page that quotes.
  const outer: (readonly string[])[] = [];
  const { container } = render(
    <Text id="page" quote={(blocks) => outer.push(blocks)}>
      <p>The page's own words.</p>
      <Text id="decided" quote={null}>
        <p>A decided suggestion.</p>
      </Text>
    </Text>
  );
  selectIn(container, "decided");
  expect(quotableSelection()).toBeNull();
  expect(quoteSelection()).toBe(false);
  expect(outer).toEqual([]);
});

test("text inside a document stays out, read or edited", () => {
  const { container } = render(
    <Text id="pane" quote={() => {}}>
      <div className="ProseMirror">
        <p data-testid="read">A document's paragraph.</p>
      </div>
      <div contentEditable suppressContentEditableWarning>
        <p data-testid="edited">A document being edited.</p>
      </div>
    </Text>
  );
  selectIn(container, "read");
  expect(quotableSelection()).toBeNull();
  selectIn(container, "edited");
  expect(quotableSelection()).toBeNull();
});

test("a thread drawn in a document's own column still quotes its words", () => {
  // The slot under the block a comment is anchored to: the thread's words are its own.
  const { container } = render(
    <div className="ProseMirror">
      <p>The document's paragraph.</p>
      <Text id="thread" quote={() => {}}>
        <p>A comment on it.</p>
      </Text>
    </div>
  );
  selectIn(container, "thread");
  expect(quotableSelection()?.blocks).toEqual(["A comment on it."]);
});

test("while a field has the focus, the words selected are the reader's own", () => {
  const { container } = render(
    <div>
      <Text id="comment" quote={() => {}}>
        <p>A comment.</p>
      </Text>
      <textarea data-testid="box" />
      <input data-testid="option" type="radio" />
    </div>
  );
  selectIn(container, "comment");
  container.querySelector<HTMLTextAreaElement>('[data-testid="box"]')?.focus();
  expect(quotableSelection()).toBeNull();
  // Ticking an option takes no typed text, so the selection is still the reader's to quote.
  container.querySelector<HTMLInputElement>('[data-testid="option"]')?.focus();
  selectIn(container, "comment");
  expect(quotableSelection()).not.toBeNull();
});

/** A page that draws texts a reader may quote, with its own scope and the selection bar's keys,
 *  as the issue page has them. */
function Page({ children }: { children: ReactNode }): ReactNode {
  useKeymapScope("issue");
  useSelectionBarKeys("issue");
  return children;
}

// The selection bar offers Define (`d`) over an ask's words on every page that draws an ask,
// and a selection made with the mouse leaves the focus where the press put it, outside the ask's
// card, whose own `d` acts only while the focus is inside it: the page's `d` defines the words.
test("on a page, d defines the selected words of an ask wherever the focus is, and of nothing else", async () => {
  const user = userEvent.setup();
  const defined: string[] = [];
  const { container } = render(
    <KeymapProvider>
      <Page>
        <Text define={() => () => defined.push("ask")} id="ask" quote={() => {}}>
          <p>Ship the release today?</p>
        </Text>
        <Text define={() => undefined} id="anchored-quote" quote={() => {}}>
          <p>Quoted document text.</p>
        </Text>
        <Text id="comment" quote={() => {}}>
          <p>A comment.</p>
        </Text>
        <button data-testid="elsewhere" type="button">
          Elsewhere
        </button>
      </Page>
    </KeymapProvider>
  );
  act(() => container.querySelector<HTMLButtonElement>('[data-testid="elsewhere"]')?.focus());
  selectIn(container, "ask");
  await user.keyboard("d");
  expect(defined).toEqual(["ask"]);
  // When a target's define returns undefined for the current selection, Define is not offered.
  selectIn(container, "anchored-quote");
  expect(quotableSelection()?.define).toBeUndefined();
  await user.keyboard("d");
  expect(defined).toEqual(["ask"]);
  // A comment offers no Define, so `d` over its words does nothing.
  selectIn(container, "comment");
  await user.keyboard("d");
  expect(defined).toEqual(["ask"]);
});

/** The session whose live view the last row opens. */
const SESSION = "01a0e090-4848-7473-acc5-fc96e6a646d3";

const sessionAgent: Agent = {
  capabilities: ["aside", "btw", "steer"],
  dir: "/workspaces/legion",
  host: "planner-host",
  last_activity: null,
  last_seen: Date.now(),
  machine_id: "planner-host",
  open_asks: 0,
  roles: [],
  session_id: SESSION,
  state: "running",
  title: "Planner",
};

/** A turn the session streamed, as its replay carries it. */
const streamedTurn: AgentStreamFrame = {
  kind: "message",
  message: {
    at: Date.parse("2026-09-27T21:16:16Z"),
    id: "turn-1",
    parts: [{ text: "Switching to it now.", type: "text" }],
    role: "assistant",
    streaming: false,
  },
  seq: 1,
  v: 1,
};

/** The live views as the shell mounts them (`app.tsx`): the address the router holds opens the
 *  session it names. */
function LiveViews(): ReactNode {
  const workspace = useAgentWorkspace("sami", false);
  return (
    <MountedLiveViews
      collapsed={false}
      compact={false}
      onCollapsedChange={() => {}}
      onSheetClose={() => {}}
      onWidthChange={() => {}}
      sheetOpen={false}
      width={240}
      workspace={workspace}
    />
  );
}

// A session's live view (`agent-view/MountedLiveViews.tsx`, whose transcript
// `agent-view/AgentThread.tsx` draws) is the reader's conversation with the session, not a
// thread a reply quotes into: none of its turns registers a quote target, so words selected in
// it offer no Quote reply, and `q` puts nothing in any box - the view's own, or a reply box of a
// text elsewhere on the page that does take a quote.
test("a session's live view offers no Quote reply", async () => {
  const user = userEvent.setup();
  const sockets = installFakeLiveSockets();
  const spies = [
    spyOn(api, "whoAmI").mockResolvedValue({ event_head: "0", kind: "user", login: "sami" }),
    spyOn(api, "listAgents").mockResolvedValue([sessionAgent]),
    spyOn(api, "listAgentMessages").mockResolvedValue([]),
    spyOn(api, "getMyAgentState").mockResolvedValue({}),
    answerAgentStates().mockImplementation(async (_session, input) => ({
      cleared_before: input.cleared_before ?? undefined,
      read_through: input.read_through ?? undefined,
      unread_replies: 0,
    })),
    // The live view reads the session's earlier turns (`useAgentStream`); it has none, so the
    // view holds the one streamed turn alone.
    spyOn(api, "getAgentStreamHistory").mockResolvedValue({
      frames: [],
      kind: "history",
      session_id: SESSION,
      v: 1,
    }),
  ];
  const client = new QueryClient({
    defaultOptions: { queries: { gcTime: 0, retry: false, staleTime: 0 } },
  });
  const quoted: (readonly string[])[] = [];
  try {
    render(
      <MemoryRouter initialEntries={[`/agents/${SESSION}/live`]}>
        <QueryClientProvider client={client}>
          <KeymapProvider>
            <Page>
              <Text id="comment" quote={(blocks) => quoted.push(blocks)}>
                <p>A comment.</p>
              </Text>
              <textarea aria-label="The comment's reply" data-testid="reply" />
              <LiveViews />
            </Page>
          </KeymapProvider>
        </QueryClientProvider>
      </MemoryRouter>
    );
    const view = await screen.findByTestId("agent-live-view");
    await within(view).findByTestId("agent-conversation");
    const socket = sockets.latest();
    act(() => socket.open());
    const subscribed = socket
      .subscribes()
      .filter((frame) => frame.view.kind === "agent" && frame.view.session_id === SESSION)
      .at(-1);
    if (subscribed === undefined) throw new Error("the live view watches no session");
    act(() => {
      socket.receive({
        data: { frames: [streamedTurn], session_id: SESSION, v: 1 },
        event: "replay",
        sub: subscribed.sub,
        type: "agent",
      });
    });
    const turn = await within(view).findByText("Switching to it now.");
    await waitFor(() => expect(turn.textContent).toBe("Switching to it now."));

    const range = document.createRange();
    range.selectNodeContents(turn);
    const selection = window.getSelection();
    selection?.removeAllRanges();
    selection?.addRange(range);
    expect(selection?.toString()).toBe("Switching to it now.");
    expect(quotableSelection(), "the live view's turn registered a quote target").toBeNull();

    await user.keyboard("q");
    expect(quoted).toEqual([]);
    for (const box of document.querySelectorAll("textarea")) {
      expect(box.value, `q put words in ${box.getAttribute("aria-label") ?? "a box"}`).toBe("");
    }
  } finally {
    cleanup();
    liveSocketFor(client).close();
    for (const spy of spies) spy.mockRestore();
    sockets.restore();
    window.__dispatchLiveViews = undefined;
  }
});

test("useQuoteIntake takes a waiting quote on mount, takes later quotes through its ref, and runs after earlier effects", () => {
  const key = ["intake-test", "one"];
  const name = hashKey(key);
  const log: string[] = [];

  function Box({ label }: { label: string }): ReactNode {
    const [turn, setTurn] = useState(0);
    useEffect(() => {
      if (turn > 0) log.push(`before:${quoteWaiting(name)}`);
    }, [turn]);
    useQuoteIntake(name, (blocks) => {
      log.push(`${label}:${blocks.join("/")}`);
    });
    return (
      <button
        onClick={() => {
          setTurn((n) => n + 1);
          quoteInto(key, ["second quote"]);
        }}
        type="button"
      >
        Quote
      </button>
    );
  }

  quoteInto(key, ["first quote"]);
  const view = render(<Box label="v1" />);
  expect(log).toEqual(["v1:first quote"]);

  // Re-render with a new callback closure; a later quote runs the newest callback after earlier effects.
  view.rerender(<Box label="v2" />);
  act(() => {
    screen.getByRole("button", { name: "Quote" }).click();
  });
  expect(log).toEqual(["v1:first quote", "before:true", "v2:second quote"]);
});

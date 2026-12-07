import { afterEach, beforeAll, expect, jest, spyOn, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
// biome-ignore lint/style/noRestrictedImports: the hover-intent sites below need a pointer event user-event cannot send (a pointerType, a held button, a relatedTarget), and `scroll` has no user-event form at all.
import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { type ReactNode, useEffect, useRef } from "react";
import { Link, MemoryRouter } from "react-router-dom";

import { commentDeliveryFields } from "../../__tests__/comment-fixture";
import { graphNodeFields } from "../../__tests__/graph-fixture";
import { pressAsInputMethod } from "../../__tests__/input-method-keys";
import { messageCorrectionFields } from "../../__tests__/message-fixture";
import { userOnFakeClock } from "../../__tests__/user";
import { ApiError, api } from "../../api/client";
import type {
  AskRead,
  BlockPin,
  CommentRead,
  GraphReferences,
  IssueDetails,
  IssueReferenceSummary,
} from "../../api/types";
import { MarkdownBody } from "./MarkdownBody";
import { warmMarkdownRenderer } from "./markdown-engine";
import { closeRefPreview, RefPreviewHost } from "./RefPreview";
import { NO_HOVER_PREVIEW_ATTRIBUTE } from "./ref-preview-card";
import { REF_PREVIEW_CLOSE_DELAY_MS, REF_PREVIEW_OPEN_DELAY_MS } from "./ref-preview-timing";
import { referenceTriggerProps } from "./reference-trigger";
import { shortForm } from "./routes";

// The rows draw through the shared renderer, whose Markdown engine loads lazily, and they run in
// random order, so the file loads the engine before its first row, whichever row that is.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

function issue(key: string, title: string): IssueDetails {
  return {
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    holder_state: null,
    last_seen: null,
    takeable_at: null,
    advances: [],
    advances_revision: 0,
    artifacts: [],
    children: [],
    closed_at: null,
    created_at: "2026-09-09T00:00:00Z",
    created_by: { id: "alice", kind: "user" },
    design_gates: [],
    due_date: null,
    external_links: [],
    key,
    labels: ["ui"],
    last_seq: 1,
    number: 1,
    open_asks: [],
    progress: { tasks: null, children: null },
    parent: null,
    blocked_by: [],
    assignee: null,
    claim: null,
    components: { mode: "inherit", ids: [], unknown: [], reason: null, inherited_from: null },
    plan_artifact_id: "plan",
    decisions_artifact_id: "",
    primary_artifact_id: "spec",
    priority: 1,
    resolved_priority: 1,
    priority_from: null,
    project: "CORE",
    rank: "U",
    referenced_by_count: 0,
    route: null,
    repo: null,
    resolved_repo: null,
    status: "in_progress",
    title,
    updated_at: "2026-09-09T00:00:00Z",
    verification_artifact_id: "verification",
  };
}

const issues: Record<string, IssueDetails> = {
  "CORE-1": issue("CORE-1", "Design decision"),
  "CORE-2": issue("CORE-2", "Second target"),
};

function Harness({ children }: { children?: ReactNode }): ReactNode {
  return (
    <MemoryRouter>
      <QueryClientProvider
        client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}
      >
        <Link to="/issues/CORE-1" {...referenceTriggerProps({ key: "CORE-1", kind: "issue" })}>
          first
        </Link>
        <Link to="/issues/CORE-2" {...referenceTriggerProps({ key: "CORE-2", kind: "issue" })}>
          second
        </Link>
        {children}
        <RefPreviewHost />
      </QueryClientProvider>
    </MemoryRouter>
  );
}

/** A stand-in for a Markdown body or the Proof editor: anchors React did not render, inserted
 * after the host mounted, tagged the way those surfaces tag them. */
function ForeignBody(): ReactNode {
  const root = useRef<HTMLParagraphElement>(null);
  useEffect(() => {
    const element = root.current;
    if (element === null) {
      throw new Error("missing root");
    }
    element.innerHTML =
      'See <a data-dispatch-ref="dispatch://CORE-2" href="/issues/CORE-2">CORE-2</a> and' +
      ' <a data-dispatch-href="dispatch://CORE-1" href="">the proof mark</a>.';
  }, []);
  return <p ref={root} />;
}

function mockIssues() {
  return spyOn(api, "getIssue").mockImplementation((key) =>
    Promise.resolve(issues[key] as IssueDetails)
  );
}

afterEach(() => {
  jest.useRealTimers();
  closeRefPreview();
});

test("the card opens only after the hover delay, loads populated, and closes when the pointer leaves", async () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS - 1);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
    // The hover itself already asked for the target, so the card opens populated.
    expect(getIssue).toHaveBeenCalledWith("CORE-1");

    act(() => {
      jest.advanceTimersByTime(1);
    });
    const card = screen.getByRole("tooltip");
    expect(first).toHaveAttribute("aria-describedby", card.id);
    // The mocked fetch settles on microtasks alone, which the async act flushes.
    await act(async () => {});
    expect(card).toHaveTextContent("Design decision");
    expect(card).toHaveTextContent("In progress");
    expect(card).toHaveTextContent("P1");
    expect(card).toHaveTextContent("ui");
    expect(card.querySelector("a")).toHaveAttribute("href", "/issues/CORE-1");

    // Leaving the anchor: user-event's unhover names no pointerType either.
    fireEvent.pointerOut(first, { pointerType: "mouse" });
    // The hover bridge: the pointer reaching the card keeps it open…
    act(() => {
      jest.advanceTimersByTime(50);
    });
    // The hover bridge reads relatedTarget; user-event's pointer API cannot set it.
    fireEvent.pointerOver(card, { pointerType: "mouse", relatedTarget: document.body });
    act(() => {
      jest.advanceTimersByTime(1000);
    });
    expect(screen.getByRole("tooltip")).toBe(card);
    // …and leaving the card closes it.
    // The same bridge, leaving the card: relatedTarget again.
    fireEvent.pointerOut(card, { pointerType: "mouse", relatedTarget: document.body });
    act(() => {
      jest.advanceTimersByTime(1000);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
    expect(first).not.toHaveAttribute("aria-describedby");
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

// The server's statuses are not the client's list: one the client does not know is shown on the
// card as the server wrote it (`statusText`), never as an empty pill.
test("the card shows a status the client does not know as the server wrote it", async () => {
  const getIssue = spyOn(api, "getIssue").mockResolvedValue({
    ...issue("CORE-1", "Design decision"),
    status: "parked",
  });
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    // A `pointerover` carrying its `pointerType`, which is what the preview opens on: user-event
    // has no form that names the pointer kind.
    fireEvent.pointerOver(screen.getByRole("link", { name: "first" }), { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    const card = screen.getByRole("tooltip");
    await act(async () => {});
    expect(card.textContent).toContain("parked");
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("the issue preview card shows the inherited P0 and reads its source as text", async () => {
  const inherited = {
    ...issue("CORE-2", "Second target"),
    parent: "ACME-1",
    priority: null,
    resolved_priority: 0,
    priority_from: "ACME-1",
  };
  const getIssue = spyOn(api, "getIssue").mockResolvedValue(inherited);
  const view = render(<Harness />);
  try {
    await act(async () => {
      screen.getByRole("link", { name: "second" }).focus();
    });
    const card = screen.getByRole("tooltip");
    await waitFor(() =>
      expect(card, "issue preview loaded its issue").toHaveTextContent("Second target")
    );
    expect(card, "issue preview priority").toHaveTextContent("P0 · from ACME-1");
    expect(
      card.querySelectorAll("a"),
      "issue preview holds no link inside the card's own"
    ).toHaveLength(1);
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

// The hover asks for its target before the card opens, so a card that opens on a target whose
// read failed shows the reference's short form rather than asking the same read a second time.
test("a hover over a target whose read fails asks for it once, not again when its card opens", async () => {
  const getIssue = spyOn(api, "getIssue").mockRejectedValue(
    new ApiError(404, { code: "NOT_FOUND", error: "no issue CORE-1" })
  );
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(screen.getByRole("link", { name: "first" }), { pointerType: "mouse" });
    // The mocked read settles on microtasks alone, which the async act flushes.
    await act(async () => {});
    expect(getIssue).toHaveBeenCalledTimes(1);

    await act(async () => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    await act(async () => {});
    expect(screen.getByRole("tooltip")).toHaveTextContent(
      shortForm({ key: "CORE-1", kind: "issue" })
    );
    expect(getIssue).toHaveBeenCalledTimes(1);
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("a pointer moved straight from a reference onto its card keeps it open, and leaving the reference for anywhere else closes it", async () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    const card = screen.getByRole("tooltip");
    await act(async () => {});

    // A fast pointer crosses no gap: the reference's `pointerout` names the card as its
    // destination. Both are the hover zone, so the document listener arms no close, and the
    // `pointerover` that follows has nothing to cancel.
    // The hover bridge reads relatedTarget; user-event's pointer API cannot set it.
    fireEvent.pointerOut(first, { pointerType: "mouse", relatedTarget: card });
    // The arrival's relatedTarget too: user-event cannot name where the pointer came from.
    fireEvent.pointerOver(card, { pointerType: "mouse", relatedTarget: first });
    act(() => {
      jest.advanceTimersByTime(1000);
    });
    expect(screen.getByRole("tooltip")).toBe(card);

    // Back onto the reference, then away to somewhere that is not the card.
    // The hover bridge reads relatedTarget; user-event's pointer API cannot set it.
    fireEvent.pointerOut(card, { pointerType: "mouse", relatedTarget: first });
    // The arrival's relatedTarget too: user-event cannot name where the pointer came from.
    fireEvent.pointerOver(first, { pointerType: "mouse", relatedTarget: card });
    act(() => {
      jest.advanceTimersByTime(1000);
    });
    expect(screen.getByRole("tooltip")).toBe(card);
    // Leaving for somewhere that is not the card: relatedTarget again.
    fireEvent.pointerOut(first, { pointerType: "mouse", relatedTarget: document.body });
    act(() => {
      jest.advanceTimersByTime(1000);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("a card the pointer moved straight onto still closes when the pointer leaves it for the page", async () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    const card = screen.getByRole("tooltip");
    await act(async () => {});
    // The hover bridge reads relatedTarget; user-event's pointer API cannot set it.
    fireEvent.pointerOut(first, { pointerType: "mouse", relatedTarget: card });
    // The arrival's relatedTarget too: user-event cannot name where the pointer came from.
    fireEvent.pointerOver(card, { pointerType: "mouse", relatedTarget: first });

    // Leaving the card for the page: relatedTarget again.
    fireEvent.pointerOut(card, { pointerType: "mouse", relatedTarget: document.body });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_CLOSE_DELAY_MS - 1);
    });
    expect(screen.getByRole("tooltip")).toBe(card);
    act(() => {
      jest.advanceTimersByTime(1);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
    expect(first).not.toHaveAttribute("aria-describedby");
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("a hover that ends before the delay, a touch pointer, or a held button never opens a card", () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(100);
    });
    // Leaving the anchor: user-event's unhover names no pointerType either.
    fireEvent.pointerOut(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(1000);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();

    // A touch pointer: user-event's hover is a mouse, with no pointerType to make it a touch.
    fireEvent.pointerOver(first, { pointerType: "touch" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS + 100);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();

    // A drag-selection sweeping across the link: primary button held.
    // A held button: user-event's hover carries no `buttons`, which a drag-sweep needs.
    fireEvent.pointerOver(first, { buttons: 1, pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS + 100);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

/** The mark the new issue page's frame carries (`app.tsx`'s `<main>` and `Margin.tsx`'s Details
 *  there): the references inside it open no card on hover. */
const NO_HOVER_FRAME = { [NO_HOVER_PREVIEW_ATTRIBUTE]: "" };

// R6: the issue page opens nothing on hover, a reference included, because
// its reader works it from the keyboard. Its frame carries the mark the host reads, so a
// reference inside it opens no card for a resting pointer, the keyboard still opens that
// reference's card, and a reference on any other page keeps its hover card.
test("a reference on the issue page opens no card on hover, its keyboard focus does, and another page's hover still does", () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(
    <Harness>
      <div {...NO_HOVER_FRAME}>
        <Link to="/issues/CORE-2" {...referenceTriggerProps({ key: "CORE-2", kind: "issue" })}>
          on the issue page
        </Link>
      </div>
    </Harness>
  );
  try {
    const inside = screen.getByRole("link", { name: "on the issue page" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(inside, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS + 100);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
    // Leaving it: user-event's unhover names no pointerType either.
    fireEvent.pointerOut(inside, { pointerType: "mouse" });

    act(() => {
      inside.focus();
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-2");
    act(() => {
      inside.blur();
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();

    const elsewhere = screen.getByRole("link", { name: "first" });
    // A hover-intent pointer on a reference outside the issue page's frame.
    fireEvent.pointerOver(elsewhere, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-1");
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

/** A stand-in for the issue page's live document editor: an editable root whose link mark the
 *  caret can stand in, which takes no focus of its own. */
function EditableBody(): ReactNode {
  const root = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const element = root.current;
    if (element === null) {
      throw new Error("missing root");
    }
    element.innerHTML =
      'See <a data-dispatch-href="dispatch://CORE-1" href="">the other issue</a> for context.';
  }, []);
  return <div contentEditable ref={root} suppressContentEditableWarning />;
}

// R6: a link inside the issue page's live editor takes no focus of its
// own, so the keyboard reaches it by putting the caret in it - which opens its card, as focus
// opens a card on any other link - and the caret leaving the link closes it again.
test("on the issue page, the caret in an editor's link opens its card, and leaving the link closes it", () => {
  const getIssue = mockIssues();
  const view = render(
    <Harness>
      <div {...NO_HOVER_FRAME}>
        <EditableBody />
      </div>
    </Harness>
  );
  try {
    const link = view.container.querySelector<HTMLElement>("[data-dispatch-href]");
    if (link === null) throw new Error("the editable body drew no link mark");
    const caretAt = (node: Node, offset: number) => {
      // One move of the caret, as a browser reports it: emptying the selection first would report
      // a caret outside every link in between.
      document.getSelection()?.collapse(node, offset);
      // user-event has no form that moves the caret inside an editable root.
      fireEvent(document, new Event("selectionchange"));
    };
    act(() => {
      caretAt(link.firstChild as Node, 3);
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-1");
    // Escape closes it, and the caret moving on inside the same link opens it no more.
    fireEvent.keyDown(document, { key: "Escape" });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
    act(() => {
      caretAt(link.firstChild as Node, 4);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
    act(() => {
      caretAt(link.parentElement?.lastChild as Node, 2);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("Escape closes the open card", async () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const user = userOnFakeClock();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    expect(screen.getByRole("tooltip")).toBeTruthy();
    await user.keyboard("{Escape}");
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

// The Escape that ends an IME composition is the composition's, marked
// `isComposing`, or sent unmarked with keyCode 229 after the composition's end, as Safari sends it
// (WebKit bug 165004): the open card stays open and the key goes on to the page, which the card's
// capture listener on `document` would stop. An Escape after the composition closes the card and
// stops there.
test("an Escape that ends an IME composition, marked or sent with keyCode 229, leaves the open card open", () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const behind: KeyboardEvent[] = [];
  const hearBehind = (event: KeyboardEvent) => behind.push(event);
  window.addEventListener("keydown", hearBehind);
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    expect(screen.getByRole("tooltip")).toBeTruthy();
    pressAsInputMethod(document, "Escape", {
      beforePlain: () => {
        expect(
          screen.queryByRole("tooltip"),
          "an Escape that ended a composition closed the card"
        ).toBeInTheDocument();
        expect(behind.length, "an Escape that ended a composition stopped short of the page").toBe(
          2
        );
      },
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
    expect(behind.length, "the card's Escape reached the page").toBe(2);
  } finally {
    view.unmount();
    window.removeEventListener("keydown", hearBehind);
    getIssue.mockRestore();
  }
});

test("only one card is open at a time: hovering a second reference replaces the first", async () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    const second = screen.getByRole("link", { name: "second" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-1");

    // Leaving the first anchor: user-event's unhover names no pointerType either.
    fireEvent.pointerOut(first, { pointerType: "mouse" });
    // Arriving at the second: user-event's hover names no pointerType either.
    fireEvent.pointerOver(second, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    const cards = screen.getAllByRole("tooltip");
    expect(cards).toHaveLength(1);
    expect(cards[0]).toHaveTextContent("CORE-2");
    expect(cards[0]).not.toHaveTextContent("CORE-1");
    await act(async () => {});
    expect(cards[0]).toHaveTextContent("Second target");
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("keyboard focus opens the card at once, scrolling under it repositions rather than closes, and blur closes it", () => {
  const getIssue = mockIssues();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    act(() => {
      first.focus();
    });
    const card = screen.getByRole("tooltip");
    expect(card).toHaveTextContent("CORE-1");
    expect(first).toHaveAttribute("aria-describedby", card.id);

    // Focus that scrolls the anchor into view fires a scroll: the anchor still has focus, so
    // the card stays and follows it.
    // user-event has no scroll form.
    fireEvent.scroll(document);
    expect(screen.getByRole("tooltip")).toBe(card);

    act(() => {
      first.blur();
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("keyboard focus on another reference outruns the close the pointer armed", () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    const second = screen.getByRole("link", { name: "second" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-1");

    // The pointer leaves, arming the close, and the keyboard reaches another reference inside
    // the bridge delay: the new card is the current target, so the close the old one armed must
    // not fire under it.
    // The hover bridge reads relatedTarget; user-event's pointer API cannot set it.
    fireEvent.pointerOut(first, { pointerType: "mouse", relatedTarget: document.body });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_CLOSE_DELAY_MS - 50);
      second.focus();
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-2");
    act(() => {
      jest.advanceTimersByTime(1000);
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-2");
    expect(second).toHaveAttribute("aria-describedby", screen.getByRole("tooltip").id);
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("keyboard focus on the anchor the pointer just left outruns its close", () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-1");

    // The same anchor, not another one: the cancel is by target identity, and `focus` mints a
    // fresh target for the anchor already shown, so the close the pointer armed is cancelled.
    // The hover bridge reads relatedTarget; user-event's pointer API cannot set it.
    fireEvent.pointerOut(first, { pointerType: "mouse", relatedTarget: document.body });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_CLOSE_DELAY_MS - 50);
      first.focus();
    });
    act(() => {
      jest.advanceTimersByTime(1000);
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-1");
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("two pointers leaving the zone within the delay leave one close timer", () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    const card = screen.getByRole("tooltip");

    // A second pointer visits the card and leaves it, arming a close; 50 ms later the mouse
    // leaves the anchor, which re-arms on the same target, and 50 ms after that the mouse comes
    // back. One timer may be outstanding, or the first pointer's close fires under the second.
    // A second pointer, a pen: user-event's hover is a mouse and names no relatedTarget.
    fireEvent.pointerOver(card, { pointerType: "pen", relatedTarget: document.body });
    // The pen leaving, by relatedTarget: user-event's pointer API cannot set it.
    fireEvent.pointerOut(card, { pointerType: "pen", relatedTarget: document.body });
    act(() => {
      jest.advanceTimersByTime(50);
    });
    // The mouse leaving the anchor: relatedTarget again.
    fireEvent.pointerOut(first, { pointerType: "mouse", relatedTarget: document.body });
    act(() => {
      jest.advanceTimersByTime(50);
    });
    // The mouse coming back: user-event names neither pointerType nor relatedTarget.
    fireEvent.pointerOver(first, { pointerType: "mouse", relatedTarget: document.body });
    act(() => {
      jest.advanceTimersByTime(1000);
    });
    expect(screen.getByRole("tooltip")).toBe(card);
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("a scroll that repositions a keyboard-opened card keeps the close the pointer armed", () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    act(() => {
      first.focus();
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-1");

    // The pointer visits the card and leaves it, arming the close; the page then scrolls under
    // the focused anchor, which measures the card again. `reposition` keeps the target, so it
    // keeps the armed close too, and the card still closes when the delay runs out.
    const card = screen.getByRole("tooltip");
    // The pointer visiting the card: user-event's hover names no relatedTarget.
    fireEvent.pointerOver(card, { pointerType: "mouse", relatedTarget: document.body });
    // And leaving it: relatedTarget again.
    fireEvent.pointerOut(card, { pointerType: "mouse", relatedTarget: document.body });
    // user-event has no scroll form.
    fireEvent.scroll(document);
    expect(screen.getByRole("tooltip")).toBe(card);
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_CLOSE_DELAY_MS);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("a click anywhere closes the card", async () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const user = userOnFakeClock();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    expect(screen.getByRole("tooltip")).toBeTruthy();

    // The card is not interactive and a click means the reader is doing something else, so the
    // window's own listener closes it - wherever the click landed.
    await user.click(document.body);
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("scrolling under a hover-opened card closes it", () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(<Harness />);
  try {
    const first = screen.getByRole("link", { name: "first" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(first, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    expect(screen.getByRole("tooltip")).toBeTruthy();
    // The reader turns the wheel over the reference, which makes the scroll after it theirs: a
    // scroll with no input of the reader's behind it is the page moving by itself, which keeps
    // the card. user-event has no wheel form.
    fireEvent.wheel(first);
    // user-event has no scroll form.
    fireEvent.scroll(document);
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

test("anchors React did not render are triggers too, and a card closes when its anchor leaves the DOM", async () => {
  const getIssue = mockIssues();
  jest.useFakeTimers();
  const view = render(
    <Harness>
      <ForeignBody />
    </Harness>
  );
  try {
    const markdownAnchor = screen.getByRole("link", { name: "CORE-2" });
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(markdownAnchor, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-2");
    expect(markdownAnchor).toHaveAttribute("aria-describedby", screen.getByRole("tooltip").id);
    // Leaving the anchor: user-event's unhover names no pointerType either.
    fireEvent.pointerOut(markdownAnchor, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(1000);
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();

    // A Proof link mark carries its target in data-dispatch-href, its href sanitized to "".
    const proofAnchor = screen.getByText("the proof mark");
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(proofAnchor, { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-1");

    // The body re-renders and drops the anchor: no pointerout ever fires, the card still goes.
    // (The removal is observed on a microtask, which the async act flushes.)
    await act(async () => {
      proofAnchor.remove();
    });
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  } finally {
    view.unmount();
    getIssue.mockRestore();
  }
});

// LEGION-540. An ask's question is Markdown its author wrote, and the card's heading shows it
// formatted: bold as bold and a list's items on the heading's line, never `**` or `-`.
test("an ask's card heads with its question formatted, not its source", async () => {
  const getIssue = mockIssues();
  const askRead: AskRead = {
    ask: {
      anchor: null,
      answer: null,
      artifact_id: null,
      asked_of: null,
      asked_of_at: null,
      asked_of_by: null,
      author: { id: "alice", kind: "user" },
      block_id: null,
      created_at: "2026-09-09T00:00:00Z",
      edited_at: null,
      id: "ask-1",
      issue_key: "CORE-1",
      kind: "question",
      multiple: false,
      opened_event_id: 1,
      options: [],
      question: "**Ship** on Friday?\n\n- `main` is green\n- review is in",
      state: "open",
      urgency: "med",
    },
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  };
  const getAsk = spyOn(api, "getAsk").mockResolvedValue(askRead);
  jest.useFakeTimers();
  const view = render(
    <Harness>
      <Link
        to="/issues/CORE-1/asks/ask-1"
        {...referenceTriggerProps({ id: "ask-1", key: "CORE-1", kind: "ask" })}
      >
        the ask
      </Link>
    </Harness>
  );
  try {
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(screen.getByRole("link", { name: "the ask" }), { pointerType: "mouse" });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    const card = screen.getByRole("tooltip");
    jest.useRealTimers();
    await waitFor(() => expect(card.querySelector("strong")?.textContent).toBe("Ship"));
    expect(card.querySelector("code")?.textContent).toBe("main");
    expect(card).toHaveTextContent("Ship on Friday?");
    expect(card).toHaveTextContent("review is in");
    expect(card).not.toHaveTextContent("**");
    expect(card).not.toHaveTextContent("- review");
    expect(card.querySelector("ul, li")).toBeNull();
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getIssue.mockRestore();
  }
});

test("a document's card shows its owner, name, latest version and text from its summary and text reads", async () => {
  const getIssue = mockIssues();
  const getProjectDocumentSummary = spyOn(api, "getProjectDocumentSummary").mockResolvedValue({
    id: "doc-9",
    kind: "doc",
    latest_version: 4,
    name: "Runbook.md",
    project: "CORE",
    slug: "runbook-md",
  });
  const getArtifactText = spyOn(api, "getArtifactText").mockResolvedValue({
    markdown: "Restart the **pod** first.",
    token: "sha256:runbook",
    version: null,
    unsettled: true,
  });
  const getProjectArtifact = spyOn(api, "getProjectArtifact");
  jest.useFakeTimers();
  const view = render(
    <Harness>
      <Link
        to="/projects/CORE/documents/runbook-md"
        {...referenceTriggerProps({ kind: "document", project: "CORE", slug: "runbook-md" })}
      >
        the runbook
      </Link>
    </Harness>
  );
  try {
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(screen.getByRole("link", { name: "the runbook" }), {
      pointerType: "mouse",
    });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    const card = screen.getByRole("tooltip");
    jest.useRealTimers();
    await waitFor(() => expect(card.querySelector("strong")?.textContent).toBe("pod"));
    expect(card).toHaveTextContent("CORE · Runbook.md");
    expect(card).toHaveTextContent("v4");
    expect(getArtifactText).toHaveBeenCalledWith("doc-9");
    expect(getProjectArtifact).not.toHaveBeenCalled();
  } finally {
    view.unmount();
    getProjectArtifact.mockRestore();
    getArtifactText.mockRestore();
    getProjectDocumentSummary.mockRestore();
    getIssue.mockRestore();
  }
});

/** CORE-1's summary with its spec, `design-md`, the document a block reference to
 *  `dispatch://CORE-1/spec` names. */
function summaryWithSpec(): IssueReferenceSummary {
  return {
    documents: [
      {
        id: "spec",
        kind: "doc",
        latest_version: 3,
        name: "Design.md",
        primary: true,
        slug: "design-md",
      },
    ],
    key: "CORE-1",
    project: "CORE",
    status: "in_progress",
    title: "Design decision",
  };
}

function pinnedRead(pin: Omit<BlockPin, "ref" | "version">): GraphReferences {
  return {
    edges: [],
    node: {
      ...graphNodeFields(),
      block_id: "p1",
      changed_version: pin.state === "removed" ? undefined : 3,
      document: "dispatch://CORE-1/spec",
      id: "CORE-1/spec#p1",
      issue_key: "CORE-1",
      kind: "block",
      pin: { ...pin, ref: "dispatch://CORE-1/spec#b-p1@v2", version: 2 },
      project: "CORE",
      ref: "dispatch://CORE-1/spec#b-p1",
      text: pin.state === "removed" ? undefined : "Ship it on Monday.",
    },
  };
}

test.each([
  ["changed", pinnedRead({ state: "changed", text: "Ship it on Friday." }), "Changed in version 3"],
  [
    "unchanged",
    pinnedRead({ state: "unchanged", text: "Ship it on Friday." }),
    "Unchanged since version 2",
  ],
  [
    "removed",
    pinnedRead({ removed_version: 4, state: "removed", text: "Ship it on Friday." }),
    "Removed in version 4",
  ],
] as const)(
  "a pinned block's card names its document, the version it pins, how it stands since (%s), and that version's text",
  async (_state, read, standing) => {
    const getIssueSummary = spyOn(api, "getIssueSummary").mockResolvedValue(summaryWithSpec());
    const getIssue = spyOn(api, "getIssue");
    const getReferences = spyOn(api, "getReferences").mockResolvedValue(read);
    const route = { block: { id: "p1", pin: "2" }, key: "CORE-1", kind: "spec" as const };
    const view = render(
      <Harness>
        <Link to="/issues/CORE-1/spec" {...referenceTriggerProps(route)}>
          the block
        </Link>
      </Harness>
    );
    try {
      act(() => {
        screen.getByRole("link", { name: "the block" }).focus();
      });
      const card = screen.getByRole("tooltip");
      await waitFor(() => expect(card).toHaveTextContent("Design.md"));
      expect(getReferences).toHaveBeenCalledWith("dispatch://CORE-1/spec#b-p1@v2");
      expect(card).toHaveTextContent("CORE-1 · Design.md");
      expect(card).toHaveTextContent("Version 2");
      expect(card).toHaveTextContent(standing);
      await waitFor(() => expect(card).toHaveTextContent("Ship it on Friday."));
      expect(card).not.toHaveTextContent("Monday");
      // The card names the document from the issue's summary, never the full issue read.
      expect(getIssueSummary).toHaveBeenCalledWith("CORE-1");
      expect(getIssue).not.toHaveBeenCalled();
      // The card opens the version it pins, under the spec's own slug.
      expect(card.querySelector("a")).toHaveAttribute(
        "href",
        "/issues/CORE-1/artifacts/design-md?v=2"
      );
    } finally {
      view.unmount();
      getReferences.mockRestore();
      getIssue.mockRestore();
      getIssueSummary.mockRestore();
    }
  }
);

test("an unpinned block's card shows its current text, and a block that cannot be read its short form", async () => {
  const getIssueSummary = spyOn(api, "getIssueSummary").mockResolvedValue(summaryWithSpec());
  const current = pinnedRead({ state: "changed", text: "unused" });
  const getReferences = spyOn(api, "getReferences").mockImplementation((reference) =>
    reference === "dispatch://CORE-1/spec#b-p1"
      ? Promise.resolve({ ...current, node: { ...current.node, pin: undefined } })
      : Promise.reject(new Error("no block"))
  );
  const view = render(
    <Harness>
      <Link to="/" {...referenceTriggerProps({ block: { id: "p1" }, key: "CORE-1", kind: "spec" })}>
        the block
      </Link>
      <Link
        to="/"
        {...referenceTriggerProps({ block: { id: "gone" }, key: "CORE-1", kind: "spec" })}
      >
        the deleted block
      </Link>
    </Harness>
  );
  try {
    act(() => {
      screen.getByRole("link", { name: "the block" }).focus();
    });
    const card = screen.getByRole("tooltip");
    await waitFor(() => expect(card).toHaveTextContent("Ship it on Monday."));
    expect(card).toHaveTextContent("CORE-1 · Design.md");
    expect(card).not.toHaveTextContent("Version");
    expect(card.querySelector("a")).toHaveAttribute("href", "/issues/CORE-1/spec#b-p1");

    act(() => {
      screen.getByRole("link", { name: "the deleted block" }).focus();
    });
    await waitFor(() =>
      expect(getReferences).toHaveBeenCalledWith("dispatch://CORE-1/spec#b-gone")
    );
    await act(async () => {});
    expect(screen.getByRole("tooltip").textContent).toBe("CORE-1 spec block");
  } finally {
    view.unmount();
    getReferences.mockRestore();
    getIssueSummary.mockRestore();
  }
});

// An open card's block read is fetched again by an event that can change it (`blockQuery`). An
// edit that deletes the block makes that read answer 404: the card drops the text it showed and
// reads as a freshly loaded page's card for the same link, its short form. A gone block of a
// comment has the card read the comment, whose mark says whether its author deleted it; this one
// stands. A pinned reference to the removed block answers 200 with the pin's `removed` state and
// keeps the pinned text, and any other failure leaves the text it last read.
test.each([
  [
    "a comment block deleted by its author",
    {
      block: { id: "b2" },
      id: "11111111-1111-4111-8111-111111111111",
      key: "CORE-1",
      kind: "comment",
    } as const,
    new ApiError(404, { code: "NOT_FOUND", error: "no block" }),
    undefined,
  ],
  [
    "a spec block deleted by a document edit",
    { block: { id: "p1" }, key: "CORE-1", kind: "spec" } as const,
    new ApiError(404, { code: "NOT_FOUND", error: "no block" }),
    undefined,
  ],
  [
    "a spec block whose refresh failed with a 500",
    { block: { id: "p1" }, key: "CORE-1", kind: "spec" } as const,
    new ApiError(500, { code: "INTERNAL", error: "boom" }),
    ["Ship it on Friday."],
  ],
  [
    "a pinned spec block whose refresh answers it removed",
    { block: { id: "p1", pin: "2" }, key: "CORE-1", kind: "spec" } as const,
    pinnedRead({ removed_version: 4, state: "removed", text: "Ship it on Friday." }),
    ["Version 2", "Removed in version 4", "Ship it on Friday."],
  ],
] as const)(
  "an open card of %s shows what the refresh leaves it",
  async (_case, route, refresh, kept) => {
    const getIssueSummary = spyOn(api, "getIssueSummary").mockResolvedValue(summaryWithSpec());
    const getComment = spyOn(api, "getComment").mockResolvedValue(commentRead());
    const first = pinnedRead({ state: "unchanged", text: "Ship it on Friday." });
    const getReferences = spyOn(api, "getReferences")
      .mockResolvedValueOnce({
        ...first,
        node: {
          ...first.node,
          made_by: [{ id: "alice", kind: "user" }],
          pin: "pin" in route.block ? first.node.pin : undefined,
          text: "Ship it on Friday.",
        },
      })
      .mockImplementationOnce(() =>
        refresh instanceof Error ? Promise.reject(refresh) : Promise.resolve(refresh)
      );
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const view = render(
      <MemoryRouter>
        <QueryClientProvider client={queryClient}>
          <Link to="/" {...referenceTriggerProps(route)}>
            the block
          </Link>
          <RefPreviewHost />
        </QueryClientProvider>
      </MemoryRouter>
    );
    try {
      act(() => {
        screen.getByRole("link", { name: "the block" }).focus();
      });
      const card = screen.getByRole("tooltip");
      await waitFor(() => expect(card).toHaveTextContent("Ship it on Friday."));

      await act(() => queryClient.refetchQueries({ queryKey: ["references", "to"] }));
      expect(getReferences).toHaveBeenCalledTimes(2);
      const after = screen.getByRole("tooltip");
      if (kept === undefined) {
        await waitFor(() => expect(after.textContent).toBe(shortForm(route)));
      } else {
        for (const text of kept) {
          expect(after).toHaveTextContent(text);
        }
      }
    } finally {
      view.unmount();
      getReferences.mockRestore();
      getComment.mockRestore();
      getIssueSummary.mockRestore();
    }
  }
);

// A block of a comment or message heads with its item and author in place of a document; a pinned
// comment block names the revision it pins and how the block stands since, and shows that
// revision's text. Its text is the graph read's, so neither the comment, the message, the issue
// nor a summary of the issue or of a project document is read for it, a block of a project
// document's comment included.
test("a comment or message block's card names its item and author, a comment's pin as a revision, and the block's text", async () => {
  const comment = "11111111-1111-4111-8111-111111111111";
  const message = "33333333-3333-4333-8333-333333333333";
  const getIssue = mockIssues();
  const getComment = spyOn(api, "getComment");
  const getMessage = spyOn(api, "getMessage");
  const getIssueSummary = spyOn(api, "getIssueSummary");
  const getProjectDocumentSummary = spyOn(api, "getProjectDocumentSummary");
  const getReferences = spyOn(api, "getReferences").mockImplementation((reference) =>
    Promise.resolve(
      reference.includes("/comment/")
        ? {
            edges: [],
            node: {
              ...graphNodeFields(),
              block_id: "b2",
              changed_version: 2,
              id: `comment/${comment}#b2`,
              issue_key: "CORE-1",
              kind: "block",
              made_by: [{ id: "alice", kind: "user" }],
              parent: { id: comment, kind: "comment", ref: `dispatch://CORE-1/comment/${comment}` },
              pin: {
                ref: `dispatch://CORE-1/comment/${comment}#b-b2@v1`,
                state: "changed",
                text: "Beta, as first written.",
                version: 1,
              },
              project: "CORE",
              ref: `dispatch://CORE-1/comment/${comment}#b-b2`,
              text: "Beta, as edited.",
            },
          }
        : {
            edges: [],
            node: {
              ...graphNodeFields(),
              block_id: "b1",
              id: `message/${message}#b1`,
              issue_key: "CORE-1",
              kind: "block",
              made_by: [{ id: "bob", kind: "user" }],
              parent: { id: message, kind: "message", ref: `dispatch://CORE-1/message/${message}` },
              project: "CORE",
              ref: `dispatch://CORE-1/message/${message}#b-b1`,
              text: "The message's first paragraph.",
            },
          }
    )
  );
  const view = render(
    <Harness>
      <Link
        to="/"
        {...referenceTriggerProps({
          block: { id: "b2", pin: "1" },
          id: comment,
          key: "CORE-1",
          kind: "comment",
        })}
      >
        the comment block
      </Link>
      <Link
        to="/"
        {...referenceTriggerProps({
          block: { id: "b1" },
          id: message,
          key: "CORE-1",
          kind: "message",
        })}
      >
        the message block
      </Link>
      <Link
        to="/"
        {...referenceTriggerProps({
          block: { id: "b2" },
          item: { id: comment, kind: "comment" },
          kind: "document",
          project: "CORE",
          slug: "plan-md",
        })}
      >
        the document comment block
      </Link>
    </Harness>
  );
  try {
    act(() => {
      screen.getByRole("link", { name: "the comment block" }).focus();
    });
    const card = screen.getByRole("tooltip");
    await waitFor(() => expect(card).toHaveTextContent("Beta, as first written."));
    expect(getReferences).toHaveBeenCalledWith(`dispatch://CORE-1/comment/${comment}#b-b2@v1`);
    expect(card).toHaveTextContent("CORE-1 · Comment · alice");
    expect(card).toHaveTextContent("Revision 1");
    expect(card).toHaveTextContent("Changed in revision 2");
    expect(card).not.toHaveTextContent("as edited");
    // A comment's revisions have no page: the card opens the live comment at the block.
    expect(card.querySelector("a")).toHaveAttribute(
      "href",
      `/issues/CORE-1/comments/${comment}#b-b2`
    );

    act(() => {
      screen.getByRole("link", { name: "the message block" }).focus();
    });
    await waitFor(() =>
      expect(screen.getByRole("tooltip")).toHaveTextContent("The message's first paragraph.")
    );
    const messageCard = screen.getByRole("tooltip");
    expect(messageCard).toHaveTextContent("CORE-1 · Message · bob");
    expect(messageCard).not.toHaveTextContent("Revision");
    expect(messageCard.querySelector("a")).toHaveAttribute(
      "href",
      `/issues/CORE-1/messages/${message}#b-b1`
    );

    act(() => {
      screen.getByRole("link", { name: "the document comment block" }).focus();
    });
    await waitFor(() => expect(screen.getByRole("tooltip")).toHaveTextContent("Comment · alice"));
    expect(getReferences).toHaveBeenCalledWith(
      `dispatch://CORE/artifact/plan-md/comment/${comment}#b-b2`
    );
    expect(getComment).not.toHaveBeenCalled();
    expect(getMessage).not.toHaveBeenCalled();
    expect(getIssue).not.toHaveBeenCalled();
    expect(getIssueSummary).not.toHaveBeenCalled();
    expect(getProjectDocumentSummary).not.toHaveBeenCalled();
  } finally {
    view.unmount();
    getReferences.mockRestore();
    getProjectDocumentSummary.mockRestore();
    getIssueSummary.mockRestore();
    getMessage.mockRestore();
    getComment.mockRestore();
    getIssue.mockRestore();
  }
});

// A part of an ask heads with the ask and the part's author, as a comment's block heads with its
// comment: its text is the graph read's, so no ask, issue or document summary is read for it, and
// its pin names a revision of the ask's parts.
test("an ask part's card names the ask and its author, its pin a revision, and the part's text", async () => {
  const ask = "22222222-2222-4222-8222-222222222222";
  const getIssue = mockIssues();
  const getAsk = spyOn(api, "getAsk");
  const getIssueSummary = spyOn(api, "getIssueSummary");
  const getReferences = spyOn(api, "getReferences").mockResolvedValue({
    edges: [],
    node: {
      ...graphNodeFields(),
      block_id: "b3",
      changed_version: 2,
      id: `ask/${ask}#b3`,
      issue_key: "CORE-1",
      kind: "block",
      made_by: [{ id: "alice", kind: "user" }],
      parent: { id: ask, kind: "ask", ref: `dispatch://CORE-1/ask/${ask}` },
      pin: {
        ref: `dispatch://CORE-1/ask/${ask}#b-b3@v1`,
        state: "changed",
        text: "Tuesday — Ship once the review lands.",
        version: 1,
      },
      project: "CORE",
      ref: `dispatch://CORE-1/ask/${ask}#b-b3`,
      text: "Tuesday — Ship once the review lands and the queue is green.",
    },
  });
  const view = render(
    <Harness>
      <Link
        to="/"
        {...referenceTriggerProps({
          block: { id: "b3", pin: "1" },
          id: ask,
          key: "CORE-1",
          kind: "ask",
        })}
      >
        the ask part
      </Link>
    </Harness>
  );
  try {
    act(() => {
      screen.getByRole("link", { name: "the ask part" }).focus();
    });
    const card = screen.getByRole("tooltip");
    await waitFor(() => expect(card).toHaveTextContent("Tuesday — Ship once the review lands."));
    expect(getReferences).toHaveBeenCalledWith(`dispatch://CORE-1/ask/${ask}#b-b3@v1`);
    expect(card).toHaveTextContent("CORE-1 · Ask · alice");
    expect(card).toHaveTextContent("Revision 1");
    expect(card).toHaveTextContent("Changed in revision 2");
    // An ask's revisions have no page: the card opens the live ask at the part.
    expect(card.querySelector("a")).toHaveAttribute("href", `/issues/CORE-1/asks/${ask}#b-b3`);
    expect(getAsk).not.toHaveBeenCalled();
    expect(getIssue).not.toHaveBeenCalled();
    expect(getIssueSummary).not.toHaveBeenCalled();
  } finally {
    view.unmount();
    getReferences.mockRestore();
    getIssueSummary.mockRestore();
    getAsk.mockRestore();
    getIssue.mockRestore();
  }
});

// INFRA-440 (exclusion E1). The card is a tooltip inside one link to the reference, so the
// comment's agent is named by its current registry title and marked running, with no link of
// its own: the reference link stays the card's only anchor.
test("a comment card names its agent by its current title and state, without a second link", async () => {
  const getIssue = mockIssues();
  const commentRead: CommentRead = {
    comment: {
      id: "comment-1",
      issue_key: "CORE-1",
      author: { id: "ses-hover", kind: "session", origin: { session_title: "Stamped title" } },
      body: "Looks good.",
      anchor: null,
      reply_to: null,
      ask_id: null,
      turn: null,
      resolved: false,
      resolved_by: null,
      resolved_at: null,
      edited_at: null,
      suggestion: null,
      created_at: "2026-09-09T00:00:00Z",
      ...commentDeliveryFields(),
    },
    replies: [],
  };
  const getComment = spyOn(api, "getComment").mockResolvedValue(commentRead);
  const listAgents = spyOn(api, "listAgents").mockResolvedValue([
    {
      capabilities: [],
      dir: "/work",
      host: "m1",
      last_activity: null,
      last_seen: Date.now(),
      machine_id: "m1",
      open_asks: 0,
      roles: [],
      session_id: "ses-hover",
      state: "live",
      title: "Current title",
    },
  ]);
  jest.useFakeTimers();
  const view = render(
    <Harness>
      <Link
        to="/issues/CORE-1/comments/comment-1"
        {...referenceTriggerProps({ id: "comment-1", key: "CORE-1", kind: "comment" })}
      >
        the comment
      </Link>
    </Harness>
  );
  try {
    // A hover-intent pointer: user-event's hover names no pointerType, which this site needs.
    fireEvent.pointerOver(screen.getByRole("link", { name: "the comment" }), {
      pointerType: "mouse",
    });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    const card = screen.getByRole("tooltip");
    jest.useRealTimers();
    await waitFor(() =>
      expect(card.querySelector('[data-agent-name="ses-hover"]')?.textContent).toBe("Current title")
    );
    const agent = card.querySelector('[data-agent-name="ses-hover"]');
    expect(agent).toHaveAttribute("data-agent-state", "running");
    expect(agent?.querySelector('[role="img"]')).toHaveAttribute("aria-label", "Running");
    expect(card.querySelectorAll("a")).toHaveLength(1);
  } finally {
    view.unmount();
    listAgents.mockRestore();
    getComment.mockRestore();
    getIssue.mockRestore();
  }
});

test("a comment card of a deleted comment reads as deleted and gives no part of its body", async () => {
  const getIssue = mockIssues();
  const commentRead: CommentRead = {
    comment: {
      id: "comment-1",
      issue_key: "CORE-1",
      author: { id: "alice", kind: "user" },
      body: "",
      anchor: null,
      reply_to: null,
      ask_id: null,
      turn: null,
      resolved: false,
      resolved_by: null,
      resolved_at: null,
      edited_at: null,
      suggestion: null,
      created_at: "2026-09-09T00:00:00Z",
      ...commentDeliveryFields(),
      deleted_at: "2026-09-09T01:00:00Z",
      deleted_by: { id: "alice", kind: "user" },
    },
    replies: [],
  };
  const getComment = spyOn(api, "getComment").mockResolvedValue(commentRead);
  jest.useFakeTimers();
  const view = render(
    <Harness>
      <Link
        to="/issues/CORE-1/comments/comment-1"
        {...referenceTriggerProps({ id: "comment-1", key: "CORE-1", kind: "comment" })}
      >
        the comment
      </Link>
    </Harness>
  );
  try {
    // The hover card opens on a pointer, and only a real pointer event starts its open delay.
    fireEvent.pointerOver(screen.getByRole("link", { name: "the comment" }), {
      pointerType: "mouse",
    });
    act(() => {
      jest.advanceTimersByTime(REF_PREVIEW_OPEN_DELAY_MS);
    });
    const card = screen.getByRole("tooltip");
    jest.useRealTimers();
    await waitFor(() => expect(card.textContent).toContain("Deleted by alice"));
  } finally {
    view.unmount();
    getComment.mockRestore();
    getIssue.mockRestore();
  }
});

/** A read of alice's comment `comment-1`, `Looks good.`, with the overrides given. */
function commentRead(overrides: Partial<CommentRead["comment"]> = {}): CommentRead {
  return {
    comment: {
      id: "comment-1",
      issue_key: "CORE-1",
      author: { id: "alice", kind: "user" },
      body: "Looks good.",
      anchor: null,
      reply_to: null,
      ask_id: null,
      turn: null,
      resolved: false,
      resolved_by: null,
      resolved_at: null,
      edited_at: null,
      suggestion: null,
      created_at: "2026-09-09T00:00:00Z",
      ...commentDeliveryFields(),
      ...overrides,
    },
    replies: [],
  };
}

// A post's card heads with its author, and an edited post carries ` · edited` after it, as the
// post's own byline does; a post nobody edited carries none.
test("a comment or message card marks an edited post after its author, and a standing one not at all", async () => {
  const message = "33333333-3333-4333-8333-333333333333";
  const getIssue = mockIssues();
  const getComment = spyOn(api, "getComment").mockResolvedValue(
    commentRead({ edited_at: "2026-09-09T01:00:00Z" })
  );
  const getMessage = spyOn(api, "getMessage").mockResolvedValue({
    message: {
      author: { id: "bob", kind: "user" },
      body: "Ship it.",
      broadcast_id: null,
      created_at: "2026-09-09T00:00:00Z",
      deliveries: [],
      ...messageCorrectionFields(),
      id: message,
      in_reply_to: null,
      issue_key: "CORE-1",
      reply_block: null,
      target: "session:planner-session",
    },
    replies: [],
  });
  const view = render(
    <Harness>
      <Link to="/" {...referenceTriggerProps({ id: "comment-1", key: "CORE-1", kind: "comment" })}>
        the comment
      </Link>
      <Link to="/" {...referenceTriggerProps({ id: message, key: "CORE-1", kind: "message" })}>
        the message
      </Link>
    </Harness>
  );
  try {
    act(() => {
      screen.getByRole("link", { name: "the comment" }).focus();
    });
    await waitFor(() => expect(screen.getByRole("tooltip")).toHaveTextContent("Looks good."));
    expect(screen.getByRole("tooltip")).toHaveTextContent("alice · edited");

    act(() => {
      screen.getByRole("link", { name: "the message" }).focus();
    });
    await waitFor(() => expect(screen.getByRole("tooltip")).toHaveTextContent("Ship it."));
    expect(screen.getByRole("tooltip")).not.toHaveTextContent("edited");
  } finally {
    view.unmount();
    getMessage.mockRestore();
    getComment.mockRestore();
    getIssue.mockRestore();
  }
});

// A block of a comment or message carries its post's marks on its graph node: the card of a
// block of an edited post marks it after the author, and a block of a post nobody edited does
// not. A block of a deleted post has no node: the delete cleared it, and its read answers 404
// `NOT_FOUND` as any gone block's does, in words the card does not read. The card reads the
// post, and the post's mark decides: a block of a deleted comment says it is deleted, where a
// gone block of a comment that stands still reads as its short form.
test("a block card marks its post's edit, and a block of a deleted post says the post is deleted", async () => {
  const comment = "11111111-1111-4111-8111-111111111111";
  const standing = "44444444-4444-4444-8444-444444444444";
  const getIssue = mockIssues();
  const getComment = spyOn(api, "getComment").mockImplementation((id) =>
    Promise.resolve(
      id === comment
        ? commentRead({
            body: "",
            deleted_at: "2026-09-09T02:00:00Z",
            deleted_by: { id: "alice", kind: "user" },
            id,
          })
        : commentRead({ id })
    )
  );
  const blockNode = (block: string, editedAt: string | undefined): GraphReferences => ({
    edges: [],
    node: {
      ...graphNodeFields(),
      block_id: block,
      edited_at: editedAt,
      id: `comment/${comment}#${block}`,
      issue_key: "CORE-1",
      kind: "block",
      made_by: [{ id: "alice", kind: "user" } as const],
      parent: { id: comment, kind: "comment", ref: `dispatch://CORE-1/comment/${comment}` },
      project: "CORE",
      ref: `dispatch://CORE-1/comment/${comment}#b-${block}`,
      text: `Text of ${block}.`,
    },
  });
  const getReferences = spyOn(api, "getReferences").mockImplementation((reference) => {
    if (reference.endsWith("#b-b1"))
      return Promise.resolve(blockNode("b1", "2026-09-09T01:00:00Z"));
    if (reference.endsWith("#b-b2")) return Promise.resolve(blockNode("b2", undefined));
    return Promise.reject(new ApiError(404, { code: "NOT_FOUND", error: "block gone" }));
  });
  const blockLink = (item: string, block: string, name: string) => (
    <Link
      to="/"
      {...referenceTriggerProps({
        block: { id: block },
        id: item,
        key: "CORE-1",
        kind: "comment",
      })}
    >
      {name}
    </Link>
  );
  const view = render(
    <Harness>
      {blockLink(comment, "b1", "the edited block")}
      {blockLink(comment, "b2", "the standing block")}
      {blockLink(comment, "b3", "the deleted block")}
      {blockLink(standing, "b4", "the gone block")}
    </Harness>
  );
  try {
    act(() => {
      screen.getByRole("link", { name: "the edited block" }).focus();
    });
    await waitFor(() => expect(screen.getByRole("tooltip")).toHaveTextContent("Text of b1."));
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-1 · Comment · alice · edited");

    act(() => {
      screen.getByRole("link", { name: "the standing block" }).focus();
    });
    await waitFor(() => expect(screen.getByRole("tooltip")).toHaveTextContent("Text of b2."));
    expect(screen.getByRole("tooltip")).not.toHaveTextContent("edited");
    expect(getComment).not.toHaveBeenCalled();

    act(() => {
      screen.getByRole("link", { name: "the deleted block" }).focus();
    });
    await waitFor(() => expect(screen.getByRole("tooltip")).toHaveTextContent("Deleted by alice"));
    expect(screen.getByRole("tooltip")).toHaveTextContent("CORE-1 · Comment");
    expect(getComment).toHaveBeenCalledWith(comment);

    act(() => {
      screen.getByRole("link", { name: "the gone block" }).focus();
    });
    await waitFor(() => expect(getComment).toHaveBeenCalledWith(standing));
    await act(async () => {});
    expect(screen.getByRole("tooltip").textContent).toBe(
      shortForm({ block: { id: "b4" }, id: standing, key: "CORE-1", kind: "comment" })
    );
  } finally {
    view.unmount();
    getReferences.mockRestore();
    getComment.mockRestore();
    getIssue.mockRestore();
  }
});

/** A body that cites one block of `comment` by a worded link, drawn through the renderer, with
 *  the block's own read answering 404 `NOT_FOUND` - what a block whose post's delete took it
 *  answers, and what a block id the post never held answers. The post's read decides which. */
function drawGoneBlock(comment: CommentRead) {
  const getIssue = mockIssues();
  const getComment = spyOn(api, "getComment").mockResolvedValue(comment);
  const getReferences = spyOn(api, "getReferences").mockRejectedValue(
    new ApiError(404, { code: "NOT_FOUND", error: "block gone" })
  );
  const view = render(
    <Harness>
      <MarkdownBody
        markdown={`See [the second step](dispatch://CORE-1/comment/${comment.comment.id}#b-b3) first.`}
      />
    </Harness>
  );
  return {
    getComment,
    view,
    restore() {
      view.unmount();
      getReferences.mockRestore();
      getComment.mockRestore();
      getIssue.mockRestore();
    },
  };
}

// A block of a post its author deleted is no missing target: Dispatch resolves the post and
// knows the delete, so the reference keeps its link and its author's words, and its card says
// the post was deleted (deleted-post R3; R8's state with no link is for a target Dispatch cannot
// resolve). Drawn as missing, the link would be gone.
test("a reference to a block of a deleted post keeps its link and its card says the post was deleted", async () => {
  const deleted = "55555555-5555-4555-8555-555555555555";
  const drawn = drawGoneBlock(
    commentRead({
      body: "",
      deleted_at: "2026-09-09T02:00:00Z",
      deleted_by: { id: "alice", kind: "user" },
      id: deleted,
    })
  );
  try {
    await waitFor(() => expect(drawn.getComment).toHaveBeenCalledWith(deleted));
    const link = await screen.findByRole("link", { name: "the second step" });
    act(() => {
      link.focus();
    });
    await waitFor(() => expect(screen.getByRole("tooltip")).toHaveTextContent("Deleted by alice"));
    expect(screen.getByRole("link", { name: "the second step" })).toBe(link);
    expect(drawn.view.container.querySelector("[data-dispatch-missing]")).toBeNull();
  } finally {
    drawn.restore();
  }
});

// A block id a standing post never held is a target that does not exist: the words its writer
// wrote stand, with no link (R8). Drawn as a deleted post's block is, it would keep a link to
// nothing.
test("a reference to a block a standing post never held reads as the words written, with no link", async () => {
  const standing = "66666666-6666-4666-8666-666666666666";
  const drawn = drawGoneBlock(commentRead({ id: standing }));
  try {
    await waitFor(() =>
      expect(drawn.view.container.querySelectorAll("[data-dispatch-missing]")).toHaveLength(1)
    );
    expect(screen.queryByRole("link", { name: "the second step" })).toBeNull();
    expect(drawn.view.container.textContent).toContain("See the second step first.");
  } finally {
    drawn.restore();
  }
});

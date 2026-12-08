import { expect, mock, spyOn, test } from "bun:test";
import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { type ReactNode, useState } from "react";

import { NoTooltips } from "../features/issue-page/NoTooltips";
import { PAGE_CHROME_ATTRIBUTE } from "../features/issue-page/page-structure";
import { SplitButton as SharedSplitButton, type SplitButtonItem } from "./SplitButton";

function SplitButton({
  actionRefusal = null,
  groups,
  wordsMark,
}: {
  actionRefusal?: string | null;
  groups: readonly (readonly SplitButtonItem[])[];
  wordsMark?: Readonly<Record<string, string>>;
}): ReactNode {
  const [open, setOpen] = useState(false);
  return (
    <form onSubmit={(event) => event.preventDefault()}>
      <SharedSplitButton
        action="Answer"
        actionRefusal={actionRefusal}
        groups={groups}
        menuOpen={open}
        onMenuOpenChange={setOpen}
        wordsMark={wordsMark}
      />
    </form>
  );
}

function item(id: string, label: string, hotkey: string, run = () => {}): SplitButtonItem {
  return { hotkey, id, label, run };
}

/** The open menu's groups, each the labels and keys of its items in their order. */
function menuGroups(): { key: string | null; label: string }[][] {
  const menu = screen.getByRole("menu", { name: "More actions" });
  return Array.from(menu.querySelectorAll("[data-ask-menu] > div"), (group) =>
    Array.from(group.querySelectorAll<HTMLElement>("[role=menuitem]"), (entry) => ({
      key: entry.getAttribute("aria-keyshortcuts"),
      label: entry.querySelector("span")?.textContent ?? "",
    }))
  );
}

test("the chevron opens the card's other actions in their groups, each item showing its key", async () => {
  const user = userEvent.setup();
  const view = render(
    <SplitButton
      groups={[
        [item("rewrite", "Rewrite", "r"), item("ask-back", "Ask back", "b")],
        [],
        [item("define", "Define selected words", "d")],
      ]}
    />
  );
  try {
    await user.click(screen.getByRole("button", { name: "More actions" }));
    // An empty group draws nothing, not even its rule.
    expect(menuGroups()).toEqual([
      [
        { key: "r", label: "Rewrite" },
        { key: "b", label: "Ask back" },
      ],
      [{ key: "d", label: "Define selected words" }],
    ]);
    const menu = screen.getByRole("menu", { name: "More actions" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((entry) => entry.textContent)
    ).toEqual(["Rewriter", "Ask backb", "Define selected wordsd"]);
  } finally {
    view.unmount();
  }
});

test("the chevron opens the menu while the action is refused", async () => {
  const user = userEvent.setup();
  const view = render(
    <SplitButton
      actionRefusal="Pick an option or write an answer."
      groups={[[item("ask-back", "Ask back", "b")]]}
    />
  );
  try {
    const action = screen.getByRole("button", { name: "Answer" });
    expect(action).toBeEnabled();
    expect(action).toHaveAttribute("aria-disabled", "true");
    expect(action).toHaveAccessibleDescription("Pick an option or write an answer.");
    await user.click(screen.getByRole("button", { name: "More actions" }));
    expect(screen.getByRole("menuitem", { name: "Ask back" })).toBeTruthy();
  } finally {
    view.unmount();
  }
});

// A host that divides its own words from an author's hands the split button its mark, which each
// of its words carries on its own: the action, the action's hidden reason and each menu item's
// label. A mark on a box of two reads them as one run: the action and its reason as "AnswerPick
// an option", an item's label and its key as "Ask backb".
test("the host's mark is on the action, its hidden reason and each item's label, never on a box of two", async () => {
  const user = userEvent.setup();
  const reason = "Pick an option or write an answer.";
  const view = render(
    <SplitButton
      actionRefusal={reason}
      groups={[[item("ask-back", "Ask back", "b")]]}
      wordsMark={{ [PAGE_CHROME_ATTRIBUTE]: "" }}
    />
  );
  try {
    const action = screen.getByRole("button", { name: "Answer" });
    const ownReason = document.getElementById(action.getAttribute("aria-describedby") ?? "");
    expect(ownReason?.textContent).toBe(reason);
    expect(action, "the action does not carry the mark").toHaveAttribute(PAGE_CHROME_ATTRIBUTE);
    expect(ownReason, "the action's reason does not carry the mark").toHaveAttribute(
      PAGE_CHROME_ATTRIBUTE
    );
    await user.click(screen.getByRole("button", { name: "More actions" }));
    const askBack = screen.getByRole("menuitem", { name: "Ask back" });
    const label = within(askBack).getByText("Ask back");
    const hotkey = askBack.querySelector("kbd");
    expect(hotkey?.textContent).toBe("b");
    expect(label, "a menu item's label does not carry the mark").toHaveAttribute(
      PAGE_CHROME_ATTRIBUTE
    );
    expect(
      askBack,
      "a menu item carries the mark around its label and its key"
    ).not.toHaveAttribute(PAGE_CHROME_ATTRIBUTE);
    const marked = [...document.querySelectorAll(`[${PAGE_CHROME_ATTRIBUTE}]`)];
    expect(
      marked
        .map((element) => element.textContent ?? "")
        .filter((text) => text.includes("Answer") && text.includes(reason)),
      "one marked element holds both the action and its reason"
    ).toEqual([]);
    expect(
      marked.filter((element) => element.contains(label) && element.contains(hotkey)),
      "one marked element holds both an item's label and its key"
    ).toEqual([]);
  } finally {
    view.unmount();
  }
});

test("an item's key runs it from the open menu, and a refused item runs on neither", async () => {
  const user = userEvent.setup();
  const askBack = mock(() => {});
  const define = mock(() => {});
  const view = render(
    <SplitButton
      groups={[
        [item("ask-back", "Ask back", "b", askBack)],
        [{ ...item("define", "Define selected words", "d", define), refused: "Select words" }],
      ]}
    />
  );
  try {
    await user.click(screen.getByRole("button", { name: "More actions" }));
    const refused = screen.getByRole("menuitem", { name: "Define selected words" });
    expect(refused).toHaveAttribute("aria-disabled", "true");
    expect(refused).toHaveAttribute("title", "Select words");
    await user.keyboard("d");
    await user.click(refused);
    expect(define).not.toHaveBeenCalled();

    await user.keyboard("b");
    expect(askBack).toHaveBeenCalledTimes(1);
    // Running an item closes the menu.
    expect(screen.queryByRole("menu")).not.toBeInTheDocument();
  } finally {
    view.unmount();
  }
});

// Inside `NoTooltips` the menu draws no `title`: a refused item says why it cannot run as its
// description, read after its name, and the chevron is named by its label alone. Outside it the
// item's reason and the chevron's name are their tooltips, and the item has no description.
test("inside NoTooltips a refused item is described by its reason and has no title", async () => {
  const user = userEvent.setup();
  const reason = "Select words in the question first";
  const groups = [[{ ...item("define", "Define selected words", "d"), refused: reason }]];
  for (const inside of [true, false]) {
    const button = <SplitButton groups={groups} />;
    const view = render(inside ? <NoTooltips>{button}</NoTooltips> : button);
    try {
      const chevron = screen.getByRole("button", { name: "More actions" });
      await user.click(chevron);
      const refused = screen.getByRole("menuitem", { name: "Define selected words" });
      const describedBy = refused.getAttribute("aria-describedby");
      if (inside) {
        expect(chevron).not.toHaveAttribute("title");
        expect(refused).not.toHaveAttribute("title");
        expect(describedBy).not.toBeNull();
        expect(document.getElementById(describedBy ?? "")?.textContent).toBe(reason);
      } else {
        expect(chevron).toHaveAttribute("title", "More actions");
        expect(refused).toHaveAttribute("title", reason);
        expect(describedBy).toBeNull();
      }
    } finally {
      view.unmount();
    }
  }
});

test("Escape, Tab and an item that moves no focus each leave the focus on the chevron", async () => {
  const user = userEvent.setup();
  const rewrite = mock(() => {});
  const view = render(
    <div>
      <SplitButton
        groups={[[item("rewrite", "Rewrite", "r", rewrite), item("ask-back", "Ask back", "b")]]}
      />
      <button type="button">After</button>
    </div>
  );
  try {
    const chevron = screen.getByRole("button", { name: "More actions" });

    await user.click(chevron);
    expect(screen.getByRole("menu", { name: "More actions" })).toBeTruthy();
    await user.keyboard("{Escape}");
    expect(screen.queryByRole("menu")).toBeNull();
    expect(document.activeElement).toBe(chevron);

    await user.click(chevron);
    expect(screen.getByRole("menu", { name: "More actions" })).toBeTruthy();
    await user.keyboard("{Tab}");
    expect(screen.queryByRole("menu")).toBeNull();
    expect(document.activeElement).toBe(chevron);

    await user.click(chevron);
    await user.click(screen.getByRole("menuitem", { name: "Rewrite" }));
    expect(rewrite).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole("menu")).toBeNull();
    expect(document.activeElement).toBe(chevron);

    await user.click(chevron);
    await user.keyboard("r");
    expect(rewrite).toHaveBeenCalledTimes(2);
    expect(screen.queryByRole("menu")).toBeNull();
    expect(document.activeElement).toBe(chevron);
  } finally {
    view.unmount();
  }
});

test("the menu is placed under the whole split button rather than beside its chevron", async () => {
  const user = userEvent.setup();
  const view = render(<SplitButton groups={[[item("rewrite", "Rewrite", "r")]]} />);
  const group = view.container.querySelector("[data-control='split-button']");
  const chevron = screen.getByRole("button", { name: "More actions" });
  const measure = Element.prototype.getBoundingClientRect;
  const spy = spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (
    this: Element
  ) {
    if (this === group) return new DOMRect(40, 100, 140, 44);
    if (this === chevron) return new DOMRect(140, 100, 40, 44);
    return measure.call(this);
  });
  try {
    await user.click(chevron);
    const menu = screen.getByRole("menu", { name: "More actions" });
    expect(menu.style.left).toBe("40px");
  } finally {
    spy.mockRestore();
    view.unmount();
  }
});

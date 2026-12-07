import { expect, test } from "bun:test";

import { drawnSources } from "./drawn-sources";
import { type PaintOutlets, reconcileMarkdown } from "./reconcile-markdown";

const noOutlets: PaintOutlets = new Map();

function draftOf(html: string): HTMLElement {
  const draft = document.createElement("div");
  draft.innerHTML = html;
  return draft;
}

function paint(
  live: HTMLElement,
  draft: HTMLElement,
  previous?: PaintOutlets,
  next = noOutlets
): ReadonlyMap<HTMLElement, HTMLElement> {
  const slices = reconcileMarkdown(live, draft, previous, next, undefined, Infinity, false);
  for (let step = slices.next(); ; step = slices.next()) {
    if (step.done) return step.value;
  }
}

test("reconcile removes stale authored attributes and writes an explicit timing marker", () => {
  const live = document.createElement("div");
  const draft = draftOf('<p data-stale="obsolete">Same text</p>');
  const [paragraph] = draft.children;
  paint(live, draft);
  paragraph.setAttribute("elementtiming", "measured");

  const fresh = document.createElement("p");
  fresh.textContent = "Same text";
  draft.append(fresh);
  paint(live, draft, noOutlets);
  expect(live.firstChild).toBe(paragraph);
  expect(paragraph).not.toHaveAttribute("data-stale");
  expect(paragraph).toHaveAttribute("elementtiming", "measured");

  fresh.setAttribute("elementtiming", "new-measurement");
  paint(live, draft, noOutlets);
  expect(live.firstChild).toBe(paragraph);
  expect(paragraph).toHaveAttribute("elementtiming", "new-measurement");
});

test("equal coloured code keeps its tokens and receives a new timing marker", () => {
  const live = document.createElement("div");
  const html = '<pre data-language="js"><code>const n = 1</code></pre>';
  paint(live, draftOf(html));
  const source = live.firstElementChild as HTMLElement;
  const colored = source.cloneNode(true) as HTMLElement;
  const code = colored.firstElementChild as HTMLElement;
  code.innerHTML = '<span class="proof-code-token">const</span> n = 1';
  drawnSources.set(colored, source);
  source.replaceWith(colored);
  const token = colored.querySelector(".proof-code-token");
  const fresh = draftOf(html);
  fresh.firstElementChild?.setAttribute("elementtiming", "new-code");

  paint(live, fresh, noOutlets);
  expect(live.firstElementChild).toBe(colored);
  expect(colored.querySelector(".proof-code-token")).toBe(token);
  expect(colored).toHaveAttribute("elementtiming", "new-code");

  paint(live, draftOf(html.replace('data-language="js"', 'data-language="py"')), noOutlets);
  expect(live.firstElementChild).not.toBe(colored);
  expect(live.querySelector("pre")).toHaveAttribute("data-language", "py");
  expect(live.querySelector(".proof-code-token")).toBeNull();
});

test("equal Mermaid keeps its whole figure while an open fence restores the authored pre", () => {
  const live = document.createElement("div");
  const html = '<pre data-language="mermaid"><code>graph TD\n A --&gt; B</code></pre>';
  paint(live, draftOf(html));
  const source = live.firstElementChild as HTMLElement;
  const figure = document.createElement("figure");
  figure.textContent = "Drawn diagram";
  drawnSources.set(figure, source);
  source.replaceWith(figure);
  const fresh = draftOf(html);
  fresh.firstElementChild?.setAttribute("elementtiming", "not-on-figure");

  paint(live, fresh, noOutlets);
  expect(live.firstElementChild).toBe(figure);
  expect(figure).not.toHaveAttribute("elementtiming");

  const open = draftOf(html);
  const pre = open.firstElementChild as HTMLPreElement;
  const slices = reconcileMarkdown(live, open, noOutlets, noOutlets, pre, Infinity, false);
  for (const _slice of slices) {
    // Finish the reconciliation, including its incremental writes.
  }
  expect(live.firstElementChild).toBe(pre);
  expect(live.textContent).toBe(source.textContent);
});

test("keeps the surviving list after an unchanged paragraph when both old lists contain x", () => {
  const live = document.createElement("div");
  paint(live, draftOf("<ul><li>x</li></ul><p>Middle.</p><ul><li>x</li><li>y</li></ul>"));
  const [removed, middle, kept] = live.children;
  const [item] = kept.children;
  const text = item.firstChild;

  paint(live, draftOf("<p>Middle.</p><ul><li>x</li><li>y2</li></ul>"), noOutlets);

  expect(live.children).toHaveLength(2);
  expect(live.firstChild).toBe(middle);
  expect(live.lastChild).toBe(kept);
  expect(removed.parentNode).toBeNull();
  expect(kept.firstChild).toBe(item);
  expect(item.firstChild).toBe(text);
  expect(kept.lastChild).toHaveTextContent("y2");
});

test("keeps the surviving list between exact anchors when many old lists contain x", () => {
  const live = document.createElement("div");
  const earlier = Array.from(
    { length: 9 },
    (_, index) => `<ul><li>x</li><li>earlier ${index}</li></ul>`
  ).join("");
  paint(
    live,
    draftOf(
      `${earlier}<p>Middle.</p><ul><li>x</li><li>kept</li></ul>` +
        "<p>After.</p><ul><li>x</li><li>later</li></ul>"
    )
  );
  const [middle, kept, after] = Array.from(live.children).slice(9);
  const item = kept.firstChild;
  const text = item?.firstChild;

  paint(
    live,
    draftOf("<p>Middle.</p><ul><li>x</li><li>kept, edited</li></ul><p>After.</p>"),
    noOutlets
  );

  expect(live.children).toHaveLength(3);
  expect(live.firstChild).toBe(middle);
  expect(middle.nextSibling).toBe(kept);
  expect(kept.firstChild).toBe(item);
  expect(item?.firstChild).toBe(text);
  expect(kept.lastChild).toHaveTextContent("kept, edited");
  expect(live.lastChild).toBe(after);
});

test("keeps the surviving ask shell and its question when its option changes", () => {
  const ask = (question: string, option: string): string =>
    `<section data-proof-block-type="ask"><div data-dispatch-ask-header></div>` +
    `<div data-proof-block-content><p>${question}</p><ul><li>${option}</li></ul></div>` +
    `<div data-dispatch-ask-footer></div></section>`;
  function prepare(html: string) {
    const draft = draftOf(html);
    const slots = Array.from(
      draft.querySelectorAll<HTMLElement>("[data-dispatch-ask-header], [data-dispatch-ask-footer]")
    );
    const outlets = new Map(slots.map((slot) => [slot, { opaque: true }]));
    return { draft, slots, outlets };
  }

  const live = document.createElement("div");
  const initial = prepare(
    ask("Remove this question?", "A: no") + ask("Keep this question?", "A: yes")
  );
  paint(live, initial.draft, undefined, initial.outlets);
  const [removed, kept] = live.children;
  const [, content] = kept.children;
  const [, , header, footer] = initial.slots;
  header.textContent = "Mounted header";
  footer.textContent = "Mounted footer";
  const question = content.firstChild;
  const questionText = question?.firstChild;

  const updated = prepare(ask("Keep this question?", "A: maybe"));
  const bound = paint(live, updated.draft, initial.outlets, updated.outlets);

  expect(live.children).toHaveLength(1);
  expect(live.firstChild).toBe(kept);
  expect(removed.parentNode).toBeNull();
  expect(content.firstChild).toBe(question);
  expect(question?.firstChild).toBe(questionText);
  expect(question).toHaveTextContent("Keep this question?");
  expect(kept.querySelector("li")).toHaveTextContent("A: maybe");
  expect(bound.get(updated.slots[0])).toBe(header);
  expect(bound.get(updated.slots[1])).toBe(footer);
  expect(header).toHaveTextContent("Mounted header");
  expect(footer).toHaveTextContent("Mounted footer");
});

test("moves only the edited sibling when it moves past three unchanged siblings", () => {
  const live = document.createElement("div");
  paint(live, draftOf("<p>P</p><p>A</p><p>B</p><p>C</p>"));
  const [edited, a, b, c] = live.children;
  const observer = new MutationObserver(() => {});
  observer.observe(live, { childList: true });
  try {
    paint(live, draftOf("<p>A</p><p>B</p><p>C</p><p>P changed</p>"), noOutlets);

    const children = Array.from(live.children);
    for (const [index, node] of [a, b, c, edited].entries()) {
      expect(children[index]).toBe(node);
    }
    expect(edited).toHaveTextContent("P changed");
    const detached = observer.takeRecords().flatMap(({ removedNodes }) => Array.from(removedNodes));
    expect(detached).toHaveLength(1);
    expect(detached[0]).toBe(edited);
  } finally {
    observer.disconnect();
  }
});

test("keeps the unchanged list attached when an edited paragraph moves past it", () => {
  const live = document.createElement("div");
  const listHtml = "<ul><li>one</li><li>two</li></ul>";
  paint(live, draftOf(`<p>Lead.</p>${listHtml}`));
  const [lead, list] = live.children;
  const observer = new MutationObserver(() => {});
  observer.observe(live, { childList: true });
  try {
    paint(live, draftOf(`${listHtml}<p>Lead changed.</p>`), noOutlets);

    expect(live.children).toHaveLength(2);
    expect(live.firstChild).toBe(list);
    expect(live.lastChild).toBe(lead);
    expect(lead).toHaveTextContent("Lead changed.");
    const detached = observer.takeRecords().flatMap(({ removedNodes }) => Array.from(removedNodes));
    expect(detached).toHaveLength(1);
    expect(detached[0]).toBe(lead);
  } finally {
    observer.disconnect();
  }
});

test("keeps the unchanged list attached even when a longer run of edited siblings moves", () => {
  const live = document.createElement("div");
  const listHtml = "<ul><li>one</li><li>two</li></ul>";
  paint(live, draftOf(`<p>Lead.</p><h2>Heading</h2>${listHtml}`));
  const [lead, heading, list] = live.children;
  const nextHtml = `${listHtml}<p>Lead changed.</p><h2>Heading changed</h2>`;
  const observer = new MutationObserver(() => {});
  observer.observe(live, { childList: true });
  try {
    paint(live, draftOf(nextHtml), noOutlets);

    expect(live.children).toHaveLength(3);
    expect(live.firstChild).toBe(list);
    expect(list.nextSibling).toBe(lead);
    expect(live.lastChild).toBe(heading);
    expect(live.innerHTML).toBe(nextHtml);
    const detached = observer.takeRecords().flatMap(({ removedNodes }) => Array.from(removedNodes));
    expect(detached).not.toContain(list);
    expect(detached).toHaveLength(2);
    expect(detached).toContain(lead);
    expect(detached).toContain(heading);
  } finally {
    observer.disconnect();
  }
});

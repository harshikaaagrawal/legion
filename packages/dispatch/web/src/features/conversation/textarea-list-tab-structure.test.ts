import { expect, test } from "bun:test";
import { fromMarkdown } from "mdast-util-from-markdown";

import { listTabEdit } from "./textarea-list-tab";

for (const [before, after, outdent] of [
  ["1. Before\n2. Target\n3. After", "1. Before\n   1. Target\n3. After", false],
  [
    "9. Before\n10. Target\n    - Descendant\n11. Tail",
    "9. Before\n   1. Target\n      - Descendant\n11. Tail",
    false,
  ],
  ["1) Before\n2) Target", "1) Before\n   1) Target", false],
  ["1. Before\n\n   more\n2. Target", "1. Before\n\n   more\n   1. Target", false],
  [
    "> - Parent\n> - Target\n>   continuation\n>   - Descendant\n> - Tail",
    "> - Parent\n>   - Target\n>     continuation\n>     - Descendant\n> - Tail",
    false,
  ],
  [
    "> - Parent\n>   - Before\n>   - Target\n>     continuation\n> - Tail",
    "> - Parent\n>   - Before\n> - Target\n>   continuation\n> - Tail",
    true,
  ],
  [
    "-\tParent\n-\tTarget\n    - Descendant\n- Tail",
    "-\tParent\n    -\tTarget\n        - Descendant\n- Tail",
    false,
  ],
  [
    "-  Parent\n-\tTarget\n    - Descendant\n- Tail",
    "-  Parent\n   -\tTarget\n        - Descendant\n- Tail",
    false,
  ],
  [">- Parent\n>- Target", ">- Parent\n>   - Target", false],
  ["> > - Parent\n> > - Target", "> > - Parent\n> >   - Target", false],
] as const) {
  test(`moves a source subtree and its text positions: ${JSON.stringify(before)}`, () => {
    const caret = before.indexOf("Target") + 3;
    const edit = listTabEdit(before, caret, outdent);
    expect(edit).toBeDefined();
    if (edit === undefined) throw new Error("No list edit");
    expect(before.slice(0, edit.start) + edit.replacement + before.slice(edit.end)).toBe(after);
    expect(edit.map(caret)).toBe(after.indexOf("Target") + 3);
    for (const word of ["Descendant", "Tail"]) {
      const at = before.indexOf(word);
      if (at !== -1) expect(edit.map(at + 2)).toBe(after.indexOf(word) + 2);
    }
  });
}

test("a fresh ordered sublist is a CommonMark list starting at one", () => {
  const before = "9. Before\n10. Target\n11. After";
  const edit = listTabEdit(before, before.indexOf("Target") + 3, false);
  if (edit === undefined) throw new Error("No list edit");
  const after = before.slice(0, edit.start) + edit.replacement + before.slice(edit.end);
  const list = fromMarkdown(after).children[0];
  expect(list.type).toBe("list");
  if (list.type !== "list") throw new Error("Not a list");
  expect(list.children[0].children[1]).toMatchObject({ ordered: true, start: 1, type: "list" });
});

for (const [before, nested, after] of [
  ["- Parent\n- ", "- Parent\n  - ", "- Parent\n- "],
  ["9. Parent\n10. ", "9. Parent\n   1. ", "9. Parent\n1. "],
  ["- [ ] Parent\n- [ ] ", "- [ ] Parent\n  - [ ] ", "- [ ] Parent\n- [ ] "],
  ["> - Parent\n> - ", "> - Parent\n>   - ", "> - Parent\n> - "],
] as const) {
  test(`empty list keys keep only a marker: ${JSON.stringify(before)}`, () => {
    const indent = listTabEdit(before, before.length, false);
    if (indent === undefined) throw new Error("No empty-item indent");
    expect(before.slice(0, indent.start) + indent.replacement + before.slice(indent.end)).toBe(
      nested
    );
    expect(indent.map(before.length)).toBe(nested.length);
    const boundary = listTabEdit(nested, nested.length, false);
    expect(boundary?.replacement).toBe("");
    const outdent = listTabEdit(nested, nested.length, true);
    if (outdent === undefined) throw new Error("No empty-item outdent");
    expect(nested.slice(0, outdent.start) + outdent.replacement + nested.slice(outdent.end)).toBe(
      after
    );
    expect(outdent.map(nested.length)).toBe(after.length);
    expect(listTabEdit(after, after.length, true)?.replacement).toBe("");
  });
}

for (const before of [
  "```md\n- Parent\n  - \n```",
  "    - Parent\n    - ",
  ">     - Parent\n>     - ",
]) {
  test(`an empty marker in code is not an editable list: ${JSON.stringify(before)}`, () => {
    expect(listTabEdit(before, before.lastIndexOf("- ") + 2, true)).toBeUndefined();
  });
}

test("a blank first line keeps native focus movement", () => {
  expect(listTabEdit("\n- Target", 0, false)).toBeUndefined();
});

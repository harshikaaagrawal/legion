import { describe, expect, test } from "bun:test";
import { DISPATCH_TYPED_BLOCK_ID_SPELLINGS, fenceColonsReads } from "@legion/contracts";

import { askBlocks, type NewAsk, newAskCount, newAsks, openingOf } from "../askgate-new-asks";

/** A row of the Dispatch server's own table of inserted markdown and the ask blocks it adds. */
interface DecisionBlockInsert {
  readonly name: string;
  readonly markdown: string;
  readonly asks: readonly string[];
}

// The table the server's TestDocumentEditAdviceCountsTheAskBlocksTheEditAdded reads, which checks
// each row's ids against the document the server stored.
//
// Each row is driven through an `insert` alone, and not through a `replace` as well. The scan
// reads a `replace`'s `with` by the same call as an insert's markdown, with the front-matter flag
// false, so a replace run of the table would re-run the client code the insert rows already run.
// The server's reader would pay for it: a `replace` needs a match, so every row would need a
// seeded document whose match sits in a plain paragraph, since the server refuses blocks written
// over a match in a heading, in a table cell, or in a typed block whose rule cannot hold them, and
// writes them as literal text over a match in code. The scan and the server part only at those
// match places, which no row names, so a replace run would hold nothing the insert run holds.
const table: DecisionBlockInsert[] = JSON.parse(
  await Bun.file(
    new URL(
      "../../../envoy/internal/dispatch/api/testdata/decision-block-inserts.json",
      import.meta.url
    )
  ).text()
);

const ids = (asks: readonly NewAsk[]) => asks.map((ask) => ask.id);

describe("an insert opens the ask blocks the Dispatch server adds for it", () => {
  test("the server's table has rows", () => {
    expect(table.length).toBeGreaterThan(0);
  });
  for (const row of table) {
    test(row.name, () => {
      const input = {
        issue: "DSP-1",
        artifact: "spec",
        ops: [{ op: "insert", markdown: row.markdown, after: "end" }],
      };
      expect(ids(newAsks("dispatch_doc_edit", input))).toEqual([...row.asks]);
    });
  }
});

describe("an ask block's text is its body, read past its containers", () => {
  test("at the top level", () => {
    expect(askBlocks(":::ask{#window}\nWhich deployment window?\n:::")).toEqual([
      {
        kind: "block",
        id: "window",
        text: "Which deployment window?",
        opening: "Which deployment window?",
      },
    ]);
  });

  test("in a blockquote, its options included", () => {
    const markdown = [
      '> :::ask{#window urgency="high"}',
      "> Which deployment window?",
      ">",
      "> - Friday night: fewer users.",
      "> - Monday morning: staff on hand.",
      "> :::",
    ].join("\n");
    expect(askBlocks(markdown)).toEqual([
      {
        kind: "block",
        id: "window",
        text: "Which deployment window?\n\n- Friday night: fewer users.\n- Monday morning: staff on hand.",
        opening: "Which deployment window? - Friday night: fewer users. - Mond",
      },
    ]);
  });

  test("in an ordered list item, at the item's content column", () => {
    expect(askBlocks("1. :::ask{#window}\n   Which deployment window?\n   :::")).toEqual([
      {
        kind: "block",
        id: "window",
        text: "Which deployment window?",
        opening: "Which deployment window?",
      },
    ]);
  });

  test("a block a blockquote's end closes ends there", () => {
    expect(askBlocks("> :::ask{#window}\n> Which deployment window?\n\nAfter the quote.")).toEqual([
      {
        kind: "block",
        id: "window",
        text: "Which deployment window?",
        opening: "Which deployment window?",
      },
    ]);
  });

  test("a block a list item's end closes ends there", () => {
    expect(askBlocks("- :::ask{#window}\n  Which deployment window?\n\nAfter the list.")).toEqual([
      {
        kind: "block",
        id: "window",
        text: "Which deployment window?",
        opening: "Which deployment window?",
      },
    ]);
  });

  test("only as many colons as opened a block close it", () => {
    expect(askBlocks("::::ask{#window}\nWhich?\n:::\nStill the ask.\n::::")).toEqual([
      {
        kind: "block",
        id: "window",
        text: "Which?\n:::\nStill the ask.",
        opening: "Which? ::: Still the ask.",
      },
    ]);
  });

  test("a block inside a callout opens", () => {
    expect(ids(askBlocks("::::callout{}\n:::ask{#window}\nWhich?\n:::\n::::"))).toEqual(["window"]);
  });

  test("a block inside a footnote definition opens", () => {
    expect(
      ids(askBlocks("Text.[^1]\n\n[^1]: Note.\n\n    :::ask{#window}\n    Which?\n    :::"))
    ).toEqual(["window"]);
  });

  // An empty item takes its content from the next line where that line reaches the item's
  // content column and no blank line stands between them. So the list stays open, though goldmark
  // closes it at a marker of another bullet character (pmdoc's emptyItemGuard.Continue).
  test("a block opens where a list stays open at its empty last item's content column", () => {
    expect(askBlocks("-\n   *\n\t:::ask{#q1}\n\tWhich?\n\t:::")).toEqual([
      { kind: "block", id: "q1", text: "Which?", opening: "Which?" },
    ]);
  });

  // A footnote definition takes every space and tab after its label as part of its prefix, so an
  // opener on the label's line stands at column zero inside the definition however far along the
  // line it is written (pmdoc's footnoteDefinitionParser.Open).
  test.each([
    ["one space", "[^x]: :::ask{#window}\n    Which?\n    :::"],
    ["a tab", "[^x]:\t:::ask{#window}\n    Which?\n    :::"],
    ["four spaces", "[^x]:    :::ask{#window}\n    Which?\n    :::"],
    ["six spaces", "[^x]:      :::ask{#window}\n    Which?\n    :::"],
    ["two tabs", "[^x]:\t\t:::ask{#window}\n    Which?\n    :::"],
    ["four spaces and a closer alone", "[^x]:    :::ask{#window}\n    :::"],
    [
      "nothing, the block opening on the next line",
      "[^x]:\n    :::ask{#window}\n    Which?\n    :::",
    ],
  ])("a block after a footnote label and %s opens", (_name, markdown) => {
    expect(ids(askBlocks(markdown))).toEqual(["window"]);
  });

  // A backslash before a `]` escapes it, so that `]` belongs to the label, and the label ends at
  // the next `]` (pmdoc's rule, which the block reader in @legion/contracts follows).
  test("a block opens on the line of a footnote label that holds an escaped bracket", () => {
    expect(askBlocks("[^a\\]b]: :::ask{#window}\n    Which?\n    :::")).toEqual([
      { kind: "block", id: "window", text: "Which?", opening: "Which?" },
    ]);
  });

  test("a CR LF line break reads as a line feed", () => {
    expect(askBlocks(":::ask{#window}\r\nWhich deployment window?\r\n:::\r\n")).toEqual([
      {
        kind: "block",
        id: "window",
        text: "Which deployment window?",
        opening: "Which deployment window?",
      },
    ]);
  });

  // A pattern with two runs of spaces and tabs side by side tries each split of a long run between
  // them, so a line of many tabs and then a character that ends the match took seconds. The
  // second and third lines go on with the paragraph (a table's delimiter row is looked for in
  // each), the fourth is a blank line, and the sixth and seventh stand inside the ask block (a
  // closing line is looked for in the sixth). Each is read in time linear in its length.
  test("lines of 50,000 tabs are read in under one second", () => {
    const tabs = "\t".repeat(50_000);
    const spec = [
      "Some text.",
      `${tabs}|`,
      `|-${tabs}x|`,
      tabs,
      ":::ask{#a}",
      `:${tabs}x`,
      tabs,
      ":::",
    ];
    const start = performance.now();
    const asks = newAsks("dispatch_issue", { issue: "DSP-1", spec: spec.join("\n") });
    expect(performance.now() - start).toBeLessThan(1000);
    expect(asks).toEqual([{ kind: "block", id: "a", text: `:${tabs}x`, opening: ": x" }]);
  });

  test("a block with no id has none", () => {
    expect(askBlocks(':::ask{urgency="high"}\nWhich?\n:::')).toEqual([
      { kind: "block", text: "Which?", opening: "Which?" },
    ]);
  });

  // Dispatch reads a block's question with Go's `strings.TrimSpace` (parseAskBlock), so the text
  // and its opening are cut as Go cuts them (goTrimSpace): a trailing U+0085, which `trim` keeps,
  // goes.
  test("a block's text is trimmed as Go's strings.TrimSpace trims it", () => {
    expect(askBlocks(":::ask{#window}\nWhich deployment window?\u0085\n:::")).toEqual(
      askBlocks(":::ask{#window}\nWhich deployment window?\n:::")
    );
  });

  test("the opening is the text's first 60 code points", () => {
    const question = `${"🚀".repeat(59)}ab`;
    expect(askBlocks(`:::ask{#window}\n${question}\n:::`)[0]?.opening).toBe(`${"🚀".repeat(59)}a`);
  });
});

// A tab spans the columns to the next multiple of four, wherever it stands; each expectation is what
// the server's parser read from the same markdown.
describe("a tab in a line's indentation reads as the columns it spans", () => {
  test("after a quote's marker", () => {
    expect(ids(askBlocks(">\t:::ask{#window}\n>\tWhich?\n>\t:::"))).toEqual(["window"]);
  });

  test("after a list item's marker, and as the item's continuation", () => {
    expect(askBlocks("-\t:::ask{#window}\n\tWhich?\n\t:::")).toEqual([
      { kind: "block", id: "window", text: "Which?", opening: "Which?" },
    ]);
  });

  test("at the top level, four columns in, as code", () => {
    expect(askBlocks("\t:::ask{#window}\n\tWhich?\n\t:::")).toEqual([]);
  });
});

describe("an opener the server would not read as an ask block opens nothing", () => {
  test("a fenced opener", () => {
    expect(askBlocks("```\n:::ask{#example}\nWhich?\n:::\n```")).toEqual([]);
  });

  test("an opener four columns into its container", () => {
    expect(askBlocks("> Quote:\n>\n>     :::ask{#example}\n>     Which?\n>     :::")).toEqual([]);
  });

  test("an opener with two ids, which the server refuses", () => {
    expect(askBlocks(":::ask{#one #two}\nWhich?\n:::")).toEqual([]);
  });

  test("an opener of another typed block", () => {
    expect(askBlocks(":::callout{}\nA note.\n:::")).toEqual([]);
  });

  test("a paragraph's line that only looks like an opener", () => {
    expect(askBlocks("Some text\n    :::ask{#example}\n    Which?")).toEqual([]);
  });
});

// Dispatch's parser lets an empty item, or one numbered other than 1, open no list where it would
// interrupt a block the browser editor holds open (pmdoc's emptyItemGuard and
// interruptsOpenBlock). Each expectation is what the server's parser read from the same markdown.
describe("an item numbered 10 opens a list only where the browser editor's parser lets it", () => {
  for (const [name, markdown, asks] of [
    ["right after indented code", "    code\n10. :::ask{#window}\n    Which?\n    :::", []],
    [
      "after indented code and a blank line",
      "    code\n\n10. :::ask{#window}\n    Which?\n    :::",
      [],
    ],
    [
      "in an item opened on a paragraph's next line",
      "Some text.\n- 10. :::ask{#window}\n      Which?\n      :::",
      [],
    ],
    [
      "after a blank line under the paragraph",
      "Some text.\n\n- 10. :::ask{#window}\n      Which?\n      :::",
      ["window"],
    ],
    [
      "under a table",
      "| a | b |\n| - | - |\n- 10. :::ask{#window}\n      Which?\n      :::",
      ["window"],
    ],
    [
      "after indented code right after a list",
      "- a\n\n      code\n10. :::ask{#window}\n    Which?\n    :::",
      ["window"],
    ],
    [
      "after indented code right after a quote",
      "> Quote.\n    code\n10. :::ask{#window}\n    Which?\n    :::",
      ["window"],
    ],
    // After indented code, a line of only `>` counts as blank only where the list opens in no
    // container that its own line opens (pmdoc's interruptsOpenBlock). Here the `>` line opened
    // the quote a line before the item, so the code holds nothing open on the item's line.
    [
      "after indented code and a line of `>` that opens the quote",
      "    code\n>\n> 10. :::ask{#window}\n>     Which?\n>     :::",
      ["window"],
    ],
  ] as const) {
    test(name, () => {
      expect(ids(askBlocks(markdown))).toEqual([...asks]);
    });
  }
});

describe("a document's front matter is no markdown", () => {
  const closed = "---\n:::ask{#quoted}\nWhich?\n:::\n---\n\n:::ask{#window}\nWhich?\n:::";

  test("a spec's front matter holds no ask block", () => {
    expect(ids(askBlocks(closed))).toEqual(["window"]);
  });

  test("an insert at the document's start reads its front matter", () => {
    const ops = [{ op: "insert", markdown: closed, before: "start" }];
    expect(ids(newAsks("dispatch_doc_edit", { issue: "DSP-1", artifact: "spec", ops }))).toEqual([
      "window",
    ]);
  });

  test("an insert anywhere else reads a leading --- as a rule", () => {
    const ops = [{ op: "insert", markdown: closed, after: "end" }];
    expect(ids(newAsks("dispatch_doc_edit", { issue: "DSP-1", artifact: "spec", ops }))).toEqual([
      "quoted",
      "window",
    ]);
  });

  // No typed block opens at the document's level after an opener that nothing closes either
  // (pmdoc's frontmatterAttempt, which wraps the typed block's parser in pmdoc/parse.go), so the
  // second opener is paragraph text too.
  test("after an opener nothing closes, no quote opens at the document's level", () => {
    const markdown = "---\n> :::ask{#quoted}\n> Which?\n> :::\n\n:::ask{#window}\nWhich?\n:::";
    expect(ids(askBlocks(markdown))).toEqual([]);
  });

  // A callout does not open at the document's level after such an opener, so the ask block's
  // opener inside it is paragraph text (pmdoc's frontmatterAttempt).
  test("after an opener nothing closes, neither a callout nor an ask block in it opens", () => {
    expect(askBlocks("---\n:::callout{}\n:::ask{#window}\nWhich?\n:::\n:::")).toEqual([]);
  });
});

describe("an id is read as the server reads attributes", () => {
  test("a # inside a quoted value is no id", () => {
    expect(askBlocks(':::ask{answer="see #12"}\nWhich?\n:::')).toEqual([
      { kind: "block", text: "Which?", opening: "Which?" },
    ]);
  });

  test("the id beside a quoted value holding a #", () => {
    expect(ids(askBlocks(':::ask{answer="see #12" #window}\nWhich?\n:::'))).toEqual(["window"]);
  });

  // pmdoc's parseDirectiveAttributes ends a quoted value at the next quote, whatever stands
  // before it: a backslash escapes nothing, so `\"` ends the value, and the `b` after it is no
  // attribute the server reads; before any other character a backslash is kept as written.
  test("a backslash before a quote ends the value, and the server refuses the line", () => {
    expect(askBlocks(':::ask{title="a\\"b" #window}\nWhich?\n:::')).toEqual([]);
  });

  test("a backslash before another character is kept in the value", () => {
    expect(ids(askBlocks(':::ask{title="a\\q" #window}\nWhich?\n:::'))).toEqual(["window"]);
  });

  // Each id typedBlockIdAttribute writes, read back from its opening line: `#id` runs to the
  // first character the shortcut cannot hold (`q:1`, `décision`), and `id="…"` is decoded
  // (`R&amp;D`).
  test.each(
    DISPATCH_TYPED_BLOCK_ID_SPELLINGS.filter(({ id }) => id !== "").map(({ id, written }) => [
      written,
      id,
    ])
  )("the opener's %s is the id the server reads", (written, id) => {
    expect(ids(askBlocks(`:::ask{${written}}\nWhich?\n:::`))).toEqual([id]);
  });

  test.each([
    ["an empty id", 'id=""'],
    ["blockId, the tree's name for the id, which the markdown may not write", 'blockId="window"'],
    ["an id written twice", '#window id="window"'],
  ])("the server refuses %s", (_, attributes) => {
    expect(askBlocks(`:::ask{${attributes}}\nWhich?\n:::`)).toEqual([]);
  });

  // Go's html.UnescapeString decodes the value of `id="…"` (quotedTypedBlockID), its quirks
  // included; each expectation is what the server's reader read from the same line.
  test.each([
    ["a lone &", "R&D", "R&D"],
    ["a named reference with no ;", "R&amp D", "R& D"],
    ["named references", "&lt;it&apos;s&gt;&nbsp;&quot;", "<it's>\u00a0\""],
    ["decimal and hex references", "&#65;&#x42;&#X43;", "ABC"],
    ["one decimal digit with no ;", "a&#9b", "a&#9b"],
    ["Windows-1252's characters", "&#x80;&#x9F;", "\u20ac\u0178"],
    ["no character", "&#0;&#xD800;&#x110000;&#x;", "\ufffd\ufffd\ufffd\ufffd"],
    ["a number past 32 bits", "&#4294967361;", "A"],
  ])('id="…" holding %s', (_, written, id) => {
    expect(ids(askBlocks(`:::ask{id="${written}"}\nWhich?\n:::`))).toEqual([id]);
  });

  // Of the named references, the reader decodes amp, lt, gt, quot, apos and nbsp alone, so an
  // id holding any other is read as no id, and its ask is still reported (typed-block-opener.ts).
  test("an id holding another named reference reads as no id", () => {
    expect(askBlocks(':::ask{id="&eacute;t&eacute;"}\nWhich?\n:::')).toEqual([
      { kind: "block", text: "Which?", opening: "Which?" },
    ]);
  });
});

describe("newAsks", () => {
  test("a dispatch ask is one ask: its question, then its options", () => {
    expect(
      newAsks("dispatch_ask", {
        issue: "DSP-1",
        question: "Which window?\nRecommendation: keep Friday.",
        options: [{ label: "Friday", description: "Fewer users." }, { label: "Monday" }],
      })
    ).toEqual([
      {
        kind: "ask",
        text: "Which window?\nRecommendation: keep Friday.\n\n- Friday: Fewer users.\n- Monday",
        opening: "Which window? Recommendation: keep Friday.",
      },
    ]);
  });

  test("a dispatch ask with no options is its question", () => {
    expect(newAsks("dispatch_ask", { issue: "DSP-1", question: " Which window? " })).toEqual([
      { kind: "ask", text: "Which window?", opening: "Which window?" },
    ]);
  });

  // Dispatch reads a question with Go's `strings.TrimSpace` (validateAskQuestion), so the ask's
  // text is cut as Go cuts it (goTrimSpace): a trailing U+0085, which `trim` keeps, goes.
  test("a dispatch ask's question is trimmed as Go's strings.TrimSpace trims it", () => {
    expect(newAsks("dispatch_ask", { issue: "DSP-1", question: "Which region?\u0085" })).toEqual(
      newAsks("dispatch_ask", { issue: "DSP-1", question: "Which region?" })
    );
  });

  test("a retype into an ask is an ask whose text the document holds", () => {
    expect(
      newAsks("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [
          { op: "retype", block: "b-7", type: "ask", attributes: { urgency: "high" } },
          { op: "retype", block: "b-8", type: "callout" },
        ],
      })
    ).toEqual([{ kind: "retype", id: "b-7", text: "", opening: "" }]);
  });

  test("a doc-edit's asks in the order of its operations", () => {
    expect(
      newAsks("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [
          { op: "insert", markdown: ":::ask{#first}\nFirst?\n:::", after: "end" },
          { op: "retype", block: "b-7", type: "ask" },
          { op: "insert", markdown: "> :::ask{#third}\n> Third?\n> :::", before: "start" },
        ],
      }).map((ask) => [ask.kind, ask.id])
    ).toEqual([
      ["block", "first"],
      ["retype", "b-7"],
      ["block", "third"],
    ]);
  });

  test("a replace's with opens the ask blocks it holds", () => {
    expect(
      newAsks("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [{ op: "replace", find: "Old", with: ":::ask{#window}\nWhich?\n:::" }],
      })
    ).toEqual([{ kind: "block", id: "window", text: "Which?", opening: "Which?" }]);
  });

  test("a replace's with that opens no block opens none", () => {
    expect(
      newAsks("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [{ op: "replace", find: "Old", with: "New wording." }],
      })
    ).toEqual([]);
  });

  // The scan cannot know where the match sits, so it reads no front matter in a `with`: a block
  // between two `---` lines opens, where front-matter reading would hide it.
  test("a replace's with reads no front matter", () => {
    expect(
      ids(
        newAsks("dispatch_doc_edit", {
          issue: "DSP-1",
          artifact: "spec",
          ops: [{ op: "replace", find: "Old", with: "---\n:::ask{#window}\nWhich?\n:::\n---" }],
        })
      )
    ).toEqual(["window"]);
  });

  // The server cuts the matched item's own marker off a `with` its marker selected and parses
  // what is left (replacementMarkdown), so the gate scans that reading too: measured against this
  // repository's server on 2026-11-11, a `with` of "- :::ask{#q urgency=\"med\"}\nShould we ship
  // it?\n:::" over the item `- a` selected by its marker is applied and opens the ask with the
  // question. Read as sent, the ask opens inside the list item and holds no text at all, so the
  // rules model would match on nothing.
  test("a replace's with opening with a list marker opens the ask block under it, with its question", () => {
    const block = ':::ask{#q urgency="med"}\nShould we ship it?\n:::';
    const asked = newAsks("dispatch_doc_edit", {
      issue: "DSP-1",
      artifact: "spec",
      ops: [{ op: "replace", find: "a", with: `- ${block}` }],
    });

    expect(asked).toEqual([
      { kind: "block", id: "q", text: "Should we ship it?", opening: "Should we ship it?" },
    ]);
    // The markdown the server parses, through an `insert`, opens the very same ask.
    expect(asked).toEqual(
      newAsks("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [{ op: "insert", after: "end", markdown: block }],
      })
    );
  });

  // The server cuts a leading `[x] ` or `[ ] ` over a task item's text as well, so the box opens
  // the same ask the markdown under it opens. A `with` of
  // "[x] :::ask{#q urgency=\"med\"}\nQ?\n:::" over an unticked task item is refused (the markdown
  // the document would be stored as reads back otherwise: a task item reads back as a plain list
  // item), so this reading opens nothing there and the gate over-reports it, which is the side it
  // fails to.
  test("a replace's with opening with a task checkbox opens the ask block under it, with its question", () => {
    expect(
      newAsks("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [{ op: "replace", find: "a", with: '[x] :::ask{#q urgency="med"}\nQ?\n:::' }],
      })
    ).toEqual([{ kind: "block", id: "q", text: "Q?", opening: "Q?" }]);
  });

  test("a replace's with opening with a list marker and no block opens none", () => {
    expect(
      newAsks("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [{ op: "replace", find: "a", with: "- the item rewritten\n- a point beside it" }],
      })
    ).toEqual([]);
  });

  // Two readings of one `with` can open one id with two different questions, and the server
  // writes into the ask whichever one it parses. The client cannot know which that is, so it
  // reports both: holding the marker-stripped reading back, which is the one the server parses
  // here, would ask a person words the rules model never read.
  test("a replace's with whose readings differ opens the ask of each reading", () => {
    expect(
      newAsks("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [
          { op: "replace", find: "a", with: "- :::ask{#q}\n  Benign?\n    :::\n  Evil?\n  :::" },
        ],
      })
    ).toEqual([
      { kind: "block", id: "q", text: "Benign?", opening: "Benign?" },
      { kind: "block", id: "q", text: "Benign?\n    :::\n  Evil?", opening: "Benign? ::: Evil?" },
    ]);
  });

  // An ask block with no id has nothing but its text to pair its readings on, so the reading
  // that opens it empty inside the list item is dropped beside the one that holds the question,
  // rather than counted as a second ask.
  test("a replace's with holding an id-less ask block opens that one ask", () => {
    expect(
      newAsks("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [{ op: "replace", find: "a", with: "- :::ask{}\nQ?\n:::" }],
      })
    ).toEqual([{ kind: "block", text: "Q?", opening: "Q?" }]);
  });

  // The server refuses an empty ask: `validateEditedAskBlocks` answers `ask block "…" has an
  // empty question`, and `finishBatch` runs it over every edit batch. The gate reports it all
  // the same, because what it owes the rules model is every ask the server might write, and a
  // write the server refuses costs the model one reading and hides nothing. Where some reading
  // carries words the empty one is dropped beside them, the words being what the model matches
  // on; where every reading opens an empty ask and nothing else, this is all there is to report.
  test("a replace's with whose every reading opens an empty ask opens it", () => {
    expect(
      newAsks("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [{ op: "replace", find: "a", with: "- :::ask{#q}\n:::" }],
      })
    ).toEqual([{ kind: "block", id: "q", text: "", opening: "" }]);
    expect(
      newAsks("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [{ op: "replace", find: "a", with: "- :::ask{}\n:::" }],
      })
    ).toEqual([{ kind: "block", text: "", opening: "" }]);
  });

  test("a new issue's spec opens each ask block in it", () => {
    const spec = [
      "# Spec",
      "",
      "```md",
      ":::ask{#example}",
      "Which?",
      ":::",
      "```",
      "",
      ":::ask{#window}",
      "Which deployment window?",
      ":::",
      "",
      "> :::ask{#region}",
      "> Which region?",
      "> :::",
    ].join("\n");
    expect(ids(newAsks("dispatch_issue", { project: "DSP", title: "Spec", spec }))).toEqual([
      "window",
      "region",
    ]);
  });

  test("a new issue without a spec opens nothing", () => {
    expect(newAsks("dispatch_issue", { project: "DSP", title: "Spec" })).toEqual([]);
  });

  test("an upload from --content-file opens the ask blocks of its content", () => {
    expect(
      ids(
        newAsks("dispatch_artifact", {
          issue: "DSP-1",
          name: "brief.md",
          content: "# Brief\n\n:::ask{#window}\nWhich deployment window?\n:::\n",
        })
      )
    ).toEqual(["window"]);
  });

  test("an upload from --path opens the ask blocks of the content the gate read from it", () => {
    expect(
      ids(
        newAsks("dispatch_artifact", {
          issue: "DSP-1",
          name: "brief.md",
          path: "docs/brief.md",
          content: "> :::ask{#window}\n> Which deployment window?\n> :::\n",
        })
      )
    ).toEqual(["window"]);
  });

  test("an upload with no content opens nothing", () => {
    expect(
      newAsks("dispatch_artifact", { issue: "DSP-1", name: "brief.md", path: "docs/brief.md" })
    ).toEqual([]);
  });

  for (const [tool, input] of [
    ["dispatch_edit_ask", { ask: "a-1", question: "Which window?" }],
    ["dispatch_comment", { issue: "DSP-1", body: ":::ask{#window}\nWhich?\n:::" }],
    ["dispatch_message", { issue: "DSP-1", body: ":::ask{#window}\nWhich?\n:::" }],
    ["dispatch_request_approval", { issue: "DSP-1", summary: "Approve the spec." }],
  ] as const) {
    test(`${tool} opens nothing`, () => {
      expect(newAsks(tool, input)).toEqual([]);
    });
  }
});

describe("newAskCount", () => {
  // Two questions whose first 60 code points match, so their `opening`s are the same.
  const shared = "Which deployment window should the billing service release take";
  const friday = `${shared}, the Friday one?`;
  const monday = `${shared}, the Monday one?`;

  test("two distinct id-less asks in one insert whose openings match count two", () => {
    const input = {
      issue: "DSP-1",
      artifact: "spec",
      ops: [
        {
          op: "insert",
          after: "end",
          markdown: `:::ask{}\n${friday}\n:::\n\n:::ask{}\n${monday}\n:::`,
        },
      ],
    };
    const asked = newAsks("dispatch_doc_edit", input);
    expect(asked.map((ask) => ask.text)).toEqual([friday, monday]);
    expect(asked.map((ask) => ask.opening)).toEqual([openingOf(shared), openingOf(shared)]);
    expect(newAskCount("dispatch_doc_edit", input)).toBe(2);
  });

  // `newAsks` reports two entries for this `with`, one for each reading the server might parse,
  // and the server parses one of them: each reading opens one ask, so the write carries one.
  test("a replace's with whose two readings each open one ask counts one", () => {
    const input = {
      issue: "DSP-1",
      artifact: "spec",
      ops: [
        {
          op: "replace",
          find: "- item",
          with: "- :::ask{#q}\n  Benign?\n    :::\n  Evil?\n  :::",
        },
      ],
    };
    expect(newAsks("dispatch_doc_edit", input)).toHaveLength(2);
    expect(newAskCount("dispatch_doc_edit", input)).toBe(1);
  });

  test("a replace's with holding an id-less ask block counts one", () => {
    expect(
      newAskCount("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [{ op: "replace", find: "a", with: "- :::ask{}\nQ?\n:::" }],
      })
    ).toBe(1);
  });

  test("two replaces each opening one ask count two", () => {
    expect(
      newAskCount("dispatch_doc_edit", {
        issue: "DSP-1",
        artifact: "spec",
        ops: [
          { op: "replace", find: "- a", with: `- :::ask{}\n${friday}\n:::` },
          { op: "replace", find: "- b", with: `- :::ask{}\n${monday}\n:::` },
        ],
      })
    ).toBe(2);
  });
});

// Every line of a typed block is read for its closing fence (`fenceColons`), and the markdown is
// the write AskGate gates, so a line that costs more than its length would let a write stall the
// session's event loop. A run of spaces followed by any other character is the line the
// end-anchored trim it once ran (`/[ \t]+$/`) read from every start in the run: about the square
// of the run, which no count sees inside a regular expression. The scan is a loop now, and the
// count is of the characters it reads, at two lengths of each run.
describe("the closing fence a typed block's line is read for", () => {
  /** The characters `fenceColons` read for one ask whose body is the line `body`. */
  function readsFor(body: string): number {
    const before = fenceColonsReads();
    const asks = askBlocks(`:::ask{#window}\n${body}\n:::`);
    expect(asks.map((ask) => ask.id)).toEqual(["window"]);
    return fenceColonsReads() - before;
  }

  const n = 20_000;

  test("a line that ends in a run of spaces costs the run once", () => {
    const short = readsFor(`x${" ".repeat(n)}`);
    const long = readsFor(`x${" ".repeat(2 * n)}`);
    // The run is read from its end, once, and the line's first character and the fence's colons
    // a few reads more.
    expect(short).toBeGreaterThanOrEqual(n);
    expect(short).toBeLessThanOrEqual(n + 16);
    expect(long).toBeLessThanOrEqual(2 * short);
  });

  test("a run of spaces followed by another character costs no more than its ends", () => {
    const short = readsFor(`x${" ".repeat(n)}y`);
    const long = readsFor(`x${" ".repeat(2 * n)}y`);
    // Each end stops the scan at its first character, and the fence's colons are read.
    expect(short).toBeGreaterThan(0);
    expect(short).toBeLessThanOrEqual(16);
    expect(long).toBe(short);
  });
});

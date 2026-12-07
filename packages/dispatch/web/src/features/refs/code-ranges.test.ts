import { expect, test } from "bun:test";
import { DISPATCH_CODE_RANGES } from "@legion/contracts";

import { codeRanges } from "./code-ranges";

/** The code a text writes, each range's characters in order, as the server's `codeTexts`
 *  reads it. */
function codeOf(text: string): string[] {
  return codeRanges(text).map((range) => text.slice(range.start, range.end));
}

// This reader's half of the shared code range table (`DISPATCH_CODE_RANGES` in
// `@legion/contracts`): in each text, whose inline raw HTML or autolinks decide where a code span
// opens, this reader reads the code its row lists, which is what the server's display read
// (`pmdoc.ReadForDisplay`) and this editor's parse draw as code there. The server's reader walks
// the same rows (`TestCodeRangesMatchTheSharedCodeTable`), and the table's doc comment says what
// each group of rows shows.
test.each(DISPATCH_CODE_RANGES.map((row) => [row.name, row.body, row.code] as const))(
  "%s",
  (_name, text, code) => {
    expect(codeOf(text)).toEqual([...code]);
  }
);

// A text near the 1 MiB request cap of openers that close nowhere inside their paragraph, each
// kind's closer standing past a blank line, is read in one pass: a search for a closer answers
// every later opener its answer covers, a declaration's passing every quote marker it skips. The
// bound is generous for a loaded machine; a reader that searched again from every opener takes
// minutes on these texts.
test.each([
  ["comments", "<!-- ", "\n\n-->"],
  ["processing instructions", "<? ", "\n\n?>"],
  ["CDATA sections", "<![CDATA[ ", "\n\n]]>"],
  ["declarations", "<!a ", "\n\nb>"],
  ["declarations on quoted lines", "> <!a\n", "\nb>"],
  ["open tags", "<a b='", "\n\n'>"],
] as const)("unclosed %s are read in one pass", (_name, unit, tail) => {
  const text = unit.repeat(Math.floor((1 << 20) / unit.length)) + tail;
  const start = performance.now();
  codeRanges(text);
  expect(performance.now() - start).toBeLessThan(3000);
});

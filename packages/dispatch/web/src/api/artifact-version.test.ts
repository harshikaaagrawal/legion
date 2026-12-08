import { expect, test } from "bun:test";

import { type ComparedRead, comparedTexts } from "./artifact-version";

const pending: ComparedRead = { data: undefined, isError: false, isSuccess: false };

const failed: ComparedRead = { data: undefined, isError: true, isSuccess: false };

/** A read that answered a document version holding `markdown`. */
function text(markdown: string): ComparedRead {
  return {
    data: {
      authors: [],
      created_at: "2026-09-09T00:00:00Z",
      markdown,
      named: false,
      number: 1,
      summary: null,
    },
    isError: false,
    isSuccess: true,
  };
}

/** A read that answered a stored file's bytes: a file saved as JSON whose fields spell a document
 *  version holding "", kept as the blob it is. */
const storedFile: ComparedRead = {
  data: {
    blob: new Blob(['{"markdown":"","number":1}'], { type: "application/json" }),
    mime: "application/json",
    version: 1,
  },
  isError: false,
  isSuccess: true,
};

test("a side that answered a stored file's bytes fails the compare, on either side", () => {
  expect(comparedTexts(storedFile, text("After\n"))).toBe("failed");
  expect(comparedTexts(text("Before\n"), storedFile)).toBe("failed");
});

test("a side whose read failed fails the compare, on either side", () => {
  expect(comparedTexts(failed, text("After\n"))).toBe("failed");
  expect(comparedTexts(text("Before\n"), failed)).toBe("failed");
});

test("the compare is loading while a read is out and neither side has failed", () => {
  expect(comparedTexts(pending, pending)).toBe("loading");
  expect(comparedTexts(pending, text("After\n"))).toBe("loading");
  expect(comparedTexts(text("Before\n"), pending)).toBe("loading");
});

test("a failed read or a stored file's bytes fails the compare beside a read still out", () => {
  expect(comparedTexts(failed, pending)).toBe("failed");
  expect(comparedTexts(pending, failed)).toBe("failed");
  expect(comparedTexts(storedFile, pending)).toBe("failed");
  expect(comparedTexts(pending, storedFile)).toBe("failed");
});

test("two texts are the compare's, an empty text included", () => {
  expect(comparedTexts(text("Before\n"), text("After\n"))).toEqual({
    after: "After\n",
    before: "Before\n",
  });
  expect(comparedTexts(text(""), text("After\n"))).toEqual({ after: "After\n", before: "" });
  expect(comparedTexts(text("Before\n"), text(""))).toEqual({ after: "", before: "Before\n" });
  expect(comparedTexts(text(""), text(""))).toEqual({ after: "", before: "" });
});

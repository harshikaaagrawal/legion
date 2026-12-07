// A describe suite inside the spec file's own suite, as packages/dispatch/e2e's specs hold theirs.
// Its first row fails on its first try in the chromium project, writing its marker, and passes on
// its retry; in firefox it passes on its first try. The second row passes in both projects, and
// the third is skipped. No row opens a page. CAPTURE_MARKER_DIR is a directory the capture empties
// before the run.
import { existsSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { expect, test } from "@playwright/test";

test.describe("the describe suite", () => {
  test("passes on its retry in chromium", () => {
    if (test.info().project.name !== "chromium") return;
    const dir = process.env.CAPTURE_MARKER_DIR;
    if (!dir) throw new Error("CAPTURE_MARKER_DIR is not set");
    const marker = join(dir, "marker");
    const present = existsSync(marker);
    if (!present) writeFileSync(marker, "");
    expect(present).toBe(true);
  });

  test("passes on its first try", () => {
    expect(test.info().retry).toBe(0);
  });

  test.skip("is skipped", () => {});
});

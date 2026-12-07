// Fails while the marker file is absent, and writes it: so it fails on its first try and passes
// on its retry. CAPTURE_MARKER_DIR is a directory the capture empties before the run.
import { existsSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { expect, test } from "@playwright/test";

test("passes once its marker exists", () => {
  const dir = process.env.CAPTURE_MARKER_DIR;
  if (!dir) throw new Error("CAPTURE_MARKER_DIR is not set");
  const marker = join(dir, "marker");
  const present = existsSync(marker);
  if (!present) writeFileSync(marker, "");
  expect(present).toBe(true);
});

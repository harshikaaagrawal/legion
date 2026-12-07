// The Playwright configuration of tools/bazelci/cmd/bazel-capture's playwright capture: one spec
// that needs no browser, retried once. tools/bazelci/testdata/README.md has the command.
import { defineConfig } from "@playwright/test";

export default defineConfig({
  testDir: ".",
  testMatch: "*.spec.ts",
  retries: 1,
  workers: 1,
});

// The Playwright configuration of tools/bazelci/cmd/bazel-capture's playwright-projects capture:
// the report's shape that packages/dispatch/e2e/playwright.config.ts gives, two named projects of
// the devices it names and a file suite per spec file, over one spec retried once whose rows open
// no page, so no browser runs. tools/bazelci/testdata/README.md has the command.
import { defineConfig, devices } from "@playwright/test";

export default defineConfig({
  testDir: ".",
  testMatch: /.*\.e2e\.ts/,
  retries: 1,
  workers: 1,
  projects: [
    { name: "chromium", use: { ...devices["Desktop Chrome"] } },
    { name: "firefox", use: { ...devices["Desktop Firefox"] } },
  ],
});

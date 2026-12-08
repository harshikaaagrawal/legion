import { fileURLToPath } from "node:url";
import { defineConfig, devices, type Project, type ReporterDescription } from "@playwright/test";
import { baseUrl } from "./api";
import {
  askCardPicturesProject,
  askCardPicturesVariable,
  busSpecPattern,
  clockFileOnCommandLine,
  clockProjectNames,
  clockSpecPattern,
  multiprocessSpecs,
  projectsOnCommandLine,
  stubProjectNames,
  stubSpecs,
  tagged,
} from "./configurations";
import { expectTimeout } from "./expect-timeout";
import { binaryB, harnessProcessCount } from "./harness-processes";
import { harnessSignIn } from "./harness-signin";
import { measuring } from "./measure";
import { plainHttpHost, plainHttpOrigin } from "./plain-http-origin";
import { stubOrigin } from "./stub/origin";
import { stubSelection } from "./stub/selection";

// Plain-HTTP origin and proxy specs run only in the plain-HTTP project because their first
// assertion fails on loopback by design (e2e/README.md, "The Playwright configuration").
const plainHttpSpecs = /plain-http-(origin|proxy)\.e2e\.ts/;
// Matches whole-word title tags so `iphone`, `webkit` and `firefox` run only rows tagged for them
// without matching longer tokens (e2e/README.md, "The Playwright configuration").
const phoneTagged = tagged("phone");
// Selects phone-only rows so desktop projects invert only this tag and never drop `@phone` rows
// from desktop coverage (e2e/README.md, "The Playwright configuration").
const phoneOnlyTagged = tagged("phone-only");
const phoneRowTagged = [phoneTagged, phoneOnlyTagged];
// Shared title pattern for `delivery-live.e2e.ts`'s WebKit-only phone row so `webkit-iphone`
// selects it and `chromium` inverts it together (e2e/README.md, "The Playwright configuration").
const webkitPhoneDeliveryRow = /on a phone the delivery page/;
const webkitTagged = tagged("webkit");
const firefoxTagged = tagged("firefox");
// Isolates the OIDC multiprocess sign-in spec because it runs only under `DISPATCH_E2E_SIGNIN=oidc`
// while other multiprocess specs use dev sign-in (e2e/README.md, "The Playwright configuration").
const signInSpecs = /\/signin\.multiprocess\.e2e\.ts$/;
// The one spec that reads a pair of builds (e2e/two-builds.multiprocess.e2e.ts): it runs only in a
// run that names a build B of its own, `DISPATCH_E2E_WEB_DIST_B` or `DISPATCH_E2E_BINARY_B` (whose
// `web/` is then the dist B serves), the way the sign-in spec runs only under `oidc`. With neither,
// B serves A's dist, and the file has no pair to test. Each is read as e2e/harness-processes.ts's
// `webDistOf` reads it, so an empty value names no B there either.
const twoBuildsSpecs = /\/two-builds\.multiprocess\.e2e\.ts$/;
const namesBuildB = binaryB !== undefined || Boolean(process.env.DISPATCH_E2E_WEB_DIST_B);
if (harnessProcessCount === 2 && process.env.PLAYWRIGHT_BASE_URL) {
  throw new Error(
    "DISPATCH_E2E_PROCESSES=2 runs against two Dispatch servers of this run's own behind the " +
      "round-robin proxy, so it cannot run against PLAYWRIGHT_BASE_URL. Unset one of them."
  );
}

// Refuses any `DISPATCH_E2E_REUSE_SERVERS` value other than `"1"` at load time so `--list` fails
// too where `globalSetup` does not run (e2e/README.md, "The Playwright configuration").
function refuseUnknownReuseServers(): void {
  const requested = process.env.DISPATCH_E2E_REUSE_SERVERS;
  if (requested === undefined || requested === "" || requested === "1") return;
  throw new Error(
    `DISPATCH_E2E_REUSE_SERVERS must be "1" or unset, not ${JSON.stringify(requested)}. ` +
      "Leave it unset to have this run start its own stacks (e2e/global-setup.ts), or set it to " +
      "1 to run against a harness you started yourself."
  );
}

refuseUnknownReuseServers();

// Reads stub-layer mode once at load while harness ports remain unset until `globalSetup` runs,
// deciding `webServer` and stack startup (e2e/README.md, "The Playwright configuration").
const stub = stubSelection({
  argv: process.argv,
  env: process.env,
  processes: harnessProcessCount,
  projects: stubProjectNames,
});

// Fails at load when a wall-clock spec is filtered with no project, printing the `--workers=1`
// command because `-alone` projects are non-default (e2e/README.md, "The Playwright configuration").
const clockFile = clockFileOnCommandLine(process.argv);
if (clockFile !== undefined) {
  throw new Error(
    `bun run e2e -- --project=chromium-alone ${clockFile} --workers=1\n` +
      `\nThat is how ${clockFile} is run, and this command named no project. The wall-clock ` +
      `projects - ${clockProjectNames.join(", ")} - are out of the default selection, because ` +
      "their rows are read from the wall clock and need the machine to themselves, so no run " +
      "that names no project holds a row of that file, whatever Playwright then does with the " +
      'rest of this command line - for example, answer "No tests found", or run the whole ' +
      "default selection, which is what a filter dropped after a `--` leaves. Write the " +
      "project as --project=<name> and never --project <name>: the option is variadic, so the " +
      "file after it would be read as a second project name. To run every wall-clock row in " +
      "all three engines, run `bun run e2e:clock`."
  );
}

// The ask card's pictures run only where the command line names their project
// (`askCardPicturesProject`, e2e/configurations.ts). This evaluation is the runner's, which reads
// the command line; a worker re-evaluates this file with Playwright's own argv, so the answer
// travels to the workers in the variable, which a worker's evaluation never clears.
if (projectsOnCommandLine(process.argv).includes(askCardPicturesProject)) {
  process.env[askCardPicturesVariable] = "1";
}

// Measured 60 s per-test budget sized above the 29.9 s passing tail on four-worker CI runners so
// healthy rows finish and hangs still fail fast (e2e/README.md, "The Playwright configuration").
const testTimeout = 60_000;

// Sets a 45 s per-action deadline below `testTimeout` because Playwright's 0 default lets a hung
// action run until cleanup hides the real line (e2e/README.md, "The Playwright configuration").
const actionTimeout = 45_000;

// Two-process Chromium project with `retries: 0` because the multiprocess CI job writes no blob
// report and would hide flaky retries (e2e/README.md, "The Playwright configuration").
const multiprocessProjects = [
  {
    name: "chromium",
    testMatch: harnessSignIn === "oidc" ? signInSpecs : multiprocessSpecs,
    testIgnore:
      harnessSignIn === "oidc"
        ? undefined
        : namesBuildB
          ? signInSpecs
          : [signInSpecs, twoBuildsSpecs],
    use: { ...devices["Desktop Chrome"] },
    retries: 0,
  },
];

// Three `heavy-bodies.e2e.ts` anchor rows that `firefox-alone` inverts because that layout
// check targets Chromium and WebKit only (e2e/README.md, "The Playwright configuration").
const readersPlaceRows =
  /a long message arriving above the reader|a reader who scrolls while a long body|Jump to latest keeps a newest long turn/;

// Matches `visual.e2e.ts` so non-visual projects ignore it and avoid duplicate configurations
// that `row-configurations.test.ts` refuses (e2e/README.md, "The Playwright configuration").
const visualSpecs = /visual\.e2e\.ts$/;

// The one spec of the ask card's pictures (`ask-card-pictures.e2e.ts`), which runs in the
// `ask-card-pictures` project at the end of this list and in no project above it, for the reason
// `visualSpecs` gives above.
const picturesSpecs = /ask-card-pictures\.e2e\.ts$/;

// Groups projects that scale across all `--workers` without conflicting with single-worker
// timing, bus or visual projects (e2e/README.md, "The Playwright configuration").
const parallelProjects = [
  // Desktop Chromium runs every general spec and skips phone-only, WebKit-only, bus, clock,
  // visual, multiprocess and stub rows (e2e/README.md, "The Playwright configuration").
  {
    name: "chromium",
    testIgnore: [
      plainHttpSpecs,
      multiprocessSpecs,
      clockSpecPattern,
      busSpecPattern,
      visualSpecs,
      picturesSpecs,
      stubSpecs,
    ],
    grepInvert: [phoneOnlyTagged, webkitPhoneDeliveryRow],
    use: { ...devices["Desktop Chrome"] },
  },
  {
    name: "iphone",
    testIgnore: [
      plainHttpSpecs,
      multiprocessSpecs,
      clockSpecPattern,
      busSpecPattern,
      visualSpecs,
      picturesSpecs,
      stubSpecs,
    ],
    grep: phoneRowTagged,
    use: { ...devices["iPhone 13"], browserName: "chromium" as const },
  },
  // Desktop WebKit runs only `@webkit` rows for WebKit-specific behaviours and ignores special
  // spec groups so clock rows stay in `-alone` (e2e/README.md, "The Playwright configuration").
  {
    name: "webkit",
    testIgnore: [
      plainHttpSpecs,
      multiprocessSpecs,
      clockSpecPattern,
      busSpecPattern,
      visualSpecs,
      picturesSpecs,
      stubSpecs,
    ],
    grep: webkitTagged,
    use: { ...devices["Desktop Safari"] },
  },
  // WebKit iPhone 13 picks its iOS Safari phone rows by file and title `grep` because an
  // extra tag in an OR array would widen the set (e2e/README.md, "The Playwright configuration").
  {
    name: "webkit-iphone",
    testMatch: [
      /\/(?:agent-view|agent-view-settings|phone-conversation|delivery-live|live-socket|decision-card-first-line|ask-header-at-width|inbox-phone|inbox|inbox-reading-pane)\.e2e\.ts$/,
      /\/agent-attach-file\.e2e\.ts$/,
    ],
    grep: [
      /on a phone the live view|a document-scrolling route|covers none of|a capped model name|the header shows the session's reported model|a tab holds one live socket for every live view|on a phone the decision card|the empty Request changes reason box/,
      webkitPhoneDeliveryRow,
      /on a phone the Inbox lists its first row/,
      /on a phone an opened item's card body starts/,
      /on a phone with the keyboard up an opened item/,
      /on a phone the navigation is one tap away while the Inbox loads/,
      /on a phone a narrowed Inbox shows its filter chips/,
      /on a phone emptying a search the address brought/,
      /on a phone an opened item's strip comes first in the focus order/,
      /on a phone f opens the search and h opens More/,
      /on a phone a question withdrawn while the reader answers it/,
      /on a phone the search bar's key over an open More/,
      /on a phone Escape in Request changes opened from More/,
      /on a phone the approval chip and Request changes, pressed in More/,
      /a refused snooze wraps beside its own control and never widens the page:/,
      /on a phone the reading view answers a decision block/,
      /Attach file adds a saved file to the live draft before Send delivers its reference @phone$/,
    ],
    use: { ...devices["iPhone 13"] },
  },
  // Desktop Firefox runs only `@firefox` rows for Firefox behaviours and shares `chromium`'s
  // `testIgnore` so special specs stay out (e2e/README.md, "The Playwright configuration").
  {
    name: "firefox",
    testIgnore: [
      plainHttpSpecs,
      multiprocessSpecs,
      clockSpecPattern,
      busSpecPattern,
      visualSpecs,
      picturesSpecs,
      stubSpecs,
    ],
    grep: firefoxTagged,
    use: { ...devices["Desktop Firefox"] },
  },
  // Runs `shell.e2e.ts`'s single Firefox download-navigation row by file and title `grep` so an
  // OR tag cannot widen the project (e2e/README.md, "The Playwright configuration").
  {
    name: "firefox-download-navigation",
    testMatch: /shell\.e2e\.ts/,
    grep: /a chunk that fails after a Download link was followed reloads the page/,
    use: { ...devices["Desktop Firefox"] },
  },
  {
    name: "chromium-plain-http",
    testMatch: plainHttpSpecs,
    use: {
      ...devices["Desktop Chrome"],
      baseURL: plainHttpOrigin,
      launchOptions: { args: [`--host-resolver-rules=MAP ${plainHttpHost} 127.0.0.1`] },
    },
  },
  // Runs `keyed-writes.e2e.ts` sign-out rows on plain HTTP where `navigator.locks` is absent
  // to test the renewed-lease fallback (e2e/README.md, "The Playwright configuration").
  {
    name: "chromium-plain-http-sign-out",
    testMatch: /keyed-writes\.e2e\.ts/,
    grep: /a sign-out/,
    use: {
      ...devices["Desktop Chrome"],
      baseURL: plainHttpOrigin,
      launchOptions: { args: [`--host-resolver-rules=MAP ${plainHttpHost} 127.0.0.1`] },
    },
  },
] satisfies Project[];

/** Wall-clock projects with `default: false`, `workers: 1` and `retries: 0` so timing rows run
 * alone without retrying past regressions (e2e/README.md, "The Playwright configuration"). */
const aloneProjects = [
  {
    name: "chromium-alone",
    default: false,
    testMatch: clockSpecPattern,
    use: { ...devices["Desktop Chrome"] },
    workers: 1,
    retries: 0,
  },
  {
    name: "firefox-alone",
    default: false,
    testMatch: /heavy-bodies\.e2e\.ts/,
    grepInvert: readersPlaceRows,
    use: { ...devices["Desktop Firefox"] },
    workers: 1,
    retries: 0,
  },
  {
    name: "webkit-alone",
    default: false,
    testMatch: /heavy-bodies\.e2e\.ts/,
    use: { ...devices["Desktop Safari"] },
    workers: 1,
    retries: 0,
  },
] satisfies Project[];

/** Non-default NATS outbox project with `workers: 1` and `retries: 0` so each row reads its own
 * bus frames and lost deliveries fail red (e2e/README.md, "The Playwright configuration"). */
const busProjects = [
  {
    name: "chromium-bus",
    default: false,
    testMatch: busSpecPattern,
    use: { ...devices["Desktop Chrome"] },
    workers: 1,
    retries: 0,
  },
] satisfies Project[];

/** Disables Chromium partial raster on visual projects so tile redraws produce one deterministic
 * baseline rendering (e2e/README.md, "The Playwright configuration"). */
const VISUAL_CAPTURE = { args: ["--disable-partial-raster"] };

/** Unconditional container visual-review projects with `workers: 1` and `retries: 0` so duplicate
 * checks see them and flaky shots fail (e2e/README.md, "The Playwright configuration"). */
const visualProjects = [
  {
    name: "visual",
    testMatch: visualSpecs,
    grepInvert: phoneRowTagged,
    // Stores committed baselines under `e2e/__screenshots__/<project>` without `{platform}`
    // because all shots come from one Linux image (e2e/README.md, "The Playwright configuration").
    snapshotPathTemplate: "{testDir}/__screenshots__/{projectName}/{arg}{ext}",
    use: {
      ...devices["Desktop Chrome"],
      launchOptions: VISUAL_CAPTURE,
      viewport: { height: 800, width: 1280 },
    },
    workers: 1,
    retries: 0,
  },
  {
    name: "visual-phone",
    testMatch: visualSpecs,
    grep: phoneRowTagged,
    snapshotPathTemplate: "{testDir}/__screenshots__/{projectName}/{arg}{ext}",
    use: {
      ...devices["iPhone 13"],
      browserName: "chromium" as const,
      launchOptions: VISUAL_CAPTURE,
    },
    workers: 1,
    retries: 0,
  },
] satisfies Project[];

/**
 * The ask card's 25 pictures (check e9277b51): one row, which seeds the demo's
 * fixtures into the real stack and takes each picture the design names at the demo's own sizes,
 * 1440x900 here and 390x844 for the two phone pictures, and lays each beside the demo's.
 *
 * The row runs only where the command names this project (`askCardPicturesVariable` above), so a
 * run that does not reaches it and skips it, as `visual`'s rows skip outside their container.
 * `workers: 1` and `retries: 0` for the reasons `visualProjects` gives: a picture is a rendering,
 * and one that differs and then matches is a page that is not settled.
 */
const picturesProjects = [
  {
    name: askCardPicturesProject,
    testMatch: picturesSpecs,
    use: { ...devices["Desktop Chrome"], viewport: { height: 900, width: 1440 } },
    workers: 1,
    retries: 0,
  },
] satisfies Project[];

/** Unconditional recorded-API projects with `testIgnore: []` and `retries: 0` so duplicate checks
 * see them and recording bugs fail red (e2e/README.md, "The Playwright configuration"). */
const stubProjects = [
  {
    name: "stub",
    retries: 0,
    testMatch: stubSpecs,
    testIgnore: [],
    grepInvert: phoneOnlyTagged,
    use: {
      ...devices["Desktop Chrome"],
      baseURL: stub.recording ? baseUrl : stubOrigin(),
    },
  },
  // Phone counterpart to `stub` that greps `@phone` and `@phone-only` while `stub` inverts only
  // `@phone-only` to keep desktop coverage (e2e/README.md, "The Playwright configuration").
  {
    name: "stub-phone",
    retries: 0,
    testMatch: stubSpecs,
    testIgnore: [],
    grep: phoneRowTagged,
    use: {
      ...devices["iPhone 13"],
      browserName: "chromium" as const,
      baseURL: stub.recording ? baseUrl : stubOrigin(),
    },
  },
] satisfies Project[];

export default defineConfig({
  testDir: ".",
  testMatch: /.*\.e2e\.ts/,
  // Default ignore list for projects without their own `testIgnore` so stubbed specs run only in
  // projects that opt in with `testIgnore: []` (e2e/README.md, "The Playwright configuration").
  testIgnore: harnessProcessCount === 1 ? [multiprocessSpecs, stubSpecs] : [stubSpecs],
  outputDir: "test-results",
  // Runs rows across stacks in parallel because every row resets its own database and fake
  // listeners unless it marks itself serial (e2e/README.md, "The Playwright configuration").
  fullyParallel: true,
  // Defaults to one worker so local runs do not start half a workstation's cores of full Postgres
  // and server stacks before the first row (e2e/README.md, "The Playwright configuration").
  workers: 1,
  // Uses one retry on CI for flake-rate reporting and zero locally so failures stay visible, with
  // stricter projects overriding to `0` (e2e/README.md, "The Playwright configuration").
  retries: process.env.CI ? 1 : 0,
  // Attaches failure, shard-weight and optional timing reporters so teardown keeps failed logs
  // and local `--shard` matches CI legs (e2e/README.md, "The Playwright configuration").
  reporter: [
    ["list"],
    [fileURLToPath(new URL("./failure-reporter.ts", import.meta.url))],
    [fileURLToPath(new URL("./shard-reporter.ts", import.meta.url))],
    ...(measuring
      ? [[fileURLToPath(new URL("./measure-reporter.ts", import.meta.url))] as const]
      : []),
  ] satisfies ReporterDescription[],
  timeout: testTimeout,
  expect: { timeout: expectTimeout },
  use: {
    ...devices["Desktop Chrome"],
    actionTimeout,
    baseURL: baseUrl,
    headless: true,
    // Retains the first failed attempt's trace so flaky CI rows keep failure evidence instead of
    // a passing retry's trace (e2e/README.md, "The Playwright configuration").
    trace: "retain-on-first-failure",
  },
  // Declares setup and teardown hooks on every run so the hooks themselves decide when to start
  // or skip stacks (e2e/README.md, "The Playwright configuration").
  globalSetup: fileURLToPath(new URL("./global-setup.ts", import.meta.url)),
  globalTeardown: fileURLToPath(new URL("./global-teardown.ts", import.meta.url)),
  // Starts the stubbed SPA static server only for stub replay runs with `reuseExistingServer: false`
  // to refuse another checkout's server (e2e/README.md, "The Playwright configuration").
  webServer:
    !stub.holdsStubRow || stub.recording
      ? undefined
      : {
          command: "bun e2e/stub/static-server.ts",
          // Sets `webServer` cwd to the package root because Playwright runs it in the config dir
          // while package commands use the root (e2e/README.md, "The Playwright configuration").
          cwd: fileURLToPath(new URL("..", import.meta.url)),
          reuseExistingServer: false,
          stdout: "pipe",
          timeout: 60_000,
          url: `${stubOrigin()}/index.html`,
        },
  // Omits stub projects on deployed runs via `stub.declared` so projects and `webServer` stay
  // aligned and deployed runs test the target (e2e/README.md, "The Playwright configuration").
  projects:
    harnessProcessCount === 2
      ? multiprocessProjects
      : [
          ...parallelProjects,
          ...aloneProjects,
          ...busProjects,
          // Declares both visual projects on every run so `row-configurations.test.ts` checks
          // them for duplicate keys (e2e/README.md, "The Playwright configuration").
          ...visualProjects,
          ...picturesProjects,
          ...(stub.declared ? stubProjects : []),
        ],
});
